use bytes::Bytes;
use dashmap::DashMap as HashMap;
use std::{
    collections::HashMap as HandleMap,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    task::{ready, Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{oneshot, OwnedSemaphorePermit, Semaphore},
};

use super::{error::Error, runtime, Admission, Handler};
use crate::{
    client::{run_with_terminal, Config, Terminal, TerminalRecipient},
    de,
    extensions::{
        self, ExpandPathExtension, FsyncExtension, HardlinkExtension, LimitsExtension, Statvfs,
        StatvfsExtension,
    },
    protocol::{
        Attrs, Close, Data, Extended, ExtendedReply, FSetStat, FileAttributes, Fstat, Handle, Init,
        Lstat, MkDir, Name, Open, OpenDir, OpenFlags, Packet, Read, ReadDir, ReadLink, RealPath,
        Remove, Rename, RmDir, SetStat, Stat, Status, StatusCode, Symlink, SftpString, Version, Write,
        WriteRef,
    },
};

pub type SftpResult<T> = Result<T, Error>;
type SharedRequests = HashMap<Option<u32>, Pending>;
/// What a request's reply packet answers, as its asynchronous method returns it.
type Reply<T> = Arc<dyn Fn(Packet) -> SftpResult<T> + Send + Sync>;
/// A request's sink, shared by its pending reply and its waiter until one of
/// them holds an answer the waiter will not take.
type Disposition = Arc<Mutex<Option<Box<dyn FnOnce(SftpResult<Envelope>) + Send>>>>;

const REPLY_CAPACITY: usize = 128;
const HANDLE_CAPACITY: u64 = 128;

struct HandleSlot(Arc<AtomicUsize>);
impl Drop for HandleSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

// A reply stays resident after its removal from the pending map, until
// the original waiter or its completion sink takes or disposes it.
struct Envelope {
    packet: Packet,
    _reply: Option<OwnedSemaphorePermit>,
    _closing_handle: Option<Arc<HandleSlot>>,
}

/// A per-request disposition for an answer its waiter no longer takes:
/// one that arrives after the [`Request`] was dropped (or timed out), one
/// that arrived but was not polled when it was dropped, or the session's end
/// while the request was pending. It receives what the request would have
/// answered, exactly once, and never an answer the waiter took. It is called
/// synchronously, on the session's reader task or on the task dropping the
/// waiter, outside the session's locks; it must not block or panic, and hands
/// asynchronous work, such as CLOSE of a late HANDLE, to an owner that
/// outlives the waiter.
pub struct CompletionSink<T>(Arc<dyn Fn(T) + Send + Sync>);

impl<T> CompletionSink<T> {
    pub fn new(sink: impl Fn(T) + Send + Sync + 'static) -> Self {
        Self(Arc::new(sink))
    }
}

impl<T> Clone for CompletionSink<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> std::fmt::Debug for CompletionSink<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CompletionSink")
    }
}

/// Run the request's sink, if it has one, on an answer its waiter will not take.
fn dispose(disposition: &Disposition, result: SftpResult<Envelope>) {
    let sink = disposition.lock().unwrap().take();
    if let Some(sink) = sink {
        sink(result);
    }
}

type LimitsObserver = Box<dyn FnOnce(Limits) + Send + Sync>;

/// A request's pending reply, held until its answer, or the session's end, is handed over.
struct Pending {
    limits: Option<LimitsObserver>,
    sender: Option<oneshot::Sender<SftpResult<Envelope>>>,
    reply: Option<OwnedSemaphorePermit>,
    handle: Option<Arc<HandleSlot>>,
    disposition: Disposition,
}

impl Pending {
    /// Hand `result` to the waiter, or to the sink when the waiter has gone.
    fn complete(&mut self, result: SftpResult<Packet>) {
        if let Some(sender) = self.sender.take() {
            let result = result.map(|packet| Envelope {
                packet,
                _reply: self.reply.take(),
                _closing_handle: self.handle.take(),
            });
            if let Err(result) = sender.send(result) {
                dispose(&self.disposition, result);
            }
        }
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        // A reply dropped unanswered is the session's end; the waiter reads the
        // transport's recorded cause for it.
        self.complete(Err(Error::Closed));
    }
}

/// End every pending reply with `error`, calling no sink under the map's locks.
fn end_pending(requests: &SharedRequests, error: &Error) {
    let ids: Vec<_> = requests.iter().map(|entry| *entry.key()).collect();
    for id in ids {
        if let Some((_, mut pending)) = requests.remove(&id) {
            pending.complete(Err(error.clone()));
        }
    }
}

/// An admitted request whose response remains owned until this future is awaited or dropped.
/// It answers what the request's asynchronous method returns: `Request<Packet>`
/// (the default) the reply packet itself.
/// Dropping it cancels only response observation; it never retries the request.
/// With a [`CompletionSink`] (see [`Self::with_sink`]) dropping it closes then
/// takes: an answer already handed over goes to the sink, and the request stays
/// pending so that a later answer does too.
#[must_use = "await the request to observe its acknowledgement"]
pub struct Request<T = Packet> {
    id: Option<u32>,
    requests: Arc<SharedRequests>,
    response: oneshot::Receiver<SftpResult<Envelope>>,
    timeout: Pin<Box<dyn Future<Output = SftpResult<()>> + Send + Sync>>,
    completed: bool,
    closing_handle: bool,
    terminal: Arc<Mutex<Terminal>>,
    reply: Reply<T>,
    disposition: Disposition,
}

impl<T: 'static> Request<T> {
    /// Install `sink` before awaiting: every answer this request's waiter does
    /// not take reaches it, once, as the waiter would have received it. A late
    /// HANDLE reaches it held open, so its owner can CLOSE it through
    /// [`RawSftpSession::close_submit`] or [`Submit::close`].
    pub fn with_sink(self, sink: CompletionSink<SftpResult<T>>) -> Self {
        let reply = self.reply.clone();
        *self.disposition.lock().unwrap() = Some(Box::new(move |result: SftpResult<Envelope>| {
            match result {
                Ok(Envelope { packet, _reply, _closing_handle }) => (sink.0)(reply(packet)),
                Err(error) => (sink.0)(Err(error)),
            }
        }));
        self
    }
}

impl<T> Request<T> {
    fn has_sink(&self) -> bool {
        self.disposition.lock().unwrap().is_some()
    }

    fn answer(&self, result: SftpResult<Envelope>) -> SftpResult<T> {
        match result {
            Ok(envelope) => (self.reply)(envelope.packet),
            // The session ended: report its recorded cause.
            Err(Error::Closed) => Err(self
                .terminal
                .lock()
                .unwrap()
                .cause
                .clone()
                .unwrap_or(Error::Closed)),
            Err(error) => Err(error),
        }
    }
}

impl<T> Future for Request<T> {
    type Output = SftpResult<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(result) = Pin::new(&mut self.response).poll(cx) {
            self.completed = true;
            return Poll::Ready(self.answer(result.unwrap_or(Err(Error::Closed))));
        }

        let _ = ready!(self.timeout.as_mut().poll(cx));
        self.completed = true;
        if self.has_sink() {
            // Close then take: an answer already handed over is the waiter's;
            // a later one stays pending for the sink.
            self.response.close();
            if let Ok(result) = self.response.try_recv() {
                return Poll::Ready(self.answer(result));
            }
        } else if !self.closing_handle {
            self.requests.remove(&self.id);
        }
        Poll::Ready(Err(Error::Timeout))
    }
}

impl<T> Drop for Request<T> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        if self.has_sink() {
            // Close then take: an answer handed over and not polled goes to the
            // sink, and a later one finds the waiter gone and goes there too.
            self.response.close();
            if let Ok(result) = self.response.try_recv() {
                dispose(&self.disposition, result);
            }
        } else if !self.closing_handle {
            self.requests.remove(&self.id);
        }
    }
}

pub(crate) struct SessionInner {
    version: Option<u32>,
    requests: Arc<SharedRequests>,
}

impl SessionInner {
    pub fn reply(&mut self, id: Option<u32>, packet: Packet) -> SftpResult<()> {
        if id.is_none() && self.version.is_some() {
            return Err(Error::UnexpectedPeerPacket("duplicate VERSION".into()));
        }
        if id.is_some() && self.version.is_none() && self.requests.contains_key(&id) {
            return Err(Error::UnexpectedPeerPacket("response before VERSION".into()));
        }
        if let Some((_, mut pending)) = self.requests.remove(&id) {
            // The waiter may install its sink after a subsequent reply has
            // been consumed. Apply limits here, in the reader's match order.
            if let (Some(publish), Packet::ExtendedReply(reply)) = (pending.limits.take(), &packet) {
                // Four uint64 fields, followed by bytes the answer also ignores.
                // Copy only the fields, not an oversized peer payload.
                if let Some(fields) = reply.data.get(..32) {
                    if let Ok(value) = decode_extension::<LimitsExtension>(fields.to_vec()) {
                        publish(value.into());
                    }
                }
            }
            // A waiter that has gone hands the answer to its sink, if any.
            pending.complete(Ok(packet));
            return Ok(());
        }

        // Reads may have been cancelled by seek, a short reply or a timeout.
        if id.is_some() {
            debug!("ignoring reply for completed or cancelled request {:?}", id);
            return Ok(());
        }

        Err(Error::UnexpectedPeerPacket("unsolicited VERSION".into()))
    }
}

impl Drop for SessionInner {
    fn drop(&mut self) {
        // Wake pending requests when the transport stops.
        end_pending(&self.requests, &Error::Closed);
    }
}

impl Handler for SessionInner {
    type Error = Error;

    fn closed(&mut self, error: Error) {
        // New registrations either precede the driver's terminal publication
        // or are refused by send and removed when their Request is dropped.
        end_pending(&self.requests, &error);
    }

    async fn version(&mut self, packet: Version) -> Result<(), Self::Error> {
        let version = packet.version;
        self.reply(None, packet.into())?;
        self.version = Some(version);
        Ok(())
    }

    async fn name(&mut self, name: Name) -> Result<(), Self::Error> {
        self.reply(Some(name.id), name.into())
    }

    async fn status(&mut self, status: Status) -> Result<(), Self::Error> {
        self.reply(Some(status.id), status.into())
    }

    async fn handle(&mut self, handle: Handle) -> Result<(), Self::Error> {
        self.reply(Some(handle.id), handle.into())
    }

    async fn data(&mut self, data: Data) -> Result<(), Self::Error> {
        self.reply(Some(data.id), data.into())
    }

    async fn attrs(&mut self, attrs: Attrs) -> Result<(), Self::Error> {
        self.reply(Some(attrs.id), attrs.into())
    }

    async fn extended_reply(&mut self, reply: ExtendedReply) -> Result<(), Self::Error> {
        self.reply(Some(reply.id), reply.into())
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Limits {
    pub packet_len: Option<u64>,
    pub read_len: Option<u64>,
    pub write_len: Option<u64>,
    pub open_handles: Option<u64>,
}

impl From<LimitsExtension> for Limits {
    fn from(limits: LimitsExtension) -> Self {
        Self {
            packet_len: (limits.max_packet_len > 0).then_some(limits.max_packet_len),
            read_len: (limits.max_read_len > 0).then_some(limits.max_read_len),
            write_len: (limits.max_write_len > 0).then_some(limits.max_write_len),
            open_handles: (limits.max_open_handles > 0).then_some(limits.max_open_handles),
        }
    }
}

/// Implements raw work with the protocol in request-response format.
/// Requests expecting STATUS return an OK status as success.
/// READ expects DATA. Every STATUS reply to READ returns [`Error::Status`],
/// including OK and EOF. EOF signals the end of the file.
pub struct RawSftpSession {
    tx: super::Driver,
    requests: Arc<SharedRequests>,
    next_req_id: AtomicU64,
    handles: Arc<Mutex<HandleMap<Vec<u8>, Arc<HandleSlot>>>>,
    handle_count: Arc<AtomicUsize>,
    replies: Arc<Semaphore>,
    timeout: AtomicU64,
    limits: Limits,
    maximum_packet: u32,
}

macro_rules! into_with_status {
    ($result:ident, $packet:ident) => {
        match $result {
            Packet::$packet(p) => Ok(p),
            Packet::Status(p) => Err(p.into()),
            _ => Err(Error::UnexpectedPacket),
        }
    };
}

macro_rules! into_status {
    ($result:ident) => {
        match $result {
            Packet::Status(status) if status.status_code == StatusCode::Ok => Ok(status),
            Packet::Status(status) => Err(status.into()),
            _ => Err(Error::UnexpectedPacket),
        }
    };
}

/// The reply of a request answering the packet `$packet`, or a STATUS as an error.
macro_rules! with_status {
    ($packet:ident) => {
        Arc::new(|result: Packet| into_with_status!(result, $packet))
    };
}

/// The reply of a request answering an OK STATUS, any other STATUS as an error.
fn status_reply() -> Reply<Status> {
    Arc::new(|result: Packet| into_status!(result))
}

/// A READ admitted synchronously, whose reply is checked as [`RawSftpSession::read`]
/// checks it: DATA of at most the requested length, or the server's STATUS as an error.
/// Dropping it cancels only reply observation; it never retries the request.
pub type ReadRequest = Request<Data>;

/// The DATA a READ of `len` bytes answers, or its STATUS as an error.
fn data_reply(result: Packet, len: u32) -> SftpResult<Data> {
    if let Packet::Data(data) = &result {
        if data.data.len() > len as usize {
            return Err(Error::UnexpectedPacket);
        }
    }
    into_with_status!(result, Data)
}

/// The extension reply an `EXTENDED` request answers, decoded, or a failed STATUS
/// as an error.
fn extension_reply<T: serde::de::DeserializeOwned>(result: Packet) -> SftpResult<T> {
    match result {
        Packet::ExtendedReply(reply) => decode_extension(reply.data),
        Packet::Status(status) if status.status_code != StatusCode::Ok => {
            Err(Error::Status(status))
        }
        _ => Err(Error::UnexpectedPacket),
    }
}

/// Synchronous submission of one request, in room an [`Admission`] reserved or
/// in whatever room the pending output queue has. Each method sends what the
/// [`RawSftpSession`] method of the same name sends, and checks it the same
/// way, before it returns; its [`Request`] answers what that method returns.
/// Without an admission a full queue refuses the request
/// (`Error::Limited`); with one it is never refused for room. A refused
/// request sends nothing and leaves no pending reply; its admission's room is
/// returned.
#[must_use = "submit one request"]
pub struct Submit<'a> {
    limits: Option<LimitsObserver>,
    session: &'a RawSftpSession,
    admission: Option<Admission>,
}

impl Submit<'_> {
    fn send<T>(self, id: Option<u32>, packet: Packet, reply: Reply<T>) -> SftpResult<Request<T>> {
        self.session.send_bytes(id, packet.encode_with_limit(self.session.packet_limit())?, self.admission, reply, None, self.limits)
    }

    fn extension<T>(self, request: &str, data: Vec<u8>, reply: Reply<T>) -> SftpResult<Request<T>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            Extended {
                id,
                request: request.to_owned(),
                data,
            }
            .into(),
            reply,
        )
    }

    pub fn init(self) -> SftpResult<Request<Version>> {
        self.send(
            None,
            Init::default().into(),
            Arc::new(|result| match result {
                Packet::Version(version) => Ok(version),
                _ => Err(Error::UnexpectedPacket),
            }),
        )
    }

    pub fn open<T: Into<SftpString>>(
        self,
        filename: T,
        flags: OpenFlags,
        attrs: FileAttributes,
    ) -> SftpResult<Request<Handle>> {
        let session = self.session;
        let slot = session.handle_slot()?;
        let id = session.use_next_id()?;
        self.send(
            Some(id),
            Open {
                id,
                filename: filename.into(),
                pflags: flags,
                attrs,
            }
            .into(),
            session.handle_reply(slot),
        )
    }

    pub fn opendir<P: Into<SftpString>>(self, path: P) -> SftpResult<Request<Handle>> {
        let session = self.session;
        let slot = session.handle_slot()?;
        let id = session.use_next_id()?;
        self.send(
            Some(id),
            OpenDir {
                id,
                path: path.into(),
            }
            .into(),
            session.handle_reply(slot),
        )
    }

    /// As [`RawSftpSession::close_submit`], answering what
    /// [`RawSftpSession::close`] returns.
    pub fn close(self, handle: Vec<u8>) -> SftpResult<Request<Status>> {
        self.close_with(handle, status_reply())
    }

    fn close_with<T>(self, handle: Vec<u8>, reply: Reply<T>) -> SftpResult<Request<T>> {
        // Admission is synchronous. Keep the handle until it succeeds and
        // serialize repeated closes so neither can release a sibling's slot.
        let session = self.session;
        let mut handles = session.handles.lock().unwrap();
        let slot = handles.get(&handle).cloned().ok_or_else(||
            Error::UnexpectedBehavior("SFTP handle is not open".into()))?;
        let id = session.use_next_id()?;
        let packet = Packet::from(Close { id, handle: handle.clone().into() });
        let request = session.send_bytes(
            Some(id),
            packet.encode_with_limit(session.packet_limit())?,
            self.admission,
            reply,
            Some(slot),
            None,
        )?;
        handles.remove(&handle);
        Ok(request)
    }

    /// Submit READ synchronously for a handle this session holds open, returning
    /// ownership of the pending reply.
    ///
    /// Admission shares [`RawSftpSession::close_submit`]'s handle lock: once CLOSE
    /// of a handle was admitted, no READ of it is sent. A handle not open, or a
    /// refused admission, sends nothing and leaves no pending request.
    pub fn read(self, handle: &[u8], offset: u64, len: u32) -> SftpResult<ReadRequest> {
        let handles = self.session.handles.lock().unwrap();
        if !handles.contains_key(handle) {
            return Err(Error::UnexpectedBehavior("SFTP handle is not open".into()));
        }
        self.read_any(
            handle,
            offset,
            len,
            Arc::new(move |result| data_reply(result, len)),
        )
    }

    fn read_any<T>(
        self,
        handle: &[u8],
        offset: u64,
        len: u32,
        reply: Reply<T>,
    ) -> SftpResult<Request<T>> {
        let session = self.session;
        if session
            .limits
            .read_len
            .is_some_and(|limit| len as u64 > limit)
        {
            return Err(Error::Limited("read limit reached".to_owned()));
        }

        let id = session.use_next_id()?;
        self.send(
            Some(id),
            Read {
                id,
                handle: handle.into(),
                offset,
                len,
            }
            .into(),
            reply,
        )
    }

    pub fn write<H: Into<Vec<u8>>>(
        self,
        handle: H,
        offset: u64,
        data: Vec<u8>,
    ) -> SftpResult<Request<Status>> {
        let session = self.session;
        if session
            .limits
            .write_len
            .is_some_and(|w| data.len() as u64 > w)
        {
            return Err(Error::Limited("write limit reached".to_owned()));
        }

        let id = session.use_next_id()?;
        self.send(
            Some(id),
            Write {
                id,
                handle: Into::<Vec<u8>>::into(handle).into(),
                offset,
                data,
            }
            .into(),
            status_reply(),
        )
    }

    pub fn lstat<P: Into<SftpString>>(self, path: P) -> SftpResult<Request<Attrs>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            Lstat {
                id,
                path: path.into(),
            }
            .into(),
            with_status!(Attrs),
        )
    }

    pub fn fstat<H: Into<Vec<u8>>>(self, handle: H) -> SftpResult<Request<Attrs>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            Fstat {
                id,
                handle: {
                    let bytes: Vec<u8> = handle.into();
                    bytes.into()
                },
            }
            .into(),
            with_status!(Attrs),
        )
    }

    pub fn setstat<P: Into<SftpString>>(
        self,
        path: P,
        attrs: FileAttributes,
    ) -> SftpResult<Request<Status>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            SetStat {
                id,
                path: path.into(),
                attrs,
            }
            .into(),
            status_reply(),
        )
    }

    pub fn fsetstat<H: Into<Vec<u8>>>(
        self,
        handle: H,
        attrs: FileAttributes,
    ) -> SftpResult<Request<Status>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            FSetStat {
                id,
                handle: {
                    let bytes: Vec<u8> = handle.into();
                    bytes.into()
                },
                attrs,
            }
            .into(),
            status_reply(),
        )
    }

    pub fn readdir<H: Into<Vec<u8>>>(self, handle: H) -> SftpResult<Request<Name>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            ReadDir {
                id,
                handle: {
                    let bytes: Vec<u8> = handle.into();
                    bytes.into()
                },
            }
            .into(),
            with_status!(Name),
        )
    }

    pub fn remove<T: Into<SftpString>>(self, filename: T) -> SftpResult<Request<Status>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            Remove {
                id,
                filename: filename.into(),
            }
            .into(),
            status_reply(),
        )
    }

    pub fn mkdir<P: Into<SftpString>>(
        self,
        path: P,
        attrs: FileAttributes,
    ) -> SftpResult<Request<Status>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            MkDir {
                id,
                path: path.into(),
                attrs,
            }
            .into(),
            status_reply(),
        )
    }

    pub fn rmdir<P: Into<SftpString>>(self, path: P) -> SftpResult<Request<Status>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            RmDir {
                id,
                path: path.into(),
            }
            .into(),
            status_reply(),
        )
    }

    pub fn realpath<P: Into<SftpString>>(self, path: P) -> SftpResult<Request<Name>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            RealPath {
                id,
                path: path.into(),
            }
            .into(),
            with_status!(Name),
        )
    }

    pub fn stat<P: Into<SftpString>>(self, path: P) -> SftpResult<Request<Attrs>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            Stat {
                id,
                path: path.into(),
            }
            .into(),
            with_status!(Attrs),
        )
    }

    pub fn rename<O, N>(self, oldpath: O, newpath: N) -> SftpResult<Request<Status>>
    where
        O: Into<SftpString>,
        N: Into<SftpString>,
    {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            Rename {
                id,
                oldpath: oldpath.into(),
                newpath: newpath.into(),
            }
            .into(),
            status_reply(),
        )
    }

    pub fn readlink<P: Into<SftpString>>(self, path: P) -> SftpResult<Request<Name>> {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            ReadLink {
                id,
                path: path.into(),
            }
            .into(),
            with_status!(Name),
        )
    }

    pub fn symlink<P, T>(self, path: P, target: T) -> SftpResult<Request<Status>>
    where
        P: Into<SftpString>,
        T: Into<SftpString>,
    {
        let id = self.session.use_next_id()?;
        self.send(
            Some(id),
            Symlink {
                id,
                linkpath: path.into(),
                targetpath: target.into(),
            }
            .into(),
            status_reply(),
        )
    }

    /// OpenSSH's deployed SFTP v3 dialect reverses the two wire fields.
    pub fn symlink_openssh(
        self,
        linkpath: SftpString,
        targetpath: SftpString,
    ) -> SftpResult<Request<Status>> {
        self.symlink(targetpath, linkpath)
    }

    /// Equivalent to `SSH_FXP_EXTENDED`. The extension can return any packet.
    pub fn extended<R: Into<String>>(
        self,
        request: R,
        data: Vec<u8>,
    ) -> SftpResult<Request<Packet>> {
        self.extension(&request.into(), data, Arc::new(Ok))
    }

    /// Observe a decoded LIMITS success before handing it to the waiter
    /// or its sink. The observer runs synchronously on the reader outside
    /// the request map lock and must not wait for another reply.
    pub fn limits_with(
        mut self,
        publish: impl FnOnce(Limits) + Send + Sync + 'static,
    ) -> SftpResult<Request<LimitsExtension>> {
        self.limits = Some(Box::new(publish));
        self.limits()
    }

    pub fn limits(self) -> SftpResult<Request<LimitsExtension>> {
        self.extension(extensions::LIMITS, vec![], Arc::new(extension_reply))
    }

    pub fn hardlink<O, N>(self, oldpath: O, newpath: N) -> SftpResult<Request<Status>>
    where
        O: Into<SftpString>,
        N: Into<SftpString>,
    {
        let data = crate::ser::extension_bytes(extensions::HARDLINK, &(HardlinkExtension {
            oldpath: oldpath.into(),
            newpath: newpath.into(),
        }
        ), self.session.packet_limit())?;
        self.extension(extensions::HARDLINK, data, status_reply())
    }

    pub fn fsync<H: Into<Vec<u8>>>(self, handle: H) -> SftpResult<Request<Status>> {
        let data = crate::ser::extension_bytes(extensions::FSYNC, &(FsyncExtension {
            handle: handle.into(),
        }
        ), self.session.packet_limit())?;
        self.extension(extensions::FSYNC, data, status_reply())
    }

    pub fn statvfs<P: Into<SftpString>>(self, path: P) -> SftpResult<Request<Statvfs>> {
        let data = crate::ser::extension_bytes(extensions::STATVFS, &(StatvfsExtension { path: path.into() }), self.session.packet_limit())?;
        self.extension(extensions::STATVFS, data, Arc::new(extension_reply))
    }

    pub fn posix_rename(self, oldpath: SftpString, newpath: SftpString) -> SftpResult<Request<Status>> {
        let data = crate::ser::extension_bytes(extensions::POSIX_RENAME, &(extensions::PosixRenameExtension { oldpath, newpath }), self.session.packet_limit())?;
        self.extension(extensions::POSIX_RENAME, data, status_reply())
    }

    pub fn fstatvfs(self, handle: Vec<u8>) -> SftpResult<Request<Statvfs>> {
        let data = crate::ser::extension_bytes(extensions::FSTATVFS, &(extensions::FstatvfsExtension { handle }), self.session.packet_limit())?;
        self.extension(extensions::FSTATVFS,
            data,
            Arc::new(|result| match result {
                Packet::ExtendedReply(reply) => decode_extension(reply.data),
                Packet::Status(status) => Err(Error::Status(status)),
                _ => Err(Error::UnexpectedPacket),
            }),
        )
    }

    pub fn copy_data(self, request: extensions::CopyDataExtension) -> SftpResult<Request<Status>> {
        let data = crate::ser::extension_bytes(extensions::COPY_DATA, &(request), self.session.packet_limit())?;
        self.extension(extensions::COPY_DATA, data, status_reply())
    }

    /// Expands `~`/`~user` and canonicalizes the path.
    pub fn expand_path<P: Into<SftpString>>(self, path: P) -> SftpResult<Request<Name>> {
        let data = crate::ser::extension_bytes(extensions::EXPAND_PATH, &(ExpandPathExtension { path: path.into() }), self.session.packet_limit())?;
        self.extension(extensions::EXPAND_PATH, data, with_status!(Name))
    }
}

impl RawSftpSession {
    pub fn new<S>(stream: S) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::new_with_config(stream, Config::default())
    }

    pub fn new_with_config<S>(stream: S, cfg: Config) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::new_with_terminal(stream, cfg, None)
    }

    /// Bind the first terminal recipient before either transport half starts.
    pub fn new_with_terminal<S>(
        stream: S,
        cfg: Config,
        recipient: Option<Box<dyn TerminalRecipient>>,
    ) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let req_map = Arc::new(HashMap::new());
        let inner = SessionInner {
            version: None,
            requests: req_map.clone(),
        };

        Self {
            tx: run_with_terminal(stream, inner, &cfg, recipient),
            requests: req_map,
            next_req_id: AtomicU64::new(1),
            handles: Default::default(),
            handle_count: Arc::default(),
            replies: Arc::new(Semaphore::new(REPLY_CAPACITY)),
            timeout: AtomicU64::new(cfg.request_timeout_secs),
            limits: Limits::default(),
            maximum_packet: cfg.max_packet_len,
        }
    }

    /// Set the maximum response time in seconds.
    /// Default: 10 seconds
    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    pub fn set_timeout(&self, secs: u64) {
        self.timeout.store(secs, Ordering::Relaxed);
    }

    /// Setting limits. For the `limits@openssh.com` extension
    pub fn set_limits(&mut self, limits: Limits) {
        self.limits = limits;
    }

    /// Wait for one ordinary reply and then one writer place. Neither wait
    /// borrows the session or registers a pending request.
    pub fn admission(&self) -> impl Future<Output = SftpResult<Admission>> + Send + Sync + 'static {
        let replies = self.replies.clone();
        let closing = self.tx.closing.clone();
        let writer = self.tx.admission();
        let terminal = self.tx.terminal.clone();
        async move {
            let reply = tokio::select! {
                biased;
                _ = closing.cancelled() => {
                    let end = terminal.lock().unwrap().cause.clone().unwrap_or(Error::Closed);
                    return Err(Error::NotSent(Arc::new(end)));
                }
                permit = replies.acquire_owned() => permit.expect("only session end stops the waiter"),
            };
            let mut admission = writer.await?;
            admission.1 = Some(reply);
            Ok(admission)
        }
    }

    /// CLOSE already owns a reply place through its handle. It waits only
    /// for the actual writer queue.
    pub fn close_admission(&self) -> impl Future<Output = SftpResult<Admission>> + Send + Sync + 'static {
        self.tx.admission()
    }

    /// Submit one request synchronously, in the room `admission` reserved
    /// (or, without one, in whatever room the queue has). See [`Submit`].
    pub fn submit(&self, admission: Option<Admission>) -> Submit<'_> {
        Submit {
            session: self,
            admission,
            limits: None,
        }
    }

    fn handle_slot(&self) -> SftpResult<Arc<HandleSlot>> {
        let maximum = self.limits.open_handles.unwrap_or(HANDLE_CAPACITY).min(HANDLE_CAPACITY);
        self.handle_count.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |held|
            ((held as u64) < maximum).then(|| held + 1)
        ).map_err(|_| Error::HandleCapacity(maximum))?;
        Ok(Arc::new(HandleSlot(self.handle_count.clone())))
    }

    fn packet_limit(&self) -> crate::ser::FrameLimit {
        crate::ser::FrameLimit::client(self.maximum_packet, self.limits.packet_len)
    }

    /// An OPEN's reply: a HANDLE, which the session then holds open, or a STATUS
    /// as an error.
    fn handle_reply(&self, slot: Arc<HandleSlot>) -> Reply<Handle> {
        let handles = self.handles.clone();
        let slot = Mutex::new(Some(slot));
        Arc::new(move |result| {
            let slot = slot.lock().unwrap().take().expect("the original OPEN is answered once");
            if let Packet::Handle(handle) = &result {
                if handle.handle.as_bytes().len() > 256 {
                    return Err(Error::UnexpectedPacket);
                }
                let mut handles = handles.lock().unwrap();
                if handles.contains_key(handle.handle.as_bytes()) {
                    return Err(Error::UnexpectedPacket);
                }
                handles.insert(handle.handle.as_bytes().to_vec(), slot);
            }
            into_with_status!(result, Handle)
        })
    }

    fn send_bytes<T>(
        &self,
        id: Option<u32>,
        bytes: Bytes,
        mut admission: Option<Admission>,
        reply: Reply<T>,
        closing_handle: Option<Arc<HandleSlot>>,
        limits: Option<LimitsObserver>,
    ) -> SftpResult<Request<T>> {
        let waited = admission.as_mut().and_then(Admission::take_reply);
        let is_close = closing_handle.is_some();
        let reply_room = if is_close {
            None
        } else {
            Some(match waited {
                Some(permit) if Arc::ptr_eq(permit.semaphore(), &self.replies) => permit,
                Some(_) => return Err(Error::UnexpectedBehavior("SFTP admission belongs to another session".into())),
                None => self.replies.clone().try_acquire_owned().map_err(|_| Error::ReplyCapacity)?,
            })
        };

        let (tx, rx) = oneshot::channel();
        let timeout = Duration::from_secs(self.timeout.load(Ordering::Relaxed));
        let timeout = runtime::timeout(timeout, std::future::pending());
        let mut request = Request {
            id,
            requests: self.requests.clone(),
            response: rx,
            timeout: Box::pin(timeout),
            completed: true,
            closing_handle: false,
            terminal: self.tx.terminal.clone(),
            reply,
            disposition: Default::default(),
        };
        match self.requests.entry(id) {
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(Pending {
                    limits,
                    sender: Some(tx),
                    reply: reply_room,
                    handle: closing_handle,
                    disposition: request.disposition.clone(),
                });
            }
            dashmap::mapref::entry::Entry::Occupied(_) => {
                return Err(Error::UnexpectedBehavior(
                    "SFTP request identifier already in use".into(),
                ));
            }
        }
        request.completed = false;
        self.tx.send_in(admission, bytes)?;
        request.closing_handle = is_close;

        Ok(request)
    }

    fn use_next_id(&self) -> SftpResult<u32> {
        self.next_req_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| {
                (id <= u32::MAX as u64).then_some(id + 1)
            })
            .map(|id| id as u32)
            .map_err(|_| {
                Error::Limited(
                    "SFTP request identifier space exhausted; open a new subsystem".into(),
                )
            })
    }

    /// Closes the inner channel stream. Called by [`Drop`]
    pub fn close_session(&self) -> SftpResult<()> {
        self.tx.close();
        Ok(())
    }
    /// Cancel both transport halves and wait until they have released the stream.
    pub async fn shutdown(&self) {
        self.tx.shutdown().await;
    }

    pub async fn init(&self) -> SftpResult<Version> {
        self.submit(None).init()?.await
    }

    pub async fn open<T: Into<SftpString>>(
        &self,
        filename: T,
        flags: OpenFlags,
        attrs: FileAttributes,
    ) -> SftpResult<Handle> {
        self.submit(None).open(filename, flags, attrs)?.await
    }

    pub async fn close<H: Into<Vec<u8>>>(&self, handle: H) -> SftpResult<Status> {
        self.submit(None).close(handle.into())?.await
    }

    /// Submit CLOSE synchronously, returning ownership of the pending reply.
    ///
    /// On success the handle is retired before this method returns, even if the
    /// reply future is later cancelled or the peer rejects CLOSE. On synchronous
    /// refusal the handle stays open. The future returns the original packet;
    /// callers must inspect its STATUS code, as `close` does.
    pub fn close_submit(&self, handle: Vec<u8>) -> SftpResult<Request> {
        self.submit(None).close_with(handle, Arc::new(Ok))
    }

    pub async fn read<H: Into<Vec<u8>>>(
        &self,
        handle: H,
        offset: u64,
        len: u32,
    ) -> SftpResult<Data> {
        self.submit(None)
            .read_any(
                &handle.into(),
                offset,
                len,
                Arc::new(move |result| data_reply(result, len)),
            )?
            .await
    }

    pub async fn write<H: Into<Vec<u8>>>(
        &self,
        handle: H,
        offset: u64,
        data: Vec<u8>,
    ) -> SftpResult<Status> {
        self.submit(None).write(handle, offset, data)?.await
    }

    /// Sends a borrowed write without awaiting the server's acknowledgement.
    pub(crate) fn write_nowait_from_slice(
        &self,
        admission: Admission,
        handle: &[u8],
        offset: u64,
        data: &[u8],
    ) -> SftpResult<Request> {
        if self
            .limits
            .write_len
            .is_some_and(|limit| data.len() as u64 > limit)
        {
            return Err(Error::Limited("write limit reached".to_owned()));
        }

        let id = self.use_next_id()?;
        self.send_bytes(
            Some(id),
            WriteRef { id, handle, offset, data }.encode_with_limit(self.packet_limit())?,
            Some(admission),
            Arc::new(Ok),
            None,
            None,
        )
    }

    pub(crate) fn read_nowait(&self, handle: &[u8], offset: u64, len: u32) -> SftpResult<Request> {
        self.submit(None)
            .read_any(handle, offset, len, Arc::new(Ok))
    }

    pub async fn lstat<P: Into<SftpString>>(&self, path: P) -> SftpResult<Attrs> {
        self.submit(None).lstat(path)?.await
    }

    pub async fn fstat<H: Into<Vec<u8>>>(&self, handle: H) -> SftpResult<Attrs> {
        self.submit(None).fstat(handle)?.await
    }

    pub async fn setstat<P: Into<SftpString>>(
        &self,
        path: P,
        attrs: FileAttributes,
    ) -> SftpResult<Status> {
        self.submit(None).setstat(path, attrs)?.await
    }

    pub async fn fsetstat<H: Into<Vec<u8>>>(
        &self,
        handle: H,
        attrs: FileAttributes,
    ) -> SftpResult<Status> {
        self.submit(None).fsetstat(handle, attrs)?.await
    }

    pub async fn opendir<P: Into<SftpString>>(&self, path: P) -> SftpResult<Handle> {
        self.submit(None).opendir(path)?.await
    }

    pub async fn readdir<H: Into<Vec<u8>>>(&self, handle: H) -> SftpResult<Name> {
        self.submit(None).readdir(handle)?.await
    }

    pub async fn remove<T: Into<SftpString>>(&self, filename: T) -> SftpResult<Status> {
        self.submit(None).remove(filename)?.await
    }

    pub async fn mkdir<P: Into<SftpString>>(
        &self,
        path: P,
        attrs: FileAttributes,
    ) -> SftpResult<Status> {
        self.submit(None).mkdir(path, attrs)?.await
    }

    pub async fn rmdir<P: Into<SftpString>>(&self, path: P) -> SftpResult<Status> {
        self.submit(None).rmdir(path)?.await
    }

    pub async fn realpath<P: Into<SftpString>>(&self, path: P) -> SftpResult<Name> {
        self.submit(None).realpath(path)?.await
    }

    pub async fn stat<P: Into<SftpString>>(&self, path: P) -> SftpResult<Attrs> {
        self.submit(None).stat(path)?.await
    }

    pub async fn rename<O, N>(&self, oldpath: O, newpath: N) -> SftpResult<Status>
    where
        O: Into<SftpString>,
        N: Into<SftpString>,
    {
        self.submit(None).rename(oldpath, newpath)?.await
    }

    pub async fn readlink<P: Into<SftpString>>(&self, path: P) -> SftpResult<Name> {
        self.submit(None).readlink(path)?.await
    }

    pub async fn symlink<P, T>(&self, path: P, target: T) -> SftpResult<Status>
    where
        P: Into<SftpString>,
        T: Into<SftpString>,
    {
        self.submit(None).symlink(path, target)?.await
    }

    /// OpenSSH's deployed SFTP v3 dialect reverses the two wire fields.
    pub async fn symlink_openssh(
        &self,
        linkpath: SftpString,
        targetpath: SftpString,
    ) -> SftpResult<Status> {
        self.symlink(targetpath, linkpath).await
    }

    /// Equivalent to `SSH_FXP_EXTENDED`. Allows protocol expansion.
    /// The extension can return any packet, so it's not specific
    pub async fn extended<R: Into<String>>(&self, request: R, data: Vec<u8>) -> SftpResult<Packet> {
        self.submit(None).extended(request, data)?.await
    }

    pub async fn limits(&self) -> SftpResult<LimitsExtension> {
        self.submit(None).limits()?.await
    }

    pub async fn hardlink<O, N>(&self, oldpath: O, newpath: N) -> SftpResult<Status>
    where
        O: Into<SftpString>,
        N: Into<SftpString>,
    {
        self.submit(None).hardlink(oldpath, newpath)?.await
    }

    pub async fn fsync<H: Into<Vec<u8>>>(&self, handle: H) -> SftpResult<Status> {
        self.submit(None).fsync(handle)?.await
    }

    pub async fn statvfs<P>(&self, path: P) -> SftpResult<Statvfs>
    where
        P: Into<SftpString>,
    {
        self.submit(None).statvfs(path)?.await
    }

    pub async fn posix_rename(&self, oldpath: SftpString, newpath: SftpString) -> SftpResult<Status> {
        self.submit(None).posix_rename(oldpath, newpath)?.await
    }
    pub async fn fstatvfs(&self, handle: Vec<u8>) -> SftpResult<Statvfs> {
        self.submit(None).fstatvfs(handle)?.await
    }
    pub async fn copy_data(&self, request: extensions::CopyDataExtension) -> SftpResult<Status> {
        self.submit(None).copy_data(request)?.await
    }

    /// Expands `~`/`~user` and canonicalizes the path.
    /// Replies in the same format as [`RawSftpSession::realpath`]
    pub async fn expand_path<P: Into<SftpString>>(&self, path: P) -> SftpResult<Name> {
        self.submit(None).expand_path(path)?.await
    }
}

impl Drop for RawSftpSession {
    fn drop(&mut self) {
        let _ = self.close_session();
    }
}

fn decode_extension<T: serde::de::DeserializeOwned>(data: Vec<u8>) -> SftpResult<T> {
    let mut bytes = Bytes::from(data);
    de::from_bytes(&mut bytes).map_err(|error| Error::CorrelatedProtocol(Arc::new(error)))
}

#[cfg(test)]
mod close_admission_tests {
    use super::*;

    #[tokio::test]
    async fn admitted_close_releases_only_its_handle_even_if_cancelled() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        session
            .handles
            .lock()
            .unwrap()
            .extend([vec![0, 255], vec![1]].map(|handle| (handle, session.handle_slot().unwrap())));
        let request = session.close_submit(vec![0, 255]).unwrap();
        assert_eq!(session.handles.lock().unwrap().len(), 1);
        drop(request);
        assert!(session.close_submit(vec![0, 255]).is_err());
        assert!(session.handles.lock().unwrap().contains_key(&vec![1]));
        session.shutdown().await;
    }

    #[tokio::test]
    async fn refused_close_keeps_handle_and_request_registration_is_removed() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        session.handles.lock().unwrap().insert(vec![0, 255], session.handle_slot().unwrap());
        // No await: the writer cannot drain this bounded output queue.
        for _ in 0..32 {
            session.tx.send(Bytes::from_static(b"queued")).unwrap();
        }
        assert!(matches!(
            session.close_submit(vec![0, 255]),
            Err(Error::Limited(_))
        ));
        assert_eq!(session.handles.lock().unwrap().len(), 1);
        assert!(session.requests.is_empty());
        session.shutdown().await;
    }

    #[tokio::test]
    async fn read_is_admitted_only_for_a_handle_held_open() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        assert!(matches!(
            session.submit(None).read(&[7], 0, 4),
            Err(Error::UnexpectedBehavior(_))
        ));
        assert!(session.requests.is_empty());
        session.handles.lock().unwrap().insert(vec![7], session.handle_slot().unwrap());
        let read = session.submit(None).read(&[7], 0, 4).unwrap();
        assert_eq!(session.requests.len(), 1);
        drop(read);
        // Once CLOSE is admitted no READ of the handle is sent.
        let close = session.close_submit(vec![7]).unwrap();
        assert!(matches!(
            session.submit(None).read(&[7], 0, 4),
            Err(Error::UnexpectedBehavior(_))
        ));
        assert_eq!(session.requests.len(), 1);
        drop(close);
        session.shutdown().await;
    }

    #[tokio::test]
    async fn refused_read_admission_leaves_no_pending_request() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        session.handles.lock().unwrap().insert(vec![7], session.handle_slot().unwrap());
        for _ in 0..32 {
            session.tx.send(Bytes::from_static(b"queued")).unwrap();
        }
        assert!(matches!(
            session.submit(None).read(&[7], 0, 4),
            Err(Error::Limited(_))
        ));
        assert!(session.requests.is_empty());
        session.shutdown().await;
    }

    #[tokio::test]
    async fn a_submitted_read_checks_its_reply_as_read_does() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        session.handles.lock().unwrap().insert(vec![7], session.handle_slot().unwrap());
        let reply = |packet: Packet| {
            let read = session.submit(None).read(&[7], 0, 4).unwrap();
            let id = read.id.unwrap();
            let (_, mut pending) = session.requests.remove(&Some(id)).unwrap();
            pending.complete(Ok(packet));
            read
        };
        let data = |data: &[u8]| {
            Packet::Data(Data {
                id: 0,
                data: data.to_vec(),
            })
        };
        assert_eq!(reply(data(b"four")).await.unwrap().data, b"four");
        assert!(matches!(
            reply(data(b"fives")).await,
            Err(Error::UnexpectedPacket)
        ));
        assert!(matches!(
            reply(Packet::status(0, StatusCode::Eof, "end", "")).await,
            Err(Error::Status(Status {
                status_code: StatusCode::Eof,
                ..
            }))
        ));
        session.shutdown().await;
    }

    #[tokio::test]
    async fn failed_close_reply_does_not_restore_an_invalid_handle() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        session.handles.lock().unwrap().insert(vec![128], session.handle_slot().unwrap());
        let request = session.close_submit(vec![128]).unwrap();
        let id = request.id.unwrap();
        let (_, mut reply) = session.requests.remove(&Some(id)).unwrap();
        reply.complete(Ok(Packet::status(
            id,
            StatusCode::Failure,
            "close failed",
            "",
        )));
        let result = request.await.unwrap();
        assert!(matches!(
            result,
            Packet::Status(Status {
                status_code: StatusCode::Failure,
                ..
            })
        ));
        assert!(session.handles.lock().unwrap().is_empty());
        session.shutdown().await;
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    use futures::FutureExt;

    #[tokio::test]
    async fn limits_publish_in_match_order_before_sink_delivery() {
        let (client, _peer) = tokio::io::duplex(1024);
        let session = RawSftpSession::new(client);
        let mut reader = SessionInner {
            version: Some(3),
            requests: session.requests.clone(),
        };
        let events = Arc::new(Mutex::new(Vec::new()));
        let submit = || {
            let seen = events.clone();
            session.submit(None).limits_with(move |limits| {
                seen.lock().unwrap().push(limits.write_len.unwrap());
            }).unwrap()
        };
        let a = submit();
        let b = submit();
        let sink = |mark| {
            let seen = events.clone();
            CompletionSink::new(move |result: SftpResult<LimitsExtension>| {
                result.unwrap();
                seen.lock().unwrap().push(mark);
            })
        };
        let b_id = b.id.unwrap();
        drop(b.with_sink(sink(30)));
        for (id, write) in [(a.id.unwrap(), 8), (b_id, 3)] {
            let data = [0u64, 0, write, 0].into_iter().flat_map(u64::to_be_bytes).collect();
            reader.reply(Some(id), ExtendedReply { id, data }.into()).unwrap();
        }
        assert_eq!(*events.lock().unwrap(), [8, 3, 30]);
        drop(a.with_sink(sink(80)));
        assert_eq!(*events.lock().unwrap(), [8, 3, 30, 80]);
        let longer = submit();
        let id = longer.id.unwrap();
        let mut data: Vec<u8> = [0u64, 0, 5, 0].into_iter().flat_map(u64::to_be_bytes).collect();
        data.push(9);
        reader.reply(Some(id), ExtendedReply { id, data }.into()).unwrap();
        assert_eq!(*events.lock().unwrap(), [8, 3, 30, 80, 5]);
        assert_eq!(longer.await.unwrap().max_write_len, 5);
        let short = submit();
        let id = short.id.unwrap();
        reader.reply(Some(id), ExtendedReply { id, data: vec![0; 31] }.into()).unwrap();
        assert!(matches!(short.await, Err(Error::CorrelatedProtocol(_))));
        let denied = submit();
        let id = denied.id.unwrap();
        reader.reply(Some(id), Packet::status(id, StatusCode::Failure, "denied", "")).unwrap();
        assert!(matches!(denied.await, Err(Error::Status(s)) if s.status_code == StatusCode::Failure));
        assert_eq!(*events.lock().unwrap(), [8, 3, 30, 80, 5]);
        session.shutdown().await;
    }

    #[tokio::test]
    async fn reply_room_follows_the_unread_envelope() {
        let (client, _peer) = tokio::io::duplex(1);
        let mut session = RawSftpSession::new(client);
        session.replies = Arc::new(Semaphore::new(1));
        let request = session.submit(None).stat("f").unwrap();
        let id = request.id.unwrap();
        let (_, mut pending) = session.requests.remove(&Some(id)).unwrap();
        pending.complete(Ok(Packet::status(id, StatusCode::Failure, "fixture", "")));
        assert!(matches!(session.submit(None).stat("another"), Err(Error::ReplyCapacity)));
        let mut room = Box::pin(session.admission());
        assert!(room.as_mut().now_or_never().is_none());
        assert!(matches!(request.await, Err(Error::Status(_))));
        drop(room.await.unwrap());
        let budget = session.replies.clone();
        let delivered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let received = delivered.clone();
        let request = session.submit(None).stat("sink").unwrap().with_sink(CompletionSink::new(move |result| {
            assert!(matches!(result, Err(Error::Status(_))));
            assert_eq!(budget.available_permits(), 0, "the original reply still owns its native place");
            received.store(true, Ordering::Release);
        }));
        let id = request.id.unwrap();
        drop(request);
        let (_, mut pending) = session.requests.remove(&Some(id)).unwrap();
        pending.complete(Ok(Packet::status(id, StatusCode::Failure, "fixture", "")));
        assert!(delivered.load(Ordering::Acquire));
        assert_eq!(session.replies.available_permits(), 1);
        session.shutdown().await;
    }

    #[tokio::test]
    async fn a_closing_handle_owns_room_outside_the_ordinary_reply_count() {
        let (client, _peer) = tokio::io::duplex(1);
        let mut session = RawSftpSession::new(client);
        session.limits.open_handles = Some(1);
        session.replies = Arc::new(Semaphore::new(1));
        session.handles.lock().unwrap().insert(vec![7], session.handle_slot().unwrap());
        let _stat = session.submit(None).stat("f").unwrap();
        let close = session.submit(Some(session.close_admission().await.unwrap())).close(vec![7]).unwrap();
        assert!(matches!(session.handle_slot(), Err(Error::HandleCapacity(1))));
        let id = close.id.unwrap();
        let (_, mut pending) = session.requests.remove(&Some(id)).unwrap();
        pending.complete(Ok(Packet::status(id, StatusCode::Ok, "closed", "")));
        assert!(matches!(session.handle_slot(), Err(Error::HandleCapacity(1))));
        assert!(close.await.is_ok());
        assert!(session.handle_slot().is_ok());
        session.shutdown().await;
    }

    /// Fill the pending output queue while its writer cannot run.
    fn fill(session: &RawSftpSession) {
        for _ in 0..32 {
            session.tx.send(Bytes::from_static(b"queued")).unwrap();
        }
    }

    #[tokio::test]
    async fn an_admission_waits_for_room_and_its_request_is_never_refused_for_room() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        fill(&session);
        assert!(matches!(
            session.submit(None).stat("full"),
            Err(Error::Limited(_))
        ));
        let mut room = Box::pin(session.admission());
        assert!(room.as_mut().now_or_never().is_none());
        // The writer takes one packet and blocks on the peer, which never reads.
        let room = room.await.unwrap();
        assert!(matches!(
            session.submit(None).stat("full"),
            Err(Error::Limited(_))
        ));
        assert!(session.requests.is_empty());
        let request = session.submit(Some(room)).stat("admitted").unwrap();
        assert_eq!(session.requests.len(), 1);
        drop(request);
        session.shutdown().await;
    }

    #[tokio::test]
    async fn the_sessions_end_answers_a_waiting_admission() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        fill(&session);
        let mut room = Box::pin(session.admission());
        assert!(room.as_mut().now_or_never().is_none());
        session.close_session().unwrap();
        assert!(
            matches!(room.await, Err(Error::NotSent(cause)) if matches!(*cause, Error::Closed))
        );
        assert!(matches!(
            session.admission().await,
            Err(Error::NotSent(cause)) if matches!(*cause, Error::Closed)
        ));
        session.shutdown().await;
    }

    #[tokio::test]
    async fn a_reserved_request_is_refused_after_close_without_losing_its_handle() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        session.handles.lock().unwrap().insert(vec![7], session.handle_slot().unwrap());
        let room = session.admission().now_or_never().unwrap().unwrap();
        session.close_session().unwrap();
        assert!(matches!(
            session.submit(Some(room)).close(vec![7]),
            Err(Error::NotSent(cause)) if matches!(*cause, Error::Closed)
        ));
        assert!(session.requests.is_empty());
        assert!(session.handles.lock().unwrap().contains_key(&vec![7]));
        session.shutdown().await;
    }

    #[tokio::test]
    async fn dropping_an_unspent_admission_returns_room_without_sending() {
        let (client, _peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        for _ in 0..31 {
            session.tx.send(Bytes::from_static(b"queued")).unwrap();
        }
        let room = session.admission().now_or_never().unwrap().unwrap();
        assert!(matches!(
            session.submit(None).stat("full"),
            Err(Error::Limited(_))
        ));
        drop(room);
        let request = session.submit(None).stat("returned").unwrap();
        assert_eq!(session.requests.len(), 1);
        drop(request);
        session.shutdown().await;
    }

    #[tokio::test]
    async fn a_refused_admitted_request_returns_its_room() {
        let (client, _peer) = tokio::io::duplex(1);
        let (other, _other_peer) = tokio::io::duplex(1);
        let session = RawSftpSession::new(client);
        let elsewhere = RawSftpSession::new(other);
        for _ in 0..31 {
            session.tx.send(Bytes::from_static(b"queued")).unwrap();
        }
        let room = session.admission().now_or_never().unwrap().unwrap();
        // A READ of a handle not held open sends nothing.
        assert!(matches!(
            session.submit(Some(room)).read(&[9], 0, 4),
            Err(Error::UnexpectedBehavior(_))
        ));
        let room = session.admission().now_or_never().unwrap().unwrap();
        // Room in one session admits nothing to another.
        assert!(matches!(
            elsewhere.submit(Some(room)).stat("x"),
            Err(Error::UnexpectedBehavior(_))
        ));
        assert!(elsewhere.requests.is_empty());
        let request = session.submit(None).stat("x").unwrap();
        assert_eq!(session.requests.len(), 1);
        drop(request);
        session.shutdown().await;
        elsewhere.shutdown().await;
    }

    #[tokio::test]
    async fn an_oversize_packet_never_registers_and_leaves_room_for_a_fitting_request() {
        let (client, _peer) = tokio::io::duplex(1);
        let mut session = RawSftpSession::new(client);
        session.set_limits(Limits { packet_len: Some(14), ..Limits::default() });

        let room = session.admission().await.unwrap();
        assert!(matches!(
            session.submit(Some(room)).opendir("too long"),
            Err(Error::PacketTooLarge { maximum: 14 })
        ));
        assert!(session.requests.is_empty());
        let room = session.admission().await.unwrap();
        let request = session.submit(Some(room)).stat(".").unwrap();
        assert_eq!(session.requests.len(), 1);
        drop(request);
        session.shutdown().await;
    }
}
