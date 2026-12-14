pub mod error;
pub mod fs;
mod handler;
pub mod rawsession;
pub(crate) mod runtime;
mod session;

pub use handler::Handler;
pub use rawsession::{CompletionSink, RawSftpSession, Submit};
pub use session::SftpSession;

use bytes::Bytes;
use std::{
    future::Future,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{self, AsyncRead, AsyncWrite, AsyncWriteExt},
    select,
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;

use crate::{error::Error, protocol::Packet, utils::read_packet};

macro_rules! into_wrap {
    ($handler:expr) => {
        match $handler.await {
            Err(error) => Err(error.into()),
            Ok(()) => Ok(()),
        }
    };
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum size of a single packet in bytes. Default: 256 KiB.
    pub max_packet_len: u32,
    /// Maximum number of concurrent in-flight read requests. Default: 16.
    pub max_concurrent_reads: usize,
    /// Maximum number of concurrent in-flight write requests. Default: 16.
    pub max_concurrent_writes: usize,
    /// Preferred maximum size of a framed write packet. Default: 32 KiB.
    pub max_write_packet_len: u32,
    /// Timeout in seconds for each request. Default: 10.
    pub request_timeout_secs: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_packet_len: 262144,
            max_concurrent_reads: 16,
            max_concurrent_writes: 16,
            max_write_packet_len: 32768,
            request_timeout_secs: 10,
        }
    }
}

async fn execute_handler<H>(bytes: &mut Bytes, handler: &mut H) -> Result<(), error::Error>
where
    H: Handler + Send,
{
    match Packet::try_from(bytes)? {
        Packet::Version(p) => into_wrap!(handler.version(p)),
        Packet::Status(p) => into_wrap!(handler.status(p)),
        Packet::Handle(p) => into_wrap!(handler.handle(p)),
        Packet::Data(p) => into_wrap!(handler.data(p)),
        Packet::Name(p) => into_wrap!(handler.name(p)),
        Packet::Attrs(p) => into_wrap!(handler.attrs(p)),
        Packet::ExtendedReply(p) => into_wrap!(handler.extended_reply(p)),
        _ => Err(error::Error::UnexpectedPeerPacket(
            "packet is not a client response".into(),
        )),
    }
}

async fn process_handler<S, H>(stream: &mut S, handler: &mut H, maximum: u32) -> Result<(), Error>
where
    S: AsyncRead + Unpin,
    H: Handler + Send,
{
    let mut bytes = read_packet(stream, maximum).await?;
    Ok(execute_handler(&mut bytes, handler).await?)
}

/// Run processing stream as SFTP client. Is a simple handler of incoming
/// and outgoing packets. Can be used for non-standard implementations
pub fn run<S, H>(stream: S, handler: H) -> Driver
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Handler + Send + 'static,
{
    run_with_config(stream, handler, &Config::default())
}

/// Room for one packet in a session's pending output queue, reserved by
/// [`Driver::admission`] (or [`RawSftpSession::admission`]) and spent by the
/// one submission it is given to. Dropping it unspent returns the room.
pub struct Admission(mpsc::OwnedPermit<Bytes>, Option<tokio::sync::OwnedSemaphorePermit>);

impl Admission {
    pub(crate) fn take_reply(&mut self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.1.take()
    }
}

impl std::fmt::Debug for Admission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Admission")
    }
}

/// Receives the first raw session end independently of request delivery.
pub trait TerminalRecipient: Send {
    /// Store the cause synchronously under admission exclusion. Do not block,
    /// wake tasks or call back into the session here.
    fn deposit(&mut self, cause: error::Error);
    /// Signal the publisher after admission exclusion has been released.
    fn wake(self: Box<Self>);
}

struct Terminal {
    cause: Option<error::Error>,
    recipient: Option<Box<dyn TerminalRecipient>>,
}

impl Terminal {
    fn install(terminal: &Mutex<Self>, cause: error::Error) -> error::Error {
        let mut state = terminal.lock().unwrap();
        if let Some(first) = &state.cause {
            return first.clone();
        }
        let mut recipient = state.recipient.take();
        if let Some(sink) = &mut recipient {
            sink.deposit(cause.clone());
        }
        state.cause = Some(cause.clone());
        drop(state);
        if let Some(sink) = recipient {
            sink.wake();
        }
        cause
    }
}

pub struct Driver {
    tx: mpsc::Sender<Bytes>,
    stop: CancellationToken,
    pub(crate) closing: CancellationToken,
    tasks: tokio::sync::Mutex<Vec<runtime::JoinHandle<()>>>,
    terminal: Arc<Mutex<Terminal>>,
}
impl Driver {
    pub fn is_closed(&self) -> bool {
        self.stop.is_cancelled() || self.tx.is_closed()
    }
    pub fn send(&self, bytes: Bytes) -> Result<(), error::Error> {
        self.send_in(None, bytes)
    }
    /// Wait for room for one packet in the pending output queue, without
    /// holding anything of the caller's: the future borrows nothing. The
    /// transport's end answers it with `NotSent` and its cause.
    pub fn admission(
        &self,
    ) -> impl Future<Output = Result<Admission, error::Error>> + Send + Sync + 'static {
        let tx = self.tx.clone();
        let terminal = self.terminal.clone();
        let closing = self.closing.clone();
        async move {
            let ended = || {
                error::Error::NotSent(Arc::new(
                    terminal
                        .lock()
                        .unwrap()
                        .cause
                        .clone()
                        .unwrap_or(error::Error::Closed),
                ))
            };
            // The same terminal owner wakes File and raw-request capacity waits.
            // Prefer its published cause even when capacity is also ready.
            select! {
                biased;
                _ = closing.cancelled() => Err(ended()),
                permit = tx.reserve_owned() => {
                    let permit = permit.map_err(|_| ended())?;
                    if terminal.lock().unwrap().cause.is_some() {
                        return Err(ended());
                    }
                    Ok(Admission(permit, None))
                }
            }
        }
    }
    /// Send `bytes` in the room `admission` reserved: never refused for a
    /// full queue. The transport's end still refuses it, as it refuses
    /// [`Self::send`].
    pub fn send_admitted(&self, admission: Admission, bytes: Bytes) -> Result<(), error::Error> {
        self.send_in(Some(admission), bytes)
    }
    pub(crate) fn send_in(
        &self,
        admission: Option<Admission>,
        bytes: Bytes,
    ) -> Result<(), error::Error> {
        // Serialize admission with publishing termination. A successful enqueue
        // may already have reached the wire; a refused enqueue never has.
        let terminal = self.terminal.lock().unwrap();
        if let Some(error) = &terminal.cause {
            return Err(error::Error::NotSent(Arc::new(error.clone())));
        }
        match admission {
            Some(Admission(permit, _)) if permit.same_channel_as_sender(&self.tx) => {
                permit.send(bytes);
                Ok(())
            }
            Some(_) => Err(error::Error::UnexpectedBehavior(
                "SFTP admission belongs to another session".into(),
            )),
            None => self.tx.try_send(bytes).map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => {
                    error::Error::Limited("SFTP pending output queue is full".into())
                }
                mpsc::error::TrySendError::Closed(_) => {
                    error::Error::NotSent(Arc::new(error::Error::Closed))
                }
            }),
        }
    }
    pub fn close(&self) {
        Terminal::install(&self.terminal, error::Error::Closed);
        self.closing.cancel();
    }
    pub async fn shutdown(&self) {
        self.close();
        self.stop.cancel();
        for task in std::mem::take(&mut *self.tasks.lock().await) {
            let _ = task.await;
        }
    }
}
impl Drop for Driver {
    fn drop(&mut self) {
        self.close();
    }
}

pub fn run_with_config<S, H>(stream: S, handler: H, config: &Config) -> Driver
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Handler + Send + 'static,
{
    run_with_terminal(stream, handler, config, None)
}

fn run_with_terminal<S, H>(
    stream: S,
    mut handler: H,
    config: &Config,
    recipient: Option<Box<dyn TerminalRecipient>>,
) -> Driver
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Handler + Send + 'static,
{
    let (tx, mut rx) = mpsc::channel::<Bytes>(32);
    let maximum = config.max_packet_len;

    let (mut rd, mut wr) = io::split(stream);

    let rc = CancellationToken::new();
    let wc = rc.clone();
    let stop = rc.clone();
    let closing = CancellationToken::new();
    let writer_closing = closing.clone();
    let reader_closing = closing.clone();
    let terminal = Arc::new(Mutex::new(Terminal {
        cause: None,
        recipient,
    }));
    let read_terminal = terminal.clone();
    let write_terminal = terminal.clone();
    let reader = runtime::spawn(async move {
        let cause = loop {
            select! {
                result = process_handler(&mut rd, &mut handler, maximum) => {
                    if let Err(err) = result {
                        break err.into();
                    }
                },
                _ = rc.cancelled() => break error::Error::Closed,
            }
        };

        let error = Terminal::install(&read_terminal, cause);
        reader_closing.cancel();
        handler.closed(error);
        rc.cancel();
        debug!("read half of sftp stream ended");
    });

    let writer = runtime::spawn(async move {
        let mut draining = false;
        loop {
            select! {
                data = async {
                    if draining {
                        // Terminal publication excludes every later enqueue.
                        // Drain actual packets, not unspent permits: recv()
                        // would wait for those permits even after rx.close().
                        rx.try_recv().ok()
                    } else {
                        rx.recv().await
                    }
                } => {
                    let data = data.unwrap_or_default();
                    if data.is_empty() {
                        select! { result = wr.shutdown() => {
                            if let Err(error) = result { Terminal::install(&write_terminal, error.into()); }
                        }, _ = wc.cancelled() => {} }
                        break;
                    }

                    select! {
                        result = wr.write_all(&data[..]) => if let Err(error) = result {
                            Terminal::install(&write_terminal, error.into());
                            break;
                        },
                        _ = wc.cancelled() => break,
                    }
                },
                _ = writer_closing.cancelled(), if !draining => {
                    // Upstream's close sentinel follows every accepted packet.
                    // Close then drain only packets already enqueued, including
                    // when all remaining room belongs to unspent admissions.
                    rx.close();
                    draining = true;
                },
                _ = wc.cancelled() => break,
            }
        }

        Terminal::install(&write_terminal, error::Error::Closed);
        writer_closing.cancel();
        wc.cancel();
        debug!("write half of sftp stream ended");
    });

    Driver {
        tx,
        stop,
        closing,
        tasks: tokio::sync::Mutex::new(vec![reader, writer]),
        terminal,
    }
}
