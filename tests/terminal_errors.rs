mod support;
use russh_sftp::client::{self, error::Error, RawSftpSession};
use std::{
    io,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    sync::{oneshot, Notify},
};

struct Fault {
    gate: oneshot::Receiver<()>,
    writes: Arc<AtomicUsize>,
    written: Arc<Notify>,
    write_failure: bool,
}
impl AsyncRead for Fault {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        use std::future::Future;
        match Pin::new(&mut self.gate).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(_) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "peer-reset-evidence",
            ))),
        }
    }
}
impl AsyncWrite for Fault {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.write_failure {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "peer-write-evidence",
            )));
        }
        self.writes.fetch_add(1, Ordering::Release);
        self.written.notify_one();
        Poll::Ready(Ok(bytes.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
fn io_cause<'a>(error: &'a (dyn std::error::Error + 'static)) -> &'a io::Error {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<io::Error>() {
            return error;
        }
        cause = error.source();
    }
    panic!("missing typed I/O cause: {error:?}")
}
#[tokio::test]
async fn first_read_failure_wakes_all_pending_and_survives_shutdown_and_new_requests() {
    let (release, gate) = oneshot::channel();
    let writes = Arc::new(AtomicUsize::new(0));
    let written = Arc::new(Notify::new());
    let session = RawSftpSession::new(Fault {
        gate,
        writes: writes.clone(),
        written: written.clone(),
        write_failure: false,
    });
    let fail = async {
        loop {
            let ready = written.notified();
            if writes.load(Ordering::Acquire) >= 2 {
                break;
            }
            ready.await;
        }
        release.send(()).unwrap();
    };
    let (first, second, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(session.init(), session.stat("file"), fail)
    })
    .await
    .unwrap();
    for error in [first.unwrap_err(), second.unwrap_err()] {
        assert!(!matches!(error, Error::NotSent(_)));
        assert_eq!(io_cause(&error).kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(io_cause(&error).to_string(), "peer-reset-evidence");
    }
    session.shutdown().await;
    let error = session.stat("later").await.unwrap_err();
    assert!(matches!(error, Error::NotSent(_)));
    assert_eq!(io_cause(&error).to_string(), "peer-reset-evidence");
    assert_eq!(writes.load(Ordering::Acquire), 2);
}
#[tokio::test]
async fn writer_failure_preserves_typed_cause() {
    let (_release, gate) = oneshot::channel();
    let session = RawSftpSession::new(Fault {
        gate,
        writes: Arc::new(AtomicUsize::new(0)),
        written: Arc::new(Notify::new()),
        write_failure: true,
    });
    let error = tokio::time::timeout(std::time::Duration::from_secs(2), session.init())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(io_cause(&error).kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(io_cause(&error).to_string(), "peer-write-evidence");
    session.shutdown().await;
}
#[tokio::test]
async fn malformed_and_truncated_responses_retain_the_driver_reason() {
    for wire in [vec![0, 0, 0, 1, 255], vec![0, 0], vec![0, 0, 0, 4, 2]] {
        let (stream, mut peer) = tokio::io::duplex(128);
        let session = RawSftpSession::new(stream);
        let (result, ()) = tokio::join!(session.init(), async {
            let length = peer.read_u32().await.unwrap();
            let mut request = vec![0; length as usize];
            peer.read_exact(&mut request).await.unwrap();
            peer.write_all(&wire).await.unwrap();
            peer.shutdown().await.unwrap();
        });
        let error = result.unwrap_err();
        assert!(!error.is_stream_end(), "{wire:?}");
        if wire != [0, 0, 0, 1, 255] {
            assert_eq!(io_cause(&error).kind(), io::ErrorKind::UnexpectedEof);
        } else {
            assert!(!error.to_string().contains("sender dropped"));
            assert!(matches!(error, Error::Protocol(_)));
        }
        session.shutdown().await;
    }
}
#[tokio::test]
async fn a_stream_ended_between_packets_is_its_end() {
    let (stream, mut peer) = tokio::io::duplex(128);
    let session = RawSftpSession::new(stream);
    let (result, ()) = tokio::join!(session.init(), async {
        let length = peer.read_u32().await.unwrap();
        let mut request = vec![0; length as usize];
        peer.read_exact(&mut request).await.unwrap();
        peer.shutdown().await.unwrap();
    });
    let error = result.unwrap_err();
    assert!(error.is_stream_end(), "{error:?}");
    let later = session.stat("later").await.unwrap_err();
    assert!(matches!(later, Error::NotSent(_)), "{later:?}");
    assert!(!later.is_stream_end());
    session.shutdown().await;
}
struct Handler;
impl client::Handler for Handler {
    type Error = Error;
}
#[tokio::test]
async fn full_and_closed_output_are_distinct_and_blocked_write_can_join() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let (stream, blocked) = support::blocked_writer();
        let driver = client::run(stream, Handler);
        let send = || driver.send(bytes::Bytes::from_static(b"blocked"));
        send().unwrap();
        blocked.await.unwrap();
        // The first packet is in write_all. All 32 queue slots are now free.
        for _ in 0..32 {
            send().unwrap();
        }
        assert!(matches!(send(), Err(Error::Limited(_))));
        driver.shutdown().await;
        assert!(matches!(send(), Err(Error::NotSent(_))));
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn duplicate_init_does_not_remove_the_original_waiter() {
    let (stream, mut peer) = tokio::io::duplex(128);
    let session = RawSftpSession::new(stream);
    let mut first = Box::pin(session.init());
    tokio::select! {
        _ = &mut first => panic!("peer has not replied"),
        length = peer.read_u32() => { let mut bytes = vec![0;length.unwrap() as usize]; peer.read_exact(&mut bytes).await.unwrap(); }
    }
    assert!(matches!(
        session.init().await,
        Err(Error::UnexpectedBehavior(_))
    ));
    peer.write_all(&[0, 0, 0, 5, 2, 0, 0, 0, 3]).await.unwrap();
    assert_eq!(first.await.unwrap().version, 3);
    session.shutdown().await;
}

#[tokio::test]
async fn wrong_direction_and_duplicate_version_keep_the_raw_peer_error() {
    for duplicate_version in [false, true] {
        let (stream, mut peer) = tokio::io::duplex(128);
        let session = RawSftpSession::new(stream);
        let mut init = Box::pin(session.init());
        tokio::select! {
            _ = &mut init => panic!("peer has not replied"),
            length = peer.read_u32() => {
                let mut bytes = vec![0; length.unwrap() as usize];
                peer.read_exact(&mut bytes).await.unwrap();
            }
        }
        let version = [0, 0, 0, 5, 2, 0, 0, 0, 3];
        let result = if duplicate_version {
            peer.write_all(&version).await.unwrap();
            init.await.unwrap();
            let request = session.submit(None).stat("pending").unwrap();
            peer.write_all(&version).await.unwrap();
            request.await.unwrap_err()
        } else {
            peer.write_all(&[0, 0, 0, 5, 1, 0, 0, 0, 3]).await.unwrap();
            init.await.unwrap_err()
        };
        let Error::UnexpectedPeerPacket(cause) = result else {
            panic!("expected direct peer packet error: {result:?}");
        };
        let Error::NotSent(refused) = session.admission().await.unwrap_err() else {
            panic!("expected output refusal");
        };
        let Error::UnexpectedPeerPacket(retained) = refused.as_ref() else {
            panic!("expected the peer packet error as cause");
        };
        assert!(Arc::ptr_eq(&cause, retained));
        session.shutdown().await;
    }
}

#[tokio::test]
async fn fstatvfs_uses_the_correlated_extension_decoder_and_keeps_status() {
    use russh_sftp::protocol::{Packet, Status, StatusCode};

    async fn matching_request(peer: &mut tokio::io::DuplexStream) -> u32 {
        let length = peer.read_u32().await.unwrap();
        let mut request = vec![0; length as usize];
        peer.read_exact(&mut request).await.unwrap();
        assert_eq!(request[0], 200);
        u32::from_be_bytes(request[1..5].try_into().unwrap())
    }

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let (stream, mut peer) = tokio::io::duplex(256);
        let session = RawSftpSession::new(stream);
        let (version, ()) = tokio::join!(session.init(), async {
            assert_eq!(peer.read_u32().await.unwrap(), 5);
            let mut init = [0; 5];
            peer.read_exact(&mut init).await.unwrap();
            peer.write_all(&[0, 0, 0, 5, 2, 0, 0, 0, 3]).await.unwrap();
        });
        version.unwrap();

        async fn short_reply(peer: &mut tokio::io::DuplexStream) {
            let id = matching_request(peer).await;
            peer.write_u32(5).await.unwrap();
            peer.write_u8(201).await.unwrap();
            peer.write_u32(id).await.unwrap();
        }
        let (limits, ()) = tokio::join!(session.limits(), short_reply(&mut peer));
        let (fstatvfs, ()) = tokio::join!(session.fstatvfs(vec![42]), short_reply(&mut peer));
        let (statvfs, ()) = tokio::join!(session.statvfs("file"), short_reply(&mut peer));
        let codec_source = |error: Error| match error {
            Error::CorrelatedProtocol(source) => source.to_string(),
            other => panic!("expected a correlated extension codec failure: {other:?}"),
        };
        let limits = codec_source(limits.unwrap_err());
        assert_eq!(limits, codec_source(fstatvfs.unwrap_err()));
        assert_eq!(limits, codec_source(statvfs.unwrap_err()));
        assert!(!session.is_closed());

        let (status, ()) = tokio::join!(session.fstatvfs(vec![42]), async {
            let id = matching_request(&mut peer).await;
            let packet = Packet::from(Status {
                id,
                status_code: StatusCode::Ok,
                error_message: "status for fstatvfs".into(),
                language_tag: "en".into(),
            });
            peer.write_all(&bytes::Bytes::try_from(packet).unwrap())
                .await
                .unwrap();
        });
        assert!(matches!(status, Err(Error::Status(status))
            if status.status_code == StatusCode::Ok && status.error_message == "status for fstatvfs"));
        session.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn graceful_close_drains_a_full_queue_and_shuts_down_the_writer() {
    let (stream, mut peer) = tokio::io::duplex(128);
    let driver = client::run(stream, Handler);
    for _ in 0..32 {
        driver.send(bytes::Bytes::from_static(b"accepted")).unwrap();
    }
    driver.close();
    assert!(matches!(
        driver.send(bytes::Bytes::from_static(b"refused")),
        Err(Error::NotSent(_))
    ));
    let mut bytes = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        peer.read_to_end(&mut bytes),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(bytes, b"accepted".repeat(32));
    driver.shutdown().await;
}

#[tokio::test]
async fn graceful_close_drains_accepted_output_while_an_unspent_admission_is_held() {
    let (stream, mut peer) = tokio::io::duplex(128);
    let session = RawSftpSession::new(stream);
    let room = session.admission().await.unwrap();
    let request = session.submit(None).stat("accepted").unwrap();
    session.close_session().unwrap();

    // Keep the peer's write half open: only the client's graceful writer
    // shutdown can produce EOF. The unspent admission stays alive until then.
    let mut bytes = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        peer.read_to_end(&mut bytes),
    )
    .await
    .expect("graceful close must not wait for an unspent admission")
    .unwrap();
    let length = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    assert_eq!(bytes.len(), 4 + length, "exactly one accepted packet");
    let russh_sftp::protocol::Packet::Stat(stat) =
        russh_sftp::protocol::Packet::try_from(&mut bytes::Bytes::copy_from_slice(&bytes[4..]))
            .unwrap()
    else {
        panic!("expected the accepted STAT")
    };
    assert_eq!(stat.path, "accepted");

    // Spending the held room after EOF still passes the one terminal owner.
    assert!(matches!(
        session.submit(Some(room)).stat("refused"),
        Err(Error::NotSent(cause)) if matches!(*cause, Error::Closed)
    ));
    assert!(matches!(request.await, Err(Error::Closed)));
    session.shutdown().await;
}

struct Terminal {
    cause: Option<Error>,
    wake: oneshot::Sender<Error>,
}

impl client::TerminalRecipient for Terminal {
    fn deposit(&mut self, cause: Error) {
        assert!(self.cause.replace(cause).is_none());
    }

    fn wake(self: Box<Self>) {
        self.wake.send(self.cause.unwrap()).unwrap();
    }
}

fn observed(
    stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
) -> (RawSftpSession, oneshot::Receiver<Error>) {
    let (wake, rx) = oneshot::channel();
    let sink = Terminal { cause: None, wake };
    (
        RawSftpSession::new_with_terminal(stream, Default::default(), Some(Box::new(sink))),
        rx,
    )
}

#[tokio::test]
async fn terminal_recipient_retains_parser_failure_without_requests() {
    let (stream, mut peer) = tokio::io::duplex(128);
    peer.write_all(&[0, 0, 0, 1, 255]).await.unwrap();
    let (session, cause) = observed(stream);
    let Error::Protocol(first) = cause.await.unwrap() else {
        panic!("parser failure")
    };
    session.shutdown().await;
    let Error::NotSent(end) = session.init().await.unwrap_err() else {
        panic!("sent after failure")
    };
    assert!(matches!(&*end, Error::Protocol(error) if Arc::ptr_eq(error, &first)));
}

#[tokio::test]
async fn terminal_recipient_precedes_writer_failure_sweep() {
    let (_release, gate) = oneshot::channel();
    let (session, mut cause) = observed(Fault {
        gate,
        writes: Arc::new(AtomicUsize::new(0)),
        written: Arc::new(Notify::new()),
        write_failure: true,
    });
    let error = session.init().await.unwrap_err();
    let Error::IO(first) = cause.try_recv().unwrap() else {
        panic!("write failure")
    };
    assert!(matches!(error, Error::IO(error) if Arc::ptr_eq(&error, &first)));
    session.shutdown().await;
}

#[tokio::test]
async fn terminal_recipient_observes_local_close_and_drop_synchronously() {
    for explicit in [true, false] {
        let (stream, _peer) = tokio::io::duplex(128);
        let (session, mut cause) = observed(stream);
        if explicit {
            session.close_session().unwrap();
            assert!(matches!(cause.try_recv(), Ok(Error::Closed)));
            session.shutdown().await;
        } else {
            drop(session);
            assert!(matches!(cause.try_recv(), Ok(Error::Closed)));
        }
    }
}
