use bytes::Bytes;
use russh_sftp::{
    client::{error::Error, rawsession::SftpResult, CompletionSink, RawSftpSession},
    protocol::*,
};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

async fn read(peer: &mut DuplexStream) -> Packet {
    let len = peer.read_u32().await.unwrap();
    let mut bytes = vec![0; len as usize];
    peer.read_exact(&mut bytes).await.unwrap();
    Packet::try_from(&mut Bytes::from(bytes)).unwrap()
}

async fn send(peer: &mut DuplexStream, packet: Packet) {
    peer.write_all(&Bytes::try_from(packet).unwrap())
        .await
        .unwrap();
}

type Seen<T> = Arc<Mutex<Vec<SftpResult<T>>>>;

/// A sink recording every answer it is handed.
fn recorder<T: Send + 'static>() -> (CompletionSink<SftpResult<T>>, Seen<T>) {
    let seen: Seen<T> = Default::default();
    let into = seen.clone();
    (
        CompletionSink::new(move |result| into.lock().unwrap().push(result)),
        seen,
    )
}

fn attrs(id: u32) -> Packet {
    Packet::Attrs(Attrs {
        id,
        attrs: FileAttributes::default(),
    })
}

/// Answer the next STAT with ATTRS, returning its path.
async fn answer_stat(peer: &mut DuplexStream) -> String {
    let Packet::Stat(stat) = read(peer).await else {
        panic!("expected STAT")
    };
    send(peer, attrs(stat.id)).await;
    stat.path.to_string()
}

async fn handshake(peer: &mut DuplexStream) {
    assert!(matches!(read(peer).await, Packet::Init(_)));
    send(
        peer,
        Packet::Version(Version {
            version: 3,
            extensions: vec![],
        }),
    )
    .await;
}

#[tokio::test]
async fn answers_a_waiter_left_reach_its_sink_once_on_both_sides_of_the_handoff() {
    // This budget only detects a stalled fixture; ordering uses the wire.
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let (client, mut peer) = tokio::io::duplex(4096);
        let session = RawSftpSession::new(client);
        let (late_tx, late_rx) = tokio::sync::oneshot::channel::<()>();
        let (expired_tx, expired_rx) = tokio::sync::oneshot::channel::<()>();
        let owner = async {
            session.init().await.unwrap();

            // Sent after the waiter left: the reader finds it gone.
            let (sink, late) = recorder::<Attrs>();
            drop(session.submit(None).stat("late").unwrap().with_sink(sink));
            late_tx.send(()).unwrap();
            // The reader handles replies in order: once this one is answered,
            // the late reply was handed over.
            session.stat("fence").await.unwrap();
            assert!(matches!(late.lock().unwrap().as_slice(), [Ok(_)]));

            // Sent and not yet polled when the waiter leaves: dropping it takes it.
            let (sink, unpolled) = recorder::<Attrs>();
            let request = session
                .submit(None)
                .stat("unpolled")
                .unwrap()
                .with_sink(sink);
            session.stat("fence").await.unwrap();
            assert!(unpolled.lock().unwrap().is_empty());
            drop(request);
            assert!(matches!(unpolled.lock().unwrap().as_slice(), [Ok(_)]));

            // An answer its waiter takes never reaches the sink.
            let (sink, taken) = recorder::<Attrs>();
            session
                .submit(None)
                .stat("taken")
                .unwrap()
                .with_sink(sink)
                .await
                .unwrap();
            session.stat("fence").await.unwrap();
            assert!(taken.lock().unwrap().is_empty());

            // A waiter that timed out leaves a later answer to the sink.
            let (sink, timed_out) = recorder::<Attrs>();
            session.set_timeout(0);
            let request = session
                .submit(None)
                .stat("timed out")
                .unwrap()
                .with_sink(sink);
            session.set_timeout(u64::MAX);
            assert!(matches!(request.await, Err(Error::Timeout)));
            expired_tx.send(()).unwrap();
            session.stat("fence").await.unwrap();
            assert!(matches!(timed_out.lock().unwrap().as_slice(), [Ok(_)]));

            for seen in [late, unpolled, timed_out] {
                assert_eq!(seen.lock().unwrap().len(), 1);
            }
            session.shutdown().await;
        };
        let broker = async {
            handshake(&mut peer).await;
            let Packet::Stat(late) = read(&mut peer).await else {
                panic!("expected STAT")
            };
            assert_eq!(late.path, "late");
            late_rx.await.unwrap();
            send(&mut peer, attrs(late.id)).await;
            assert_eq!(answer_stat(&mut peer).await, "fence");
            assert_eq!(answer_stat(&mut peer).await, "unpolled");
            assert_eq!(answer_stat(&mut peer).await, "fence");
            assert_eq!(answer_stat(&mut peer).await, "taken");
            assert_eq!(answer_stat(&mut peer).await, "fence");
            let Packet::Stat(timed_out) = read(&mut peer).await else {
                panic!("expected STAT")
            };
            assert_eq!(timed_out.path, "timed out");
            expired_rx.await.unwrap();
            send(&mut peer, attrs(timed_out.id)).await;
            assert_eq!(answer_stat(&mut peer).await, "fence");
        };
        tokio::join!(owner, broker);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_late_handle_reaches_its_sink_held_open_so_its_owner_can_close_it() {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let (client, mut peer) = tokio::io::duplex(4096);
        let session = RawSftpSession::new(client);
        let (left_tx, left_rx) = tokio::sync::oneshot::channel::<()>();
        let owner = async {
            session.init().await.unwrap();
            let (sink, late) = recorder::<Handle>();
            let open = session
                .submit(None)
                .open("abandoned", OpenFlags::READ, FileAttributes::default())
                .unwrap()
                .with_sink(sink);
            drop(open);
            // Without a sink a late HANDLE stays the reader's to ignore, as before.
            drop(
                session
                    .submit(None)
                    .open("unowned", OpenFlags::READ, FileAttributes::default())
                    .unwrap(),
            );
            left_tx.send(()).unwrap();
            session.stat("fence").await.unwrap();
            let handle = match late.lock().unwrap().as_slice() {
                [Ok(handle)] => handle.handle.as_bytes().to_vec(),
                other => panic!("expected one late HANDLE, got {other:?}"),
            };
            assert_eq!(handle, [5, 5]);
            assert!(session.close_submit(vec![6, 6]).is_err());
            // The abandoned open gets its CLOSE.
            let closed = session.close_submit(handle).unwrap().await.unwrap();
            assert!(matches!(
                closed,
                Packet::Status(Status {
                    status_code: StatusCode::Ok,
                    ..
                })
            ));
            session.shutdown().await;
        };
        let broker = async {
            handshake(&mut peer).await;
            let mut opens = Vec::new();
            for _ in 0..2 {
                let Packet::Open(open) = read(&mut peer).await else {
                    panic!("expected OPEN")
                };
                opens.push(open);
            }
            left_rx.await.unwrap();
            for (open, handle) in opens.into_iter().zip([vec![5, 5], vec![6, 6]]) {
                send(
                    &mut peer,
                    Packet::Handle(Handle {
                        id: open.id,
                        handle: handle.into(),
                    }),
                )
                .await;
            }
            assert_eq!(answer_stat(&mut peer).await, "fence");
            let Packet::Close(close) = read(&mut peer).await else {
                panic!("expected CLOSE")
            };
            assert_eq!(close.handle.as_bytes(), [5, 5]);
            send(&mut peer, Packet::status(close.id, StatusCode::Ok, "", "")).await;
        };
        tokio::join!(owner, broker);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn the_sessions_end_reaches_the_sink_of_a_request_its_waiter_left() {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let (client, mut peer) = tokio::io::duplex(4096);
        let session = RawSftpSession::new(client);
        let (ended_tx, mut ended) = tokio::sync::mpsc::unbounded_channel();
        let broker = async {
            handshake(&mut peer).await;
            let Packet::Open(_) = read(&mut peer).await else {
                panic!("expected OPEN")
            };
            peer
        };
        let owner = async {
            session.init().await.unwrap();
            let sink = CompletionSink::new(move |result: SftpResult<Handle>| {
                ended_tx.send(result).unwrap();
            });
            drop(
                session
                    .submit(None)
                    .open("unanswered", OpenFlags::READ, FileAttributes::default())
                    .unwrap()
                    .with_sink(sink),
            );
        };
        let (peer, ()) = tokio::join!(broker, owner);
        assert!(ended.try_recv().is_err());
        // The peer goes away without answering: its stream ends between packets.
        drop(peer);
        let result = ended.recv().await.unwrap();
        assert!(matches!(result, Err(error) if error.is_stream_end()));
        // The sink ran once, and its sender went with the pending reply.
        assert!(ended.recv().await.is_none());
        session.shutdown().await;
    })
    .await
    .unwrap();
}
