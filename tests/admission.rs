use bytes::Bytes;
use russh_sftp::{client::RawSftpSession, protocol::*};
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

#[tokio::test]
async fn requests_submitted_in_reserved_room_answer_what_their_methods_return() {
    // This budget only detects a stalled fixture; ordering uses the wire.
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let (client, mut peer) = tokio::io::duplex(4096);
        let session = RawSftpSession::new(client);
        let owner = async {
            let room = session.admission().await.unwrap();
            assert_eq!(
                session
                    .submit(Some(room))
                    .init()
                    .unwrap()
                    .await
                    .unwrap()
                    .version,
                3
            );
            let room = session.admission().await.unwrap();
            let opened = session
                .submit(Some(room))
                .open("file", OpenFlags::READ, FileAttributes::default())
                .unwrap()
                .await
                .unwrap();
            assert_eq!(opened.handle.as_bytes(), [7, 0]);
            // The HANDLE is held open: a READ of it is admitted.
            let room = session.admission().await.unwrap();
            let data = session
                .submit(Some(room))
                .read(opened.handle.as_bytes(), 0, 4)
                .unwrap()
                .await
                .unwrap();
            assert_eq!(data.data, b"data");
            let room = session.admission().await.unwrap();
            let rejected = session.submit(Some(room)).stat("missing").unwrap().await;
            assert!(matches!(
                rejected,
                Err(russh_sftp::client::error::Error::Status(Status {
                    status_code: StatusCode::NoSuchFile,
                    ..
                }))
            ));
            let room = session.admission().await.unwrap();
            let closed = session
                .submit(Some(room))
                .close(opened.handle.as_bytes().to_vec())
                .unwrap()
                .await
                .unwrap();
            assert_eq!(closed.status_code, StatusCode::Ok);
            assert!(session.submit(None).read(opened.handle.as_bytes(), 0, 4).is_err());
            session.shutdown().await;
        };
        let broker = async {
            assert!(matches!(read(&mut peer).await, Packet::Init(_)));
            send(
                &mut peer,
                Packet::Version(Version {
                    version: 3,
                    extensions: vec![],
                }),
            )
            .await;
            let Packet::Open(open) = read(&mut peer).await else {
                panic!("expected OPEN")
            };
            send(
                &mut peer,
                Packet::Handle(Handle {
                    id: open.id,
                    handle: vec![7, 0].into(),
                }),
            )
            .await;
            let Packet::Read(request) = read(&mut peer).await else {
                panic!("expected READ")
            };
            assert_eq!((request.handle.as_bytes(), request.len), (&[7, 0][..], 4));
            send(
                &mut peer,
                Packet::Data(Data {
                    id: request.id,
                    data: b"data".to_vec(),
                }),
            )
            .await;
            let Packet::Stat(stat) = read(&mut peer).await else {
                panic!("expected STAT")
            };
            send(
                &mut peer,
                Packet::status(stat.id, StatusCode::NoSuchFile, "missing", ""),
            )
            .await;
            let Packet::Close(close) = read(&mut peer).await else {
                panic!("expected CLOSE")
            };
            assert_eq!(close.handle.as_bytes(), [7, 0]);
            send(&mut peer, Packet::status(close.id, StatusCode::Ok, "", "")).await;
        };
        tokio::join!(owner, broker);
    })
    .await
    .unwrap();
}
