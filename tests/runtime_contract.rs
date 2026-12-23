mod support;
use bytes::{Buf, Bytes};
use russh_sftp::{
    client::{Config, RawSftpSession},
    protocol::*,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn opaque_handles_extended_attributes_unknown_status_and_announcements() {
    let packet = Packet::Handle(Handle {
        id: 9,
        handle: vec![0, 255, 128].into(),
    });
    let mut wire = Bytes::try_from(packet).unwrap();
    wire.advance(4);
    let Packet::Handle(decoded) = Packet::try_from(&mut wire).unwrap() else {
        panic!()
    };
    assert_eq!(decoded.handle.as_bytes(), [0, 255, 128]);
    let attrs = FileAttributes {
        size: Some(u64::MAX),
        extended: vec![ExtendedAttribute {
            kind: vec![255],
            data: vec![0, 128],
        }],
        ..Default::default()
    };
    let mut wire = Bytes::try_from(Packet::Attrs(Attrs { id: 1, attrs })).unwrap();
    wire.advance(4);
    let Packet::Attrs(decoded) = Packet::try_from(&mut wire).unwrap() else {
        panic!()
    };
    assert_eq!(decoded.attrs.size, Some(u64::MAX));
    assert_eq!(decoded.attrs.extended[0].data, [0, 128]);
    let mut wire =
        Bytes::try_from(Packet::status(1, StatusCode(10000), "peer detail", "zh")).unwrap();
    wire.advance(4);
    let Packet::Status(decoded) = Packet::try_from(&mut wire).unwrap() else {
        panic!()
    };
    assert_eq!(decoded.status_code.0, 10000);
    let mut wire = Bytes::try_from(Packet::Version(Version {
        version: 3,
        extensions: vec![
            Extension {
                name: "x".into(),
                data: b"1".to_vec(),
            },
            Extension {
                name: "x".into(),
                data: vec![255],
            },
        ],
    }))
    .unwrap();
    wire.advance(4);
    let Packet::Version(version) = Packet::try_from(&mut wire).unwrap() else {
        panic!()
    };
    assert_eq!(version.extensions.len(), 2);
    assert_eq!(version.extensions[1].data, [255]);
}

#[test]
fn malformed_attributes_and_counts_are_rejected() {
    for bytes in [
        vec![105, 0, 0, 0, 1, 0, 0, 0, 17], // undefined bit plus missing size
        vec![105, 0, 0, 0, 1, 0, 0, 0, 1],  // size flag with missing u64
        vec![105, 0, 0, 0, 1, 128, 0, 0, 0, 255, 255, 255, 255], // impossible extended count
    ] {
        assert!(Packet::try_from(&mut Bytes::from(bytes)).is_err());
    }
}

/// Bytes after a reply's fields are ignored, as upstream 4.0.0 and OpenSSH's
/// client do, and the session keeps answering.
#[tokio::test]
async fn replies_with_trailing_bytes_answer_their_fields() {
    fn with_trailing_byte(packet: Packet) -> Vec<u8> {
        let mut wire = Bytes::try_from(packet).unwrap().to_vec();
        let length = u32::from_be_bytes(wire[..4].try_into().unwrap()) + 1;
        wire[..4].copy_from_slice(&length.to_be_bytes());
        wire.push(0x5a);
        wire
    }

    async fn request_id(peer: &mut tokio::io::DuplexStream) -> u32 {
        let length = peer.read_u32().await.unwrap();
        let mut request = vec![0; length as usize];
        peer.read_exact(&mut request).await.unwrap();
        u32::from_be_bytes(request[1..5].try_into().unwrap())
    }

    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let (stream, mut peer) = tokio::io::duplex(1024);
        let session = RawSftpSession::new(stream);
        let (version, ()) = tokio::join!(session.init(), async {
            assert_eq!(peer.read_u32().await.unwrap(), 5);
            let mut init = [0; 5];
            peer.read_exact(&mut init).await.unwrap();
            peer.write_all(&[0, 0, 0, 5, 2, 0, 0, 0, 3]).await.unwrap();
        });
        version.unwrap();

        let (status, ()) = tokio::join!(session.remove("file"), async {
            let id = request_id(&mut peer).await;
            let reply = with_trailing_byte(Packet::status(id, StatusCode::Ok, "done", "en"));
            peer.write_all(&reply).await.unwrap();
        });
        let status = status.unwrap();
        assert_eq!(status.status_code, StatusCode::Ok);
        assert_eq!(status.error_message, "done");

        let (read, ()) = tokio::join!(session.read(vec![7, 8], 0, 1), async {
            let id = request_id(&mut peer).await;
            let reply = Bytes::try_from(Packet::status(id, StatusCode::Ok, "done", "en")).unwrap();
            peer.write_all(&reply).await.unwrap();
        });
        assert!(matches!(
            read,
            Err(russh_sftp::client::error::Error::Status(status)) if status.status_code == StatusCode::Ok
        ));

        let (handle, ()) = tokio::join!(
            session.open("file", OpenFlags::READ, FileAttributes::default()),
            async {
                let id = request_id(&mut peer).await;
                let handle = Handle {
                    id,
                    handle: vec![7, 8].into(),
                };
                peer.write_all(&with_trailing_byte(handle.into()))
                    .await
                    .unwrap();
            }
        );
        assert_eq!(handle.unwrap().handle.as_bytes(), [7, 8]);

        let (name, ()) = tokio::join!(session.realpath("."), async {
            let id = request_id(&mut peer).await;
            let name = Name {
                id,
                files: vec![File::dummy("/home")],
            };
            peer.write_all(&with_trailing_byte(name.into())).await.unwrap();
        });
        let name = name.unwrap();
        assert_eq!(name.files.len(), 1);
        assert_eq!(name.files[0].filename, SftpString::from("/home"));

        let (limits, ()) = tokio::join!(session.limits(), async {
            let id = request_id(&mut peer).await;
            let data = [1u64, 2, 3, 4]
                .into_iter()
                .flat_map(u64::to_be_bytes)
                .collect();
            let reply = ExtendedReply { id, data };
            peer.write_all(&with_trailing_byte(reply.into())).await.unwrap();
        });
        let limits = limits.unwrap();
        assert_eq!(
            [
                limits.max_packet_len,
                limits.max_read_len,
                limits.max_write_len,
                limits.max_open_handles
            ],
            [1, 2, 3, 4]
        );
        assert!(!session.is_closed());
        session.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_blocked_writer_joins_both_halves() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let (client, blocked) = support::blocked_writer();
        let session = RawSftpSession::new(client);
        let mut init = Box::pin(session.init());
        tokio::select! {
            result = &mut init => panic!("INIT completed before shutdown: {result:?}"),
            ready = blocked => ready.unwrap(),
        }
        session.shutdown().await;
        assert!(matches!(
            init.await,
            Err(russh_sftp::client::error::Error::Closed)
        ));
        assert!(session.is_closed());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn raw_client_rejects_length_before_reading_payload() {
    let (client, mut peer) = tokio::io::duplex(32);
    let session = RawSftpSession::new_with_config(
        client,
        Config {
            max_packet_len: 64,
            ..Default::default()
        },
    );
    let (result, ()) = tokio::join!(session.init(), async {
        let len = peer.read_u32().await.unwrap();
        let mut init = vec![0; len as usize];
        peer.read_exact(&mut init).await.unwrap();
        peer.write_u32(65).await.unwrap();
    });
    assert!(result.is_err());
    session.shutdown().await;
}

/// NAME is decoded from independently assembled octets, including names that
/// differ only at an invalid UTF-8 byte. The filename identifies the entry.
#[cfg(feature = "raw-string")]
#[test]
fn name_reply_preserves_filename_and_decodes_longname() {
    let mut packet = vec![104, 0, 0, 0, 7];
    let entries: &[(&[u8], &[u8])] = &[
        (b"plain", b"a long name"),
        ("文档".as_bytes(), "目录详情".as_bytes()),
        (b"a\xff", b"long\x80\x00"),
        (b"a\xfe", b"long\x81\x00"),
        (b"", b""),
    ];
    packet.extend_from_slice(&(entries.len() as u32).to_be_bytes());
    for (filename, longname) in entries {
        for value in [filename, longname] {
            packet.extend_from_slice(&(value.len() as u32).to_be_bytes());
            packet.extend_from_slice(value);
        }
        packet.extend_from_slice(&0u32.to_be_bytes());
    }
    let Packet::Name(name) = Packet::try_from(&mut Bytes::from(packet)).unwrap() else {
        panic!("expected NAME");
    };
    assert_eq!(name.id, 7);
    assert_eq!(name.files.len(), entries.len());
    for (file, (filename, longname)) in name.files.iter().zip(entries) {
        assert_eq!(file.filename.as_bytes(), *filename);
        assert_eq!(file.longname, String::from_utf8_lossy(longname));
    }
}

async fn attribute_reply(unknown: Option<usize>, standalone: bool) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let (stream, mut peer) = tokio::io::duplex(1024);
        let session = RawSftpSession::new(stream);
        let (version, ()) = tokio::join!(session.init(), async {
            let mut init = [0; 9];
            peer.read_exact(&mut init).await.unwrap();
            peer.write_all(&[0, 0, 0, 5, 2, 0, 0, 0, 3]).await.unwrap();
        });
        version.unwrap();
        let reply = async {
            let len = peer.read_u32().await.unwrap();
            let mut req = vec![0; len as usize];
            peer.read_exact(&mut req).await.unwrap();
            let mut body = vec![if standalone { 105 } else { 104 }];
            body.extend(&req[1..5]);
            if !standalone {
                body.extend(2u32.to_be_bytes());
            }
            for i in 0..if standalone { 1 } else { 2 } {
                if !standalone {
                    body.extend([0, 0, 0, 1, b'a' + i as u8, 0, 0, 0, 0]);
                }
                body.extend(if unknown == Some(i) { 17u32 } else { 1u32 }.to_be_bytes());
                body.extend((10 + i as u64).to_be_bytes());
                if unknown == Some(i) {
                    // Looks like a complete extra file named x.
                    body.extend([0, 0, 0, 1, b'x', 0, 0, 0, 0, 0, 0, 0, 0]);
                }
            }
            peer.write_u32(body.len() as u32).await.unwrap();
            peer.write_all(&body).await.unwrap();
        };
        if standalone {
            let (answer, ()) = tokio::join!(session.stat("file"), reply);
            assert_eq!(answer.unwrap().attrs.size, Some(10));
        } else {
            let (answer, ()) = tokio::join!(session.readdir(vec![1]), reply);
            if unknown == Some(0) {
                assert!(matches!(
                    answer,
                    Err(russh_sftp::client::error::Error::Protocol(_))
                ));
            } else {
                let files = answer.unwrap().files;
                assert_eq!(files.len(), 2);
                assert_eq!(files[0].attrs.size, Some(10));
                assert_eq!(files[1].filename.to_string(), "b");
                assert_eq!(files[1].attrs.size, Some(11));
            }
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn unknown_before_next_name() {
    attribute_reply(Some(0), false).await;
}
#[tokio::test]
async fn unknown_in_final_name() {
    attribute_reply(Some(1), false).await;
}
#[tokio::test]
async fn unknown_in_attrs() {
    attribute_reply(Some(0), true).await;
}
#[tokio::test]
async fn known_two_names() {
    attribute_reply(None, false).await;
}
