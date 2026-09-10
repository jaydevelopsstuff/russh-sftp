use bytes::Bytes;
use russh_sftp::{
    client::RawSftpSession,
    protocol::{Attrs, FileAttributes, Packet, Version},
};
use std::{sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

async fn receive(peer: &mut DuplexStream) -> Packet {
    let size = peer.read_u32().await.unwrap();
    let mut body = vec![0; size as usize];
    peer.read_exact(&mut body).await.unwrap();
    Packet::try_from(&mut Bytes::from(body)).unwrap()
}

async fn send(peer: &mut DuplexStream, packet: Packet) {
    peer.write_all(&Bytes::try_from(packet).unwrap())
        .await
        .unwrap();
}

async fn connected() -> (Arc<RawSftpSession>, DuplexStream) {
    let (client, mut peer) = tokio::io::duplex(64 << 10);
    let session = Arc::new(RawSftpSession::new(client));
    session.set_timeout(60);
    let initialize = session.init();
    let handshake = async {
        assert!(matches!(receive(&mut peer).await, Packet::Init(_)));
        send(
            &mut peer,
            Version {
                version: 3,
                extensions: Default::default(),
            }
            .into(),
        )
        .await;
    };
    let (result, ()) = tokio::join!(initialize, handshake);
    result.unwrap();
    (session, peer)
}

#[tokio::test]
async fn eof_wakes_outstanding_requests_and_closes_admission() {
    let (session, mut peer) = connected().await;
    let mut requests = Vec::new();
    for _ in 0..8 {
        let session = session.clone();
        requests.push(tokio::spawn(async move { session.lstat("file").await }));
    }
    for _ in 0..8 {
        receive(&mut peer).await;
    }
    drop(peer);
    tokio::time::timeout(Duration::from_secs(2), async {
        for request in requests {
            assert!(request.await.unwrap().is_err());
        }
        assert!(session.lstat("new").await.is_err());
        session.force_close().await;
    })
    .await
    .expect("must not wait for the 60-second request timeout");
}

#[tokio::test]
async fn force_interrupts_blocked_output_and_discards_the_queue() {
    let (session, mut peer) = connected().await;
    let mut requests = Vec::new();
    for offset in 0..4 {
        let session = session.clone();
        requests.push(tokio::spawn(async move {
            session
                .write("handle", offset << 20, vec![0x5a; 1 << 20])
                .await
        }));
    }
    // Receiving only the frame length leaves the first payload blocked and
    // additional requests queued; no remote acknowledgement is possible.
    peer.read_u32().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(session.force_close(), session.force_close());
        for request in requests {
            assert!(request.await.unwrap().is_err());
        }
        assert!(session.lstat("new").await.is_err());
        session.force_close().await;
        let mut delivered = Vec::new();
        peer.read_to_end(&mut delivered).await.unwrap();
        assert!(
            delivered.len() < 1 << 20,
            "queued payload continued after force"
        );
    })
    .await
    .expect("force must settle blocked pumps without server cooperation");
}

#[tokio::test]
async fn a_late_reply_for_a_dropped_request_does_not_kill_the_session() {
    let (session, mut peer) = connected().await;
    let first = {
        let s = session.clone();
        tokio::spawn(async move { s.lstat("old").await })
    };
    let Packet::Lstat(old) = receive(&mut peer).await else {
        panic!("expected LSTAT")
    };
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    send(
        &mut peer,
        Attrs {
            id: old.id,
            attrs: FileAttributes::default(),
        }
        .into(),
    )
    .await;
    let second = {
        let s = session.clone();
        tokio::spawn(async move { s.lstat("new").await })
    };
    let Packet::Lstat(new) = receive(&mut peer).await else {
        panic!("expected LSTAT")
    };
    send(
        &mut peer,
        Attrs {
            id: new.id,
            attrs: FileAttributes::default(),
        }
        .into(),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    session.force_close().await;
}
