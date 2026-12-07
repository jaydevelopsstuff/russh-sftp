//! A request times out only once its session has gone quiet: no packet at
//! all from the server for the whole timeout. A deep queue on a slow link
//! keeps being answered, so nothing in it times out, however long the last
//! request waits for its turn.
//!
//! Run on tokio's paused clock, so minutes of waiting take no real time.

use bytes::Bytes;
use russh_sftp::{
    client::{error::Error, RawSftpSession},
    protocol::{Attrs, FileAttributes, Packet, Version},
};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    time::Instant,
};

const TIMEOUT: u64 = 10;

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
    let (client, mut peer) = tokio::io::duplex(1 << 20);
    let session = Arc::new(RawSftpSession::new(client));
    session.set_timeout(TIMEOUT);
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

/// Sends `count` LSTATs at once and returns them with the ids the peer saw.
async fn queue(
    session: &Arc<RawSftpSession>,
    peer: &mut DuplexStream,
    count: usize,
) -> (Vec<tokio::task::JoinHandle<Result<Attrs, Error>>>, Vec<u32>) {
    let requests: Vec<_> = (0..count)
        .map(|index| {
            let session = session.clone();
            tokio::spawn(async move { session.lstat(format!("file{index}")).await })
        })
        .collect();
    let mut ids = Vec::new();
    for _ in 0..count {
        let Packet::Lstat(lstat) = receive(peer).await else {
            panic!("expected LSTAT")
        };
        ids.push(lstat.id);
    }
    (requests, ids)
}

async fn answer(peer: &mut DuplexStream, id: u32) {
    send(
        peer,
        Attrs {
            id,
            attrs: FileAttributes::default(),
        }
        .into(),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_deep_queue_that_keeps_being_answered_never_times_out() {
    let (session, mut peer) = connected().await;
    // Forty requests answered in order one a second: the last waits 40 s,
    // four timeouts' worth, but the session is never quiet for more than 1 s
    let (requests, ids) = queue(&session, &mut peer, 40).await;
    for id in ids {
        tokio::time::sleep(Duration::from_secs(1)).await;
        answer(&mut peer, id).await;
    }
    for request in requests {
        request.await.unwrap().expect("answered in its turn");
    }
    session.force_close().await;
}

#[tokio::test(start_paused = true)]
async fn waiting_requests_fail_one_timeout_after_the_last_reply() {
    let (session, mut peer) = connected().await;
    let (mut requests, ids) = queue(&session, &mut peer, 3).await;
    let start = Instant::now();
    tokio::time::sleep(Duration::from_secs(5)).await;
    answer(&mut peer, ids[0]).await;
    requests.remove(0).await.unwrap().expect("answered");
    // Then nothing: the other two were sent at 0 s but must wait out a full
    // timeout of silence from the reply at 5 s
    for request in requests {
        assert!(matches!(request.await.unwrap(), Err(Error::Timeout)));
    }
    let waited = start.elapsed();
    assert!(
        waited >= Duration::from_secs(5 + TIMEOUT),
        "failed after {waited:?}, before a full timeout of silence"
    );
    assert!(
        waited <= Duration::from_secs(5 + TIMEOUT + TIMEOUT / 10 + 1),
        "failed after {waited:?}, long after the session went quiet"
    );
    session.force_close().await;
}

#[tokio::test(start_paused = true)]
async fn a_request_to_a_server_that_never_answers_times_out() {
    let (session, mut peer) = connected().await;
    let start = Instant::now();
    let (requests, _) = queue(&session, &mut peer, 1).await;
    for request in requests {
        assert!(matches!(request.await.unwrap(), Err(Error::Timeout)));
    }
    let waited = start.elapsed();
    assert!(
        (Duration::from_secs(TIMEOUT)..=Duration::from_secs(TIMEOUT + TIMEOUT / 10 + 1))
            .contains(&waited),
        "timed out after {waited:?}"
    );
    session.force_close().await;
}

#[tokio::test(start_paused = true)]
async fn a_late_reply_to_an_abandoned_request_still_counts_as_the_server_answering() {
    let (session, mut peer) = connected().await;
    let (mut requests, ids) = queue(&session, &mut peer, 2).await;
    // The first is abandoned; its reply arrives late, then the second's
    let abandoned = requests.remove(0);
    abandoned.abort();
    let _ = abandoned.await;
    tokio::time::sleep(Duration::from_secs(TIMEOUT - 2)).await;
    answer(&mut peer, ids[0]).await;
    tokio::time::sleep(Duration::from_secs(TIMEOUT - 2)).await;
    answer(&mut peer, ids[1]).await;
    requests
        .remove(0)
        .await
        .unwrap()
        .expect("the session was never quiet for a whole timeout");
    session.force_close().await;
}
