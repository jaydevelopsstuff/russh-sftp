pub mod error;
pub mod fs;
mod handler;
pub mod rawsession;
pub(crate) mod runtime;
mod session;

pub use handler::Handler;
pub use rawsession::RawSftpSession;
pub use session::SftpSession;

use bytes::Bytes;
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
    /// Seconds a session may go without hearing anything from the server
    /// before its waiting requests time out. Default: 10.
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
        _ => Err(error::Error::UnexpectedBehavior(
            "A packet was received that could not be processed.".to_owned(),
        )),
    }
}

async fn process_handler<S, H>(stream: &mut S, handler: &mut H) -> Result<(), Error>
where
    S: AsyncRead + Unpin,
    H: Handler + Send,
{
    let mut bytes = read_packet(stream, u32::MAX).await?;
    Ok(execute_handler(&mut bytes, handler).await?)
}

/// Run processing stream as SFTP client. Is a simple handler of incoming
/// and outgoing packets. Can be used for non-standard implementations
pub fn run<S, H>(stream: S, handler: H) -> mpsc::UnboundedSender<Bytes>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Handler + Send + 'static,
{
    run_controlled(stream, handler).0
}

/// Local pump lifetime, separate from an orderly close queued on the wire.
#[derive(Clone)]
pub(crate) struct Transport {
    stop: CancellationToken,
    read_done: CancellationToken,
    write_done: CancellationToken,
}

impl Transport {
    fn new() -> Self {
        Self {
            stop: CancellationToken::new(),
            read_done: CancellationToken::new(),
            write_done: CancellationToken::new(),
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.stop.is_cancelled()
    }

    pub(crate) async fn closed(&self) {
        self.stop.cancelled().await;
    }

    pub(crate) async fn force_close(&self) {
        self.stop.cancel();
        self.read_done.cancelled().await;
        self.write_done.cancelled().await;
    }
}

fn run_controlled<S, H>(stream: S, mut handler: H) -> (mpsc::UnboundedSender<Bytes>, Transport)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Handler + Send + 'static,
{
    let (tx, mut rx) = mpsc::unbounded_channel::<Bytes>();
    let (mut rd, mut wr) = io::split(stream);
    let transport = Transport::new();
    let reader = transport.clone();
    runtime::spawn(async move {
        // Drop the actual I/O owners before announcing completion. Guards also
        // wake the other half and waiters if a handler panics.
        let _done = reader.read_done.drop_guard();
        let _stop = reader.stop.clone().drop_guard();
        async move {
            loop {
                select! {
                    biased;
                    _ = reader.stop.cancelled() => break,
                    result = process_handler(&mut rd, &mut handler) => {
                        if let Err(error) = result {
                            debug!("SFTP reader ended: {}", error);
                            break;
                        }
                    }
                }
            }
            reader.stop.cancel();
        }
        .await;
    });
    let writer = transport.clone();
    runtime::spawn(async move {
        let _done = writer.write_done.drop_guard();
        let _stop = writer.stop.clone().drop_guard();
        async move {
            loop {
                let data = select! {
                    biased;
                    _ = writer.stop.cancelled() => break,
                    data = rx.recv() => match data {
                        Some(data) => data,
                        None => break,
                    },
                };
                // Cancellation must cover the write/shutdown await itself,
                // including a peer that stopped reading or acknowledging.
                let result = select! {
                    biased;
                    _ = writer.stop.cancelled() => break,
                    result = async {
                        if data.is_empty() {
                            wr.shutdown().await
                        } else {
                            wr.write_all(&data).await
                        }
                    } => result,
                };
                if data.is_empty() || result.is_err() {
                    break;
                }
            }
            writer.stop.cancel();
        }
        .await;
    });
    (tx, transport)
}
