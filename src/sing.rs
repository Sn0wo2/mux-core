use std::future::poll_fn;
use std::io;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::task::Poll;

use futures_util::stream::{self, FuturesUnordered};
use futures_util::{Stream, StreamExt, TryFutureExt};
use socksaddr::{ParseError, SocksAddr};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::compat::{FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};

#[expect(clippy::single_call_fn)]
pub(super) async fn serve<I, C, F, S>(mut io: I, max_streams: usize, connector: C) -> io::Result<()>
where
    I: AsyncRead + AsyncWrite + Unpin,
    C: Fn(String, u16) -> F,
    F: Future<Output = io::Result<S>>,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut header = [0; 2];
    io.read_exact(&mut header).await?;
    let [version, protocol] = header;
    if version > 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported mux session version",
        ));
    }
    if version == 1 && io.read_u8().await? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "mux padding not supported, set padding: false",
        ));
    }
    match protocol {
        0 => {
            let (_connector, acceptor, worker) = async_smux::MuxBuilder::server()
                .with_max_rx_queue(
                    NonZeroUsize::new(max_streams.min(64)).unwrap_or(NonZeroUsize::MIN),
                )
                .with_max_tx_queue(NonZeroUsize::MIN)
                .with_connection(io)
                .build();
            tokio::select! {
                biased;
                result = worker => {
                    if let Err(error) = result {
                        tracing::warn!("mux: smux session failed: {error}");
                    }
                }
                () = relay_all(
                    acceptor.map(|stream| (stream.get_stream_id(), stream)),
                    max_streams,
                    &connector,
                ) => {}
            }
            Ok(())
        }
        1 => {
            let max_streams = max_streams.min(4096);
            let mut config = yamux::Config::default();
            config
                .set_max_num_streams(max_streams)
                .set_max_connection_receive_window(Some(max_streams * 256 * 1024));
            let mut connection = yamux::Connection::new(io.compat(), config, yamux::Mode::Server);
            relay_all(
                stream::poll_fn(|cx| {
                    connection.poll_next_inbound(cx).map(|stream| {
                        stream?
                            .inspect_err(|error| {
                                tracing::warn!("mux: yamux session failed: {error}");
                            })
                            .ok()
                    })
                })
                .map(|stream| (stream.id().val(), stream.compat())),
                max_streams,
                &connector,
            )
            .await;
            Ok(())
        }
        2 => {
            h2mux_rs::serve(io, max_streams.min(64), |stream| {
                relay(0, stream, &connector)
            })
            .await
        }
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mux protocol unsupported",
        )),
    }
}

async fn relay_all<T, C, F, S>(
    incoming: impl Stream<Item = (u32, T)>,
    max_streams: usize,
    connector: &C,
) where
    T: AsyncRead + AsyncWrite + Unpin,
    C: Fn(String, u16) -> F,
    F: Future<Output = io::Result<S>>,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut incoming = pin!(incoming);
    let mut streams = FuturesUnordered::new();
    while let Some((sid, stream)) = poll_fn(|cx| {
        while let Poll::Ready(Some(_)) = streams.poll_next_unpin(cx) {}
        incoming.poll_next_unpin(cx)
    })
    .await
    {
        if streams.len() >= max_streams {
            tracing::warn!("mux: stream limit reached; refusing stream {sid}");
            continue;
        }
        streams.push(relay(sid, stream, connector).inspect_err(move |error| {
            tracing::warn!("mux: stream {sid} failed: {error}");
        }));
    }
}

async fn relay<T, C, F, S>(sid: u32, mut stream: T, connector: C) -> io::Result<()>
where
    T: AsyncRead + AsyncWrite + Unpin,
    C: Fn(String, u16) -> F,
    F: Future<Output = io::Result<S>>,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut request = Vec::with_capacity(512);
    let parsed = loop {
        if let [high, low, address @ ..] = request.as_slice() {
            match SocksAddr::parse_socks(address) {
                Ok((target, consumed)) => {
                    break Ok((u16::from_be_bytes([*high, *low]), target, consumed + 2));
                }
                Err(ParseError::Truncated) => {}
                Err(ParseError::Invalid(message)) => break Err(message),
            }
        }
        if stream.read_buf(&mut request).await? == 0 {
            break Err("truncated mux request");
        }
    };
    let message = match parsed {
        Err(message) => message,
        Ok((flags, ..)) if flags & 1 != 0 => "UDP is not supported",
        Ok((_, target, _)) if !target.is_routable() => "invalid target",
        Ok((_, target, consumed)) => {
            tracing::info!("mux: stream {sid} -> {target}");
            match connector(target.host().into_owned(), target.port()).await {
                Ok(mut socket) => {
                    request.drain(..consumed);
                    stream.write_all(&[0]).await?;
                    socket.write_all(&request).await?;
                    let (up, down) = tokio::io::copy_bidirectional_with_sizes(
                        &mut stream,
                        &mut socket,
                        64 * 1024,
                        64 * 1024,
                    )
                    .await?;
                    tracing::info!(
                        "mux: stream {sid} finished (up={}, down={down})",
                        request.len() as u64 + up
                    );
                    return Ok(());
                }
                Err(error) => {
                    tracing::warn!("mux: stream {sid} connect failed: {error}");
                    "connect failed"
                }
            }
        }
    };
    tracing::warn!("mux: stream {sid} rejected: {message}");
    stream.write_all(&h2mux_rs::error_response(message)).await?;
    stream.shutdown().await
}
