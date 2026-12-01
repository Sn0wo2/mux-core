use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::io;
use std::sync::Arc;

use futures_util::future::{AbortHandle, Abortable, try_join};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, SinkExt, StreamExt, TryStreamExt};
use mux_cool_rs::{Codec, Event, Frame};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, split};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::bytes::{Bytes, BytesMut};
use tokio_util::codec::{Decoder, FramedWrite};
use tokio_util::io::ReaderStream;

use crate::Config;

struct Stream {
    upload: Option<mpsc::UnboundedSender<(Bytes, OwnedSemaphorePermit)>>,
    credit: Arc<Semaphore>,
    abort: AbortHandle,
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[expect(clippy::single_call_fn)]
pub(super) async fn serve<I, C, F, S>(io: I, config: Config, connector: C)
where
    I: AsyncRead + AsyncWrite + Unpin,
    C: Fn(String, u16) -> F,
    F: Future<Output = io::Result<S>>,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut tunnel_reader, tunnel_writer) = split(io);
    let limit = config.max_queued_output.clamp(1, Semaphore::MAX_PERMITS);
    let credit = config
        .max_buffered_per_stream
        .clamp(1, Semaphore::MAX_PERMITS);
    let budget = Semaphore::new(limit);
    let (frames, mut outgoing) = mpsc::channel(16);
    let writer = async {
        let mut sink = FramedWrite::new(tunnel_writer, Codec::default());
        let mut held = Vec::new();
        while let Some((frame, permit)) = outgoing.recv().await {
            poll_fn(|cx| sink.poll_ready_unpin(cx)).await?;
            if sink.write_buffer().is_empty() {
                held.clear();
            }
            sink.start_send_unpin(frame)?;
            held.extend(permit);
            if outgoing.is_empty() {
                sink.flush().await?;
                held.clear();
            }
        }
        drop(held);
        io::Result::Ok(())
    };
    let session = async {
        let mut codec = Codec::default();
        let mut buffer = BytesMut::with_capacity(16 * 1024);
        let mut streams = HashMap::new();
        let mut tasks = FuturesUnordered::new();
        let mut resets = VecDeque::new();
        loop {
            while let Some(event) = codec.decode(&mut buffer).transpose() {
                match event {
                    Err(error) => {
                        tracing::error!("mux: tunnel reader failed: {error}");
                        return;
                    }
                    Ok(Event::Open { sid, target }) => {
                        if streams.contains_key(&sid) {
                            continue;
                        }
                        if streams.len() >= config.max_streams || !target.is_routable() {
                            resets.push_back(sid);
                            continue;
                        }
                        let (upload, mut queue) = mpsc::unbounded_channel();
                        let (abort, registration) = AbortHandle::new_pair();
                        streams.insert(
                            sid,
                            Stream {
                                upload: Some(upload),
                                credit: Arc::new(Semaphore::new(credit)),
                                abort,
                            },
                        );
                        let (connector, frames, budget) = (&connector, &frames, &budget);
                        tasks.push(Abortable::new(
                            async move {
                                let (reader, mut writer) = split(
                                    connector(target.host().into_owned(), target.port()).await?,
                                );
                                try_join(
                                    async {
                                        let mut up = 0;
                                        while let Some((data, credit)) = queue.recv().await {
                                            drop(credit);
                                            writer.write_all(&data).await?;
                                            up += data.len() as u64;
                                        }
                                        writer.shutdown().await?;
                                        io::Result::Ok(up)
                                    },
                                    async {
                                        let mut down = 0;
                                        let mut chunks =
                                            ReaderStream::with_capacity(reader, u16::MAX.into());
                                        while let Some(data) = chunks.try_next().await? {
                                            down += data.len() as u64;
                                            let permits =
                                                u32::try_from((data.len() + 8).min(limit))
                                                    .unwrap_or(u32::MAX);
                                            drop(
                                                frames
                                                    .send((
                                                        Frame::Data { sid, data },
                                                        budget.acquire_many(permits).await.ok(),
                                                    ))
                                                    .await,
                                            );
                                        }
                                        drop(frames.send((Frame::Eof { sid }, None)).await);
                                        Ok(down)
                                    },
                                )
                                .await
                            }
                            .map(move |result| (sid, result)),
                            registration,
                        ));
                    }
                    Ok(Event::Data { sid, data }) => {
                        let Some(stream) = streams.get(&sid) else {
                            continue;
                        };
                        let accepted = stream.upload.as_ref().is_some_and(|upload| {
                            Arc::clone(&stream.credit)
                                .try_acquire_many_owned(
                                    u32::try_from(data.len()).unwrap_or(u32::MAX),
                                )
                                .is_ok_and(|credit| upload.send((data, credit)).is_ok())
                        });
                        if !accepted {
                            tracing::warn!("mux: stream {sid} exceeded its buffer, resetting");
                            streams.remove(&sid);
                            resets.push_back(sid);
                        }
                    }
                    Ok(Event::Eof { sid }) => {
                        if let Some(stream) = streams.get_mut(&sid) {
                            stream.upload = None;
                        }
                    }
                    Ok(Event::Reset { sid }) => {
                        streams.remove(&sid);
                    }
                    Ok(Event::Reject { sid }) => {
                        tracing::info!("mux: stream {sid} requests udp, rejecting");
                        streams.remove(&sid);
                        resets.push_back(sid);
                    }
                }
            }
            tokio::select! {
                biased;
                permit = frames.reserve(), if !resets.is_empty() => {
                    if let (Ok(permit), Some(sid)) = (permit, resets.pop_front()) {
                        permit.send((Frame::Reset { sid }, None));
                    }
                }
                Some(task) = tasks.next(), if !tasks.is_empty() => {
                    let Ok((sid, result)) = task else {
                        continue;
                    };
                    streams.remove(&sid);
                    match result {
                        Ok((up, down)) => {
                            tracing::info!("mux: stream {sid} finished (up={up}, down={down})");
                        }
                        Err(error) => {
                            tracing::warn!("mux: stream {sid} failed: {error}");
                            resets.push_back(sid);
                        }
                    }
                }
                read = tunnel_reader.read_buf(&mut buffer), if resets.is_empty() => match read {
                    Ok(0) => {
                        tracing::info!("mux: tunnel ended");
                        return;
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::error!("mux: tunnel reader failed: {error}");
                        return;
                    }
                },
            }
        }
    };
    tokio::select! {
        biased;
        result = writer => {
            if let Err(error) = result {
                tracing::error!("mux: tunnel writer failed: {error}");
            }
        }
        () = session => {}
    }
}
