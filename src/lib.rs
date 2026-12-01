mod cool;
mod sing;

use std::io;

use tokio::io::{AsyncRead, AsyncWrite};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(clippy::exhaustive_enums)]
pub enum Mode {
    SingMux,
    MuxCool,
}

#[derive(Debug, Clone, Copy)]
#[expect(clippy::exhaustive_structs)]
pub struct Config {
    pub max_streams: usize,
    pub max_buffered_per_stream: usize,
    pub max_queued_output: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_streams: 512,
            max_buffered_per_stream: 4 * 1024 * 1024,
            max_queued_output: 8 * 1024 * 1024,
        }
    }
}

pub async fn serve<I, C, F, S>(io: I, mode: Mode, config: Config, connector: C) -> io::Result<()>
where
    I: AsyncRead + AsyncWrite + Unpin,
    C: Fn(String, u16) -> F,
    F: Future<Output = io::Result<S>>,
    S: AsyncRead + AsyncWrite + Unpin,
{
    match mode {
        Mode::SingMux => sing::serve(io, config.max_streams, connector).await,
        Mode::MuxCool => {
            cool::serve(io, config, connector).await;
            Ok(())
        }
    }
}
