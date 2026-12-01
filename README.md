# mux-core

`mux-core` serves sing-mux (smux, yamux, h2mux) and Xray mux.cool sessions over
any tokio `AsyncRead + AsyncWrite + Unpin` transport, relaying each accepted TCP
stream to a caller-provided connector. UDP streams are rejected, and sing-mux
clients must set `padding: false`.
