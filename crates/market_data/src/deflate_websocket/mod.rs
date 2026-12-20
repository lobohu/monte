//! RFC 6455 + RFC 7692 (`permessage-deflate`) WebSocket client over
//! [`ReadStamped<TcpStream>`].
//!
//! Predict.fun requires `permessage-deflate` compression (RFC 7692) on
//! `wss://ws.predict.fun/ws`, which `tokio-tungstenite` does not support (it
//! rejects frames with `RSV1=1`). This module implements a lean client
//! WebSocket transport using crates already locked in the workspace
//! (`tokio-rustls`, `rustls`, `webpki-roots`, `flate2`, `ring`, `base64`,
//! `rand`) while preserving `recorder_websocket`'s exact
//! [`ReadStamped<TcpStream>`] receive-time semantics (`receivedTimestampNs`
//! stamped on the raw TCP `AsyncRead::poll_read` beneath TLS, WebSocket
//! framing, and DEFLATE inflation) and [`ReadyFrames`] non-blocking batching.

use crate::recorder_websocket::{
    ReadStamped, ReceiveClock, WEBSOCKET_READ_BUFFER_BYTES, connect_read_stamped_tcp,
};
use base64::Engine as _;
use flate2::{Decompress, FlushDecompress, Status};
use futures_util::{Sink, Stream};
use rand::RngCore as _;
use rustls::pki_types::ServerName;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::{
    Bytes, Error as WsError, Message,
    error::{ProtocolError, UrlError},
    protocol::{CloseFrame, frame::coding::CloseCode},
};

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_HANDSHAKE_BYTES: usize = 64 * 1024;
const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const DEFLATE_TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];
const INFLATE_SCRATCH_BYTES: usize = 16 * 1024;

/// Underlying stream beneath WebSocket framing: either plaintext TCP (for local
/// tests) or `rustls` TLS over [`ReadStamped<TcpStream>`].
pub(crate) enum StampedIo {
    Plain(ReadStamped<TcpStream>),
    Tls(Box<tokio_rustls::client::TlsStream<ReadStamped<TcpStream>>>),
}

impl AsyncRead for StampedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for StampedIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// WebSocket stream with RFC 7692 `permessage-deflate` support over
/// [`ReadStamped<TcpStream>`]. Implements `Stream` + `Sink` for
/// [`Message`]/[`WsError`] so [`crate::recorder_websocket::ReadyFrames`] and
/// [`crate::recorder_websocket::drain_ready_frames`] work directly on it.
pub(crate) struct DeflateWebSocket {
    io: StampedIo,
    read_buf: Vec<u8>,
    read_pos: usize,
    read_chunk: Vec<u8>,
    write_buf: Vec<u8>,
    write_pos: usize,
    frag_opcode: Option<u8>,
    frag_compressed: bool,
    frag_buf: Vec<u8>,
    deflate_enabled: bool,
    server_no_context_takeover: bool,
    decompressor: Decompress,
    inflate_scratch: Vec<u8>,
    closed: bool,
}

impl DeflateWebSocket {
    /// Whether the server negotiated RFC 7692 `permessage-deflate`.
    pub(crate) fn deflate_enabled(&self) -> bool {
        self.deflate_enabled
    }

    fn compact_read_buf(&mut self) {
        if self.read_pos == 0 {
            return;
        }
        if self.read_pos >= self.read_buf.len() {
            self.read_buf.clear();
            self.read_pos = 0;
        } else if self.read_pos >= 8192 {
            self.read_buf.drain(..self.read_pos);
            self.read_pos = 0;
        }
    }

    fn inflate_payload(
        decompressor: &mut Decompress,
        scratch: &mut [u8],
        compressed: &[u8],
        server_no_context_takeover: bool,
        max_bytes: usize,
    ) -> Result<Vec<u8>, WsError> {
        debug_assert!(!scratch.is_empty());
        let mut out = Vec::with_capacity(compressed.len().saturating_mul(4).min(max_bytes));
        let mut stream_ended = false;

        'chunks: for chunk in [compressed, &DEFLATE_TAIL] {
            let mut offset = 0usize;
            loop {
                let before_in = decompressor.total_in();
                let before_out = decompressor.total_out();
                let status = decompressor
                    .decompress(&chunk[offset..], scratch, FlushDecompress::Sync)
                    .map_err(|err| {
                        WsError::Io(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("permessage-deflate inflate error: {err}"),
                        ))
                    })?;
                let consumed = (decompressor.total_in() - before_in) as usize;
                let produced = (decompressor.total_out() - before_out) as usize;
                offset += consumed;

                if produced > 0 {
                    let next_len = out.len().saturating_add(produced);
                    if next_len > max_bytes {
                        return Err(WsError::Capacity(
                            tokio_tungstenite::tungstenite::error::CapacityError::MessageTooLong {
                                size: next_len,
                                max_size: max_bytes,
                            },
                        ));
                    }
                    out.extend_from_slice(&scratch[..produced]);
                }

                if status == Status::StreamEnd {
                    stream_ended = true;
                    break 'chunks;
                }
                if offset >= chunk.len() && produced == 0 {
                    break;
                }
                if consumed == 0 && produced == 0 {
                    return Err(WsError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "permessage-deflate decompressor stalled before end of frame",
                    )));
                }
            }
        }

        if server_no_context_takeover || stream_ended {
            decompressor.reset(false);
        }
        Ok(out)
    }

    fn try_decode_message(&mut self) -> Result<Option<Message>, WsError> {
        loop {
            let avail = &self.read_buf[self.read_pos..];
            if avail.len() < 2 {
                return Ok(None);
            }
            let b0 = avail[0];
            let b1 = avail[1];
            let fin = (b0 & 0x80) != 0;
            let rsv1 = (b0 & 0x40) != 0;
            let rsv2_3 = (b0 & 0x30) != 0;
            let opcode = b0 & 0x0f;
            let masked = (b1 & 0x80) != 0;
            let len7 = (b1 & 0x7f) as usize;

            if rsv2_3 {
                return Err(WsError::Protocol(ProtocolError::NonZeroReservedBits));
            }
            if masked {
                return Err(WsError::Protocol(ProtocolError::UnmaskedFrameFromClient));
            }

            let (header_len, payload_len) = match len7 {
                0..=125 => (2usize, len7),
                126 => {
                    if avail.len() < 4 {
                        return Ok(None);
                    }
                    let len = u16::from_be_bytes([avail[2], avail[3]]) as usize;
                    (4usize, len)
                }
                127 => {
                    if avail.len() < 10 {
                        return Ok(None);
                    }
                    let len = u64::from_be_bytes([
                        avail[2], avail[3], avail[4], avail[5], avail[6], avail[7], avail[8],
                        avail[9],
                    ]);
                    if len > MAX_MESSAGE_BYTES as u64 {
                        return Err(WsError::Capacity(
                            tokio_tungstenite::tungstenite::error::CapacityError::MessageTooLong {
                                size: len as usize,
                                max_size: MAX_MESSAGE_BYTES,
                            },
                        ));
                    }
                    (10usize, len as usize)
                }
                _ => unreachable!(),
            };

            if payload_len > MAX_MESSAGE_BYTES {
                return Err(WsError::Capacity(
                    tokio_tungstenite::tungstenite::error::CapacityError::MessageTooLong {
                        size: payload_len,
                        max_size: MAX_MESSAGE_BYTES,
                    },
                ));
            }

            if avail.len() < header_len + payload_len {
                return Ok(None);
            }

            let payload_start = self.read_pos + header_len;
            let payload_end = payload_start + payload_len;
            self.read_pos = payload_end;

            if (opcode & 0x08) != 0 {
                if !fin || payload_len > 125 || rsv1 {
                    return Err(WsError::Protocol(ProtocolError::FragmentedControlFrame));
                }
                let payload = self.read_buf[payload_start..payload_end].to_vec();
                self.compact_read_buf();
                return match opcode {
                    0x8 => {
                        self.closed = true;
                        if payload.len() == 1 {
                            return Err(WsError::Protocol(ProtocolError::InvalidCloseSequence));
                        }
                        let frame = if payload.len() >= 2 {
                            let code = CloseCode::from(u16::from_be_bytes([payload[0], payload[1]]));
                            let reason = std::str::from_utf8(&payload[2..])
                                .map_err(|_| WsError::Utf8("invalid UTF-8 in close reason".into()))?
                                .into();
                            Some(CloseFrame { code, reason })
                        } else {
                            None
                        };
                        Ok(Some(Message::Close(frame)))
                    }
                    0x9 => Ok(Some(Message::Ping(Bytes::from(payload)))),
                    0xA => Ok(Some(Message::Pong(Bytes::from(payload)))),
                    _ => Err(WsError::Protocol(ProtocolError::InvalidOpcode(opcode))),
                };
            }

            let raw_payload = match opcode {
                0x1 | 0x2 => {
                    if self.frag_opcode.is_some() {
                        return Err(WsError::Protocol(ProtocolError::ExpectedFragment(
                            tokio_tungstenite::tungstenite::protocol::frame::coding::Data::Continue,
                        )));
                    }
                    if rsv1 && !self.deflate_enabled {
                        return Err(WsError::Protocol(ProtocolError::NonZeroReservedBits));
                    }
                    if fin {
                        let data = if rsv1 {
                            let inflated = Self::inflate_payload(
                                &mut self.decompressor,
                                &mut self.inflate_scratch,
                                &self.read_buf[payload_start..payload_end],
                                self.server_no_context_takeover,
                                MAX_MESSAGE_BYTES,
                            )?;
                            self.compact_read_buf();
                            inflated
                        } else {
                            let data = self.read_buf[payload_start..payload_end].to_vec();
                            self.compact_read_buf();
                            data
                        };
                        return finish_data_message(opcode, data).map(Some);
                    }
                    self.frag_opcode = Some(opcode);
                    self.frag_compressed = rsv1;
                    self.frag_buf.clear();
                    self.frag_buf
                        .extend_from_slice(&self.read_buf[payload_start..payload_end]);
                    self.compact_read_buf();
                    continue;
                }
                0x0 => {
                    let Some(orig_opcode) = self.frag_opcode else {
                        return Err(WsError::Protocol(ProtocolError::UnexpectedContinueFrame));
                    };
                    if rsv1 {
                        return Err(WsError::Protocol(ProtocolError::NonZeroReservedBits));
                    }
                    if self.frag_buf.len() + payload_len > MAX_MESSAGE_BYTES {
                        return Err(WsError::Capacity(
                            tokio_tungstenite::tungstenite::error::CapacityError::MessageTooLong {
                                size: self.frag_buf.len() + payload_len,
                                max_size: MAX_MESSAGE_BYTES,
                            },
                        ));
                    }
                    self.frag_buf
                        .extend_from_slice(&self.read_buf[payload_start..payload_end]);
                    self.compact_read_buf();
                    if !fin {
                        continue;
                    }
                    self.frag_opcode = None;
                    let compressed = self.frag_compressed;
                    self.frag_compressed = false;
                    let assembled = std::mem::take(&mut self.frag_buf);
                    let data = if compressed {
                        Self::inflate_payload(
                            &mut self.decompressor,
                            &mut self.inflate_scratch,
                            &assembled,
                            self.server_no_context_takeover,
                            MAX_MESSAGE_BYTES,
                        )?
                    } else {
                        assembled
                    };
                    (orig_opcode, data)
                }
                _ => return Err(WsError::Protocol(ProtocolError::InvalidOpcode(opcode))),
            };

            return finish_data_message(raw_payload.0, raw_payload.1).map(Some);
        }
    }

    fn encode_client_frame(&mut self, msg: Message) -> Result<(), WsError> {
        let (opcode, payload_bytes): (u8, Vec<u8>) = match msg {
            Message::Text(text) => (0x1, text.as_bytes().to_vec()),
            Message::Binary(bytes) => (0x2, bytes.to_vec()),
            Message::Ping(bytes) => (0x9, bytes.to_vec()),
            Message::Pong(bytes) => (0xA, bytes.to_vec()),
            Message::Close(frame) => {
                let mut data = Vec::new();
                if let Some(frame) = frame {
                    let code: u16 = frame.code.into();
                    data.extend_from_slice(&code.to_be_bytes());
                    data.extend_from_slice(frame.reason.as_bytes());
                }
                (0x8, data)
            }
            Message::Frame(_) => {
                return Err(WsError::Protocol(ProtocolError::InvalidOpcode(0)));
            }
        };
        let len = payload_bytes.len();
        self.write_buf.push(0x80 | opcode);
        if len < 126 {
            self.write_buf.push(0x80 | (len as u8));
        } else if len <= u16::MAX as usize {
            self.write_buf.push(0x80 | 126);
            self.write_buf.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            self.write_buf.push(0x80 | 127);
            self.write_buf.extend_from_slice(&(len as u64).to_be_bytes());
        }
        let mut mask = [0u8; 4];
        rand::rng().fill_bytes(&mut mask);
        self.write_buf.extend_from_slice(&mask);
        let start = self.write_buf.len();
        self.write_buf.extend_from_slice(&payload_bytes);
        for (i, byte) in self.write_buf[start..].iter_mut().enumerate() {
            *byte ^= mask[i & 3];
        }
        Ok(())
    }
}

fn finish_data_message(opcode: u8, data: Vec<u8>) -> Result<Message, WsError> {
    match opcode {
        0x1 => {
            let text = String::from_utf8(data)
                .map_err(|_| WsError::Utf8("invalid UTF-8 in WebSocket text frame".into()))?;
            Ok(Message::Text(text.into()))
        }
        0x2 => Ok(Message::Binary(Bytes::from(data))),
        _ => Err(WsError::Protocol(ProtocolError::InvalidOpcode(opcode))),
    }
}

impl Stream for DeflateWebSocket {
    type Item = Result<Message, WsError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if this.closed {
            return Poll::Ready(None);
        }
        loop {
            match this.try_decode_message() {
                Ok(Some(msg)) => return Poll::Ready(Some(Ok(msg))),
                Ok(None) => {}
                Err(err) => {
                    this.closed = true;
                    return Poll::Ready(Some(Err(err)));
                }
            }

            let mut read_buf = ReadBuf::new(&mut this.read_chunk);
            match Pin::new(&mut this.io).poll_read(cx, &mut read_buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => {
                    this.closed = true;
                    return Poll::Ready(Some(Err(WsError::Io(err))));
                }
                Poll::Ready(Ok(())) => {
                    let filled = read_buf.filled();
                    if filled.is_empty() {
                        this.closed = true;
                        return Poll::Ready(None);
                    }
                    this.read_buf.extend_from_slice(filled);
                }
            }
        }
    }
}

impl Sink<Message> for DeflateWebSocket {
    type Error = WsError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_flush(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
        self.as_mut().get_mut().encode_client_frame(item)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.as_mut().get_mut();
        while this.write_pos < this.write_buf.len() {
            match Pin::new(&mut this.io).poll_write(cx, &this.write_buf[this.write_pos..]) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(WsError::Io(err))),
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(WsError::Io(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to write WebSocket frame",
                    ))));
                }
                Poll::Ready(Ok(n)) => this.write_pos += n,
            }
        }
        this.write_buf.clear();
        this.write_pos = 0;
        match Pin::new(&mut this.io).poll_flush(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(err)) => Poll::Ready(Err(WsError::Io(err))),
        }
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self.as_mut().poll_flush(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => {}
        }
        match Pin::new(&mut self.as_mut().get_mut().io).poll_shutdown(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(err)) => Poll::Ready(Err(WsError::Io(err))),
        }
    }
}

fn rustls_client_config() -> Arc<rustls::ClientConfig> {
    static CONFIG: std::sync::OnceLock<Arc<rustls::ClientConfig>> = std::sync::OnceLock::new();
    Arc::clone(CONFIG.get_or_init(|| {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("rustls default protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
        Arc::new(config)
    }))
}

fn expected_accept_key(client_key: &str) -> String {
    let mut input = Vec::with_capacity(client_key.len() + WS_GUID.len());
    input.extend_from_slice(client_key.as_bytes());
    input.extend_from_slice(WS_GUID.as_bytes());
    let digest = ring::digest::digest(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY, &input);
    base64::engine::general_purpose::STANDARD.encode(digest.as_ref())
}

fn format_host_header(host: &str, port: u16, default_port: u16) -> String {
    let bracketed = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    if port == default_port {
        bracketed
    } else {
        format!("{bracketed}:{port}")
    }
}

fn parse_deflate_extension(header_value: &str) -> (bool, bool) {
    for offer in header_value.split(',') {
        let mut parts = offer.split(';').map(str::trim);
        if parts
            .next()
            .is_some_and(|name| name.eq_ignore_ascii_case("permessage-deflate"))
        {
            let server_no_context_takeover =
                parts.any(|p| p.eq_ignore_ascii_case("server_no_context_takeover"));
            return (true, server_no_context_takeover);
        }
    }
    (false, false)
}

/// Connect to a WebSocket endpoint requesting RFC 7692 `permessage-deflate`
/// over [`ReadStamped<TcpStream>`] and return `(ws, receive_clock)`.
pub(crate) async fn connect_deflate_websocket(
    url_str: &str,
    extra_headers: &[(&str, &str)],
) -> Result<(DeflateWebSocket, ReceiveClock), WsError> {
    let parsed = url::Url::parse(url_str).map_err(|_| WsError::Url(UrlError::NoHostName))?;
    let scheme = parsed.scheme();
    let use_tls = match scheme {
        "wss" => true,
        "ws" => false,
        _ => return Err(WsError::Url(UrlError::UnsupportedUrlScheme)),
    };
    let host = parsed
        .host_str()
        .map(|h| h.trim_start_matches('[').trim_end_matches(']'))
        .ok_or(WsError::Url(UrlError::NoHostName))?
        .to_string();
    let default_port = if use_tls { 443 } else { 80 };
    let port = parsed.port().unwrap_or(default_port);

    let (stamped, clock) = connect_read_stamped_tcp(&host, port).await?;
    let mut io = if use_tls {
        let connector = TlsConnector::from(rustls_client_config());
        let server_name = ServerName::try_from(host.clone()).map_err(|err| {
            WsError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid TLS host {host:?}: {err}"),
            ))
        })?;
        let tls = connector.connect(server_name, stamped).await?;
        StampedIo::Tls(Box::new(tls))
    } else {
        StampedIo::Plain(stamped)
    };

    let mut path_and_query = parsed.path().to_string();
    if path_and_query.is_empty() {
        path_and_query.push('/');
    }
    if let Some(query) = parsed.query() {
        path_and_query.push('?');
        path_and_query.push_str(query);
    }
    let host_header = format_host_header(&host, port, default_port);

    let mut key_bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut key_bytes);
    let ws_key = base64::engine::general_purpose::STANDARD.encode(key_bytes);

    let mut req = format!(
        "GET {path_and_query} HTTP/1.1\r\n\
         Host: {host_header}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: {ws_key}\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Extensions: permessage-deflate\r\n"
    );
    for (name, value) in extra_headers {
        if name.is_empty()
            || name.contains(['\r', '\n', ':'])
            || value.contains(['\r', '\n'])
        {
            return Err(WsError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid WebSocket handshake header {name:?}"),
            )));
        }
        req.push_str(name);
        req.push_str(": ");
        req.push_str(value);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");

    io.write_all(req.as_bytes()).await?;
    io.flush().await?;

    let mut resp_buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    let header_end = loop {
        if let Some(pos) = resp_buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if resp_buf.len() >= MAX_HANDSHAKE_BYTES {
            return Err(WsError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "WebSocket handshake response headers exceeded limit",
            )));
        }
        let n = io.read(&mut tmp).await?;
        if n == 0 {
            return Err(WsError::Protocol(ProtocolError::HandshakeIncomplete));
        }
        resp_buf.extend_from_slice(&tmp[..n]);
    };

    let header_text = std::str::from_utf8(&resp_buf[..header_end])
        .map_err(|_| WsError::Utf8("non-UTF-8 WebSocket handshake response".into()))?;
    let mut lines = header_text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or(WsError::Protocol(ProtocolError::HandshakeIncomplete))?;
    if !(status_line == "HTTP/1.1 101"
        || status_line.starts_with("HTTP/1.1 101 ")
        || status_line == "HTTP/1.0 101"
        || status_line.starts_with("HTTP/1.0 101 "))
    {
        return Err(WsError::Io(io::Error::other(format!(
            "WebSocket upgrade rejected: {status_line}"
        ))));
    }

    let expected_accept = expected_accept_key(&ws_key);
    let mut accept_ok = false;
    let mut deflate_enabled = false;
    let mut server_no_context_takeover = false;

    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        if name.eq_ignore_ascii_case("sec-websocket-accept") {
            accept_ok = value == expected_accept;
        } else if name.eq_ignore_ascii_case("sec-websocket-extensions") {
            let (enabled, no_ctx) = parse_deflate_extension(value);
            if enabled {
                deflate_enabled = true;
                server_no_context_takeover = no_ctx;
            }
        }
    }

    if !accept_ok {
        return Err(WsError::Protocol(
            ProtocolError::InvalidHeader(
                tokio_tungstenite::tungstenite::http::header::SEC_WEBSOCKET_ACCEPT,
            ),
        ));
    }

    let trailing = resp_buf[header_end..].to_vec();
    let ws = DeflateWebSocket {
        io,
        read_buf: trailing,
        read_pos: 0,
        read_chunk: vec![0u8; WEBSOCKET_READ_BUFFER_BYTES],
        write_buf: Vec::with_capacity(512),
        write_pos: 0,
        frag_opcode: None,
        frag_compressed: false,
        frag_buf: Vec::new(),
        deflate_enabled,
        server_no_context_takeover,
        decompressor: Decompress::new(false),
        inflate_scratch: vec![0u8; INFLATE_SCRATCH_BYTES],
        closed: false,
    };
    Ok((ws, clock))
}

#[cfg(test)]
mod tests;
