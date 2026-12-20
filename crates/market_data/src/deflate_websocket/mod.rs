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

mod handshake;
#[cfg(test)]
mod tests;

pub(crate) use handshake::connect_deflate_websocket;

use crate::recorder_websocket::ReadStamped;
use flate2::{Decompress, FlushDecompress, Status};
use futures_util::{Sink, Stream};
use rand::RngCore as _;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::{
    Bytes, Error as WsError, Message,
    error::{CapacityError, ProtocolError},
    protocol::{CloseFrame, frame::coding::CloseCode},
};

const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const DEFLATE_TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];
/// 64 empty non-final stored blocks (`BFINAL=0, BTYPE=00, LEN=0, NLEN=0xffff`,
/// 320 bytes total — exceeding the 288-byte RFC 1951 dynamic Huffman header
/// upper bound). Consumes all bytes with 0 output iff the decompressor is
/// cleanly at a DEFLATE block boundary, without altering the LZ77 window.
const EMPTY_STORED_BLOCK_PROBE: [u8; 320] = {
    let mut buf = [0u8; 320];
    let mut i = 0;
    while i < 320 {
        buf[i + 3] = 0xff;
        buf[i + 4] = 0xff;
        i += 5;
    }
    buf
};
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

    fn inflate_chunk(
        decompressor: &mut Decompress,
        scratch: &mut [u8],
        chunk: &[u8],
        out: &mut Vec<u8>,
        max_bytes: usize,
    ) -> Result<(usize, bool), WsError> {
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
                    return Err(WsError::Capacity(CapacityError::MessageTooLong {
                        size: next_len,
                        max_size: max_bytes,
                    }));
                }
                out.extend_from_slice(&scratch[..produced]);
            }

            if status == Status::StreamEnd {
                return Ok((offset, true));
            }
            if offset >= chunk.len() && produced == 0 {
                return Ok((offset, false));
            }
            if consumed == 0 && produced == 0 {
                return Err(WsError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "permessage-deflate decompressor stalled before end of frame",
                )));
            }
        }
    }

    fn verify_block_boundary(
        decompressor: &mut Decompress,
        scratch: &mut [u8],
    ) -> Result<(), WsError> {
        let mut offset = 0usize;
        while offset < EMPTY_STORED_BLOCK_PROBE.len() {
            let before_in = decompressor.total_in();
            let before_out = decompressor.total_out();
            let status = decompressor
                .decompress(
                    &EMPTY_STORED_BLOCK_PROBE[offset..],
                    scratch,
                    FlushDecompress::Sync,
                )
                .map_err(|err| {
                    WsError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("truncated or malformed permessage-deflate stream: {err}"),
                    ))
                })?;
            let consumed = (decompressor.total_in() - before_in) as usize;
            let produced = (decompressor.total_out() - before_out) as usize;
            offset += consumed;
            if produced > 0 || status == Status::StreamEnd || consumed == 0 {
                return Err(WsError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "truncated or malformed permessage-deflate stream at block boundary",
                )));
            }
        }
        Ok(())
    }

    fn inflate_payload(
        decompressor: &mut Decompress,
        scratch: &mut [u8],
        compressed: &[u8],
        server_no_context_takeover: bool,
        max_bytes: usize,
    ) -> Result<Vec<u8>, WsError> {
        debug_assert!(!scratch.is_empty());
        if compressed.is_empty() {
            decompressor.reset(false);
            return Err(WsError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "permessage-deflate frame has empty compressed payload",
            )));
        }

        let result = (|| -> Result<Vec<u8>, WsError> {
            let mut out = Vec::with_capacity(compressed.len().saturating_mul(4).min(max_bytes));
            let (consumed, stream_ended) =
                Self::inflate_chunk(decompressor, scratch, compressed, &mut out, max_bytes)?;

            if stream_ended {
                if consumed != compressed.len() {
                    return Err(WsError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "permessage-deflate trailing bytes after BFINAL stream end ({} unconsumed)",
                            compressed.len() - consumed
                        ),
                    )));
                }
                decompressor.reset(false);
                return Ok(out);
            }

            let (tail_consumed, tail_ended) =
                Self::inflate_chunk(decompressor, scratch, &DEFLATE_TAIL, &mut out, max_bytes)?;
            if tail_ended || tail_consumed != DEFLATE_TAIL.len() {
                return Err(WsError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "truncated or malformed permessage-deflate stream in sync tail",
                )));
            }

            Self::verify_block_boundary(decompressor, scratch)?;

            if server_no_context_takeover {
                decompressor.reset(false);
            }
            Ok(out)
        })();

        if result.is_err() {
            decompressor.reset(false);
        }
        result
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
                return Err(WsError::Protocol(ProtocolError::MaskedFrameFromServer));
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
                        return Err(WsError::Capacity(CapacityError::MessageTooLong {
                            size: usize::try_from(len).unwrap_or(usize::MAX),
                            max_size: MAX_MESSAGE_BYTES,
                        }));
                    }
                    (10usize, len as usize)
                }
                _ => unreachable!(),
            };

            if payload_len > MAX_MESSAGE_BYTES {
                return Err(WsError::Capacity(CapacityError::MessageTooLong {
                    size: payload_len,
                    max_size: MAX_MESSAGE_BYTES,
                }));
            }

            if avail.len() < header_len + payload_len {
                return Ok(None);
            }

            let payload_start = self.read_pos + header_len;
            let payload_end = payload_start + payload_len;
            self.read_pos = payload_end;

            if (opcode & 0x08) != 0 {
                if rsv1 {
                    return Err(WsError::Protocol(ProtocolError::NonZeroReservedBits));
                }
                if !fin {
                    return Err(WsError::Protocol(ProtocolError::FragmentedControlFrame));
                }
                if payload_len > 125 {
                    return Err(WsError::Protocol(ProtocolError::ControlFrameTooBig));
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
                        return Err(WsError::Capacity(CapacityError::MessageTooLong {
                            size: self.frag_buf.len() + payload_len,
                            max_size: MAX_MESSAGE_BYTES,
                        }));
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
        if (opcode & 0x08) != 0 && len > 125 {
            return Err(WsError::Protocol(ProtocolError::ControlFrameTooBig));
        }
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
