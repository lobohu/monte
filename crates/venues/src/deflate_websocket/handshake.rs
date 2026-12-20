//! Generic RFC 6455 + RFC 7692 (`permessage-deflate`) client WebSocket
//! handshake over any `AsyncRead + AsyncWrite + Unpin` transport.

use super::{DeflateWebSocket, INFLATE_SCRATCH_BYTES, WsIo};
use std::future::Future;
use tokio::net::TcpStream;
use base64::Engine as _;
use flate2::Decompress;
use rand::RngCore as _;
use rustls::pki_types::ServerName;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::TlsConnector;
use zeroize::Zeroizing;
use tokio_tungstenite::tungstenite::{
    Error as WsError,
    error::{ProtocolError, UrlError},
    http::header,
};

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_HANDSHAKE_BYTES: usize = 64 * 1024;
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_READ_BUFFER_BYTES: usize = 64 * 1024;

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

pub fn expected_accept_key(client_key: &str) -> String {
    let mut input = Vec::with_capacity(client_key.len() + WS_GUID.len());
    input.extend_from_slice(client_key.as_bytes());
    input.extend_from_slice(WS_GUID.as_bytes());
    let digest = ring::digest::digest(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY, &input);
    base64::engine::general_purpose::STANDARD.encode(digest.as_ref())
}

pub fn format_host_header(host: &str, port: u16, default_port: u16) -> String {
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

fn is_http_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn validate_extra_headers(extra_headers: &[(&str, &str)]) -> Result<(), WsError> {
    for &(name, value) in extra_headers {
        if name.is_empty() || !name.bytes().all(is_http_tchar) {
            return Err(WsError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid WebSocket handshake header name {name:?}"),
            )));
        }
        if value
            .bytes()
            .any(|b| b == b'\r' || b == b'\n' || b == 0 || (b < 0x20 && b != b'\t') || b == 0x7f)
        {
            return Err(WsError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid WebSocket handshake header value for {name:?}"),
            )));
        }
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "host"
                | "upgrade"
                | "connection"
                | "sec-websocket-key"
                | "sec-websocket-version"
                | "sec-websocket-extensions"
        ) {
            return Err(WsError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("extra WebSocket header {name:?} conflicts with mandatory handshake header"),
            )));
        }
    }
    Ok(())
}

fn header_has_token(value: &str, expected: &str) -> bool {
    value
        .split(',')
        .any(|tok| tok.trim().eq_ignore_ascii_case(expected))
}

fn parse_window_bits(raw: &str) -> Result<u8, WsError> {
    let unquoted = if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        &raw[1..raw.len() - 1]
    } else {
        raw
    };
    if unquoted.is_empty()
        || (unquoted.len() > 1 && unquoted.starts_with('0'))
        || !unquoted.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(WsError::Protocol(ProtocolError::InvalidHeader(
            header::SEC_WEBSOCKET_EXTENSIONS,
        )));
    }
    let bits: u8 = unquoted.parse().map_err(|_| {
        WsError::Protocol(ProtocolError::InvalidHeader(
            header::SEC_WEBSOCKET_EXTENSIONS,
        ))
    })?;
    if !(8..=15).contains(&bits) {
        return Err(WsError::Protocol(ProtocolError::InvalidHeader(
            header::SEC_WEBSOCKET_EXTENSIONS,
        )));
    }
    Ok(bits)
}

/// Strictly validate `Sec-WebSocket-Extensions` response header values against
/// our single offer `permessage-deflate` (RFC 6455 §4.1 & RFC 7692 §7.1).
pub fn parse_deflate_extensions(header_values: &[String]) -> Result<(bool, bool), WsError> {
    if header_values.is_empty() {
        return Ok((false, false));
    }
    let mut deflate_seen = false;
    let mut server_no_context_takeover = false;

    for header_value in header_values {
        if header_value.trim().is_empty() {
            return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                header::SEC_WEBSOCKET_EXTENSIONS,
            )));
        }
        for offer in header_value.split(',') {
            let offer = offer.trim();
            if offer.is_empty() {
                return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                    header::SEC_WEBSOCKET_EXTENSIONS,
                )));
            }
            let mut parts = offer.split(';').map(str::trim);
            let ext_name = parts.next().unwrap_or("");
            if !ext_name.eq_ignore_ascii_case("permessage-deflate") || deflate_seen {
                return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                    header::SEC_WEBSOCKET_EXTENSIONS,
                )));
            }
            deflate_seen = true;

            let mut seen_server_no_ctx = false;
            let mut seen_client_no_ctx = false;
            let mut seen_server_max_bits = false;

            for param in parts {
                if param.is_empty() {
                    return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                        header::SEC_WEBSOCKET_EXTENSIONS,
                    )));
                }
                let (name, val) = match param.split_once('=') {
                    Some((k, v)) => (k.trim(), Some(v.trim())),
                    None => (param, None),
                };
                if name.eq_ignore_ascii_case("server_no_context_takeover") {
                    if val.is_some() || seen_server_no_ctx {
                        return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                            header::SEC_WEBSOCKET_EXTENSIONS,
                        )));
                    }
                    seen_server_no_ctx = true;
                    server_no_context_takeover = true;
                } else if name.eq_ignore_ascii_case("client_no_context_takeover") {
                    if val.is_some() || seen_client_no_ctx {
                        return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                            header::SEC_WEBSOCKET_EXTENSIONS,
                        )));
                    }
                    seen_client_no_ctx = true;
                } else if name.eq_ignore_ascii_case("server_max_window_bits") {
                    if seen_server_max_bits {
                        return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                            header::SEC_WEBSOCKET_EXTENSIONS,
                        )));
                    }
                    let raw = val.ok_or_else(|| {
                        WsError::Protocol(ProtocolError::InvalidHeader(
                            header::SEC_WEBSOCKET_EXTENSIONS,
                        ))
                    })?;
                    let _bits = parse_window_bits(raw)?;
                    seen_server_max_bits = true;
                } else {
                    // Reject client_max_window_bits (we did not offer it) and any unknown param.
                    return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                        header::SEC_WEBSOCKET_EXTENSIONS,
                    )));
                }
            }
        }
    }

    Ok((deflate_seen, server_no_context_takeover))
}

/// Connect to a WebSocket endpoint requesting RFC 7692 `permessage-deflate`
/// over a plain `TcpStream` with `TCP_NODELAY`.
pub async fn connect_deflate_websocket(
    url_str: &str,
    extra_headers: &[(&str, &str)],
) -> Result<DeflateWebSocket<TcpStream>, WsError> {
    connect_deflate_websocket_with_timeout(url_str, extra_headers, DEFAULT_HANDSHAKE_TIMEOUT).await
}

/// Like [`connect_deflate_websocket`], with an explicit handshake timeout.
pub async fn connect_deflate_websocket_with_timeout(
    url_str: &str,
    extra_headers: &[(&str, &str)],
    timeout: Duration,
) -> Result<DeflateWebSocket<TcpStream>, WsError> {
    let (ws, ()) = connect_deflate_websocket_with(
        url_str,
        extra_headers,
        timeout,
        DEFAULT_READ_BUFFER_BYTES,
        |host, port| async move {
            let stream = TcpStream::connect((host.as_str(), port)).await?;
            stream.set_nodelay(true)?;
            Ok((stream, ()))
        },
    )
    .await?;
    Ok(ws)
}

/// Connect to a WebSocket endpoint requesting RFC 7692 `permessage-deflate`
/// using a caller-supplied TCP transport factory (e.g. `ReadStamped<TcpStream>`).
pub async fn connect_deflate_websocket_with<S, C, F, Fut>(
    url_str: &str,
    extra_headers: &[(&str, &str)],
    timeout: Duration,
    read_buffer_bytes: usize,
    connect_tcp: F,
) -> Result<(DeflateWebSocket<S>, C), WsError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    F: FnOnce(String, u16) -> Fut,
    Fut: Future<Output = io::Result<(S, C)>>,
{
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
    if host.is_empty() {
        return Err(WsError::Url(UrlError::NoHostName));
    }
    // Validate caller headers before opening TCP/TLS connections.
    validate_extra_headers(extra_headers)?;

    let default_port = if use_tls { 443 } else { 80 };
    let port = parsed.port().unwrap_or(default_port);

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

    let mut req = Zeroizing::new(format!(
        "GET {path_and_query} HTTP/1.1\r\n\
         Host: {host_header}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: {ws_key}\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Extensions: permessage-deflate\r\n"
    ));
    for (name, value) in extra_headers {
        req.push_str(name);
        req.push_str(": ");
        req.push_str(value);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");

    let handshake = async {
        let (stamped, clock) = connect_tcp(host.clone(), port).await?;
        let mut io = if use_tls {
            let connector = TlsConnector::from(rustls_client_config());
            let server_name = ServerName::try_from(host.clone()).map_err(|err| {
                WsError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid TLS host {host:?}: {err}"),
                ))
            })?;
            let tls = connector.connect(server_name, stamped).await?;
            WsIo::Tls(Box::new(tls))
        } else {
            WsIo::Plain(stamped)
        };

        io.write_all(req.as_bytes()).await?;
        io.flush().await?;

        let mut resp_buf = Vec::with_capacity(1024);
        let mut tmp = [0u8; 1024];
        let header_end = loop {
            if let Some(pos) = resp_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let end = pos + 4;
                if end > MAX_HANDSHAKE_BYTES {
                    return Err(WsError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "WebSocket handshake response headers exceeded limit",
                    )));
                }
                break end;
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
        let Some(rest) = status_line.strip_prefix("HTTP/1.1 ") else {
            return Err(WsError::Protocol(ProtocolError::WrongHttpVersion));
        };
        let status_code = rest.split_ascii_whitespace().next().unwrap_or("");
        if status_code != "101" {
            return Err(WsError::Io(io::Error::other(format!(
                "WebSocket upgrade rejected: {status_line}"
            ))));
        }

        let expected_accept = expected_accept_key(&ws_key);
        let mut upgrade_ok = false;
        let mut connection_ok = false;
        let mut accept_count = 0usize;
        let mut accept_ok = false;
        let mut ext_headers = Vec::new();

        for line in lines {
            if line.is_empty() {
                continue;
            }
            let Some((name, value)) = line.split_once(':') else {
                return Err(WsError::Protocol(ProtocolError::HandshakeIncomplete));
            };
            let name = name.trim();
            if name.is_empty() {
                return Err(WsError::Protocol(ProtocolError::HandshakeIncomplete));
            }
            let value = value.trim();
            if name.eq_ignore_ascii_case("upgrade") {
                if header_has_token(value, "websocket") {
                    upgrade_ok = true;
                }
            } else if name.eq_ignore_ascii_case("connection") {
                if header_has_token(value, "upgrade") {
                    connection_ok = true;
                }
            } else if name.eq_ignore_ascii_case("sec-websocket-accept") {
                accept_count += 1;
                accept_ok = value == expected_accept;
            } else if name.eq_ignore_ascii_case("sec-websocket-extensions") {
                ext_headers.push(value.to_string());
            } else if name.eq_ignore_ascii_case("sec-websocket-protocol") {
                return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                    header::SEC_WEBSOCKET_PROTOCOL,
                )));
            }
        }

        if !upgrade_ok {
            return Err(WsError::Protocol(
                ProtocolError::MissingUpgradeWebSocketHeader,
            ));
        }
        if !connection_ok {
            return Err(WsError::Protocol(
                ProtocolError::MissingConnectionUpgradeHeader,
            ));
        }
        if accept_count == 0 {
            return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                header::SEC_WEBSOCKET_ACCEPT,
            )));
        }
        if accept_count > 1 {
            return Err(WsError::Protocol(ProtocolError::InvalidHeader(
                header::SEC_WEBSOCKET_ACCEPT,
            )));
        }
        if !accept_ok {
            return Err(WsError::Protocol(
                ProtocolError::SecWebSocketAcceptKeyMismatch,
            ));
        }
        let (deflate_enabled, server_no_context_takeover) =
            parse_deflate_extensions(&ext_headers)?;

        let trailing = resp_buf[header_end..].to_vec();
        let ws = DeflateWebSocket {
            io,
            read_buf: trailing,
            read_pos: 0,
            read_chunk: vec![0u8; read_buffer_bytes],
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
    };

    match tokio::time::timeout(timeout, handshake).await {
        Ok(res) => res,
        Err(_) => Err(WsError::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("WebSocket handshake timed out after {timeout:?}"),
        ))),
    }
}
