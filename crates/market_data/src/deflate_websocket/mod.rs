//! RFC 6455 + RFC 7692 (`permessage-deflate`) WebSocket client over
//! [`ReadStamped<TcpStream>`], delegating framing and handshake to
//! [`monte_venues::deflate_websocket`].

#[cfg(test)]
mod tests;

use crate::recorder_websocket::{
    ReadStamped, ReceiveClock, WEBSOCKET_READ_BUFFER_BYTES, connect_read_stamped_tcp,
};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Error as WsError;

#[cfg(test)]
use flate2::{Decompress, Status};
#[cfg(test)]
use monte_venues::deflate_websocket::{DEFLATE_TAIL, INFLATE_SCRATCH_BYTES, MAX_MESSAGE_BYTES};
#[cfg(test)]
use std::io;
#[cfg(test)]
use tokio_tungstenite::tungstenite::{
    Bytes, Message,
    error::{CapacityError, ProtocolError},
    protocol::{CloseFrame, frame::coding::CloseCode},
};

pub(crate) type DeflateWebSocket =
    monte_venues::deflate_websocket::DeflateWebSocket<ReadStamped<TcpStream>>;

pub(crate) async fn connect_deflate_websocket(
    url_str: &str,
    extra_headers: &[(&str, &str)],
) -> Result<(DeflateWebSocket, ReceiveClock), WsError> {
    connect_deflate_websocket_with_timeout(
        url_str,
        extra_headers,
        monte_venues::deflate_websocket::DEFAULT_HANDSHAKE_TIMEOUT,
    )
    .await
}

pub(crate) async fn connect_deflate_websocket_with_timeout(
    url_str: &str,
    extra_headers: &[(&str, &str)],
    timeout: Duration,
) -> Result<(DeflateWebSocket, ReceiveClock), WsError> {
    monte_venues::deflate_websocket::connect_deflate_websocket_with(
        url_str,
        extra_headers,
        timeout,
        WEBSOCKET_READ_BUFFER_BYTES,
        |host, port| async move { connect_read_stamped_tcp(&host, port).await },
    )
    .await
}

#[cfg(test)]
pub(super) mod handshake {
    pub(super) use super::connect_deflate_websocket_with_timeout;
    pub(super) use monte_venues::deflate_websocket::handshake::{
        expected_accept_key, format_host_header, parse_deflate_extensions,
    };
}
