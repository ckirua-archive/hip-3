//! Length-prefixed named MessagePack framing for feed transports.
//!
//! A frame is encoded as a four-byte unsigned big-endian payload length,
//! followed by the named MessagePack payload. [`DEFAULT_MAX_FRAME_LEN`] is
//! deliberately finite so a peer cannot cause an unbounded allocation merely
//! by sending a large length prefix. Callers that need a different bound can
//! use the `*_with_max` helpers, subject to the `u32` wire-format limit.

use serde::{de::DeserializeOwned, Serialize};
use std::io::{self, ErrorKind};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum payload accepted by the default frame helpers (64 MiB).
pub const DEFAULT_MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// Default inbound TCP request frame bound for feed servers (1 MiB).
pub const DEFAULT_TCP_MAX_READ_FRAME_BYTES: usize = 1024 * 1024;

/// Default outbound TCP event frame bound for feed writers (4 MiB).
pub const DEFAULT_TCP_MAX_WRITE_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Alias for [`DEFAULT_MAX_FRAME_LEN`] for callers that prefer a shorter name.
pub const MAX_FRAME_LEN: usize = DEFAULT_MAX_FRAME_LEN;

const LENGTH_PREFIX_LEN: usize = std::mem::size_of::<u32>();
const WIRE_MAX_FRAME_LEN: usize = u32::MAX as usize;

/// Default batch size before a hot-path writer flushes the TCP stream.
pub const DEFAULT_FLUSH_FRAME_COUNT: u32 = 16;
/// Default time budget before a hot-path writer flushes the TCP stream.
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(2);
/// Default byte budget before a hot-path writer flushes the TCP stream.
pub const DEFAULT_FLUSH_BYTE_BUDGET: usize = 64 * 1024;

/// Tracks buffered frame writes for batched [`AsyncWrite::flush`] calls.
#[derive(Clone, Debug)]
pub struct FrameWriteBatch {
    frames_since_flush: u32,
    bytes_since_flush: usize,
    last_flush: Instant,
    flush_frame_count: u32,
    flush_interval: Duration,
    flush_byte_budget: usize,
}

impl Default for FrameWriteBatch {
    fn default() -> Self { Self::new() }
}

impl FrameWriteBatch {
    pub fn new() -> Self {
        Self {
            frames_since_flush: 0,
            bytes_since_flush: 0,
            last_flush: Instant::now(),
            flush_frame_count: DEFAULT_FLUSH_FRAME_COUNT,
            flush_interval: DEFAULT_FLUSH_INTERVAL,
            flush_byte_budget: DEFAULT_FLUSH_BYTE_BUDGET,
        }
    }

    pub fn with_limits(
        flush_frame_count: u32,
        flush_interval: Duration,
        flush_byte_budget: usize,
    ) -> Self {
        Self {
            flush_frame_count: flush_frame_count.max(1),
            flush_interval,
            flush_byte_budget: flush_byte_budget.max(1),
            ..Self::new()
        }
    }

    pub fn should_flush(&self, force: bool) -> bool {
        force
            || self.frames_since_flush >= self.flush_frame_count
            || self.bytes_since_flush >= self.flush_byte_budget
            || self.last_flush.elapsed() >= self.flush_interval
    }

    pub fn record_frame(&mut self, frame_bytes: usize) {
        self.frames_since_flush = self.frames_since_flush.saturating_add(1);
        self.bytes_since_flush = self.bytes_since_flush.saturating_add(frame_bytes);
    }

    pub fn reset(&mut self) {
        self.frames_since_flush = 0;
        self.bytes_since_flush = 0;
        self.last_flush = Instant::now();
    }
}

/// Errors produced while encoding, decoding, or transporting a frame.
#[derive(Debug, Error)]
pub enum FrameError {
    /// The underlying asynchronous stream failed.
    #[error("frame I/O failed: {0}")]
    Io(#[source] io::Error),
    /// A value could not be serialized as named MessagePack.
    #[error("MessagePack encoding failed: {0}")]
    Encode(#[source] rmp_serde::encode::Error),
    /// A MessagePack payload could not be deserialized into the requested type.
    #[error("MessagePack decoding failed: {0}")]
    Decode(#[source] rmp_serde::decode::Error),
    /// The payload length exceeds the configured maximum.
    #[error("frame payload is {length} bytes, maximum is {maximum}")]
    FrameTooLarge { length: usize, maximum: usize },
    /// A frame length is not valid on this wire.
    #[error("invalid frame payload length {length} (maximum is {maximum})")]
    InvalidLength { length: usize, maximum: usize },
    /// The stream ended after only part of a header or payload was received.
    #[error("unexpected end of stream: expected {expected} bytes, received {actual}")]
    UnexpectedEof { expected: usize, actual: usize },
}

impl From<io::Error> for FrameError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Encodes a payload with the default maximum into one complete wire frame.
pub fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, FrameError> {
    encode_frame_with_max(payload, DEFAULT_MAX_FRAME_LEN)
}

/// Encodes a payload with a caller-supplied maximum into one complete wire frame.
///
/// The length is validated before the frame buffer is allocated. A zero-length
/// payload is rejected because named MessagePack values always have a payload.
pub fn encode_frame_with_max(payload: &[u8], maximum: usize) -> Result<Vec<u8>, FrameError> {
    validate_payload_len(payload.len(), maximum)?;
    let mut frame = Vec::with_capacity(LENGTH_PREFIX_LEN + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Serializes a value as named MessagePack and returns one complete wire frame.
pub fn encode_named<T: Serialize>(value: &T) -> Result<Vec<u8>, FrameError> {
    encode_named_with_max(value, DEFAULT_MAX_FRAME_LEN)
}

/// Serializes a value as named MessagePack with a caller-supplied frame maximum.
pub fn encode_named_with_max<T: Serialize>(value: &T, maximum: usize) -> Result<Vec<u8>, FrameError> {
    let payload = rmp_serde::to_vec_named(value).map_err(FrameError::Encode)?;
    encode_frame_with_max(&payload, maximum)
}

/// Deserializes a named MessagePack payload into a value.
///
/// This function accepts the payload only, not its four-byte wire prefix. Use
/// [`read_named`] or [`read_named_with_max`] when reading directly from a stream.
pub fn decode_named<T: DeserializeOwned>(payload: &[u8]) -> Result<T, FrameError> {
    rmp_serde::from_slice(payload).map_err(FrameError::Decode)
}

/// Short alias for [`encode_named`].
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, FrameError> {
    encode_named(value)
}

/// Short alias for [`decode_named`].
pub fn decode<T: DeserializeOwned>(payload: &[u8]) -> Result<T, FrameError> {
    decode_named(payload)
}

/// Reads one payload from a stream using [`DEFAULT_MAX_FRAME_LEN`].
///
/// `Ok(None)` means clean EOF before the next frame's header. EOF after any
/// header or payload byte is reported as [`FrameError::UnexpectedEof`].
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<Vec<u8>>, FrameError> {
    read_frame_with_max(reader, DEFAULT_MAX_FRAME_LEN).await
}

/// Reads one length-prefixed payload, rejecting its length before allocation.
pub async fn read_frame_with_max<R: AsyncRead + Unpin>(reader: &mut R, maximum: usize) -> Result<Option<Vec<u8>>, FrameError> {
    let mut header = [0u8; LENGTH_PREFIX_LEN];
    let header_bytes = read_some(reader, &mut header).await?;
    if header_bytes == 0 {
        return Ok(None);
    }
    if header_bytes != header.len() {
        return Err(FrameError::UnexpectedEof { expected: header.len(), actual: header_bytes });
    }

    let length = u32::from_be_bytes(header) as usize;
    validate_payload_len(length, maximum)?;

    let mut payload = vec![0u8; length];
    let payload_bytes = read_some(reader, &mut payload).await?;
    if payload_bytes != length {
        return Err(FrameError::UnexpectedEof { expected: length, actual: payload_bytes });
    }
    Ok(Some(payload))
}

/// Reads and deserializes one named MessagePack value from a stream.
pub async fn read_named<R, T>(reader: &mut R) -> Result<Option<T>, FrameError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    read_named_with_max(reader, DEFAULT_MAX_FRAME_LEN).await
}

/// Reads and deserializes one named MessagePack value with a frame maximum.
pub async fn read_named_with_max<R, T>(reader: &mut R, maximum: usize) -> Result<Option<T>, FrameError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    read_frame_with_max(reader, maximum)
        .await?
        .map(|payload| decode_named(&payload))
        .transpose()
}

/// Writes one payload without flushing the stream.
///
/// Returns the number of wire bytes written for batch flush accounting.
pub async fn write_frame_body<W: AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
    maximum: usize,
) -> Result<usize, FrameError> {
    validate_payload_len(payload.len(), maximum)?;
    writer.write_all(&(payload.len() as u32).to_be_bytes()).await?;
    writer.write_all(payload).await?;
    Ok(LENGTH_PREFIX_LEN.saturating_add(payload.len()))
}

/// Flushes the stream when the batch budget is exhausted or `force` is set.
pub async fn flush_frame_batch<W: AsyncWrite + Unpin>(
    writer: &mut W,
    batch: &mut FrameWriteBatch,
    force: bool,
) -> Result<(), FrameError> {
    if batch.should_flush(force) {
        writer.flush().await?;
        batch.reset();
    }
    Ok(())
}

/// Writes one payload, records it in `batch`, and flushes when the batch budget
/// is exhausted. Use this on high-throughput client writer loops.
pub async fn write_frame_batched<W: AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
    maximum: usize,
    batch: &mut FrameWriteBatch,
) -> Result<(), FrameError> {
    let frame_bytes = write_frame_body(writer, payload, maximum).await?;
    batch.record_frame(frame_bytes);
    flush_frame_batch(writer, batch, false).await
}

/// Writes one payload and flushes the stream after the complete frame is sent.
pub async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, payload: &[u8]) -> Result<(), FrameError> {
    write_frame_with_max(writer, payload, DEFAULT_MAX_FRAME_LEN).await
}

/// Writes one payload with a caller-supplied maximum and flushes the stream.
///
/// The payload length is checked before any bytes are written.
pub async fn write_frame_with_max<W: AsyncWrite + Unpin>(writer: &mut W, payload: &[u8], maximum: usize) -> Result<(), FrameError> {
    write_frame_body(writer, payload, maximum).await?;
    writer.flush().await?;
    Ok(())
}

/// Serializes and writes one named MessagePack value, then flushes the stream.
pub async fn write_named<W, T>(writer: &mut W, value: &T) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    write_named_with_max(writer, value, DEFAULT_MAX_FRAME_LEN).await
}

/// Serializes and writes one named MessagePack value with a frame maximum.
pub async fn write_named_with_max<W, T>(writer: &mut W, value: &T, maximum: usize) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let payload = rmp_serde::to_vec_named(value).map_err(FrameError::Encode)?;
    write_frame_with_max(writer, &payload, maximum).await
}

fn validate_payload_len(length: usize, maximum: usize) -> Result<(), FrameError> {
    let maximum = maximum.min(WIRE_MAX_FRAME_LEN);
    if length == 0 {
        return Err(FrameError::InvalidLength { length, maximum });
    }
    if length > maximum {
        return Err(FrameError::FrameTooLarge { length, maximum });
    }
    Ok(())
}

/// Fills `buffer`, preserving the number of bytes read so a partial EOF can be
/// reported precisely. Tokio streams normally do not return `Interrupted`, but
/// retrying it keeps the helper correct for custom `AsyncRead` implementations.
async fn read_some<R: AsyncRead + Unpin>(reader: &mut R, buffer: &mut [u8]) -> Result<usize, FrameError> {
    let mut offset = 0;
    while offset < buffer.len() {
        match reader.read(&mut buffer[offset..]).await {
            Ok(0) => break,
            Ok(bytes) => offset += bytes,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(FrameError::Io(error)),
        }
    }
    Ok(offset)
}
