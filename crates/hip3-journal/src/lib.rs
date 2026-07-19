#![forbid(unsafe_code)]

mod queue;
mod writer;

use hip3_types::{FeedEvent, JournalRecord, JournalSource};
use serde::{de::DeserializeOwned, Serialize};
use std::io::{self, ErrorKind, Read};
use std::path::Path;
use thiserror::Error;

pub use queue::{JournalFrame, JournalQueue, QueueStats};
pub use writer::{JournalConfig, JournalError, JournalStats, JournalWriter};

pub const DEFAULT_MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// The append-log streams. Stream names are stable on-disk identifiers.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, serde::Deserialize)]
pub enum StreamId {
    Symbols,
    Mids,
    Contexts,
    Books,
    Trades,
    Status,
}

impl StreamId {
    pub const ALL: [Self; 6] = [Self::Symbols, Self::Mids, Self::Contexts, Self::Books, Self::Trades, Self::Status];

    pub const fn file_name(self) -> &'static str {
        match self {
            Self::Symbols => "feed-symbols.msgpack",
            Self::Mids => "feed-mids.msgpack",
            Self::Contexts => "feed-contexts.msgpack",
            Self::Books => "feed-books.msgpack",
            Self::Trades => "feed-trades.msgpack",
            Self::Status => "feed-status.msgpack",
        }
    }

    pub const fn stream_name(self) -> &'static str {
        match self {
            Self::Symbols => "feed-symbols",
            Self::Mids => "feed-mids",
            Self::Contexts => "feed-contexts",
            Self::Books => "feed-books",
            Self::Trades => "feed-trades",
            Self::Status => "feed-status",
        }
    }
}

impl From<JournalSource> for StreamId {
    fn from(source: JournalSource) -> Self {
        match source {
            JournalSource::Symbols => Self::Symbols,
            JournalSource::Mids => Self::Mids,
            JournalSource::Contexts => Self::Contexts,
            JournalSource::Books => Self::Books,
            JournalSource::Trades => Self::Trades,
            JournalSource::Status => Self::Status,
        }
    }
}

impl From<StreamId> for JournalSource {
    fn from(stream: StreamId) -> Self {
        match stream {
            StreamId::Symbols => Self::Symbols,
            StreamId::Mids => Self::Mids,
            StreamId::Contexts => Self::Contexts,
            StreamId::Books => Self::Books,
            StreamId::Trades => Self::Trades,
            StreamId::Status => Self::Status,
        }
    }
}
impl From<&FeedEvent> for StreamId {
    fn from(event: &FeedEvent) -> Self { JournalSource::for_event(event).into() }
}

#[derive(Debug, Error)]
pub enum EnqueueError {
    #[error("journal record serialization failed: {0}")]
    Serialize(#[source] rmp_serde::encode::Error),
    #[error("journal frame payload is {length} bytes, maximum is {maximum}")]
    FrameTooLarge { length: usize, maximum: usize },
    #[error("journal writer is shut down")]
    Closed,
}

/// Encodes one named MessagePack payload and validates its frame size.
pub fn encode_named<T: Serialize>(value: &T, maximum: usize) -> Result<Vec<u8>, EnqueueError> {
    let payload = rmp_serde::to_vec_named(value).map_err(EnqueueError::Serialize)?;
    if payload.is_empty() || payload.len() > maximum || payload.len() > u32::MAX as usize {
        return Err(EnqueueError::FrameTooLarge { length: payload.len(), maximum: maximum.min(u32::MAX as usize) });
    }
    Ok(payload)
}

/// Reads length-prefixed named MessagePack frames from a stream.
/// A truncated final header or payload is treated as a normal end of log.
pub struct FrameReader<R> {
    reader: R,
    maximum: usize,
}

impl<R> FrameReader<R> {
    pub fn new(reader: R) -> Self { Self { reader, maximum: DEFAULT_MAX_FRAME_LEN } }
    pub fn with_max_frame_len(reader: R, maximum: usize) -> Self { Self { reader, maximum: maximum.min(u32::MAX as usize) } }
    pub fn into_inner(self) -> R { self.reader }
}

impl<R: Read> FrameReader<R> {
    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, FrameReadError> {
        let mut header = [0u8; 4];
        let mut read_header = 0;
        while read_header < header.len() {
            match self.reader.read(&mut header[read_header..]) {
                Ok(0) => return Ok(None),
                Ok(count) => read_header += count,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(FrameReadError::Io(error)),
            }
        }
        let length = u32::from_be_bytes(header) as usize;
        if length == 0 || length > self.maximum || length > u32::MAX as usize {
            return Err(FrameReadError::InvalidLength { length, maximum: self.maximum });
        }
        let mut payload = vec![0u8; length];
        let mut offset = 0;
        while offset < length {
            match self.reader.read(&mut payload[offset..]) {
                Ok(0) => return Ok(None),
                Ok(count) => offset += count,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(FrameReadError::Io(error)),
            }
        }
        Ok(Some(payload))
    }

    pub fn frames(mut self) -> Result<Vec<Vec<u8>>, FrameReadError> {
        let mut frames = Vec::new();
        while let Some(frame) = self.next_frame()? { frames.push(frame); }
        Ok(frames)
    }

    pub fn records<T: DeserializeOwned>(mut self) -> Result<Vec<T>, FrameReadError> {
        let mut records = Vec::new();
        while let Some(frame) = self.next_frame()? {
            records.push(rmp_serde::from_slice(&frame).map_err(FrameReadError::Decode)?);
        }
        Ok(records)
    }
}

#[derive(Debug, Error)]
pub enum FrameReadError {
    #[error("journal frame I/O error: {0}")]
    Io(#[source] io::Error),
    #[error("impossible journal frame length {length} (maximum {maximum})")]
    InvalidLength { length: usize, maximum: usize },
    #[error("invalid MessagePack journal frame: {0}")]
    Decode(#[source] rmp_serde::decode::Error),
}

pub fn read_frames<R: Read>(reader: R) -> Result<Vec<Vec<u8>>, FrameReadError> { FrameReader::new(reader).frames() }
pub fn read_records<R: Read, T: DeserializeOwned>(reader: R) -> Result<Vec<T>, FrameReadError> { FrameReader::new(reader).records() }
pub fn read_frames_from_bytes(bytes: &[u8]) -> Result<Vec<Vec<u8>>, FrameReadError> { read_frames(bytes) }
pub fn read_records_from_path<T: DeserializeOwned>(path: impl AsRef<Path>) -> Result<Vec<T>, FrameReadError> {
    let file = std::fs::File::open(path).map_err(FrameReadError::Io)?;
    read_records(file)
}

// Kept private to prevent APIs from growing around credentials or private order data.
pub(crate) fn record_stream<T>(record: &JournalRecord<T>) -> StreamId { record.source.into() }
