use crate::{encode_named, record_stream, EnqueueError, JournalFrame, JournalQueue, StreamId, DEFAULT_MAX_FRAME_LEN};
use hip3_types::{FeedEvent, JournalRecord};
use serde::Serialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::io::ErrorKind;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::fs::{self, File, OpenOptions};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

#[derive(Clone, Debug)]
pub struct JournalConfig {
    pub queue_capacity: usize,
    pub flush_interval: Duration,
    pub flush_bytes: usize,
    pub max_frame_len: usize,
}

impl Default for JournalConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 16_384,
            flush_interval: Duration::from_millis(250),
            flush_bytes: 1024 * 1024,
            max_frame_len: DEFAULT_MAX_FRAME_LEN,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JournalStats {
    pub enqueued: u64,
    pub written: u64,
    pub dropped: u64,
    pub write_errors: u64,
}

struct Counters {
    enqueued: AtomicU64,
    written: AtomicU64,
    dropped: AtomicU64,
    write_errors: AtomicU64,
}

impl Counters {
    fn snapshot(&self, queue: &JournalQueue) -> JournalStats {
        JournalStats {
            enqueued: self.enqueued.load(Ordering::Relaxed),
            written: self.written.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed).saturating_add(queue.stats().dropped),
            write_errors: self.write_errors.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Error)]
pub enum JournalError {
    #[error("journal I/O error: {0}")]
    Io(#[source] std::io::Error),
    #[error("journal writer task failed: {0}")]
    Join(#[source] tokio::task::JoinError),
    #[error("journal writer is shut down")]
    Closed,
}

impl From<std::io::Error> for JournalError {
    fn from(error: std::io::Error) -> Self { Self::Io(error) }
}

enum Command {
    Flush(oneshot::Sender<Result<(), std::io::Error>>),
    Sync(oneshot::Sender<Result<(), std::io::Error>>),
}

/// Asynchronous append-only persistence for public, normalized feed records.
pub struct JournalWriter {
    root: PathBuf,
    config: JournalConfig,
    queue: Arc<JournalQueue>,
    counters: Arc<Counters>,
    commands: mpsc::UnboundedSender<Command>,
    handle: Option<JoinHandle<Result<(), JournalError>>>,
}

impl JournalWriter {
    pub async fn open(root: impl AsRef<Path>) -> Result<Self, JournalError> {
        Self::open_with_config(root, JournalConfig::default()).await
    }

    pub async fn open_with_config(root: impl AsRef<Path>, mut config: JournalConfig) -> Result<Self, JournalError> {
        config.queue_capacity = config.queue_capacity.max(1);
        config.flush_bytes = config.flush_bytes.max(1);
        config.max_frame_len = config.max_frame_len.clamp(1, u32::MAX as usize);
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(day_path(&root, utc_day(SystemTime::now()))).await?;
        let queue = JournalQueue::new(config.queue_capacity);
        let counters = Arc::new(Counters {
            enqueued: AtomicU64::new(0),
            written: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
        });
        let first_error = Arc::new(Mutex::new(None));
        let (commands, command_rx) = mpsc::unbounded_channel();
        let task_queue = Arc::clone(&queue);
        let task_counters = Arc::clone(&counters);
        let task_first_error = Arc::clone(&first_error);
        let task_root = root.clone();
        let task_config = config.clone();
        let handle = tokio::spawn(async move {
            run_writer(task_root, task_config, task_queue, task_counters, task_first_error, command_rx).await
        });
        Ok(Self { root, config, queue, counters, commands, handle: Some(handle) })
    }

    pub fn root(&self) -> &Path { &self.root }
    pub fn config(&self) -> &JournalConfig { &self.config }
    pub fn queue(&self) -> &Arc<JournalQueue> { &self.queue }
    pub fn stats(&self) -> JournalStats { self.counters.snapshot(&self.queue) }

    /// Serializes and enqueues without waiting for disk I/O.
    pub fn try_enqueue<T: Serialize>(&self, record: JournalRecord<T>) -> Result<bool, EnqueueError> {
        let stream = record_stream(&record);
        let payload = encode_named(&record, self.config.max_frame_len)?;
        let accepted = self.queue.try_push(JournalFrame::new(stream, payload));
        if accepted {
            self.counters.enqueued.fetch_add(1, Ordering::Relaxed);
        }
        if accepted { Ok(true) } else { Err(EnqueueError::Closed) }
    }

    pub fn enqueue<T: Serialize>(&self, record: JournalRecord<T>) -> Result<bool, EnqueueError> { self.try_enqueue(record) }

    pub fn try_enqueue_event(&self, event: FeedEvent) -> Result<bool, EnqueueError> {
        self.try_enqueue(JournalRecord::from_event(event))
    }

    /// Requests an immediate userspace-buffer flush and waits for its completion.
    pub async fn flush(&self) -> Result<(), JournalError> {
        let (sender, receiver) = oneshot::channel();
        self.commands.send(Command::Flush(sender)).map_err(|_| JournalError::Closed)?;
        receiver.await.map_err(|_| JournalError::Closed)?.map_err(JournalError::Io)
    }

    /// Flushes userspace buffers and synchronizes every active append file.
    /// Replay consumers must call this before treating newly appended frames
    /// as eligible for durable replay.
    pub async fn sync(&self) -> Result<(), JournalError> {
        let (sender, receiver) = oneshot::channel();
        self.commands.send(Command::Sync(sender)).map_err(|_| JournalError::Closed)?;
        receiver.await.map_err(|_| JournalError::Closed)?.map_err(JournalError::Io)
    }

    /// Closes the queue, drains all accepted frames, flushes files, and joins the writer.
    pub async fn shutdown(mut self) -> Result<JournalStats, JournalError> {
        self.queue.close();
        let handle = self.handle.take().ok_or(JournalError::Closed)?;
        let result = handle.await.map_err(JournalError::Join)?;
        result?;
        Ok(self.stats())
    }
}

impl Drop for JournalWriter {
    fn drop(&mut self) {
        self.queue.close();
        if let Some(handle) = self.handle.take() { handle.abort(); }
    }
}

async fn run_writer(
    root: PathBuf,
    config: JournalConfig,
    queue: Arc<JournalQueue>,
    counters: Arc<Counters>,
    first_error: Arc<Mutex<Option<String>>>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) -> Result<(), JournalError> {
    let mut files: HashMap<StreamId, BufWriter<File>> = HashMap::new();
    let mut day = utc_day(SystemTime::now());
    let mut buffered_bytes = 0usize;
    let interval_duration = if config.flush_interval.is_zero() { Duration::from_millis(1) } else { config.flush_interval };
    let mut interval = tokio::time::interval(interval_duration);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        while let Some(frame) = queue.pop() {
            let current_day = utc_day(SystemTime::now());
            if current_day != day {
                if let Err(error) = flush_files(&mut files).await {
                    record_error(&counters, &first_error, error);
                }
                files.clear();
                day = current_day;
                if let Err(error) = fs::create_dir_all(day_path(&root, day)).await {
                    record_error(&counters, &first_error, error);
                }
                buffered_bytes = 0;
            }
            match append_frame(&root, day, &mut files, frame).await {
                Ok(bytes) => {
                    buffered_bytes = buffered_bytes.saturating_add(bytes);
                    counters.written.fetch_add(1, Ordering::Relaxed);
                }
                Err(error) => record_error(&counters, &first_error, error),
            }
            if buffered_bytes >= config.flush_bytes {
                if let Err(error) = flush_files(&mut files).await { record_error(&counters, &first_error, error); }
                buffered_bytes = 0;
            }
        }

        if queue.is_closed() {
            if let Err(error) = flush_files(&mut files).await { record_error(&counters, &first_error, error); }
            return match first_error.lock().expect("journal error mutex poisoned").clone() {
                Some(error) => Err(JournalError::Io(std::io::Error::other(error))),
                None => Ok(()),
            };
        }

        tokio::select! {
            Some(command) = commands.recv() => match command {
                Command::Flush(reply) => {
                    let result = flush_files(&mut files).await;
                    if let Err(error) = &result {
                        record_error(&counters, &first_error, std::io::Error::new(error.kind(), error.to_string()));
                    }
                    let _ = reply.send(result);
                    buffered_bytes = 0;
                }
                Command::Sync(reply) => {
                    let result = sync_files(&mut files).await;
                    if let Err(error) = &result {
                        record_error(&counters, &first_error, std::io::Error::new(error.kind(), error.to_string()));
                    }
                    let _ = reply.send(result);
                    buffered_bytes = 0;
                }
            },
            _ = interval.tick() => {
                if let Err(error) = flush_files(&mut files).await { record_error(&counters, &first_error, error); }
                buffered_bytes = 0;
            },
            _ = queue.wait_for_item() => {}
        }
    }
}

async fn append_frame(
    root: &Path,
    day: u32,
    files: &mut HashMap<StreamId, BufWriter<File>>,
    frame: JournalFrame,
) -> Result<usize, std::io::Error> {
    let writer = match files.entry(frame.stream) {
        std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::hash_map::Entry::Vacant(entry) => {
            let path = day_path(root, day).join(frame.stream.file_name());
            let file = OpenOptions::new().create(true).append(true).open(path).await?;
            entry.insert(BufWriter::new(file))
        }
    };
    let length = u32::try_from(frame.payload.len())
        .map_err(|_| std::io::Error::new(ErrorKind::InvalidData, "journal frame exceeds u32 length"))?;
    writer.write_all(&length.to_be_bytes()).await?;
    writer.write_all(&frame.payload).await?;
    Ok(4 + frame.payload.len())
}
async fn flush_files(files: &mut HashMap<StreamId, BufWriter<File>>) -> Result<(), std::io::Error> {
    let mut first = None;
    for writer in files.values_mut() {
        if let Err(error) = writer.flush().await { if first.is_none() { first = Some(error); } }
    }
    match first { Some(error) => Err(error), None => Ok(()) }
}

async fn sync_files(files: &mut HashMap<StreamId, BufWriter<File>>) -> Result<(), std::io::Error> {
    flush_files(files).await?;
    let mut first = None;
    for writer in files.values_mut() {
        if let Err(error) = writer.get_ref().sync_data().await {
            if first.is_none() {
                first = Some(error);
            }
        }
    }
    match first {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn record_error(counters: &Counters, first_error: &Mutex<Option<String>>, error: std::io::Error) {
    counters.write_errors.fetch_add(1, Ordering::Relaxed);
    let mut first = first_error.lock().expect("journal error mutex poisoned");
    if first.is_none() { *first = Some(error.to_string()); }
}

fn day_path(root: &Path, day: u32) -> PathBuf { root.join(format_day(day)) }

fn utc_day(now: SystemTime) -> u32 {
    now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs().saturating_div(86_400) as u32
}

fn format_day(day: u32) -> String {
    // Civil date conversion from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = day as i64 + 719_468;
    let era = if z >= 0 { z / 146_097 } else { (z - 146_096) / 146_097 };
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    format!("{year:04}-{m:02}-{d:02}")
}
