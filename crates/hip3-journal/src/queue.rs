use crate::StreamId;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// A serialized journal payload waiting for the writer task.
#[derive(Debug)]
pub struct JournalFrame {
    pub stream: StreamId,
    pub payload: Vec<u8>,
}

impl JournalFrame {
    pub fn new(stream: StreamId, payload: Vec<u8>) -> Self {
        Self { stream, payload }
    }
}

/// The result of a non-blocking queue insertion.
///
/// `Overflowed` means the new frame was accepted and the oldest queued frame
/// was evicted. `Closed` means the frame was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueuePushOutcome {
    Enqueued,
    Overflowed,
    Closed,
}

impl QueuePushOutcome {
    pub fn accepted(self) -> bool {
        matches!(self, Self::Enqueued | Self::Overflowed)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub len: usize,
    pub capacity: usize,
    pub dropped: u64,
    pub closed: bool,
}

struct Inner {
    frames: VecDeque<JournalFrame>,
}

/// A bounded, non-blocking queue. If full, the oldest frame is discarded.
pub struct JournalQueue {
    capacity: usize,
    inner: Mutex<Inner>,
    dropped: AtomicU64,
    closed: AtomicBool,
    notify: Notify,
}

impl JournalQueue {
    pub fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity: capacity.max(1),
            inner: Mutex::new(Inner { frames: VecDeque::with_capacity(capacity.max(1)) }),
            dropped: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            notify: Notify::new(),
        })
    }

    pub fn with_capacity(capacity: usize) -> Arc<Self> { Self::new(capacity) }

    pub fn capacity(&self) -> usize { self.capacity }
    /// Enqueues without waiting for the writer and reports whether an older
    /// frame had to be evicted.
    pub fn try_push_outcome(&self, frame: JournalFrame) -> QueuePushOutcome {
        if self.closed.load(Ordering::Acquire) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return QueuePushOutcome::Closed;
        }
        let mut inner = self.inner.lock().expect("journal queue mutex poisoned");
        if self.closed.load(Ordering::Acquire) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return QueuePushOutcome::Closed;
        }
        let outcome = if inner.frames.len() == self.capacity {
            inner.frames.pop_front();
            self.dropped.fetch_add(1, Ordering::Relaxed);
            QueuePushOutcome::Overflowed
        } else {
            QueuePushOutcome::Enqueued
        };
        inner.frames.push_back(frame);
        drop(inner);
        self.notify.notify_one();
        outcome
    }

    /// Compatibility wrapper retaining the historical boolean API.
    pub fn try_push(&self, frame: JournalFrame) -> bool {
        self.try_push_outcome(frame).accepted()
    }

    pub(crate) fn pop(&self) -> Option<JournalFrame> {
        self.inner.lock().expect("journal queue mutex poisoned").frames.pop_front()
    }

    pub(crate) async fn wait_for_item(&self) {
        self.notify.notified().await;
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub fn is_closed(&self) -> bool { self.closed.load(Ordering::Acquire) }

    pub fn stats(&self) -> QueueStats {
        let len = self.inner.lock().expect("journal queue mutex poisoned").frames.len();
        QueueStats { len, capacity: self.capacity, dropped: self.dropped.load(Ordering::Relaxed), closed: self.is_closed() }
    }
}
