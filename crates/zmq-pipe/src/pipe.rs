//! A pipe's two ends and the waiting between them.

use std::fmt;
use std::future;
use std::mem;
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::sync::atomic::{self, AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use atomic_waker::AtomicWaker;

use crate::queue;

/// How many messages a pipe holds before the writer must wait.
///
/// Made from a number of messages, zero for no limit as in libzmq:
/// `Hwm::from(4)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Hwm {
    /// No limit, like a libzmq HWM of zero.
    #[default]
    Unlimited,
    /// At most this many queued messages.
    Messages(NonZeroUsize),
}

impl From<usize> for Hwm {
    fn from(messages: usize) -> Self {
        NonZeroUsize::new(messages).map_or(Self::Unlimited, Self::Messages)
    }
}

/// Creates a pipe.
pub fn pipe<T>(hwm: Hwm) -> (Writer<T>, Reader<T>) {
    let (producer, consumer) = queue::queue();
    let hwm = limit(hwm);
    let shared = Arc::new(Shared {
        hwm: AtomicU64::new(hwm.unwrap_or(UNLIMITED)),
        ..Shared::default()
    });
    shared
        .progress
        .lwm
        .store(low_water_mark(hwm), Ordering::Relaxed);
    let writer = Writer {
        sender: Sender::Queue(producer),
        shared: shared.clone(),
        written: 0,
        peer_read: 0,
        wake_owed: false,
        hwm,
        seen: 0,
    };
    let reader = Reader {
        receiver: Receiver::Queue(consumer),
        shared,
        read: 0,
    };
    (writer, reader)
}

/// How many items the reader takes between waking a waiting writer, from
/// the high-water mark, as libzmq's `pipe_t::compute_lwm`. [`UNLIMITED`]
/// for never.
fn low_water_mark(hwm: Option<u64>) -> u64 {
    hwm.map_or(UNLIMITED, |hwm| hwm.div_ceil(2))
}

/// Creates a pipe that holds only the latest item, like libzmq's
/// `ypipe_conflate`: each send replaces whatever the reader has not taken
/// yet, so the writer never waits.
pub fn pipe_conflated<T>() -> (Writer<T>, Reader<T>) {
    let latest = Arc::new(Mutex::new(None));
    let shared = Arc::new(Shared::default());
    let writer = Writer {
        sender: Sender::Latest(latest.clone()),
        shared: shared.clone(),
        written: 0,
        peer_read: 0,
        wake_owed: false,
        hwm: None,
        seen: 0,
    };
    let reader = Reader {
        receiver: Receiver::Latest(latest),
        shared,
        read: 0,
    };
    (writer, reader)
}

/// Where a writer puts items: a queue, or a slot for the latest one.
#[derive(Debug)]
enum Sender<T> {
    Queue(queue::Producer<T>),
    Latest(Arc<Mutex<Option<T>>>),
}

#[derive(Debug)]
enum Receiver<T> {
    Queue(queue::Consumer<T>),
    Latest(Arc<Mutex<Option<T>>>),
}

/// The most items a pipe holds, or `None` for no limit.
fn limit(hwm: Hwm) -> Option<u64> {
    match hwm {
        Hwm::Unlimited => None,
        Hwm::Messages(n) => Some(n.get() as u64),
    }
}

/// `Shared::hwm` for no limit: a limit is never zero.
const UNLIMITED: u64 = 0;

/// Ignores poisoning: the slot is only ever replaced or taken whole, so a
/// panic while holding the lock cannot leave it half updated.
fn lock<T>(slot: &Mutex<Option<T>>) -> MutexGuard<'_, Option<T>> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

/// State both ends see. Each hot field gets its own cache line, so the
/// reader's per-message writes to `read` and the wakers do not drag one line
/// back and forth between the two cores (false sharing).
#[derive(Debug, Default)]
struct Shared {
    progress: CachePadded<Progress>,
    /// What the writer looks at on every send: [`READER_CLOSED`], set by
    /// the reader before it goes away, and above it a count of the
    /// changes to `hwm`, so the writer knows to load that again.
    writer_notice: AtomicU64,
    /// Set by the writer before it goes away.
    writer_closed: AtomicBool,
    /// Items the writer sent in all, stored once as it goes away.
    final_written: AtomicU64,
    /// The high-water mark, [`UNLIMITED`] for none. Changed only by
    /// [`Writer::set_hwm`] and [`Reader::set_hwm`]; the writer caches it
    /// and loads it again when `writer_notice` changes.
    hwm: AtomicU64,
    /// What each end has set, which `hwm` is the sum of.
    marks: Mutex<Marks>,
    reader: CachePadded<ReaderWait>,
    writer_waker: CachePadded<AtomicWaker>,
}

impl Shared {
    fn hwm(&self) -> Option<u64> {
        match self.hwm.load(Ordering::Acquire) {
            UNLIMITED => None,
            hwm => Some(hwm),
        }
    }

    /// Records what one end sets and stores the mark that makes: the two
    /// ends' added together, as libzmq sums the marks of an inproc
    /// connection's two sockets, or the one's if only one has set any.
    fn set_hwm(&self, set: impl FnOnce(&mut Marks)) {
        let mut marks = self.marks.lock().unwrap_or_else(PoisonError::into_inner);
        set(&mut marks);
        let hwm = match (marks.writer, marks.reader) {
            (Some(Hwm::Messages(a)), Some(Hwm::Messages(b))) => {
                Hwm::Messages(a.saturating_add(b.get()))
            }
            (Some(_), Some(_)) => Hwm::Unlimited,
            (Some(hwm), None) | (None, Some(hwm)) => hwm,
            (None, None) => return,
        };
        let hwm = limit(hwm);
        self.hwm.store(hwm.unwrap_or(UNLIMITED), Ordering::Release);
        self.progress
            .lwm
            .store(low_water_mark(hwm), Ordering::Release);
        self.writer_notice.fetch_add(HWM_CHANGED, Ordering::Release);
    }
}

/// In `Shared::writer_notice`: the reader is gone.
const READER_CLOSED: u64 = 1;
/// Added to `Shared::writer_notice` by each change to the mark.
const HWM_CHANGED: u64 = 2;

/// The reader's line: it stores `read` on every receive, and loads `lwm`
/// there without touching a line the writer keeps.
#[derive(Debug, Default)]
struct Progress {
    /// Items the reader has taken, for the writer's high-water mark check.
    read: AtomicU64,
    /// How many items the reader takes between waking a waiting writer,
    /// [`UNLIMITED`] for never. Follows `Shared::hwm`.
    lwm: AtomicU64,
}

/// What each end of a pipe has set its high-water mark to, if anything.
#[derive(Debug, Default)]
struct Marks {
    writer: Option<Hwm>,
    reader: Option<Hwm>,
}

/// How a waiting reader is woken. One line: a conflated pipe's writer reads
/// `waiting` on every send, and touches `waker` only when that is set.
#[derive(Debug, Default)]
struct ReaderWait {
    /// Raised by a conflated pipe's reader about to wait, so the writer
    /// wakes it only then. A queue marks the slot the reader waits on as
    /// sleeping instead.
    waiting: AtomicBool,
    waker: AtomicWaker,
}

/// Aligns `T` to its own cache line. 128 octets covers Apple silicon's line
/// and x86-64's adjacent-line prefetcher, as crossbeam does.
#[repr(align(128))]
#[derive(Debug, Default)]
struct CachePadded<T>(T);

impl<T> Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

/// The sending end of a pipe.
#[derive(Debug)]
pub struct Writer<T> {
    sender: Sender<T>,
    shared: Arc<Shared>,
    written: u64,
    /// The reader's progress as last loaded from `Shared::read`. It only
    /// lags the truth, so it can make the pipe look full but never let the
    /// writer exceed the high-water mark.
    peer_read: u64,
    hwm: Option<u64>,
    /// `Shared::writer_notice` as last loaded.
    seen: u64,
    /// Whether a waiting reader has yet to be woken for an item sent by
    /// [`try_send_unflushed`](Self::try_send_unflushed).
    wake_owed: bool,
}

/// The receiving end of a pipe.
#[derive(Debug)]
pub struct Reader<T> {
    receiver: Receiver<T>,
    shared: Arc<Shared>,
    read: u64,
}

/// Why [`Writer::try_send`] did not queue the item, which it hands back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The pipe is at its high-water mark.
    Full(T),
    /// The reader is gone.
    Closed(T),
}

/// The reader is gone; the item is handed back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Closed<T>(pub T);

/// The reader is gone, so no item will ever be queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaderGone;

/// Why [`Reader::try_recv`] returned nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvError {
    /// Nothing is queued yet.
    Empty,
    /// The writer is gone and everything it sent has been received.
    Closed,
}

/// Why [`Reader::recv_timeout`] returned nothing, as std's
/// `mpsc::RecvTimeoutError`, though named `Closed` like the other pipe
/// errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvTimeoutError {
    /// Nothing arrived in time.
    Timeout,
    /// The writer is gone and everything it sent has been received.
    Closed,
}

impl<T> Writer<T> {
    /// Sets what this end adds to the high-water mark, as libzmq's
    /// `pipe_t::set_hwms` does when `ZMQ_SNDHWM` or `ZMQ_RCVHWM` changes.
    /// The pipe's mark becomes this plus what the reader has set, if
    /// anything, in place of the one it was made with. A lower mark keeps
    /// what is queued: the pipe is full until the reader has taken enough.
    /// A conflated pipe has no mark to set.
    pub fn set_hwm(&mut self, hwm: Hwm) {
        if matches!(self.sender, Sender::Latest(_)) {
            return;
        }
        self.shared.set_hwm(|marks| marks.writer = Some(hwm));
        self.shared.writer_waker.wake();
    }

    /// Queues `item` if the pipe is below its high-water mark.
    pub fn try_send(&mut self, item: T) -> Result<(), TrySendError<T>> {
        if self.notice() {
            return Err(TrySendError::Closed(item));
        }
        if self.is_full() {
            return Err(TrySendError::Full(item));
        }
        self.push(item);
        Ok(())
    }

    /// Queues `item` whatever the high-water mark, for items that must
    /// never be dropped, such as a subscriber's subscriptions. Later items
    /// still wait for the pipe to drop below the mark.
    pub fn force_send(&mut self, item: T) -> Result<(), Closed<T>> {
        if self.is_closed() {
            return Err(Closed(item));
        }
        self.push(item);
        Ok(())
    }

    /// As [`try_send`](Self::try_send), leaving a waiting reader asleep
    /// until [`flush`](Self::flush), so that a batch of items wakes it
    /// once, as libzmq's `ypipe_t` shows its reader nothing until flushed.
    /// A reader that is not waiting takes the item at once.
    pub fn try_send_unflushed(&mut self, item: T) -> Result<(), TrySendError<T>> {
        if self.notice() {
            return Err(TrySendError::Closed(item));
        }
        if self.is_full() {
            return Err(TrySendError::Full(item));
        }
        self.wake_owed |= self.publish(item);
        Ok(())
    }

    /// Wakes the reader if it waits for an item sent by
    /// [`try_send_unflushed`](Self::try_send_unflushed).
    pub fn flush(&mut self) {
        if mem::take(&mut self.wake_owed) {
            self.shared.reader.waker.wake();
        }
    }

    fn push(&mut self, item: T) {
        if self.publish(item) || mem::take(&mut self.wake_owed) {
            self.shared.reader.waker.wake();
        }
    }

    /// Queues `item`. Returns whether the reader waits for it.
    fn publish(&mut self, item: T) -> bool {
        let reader_waiting = match &mut self.sender {
            Sender::Queue(producer) => producer.push(item),
            Sender::Latest(latest) => {
                // The item replaced is dropped after the lock is released,
                // so the reader never waits on a free.
                let _replaced = lock(latest).replace(item);
                // Pairs with the fence in `Reader::poll_recv`: either the
                // reader's last check sees this item, or this load sees its
                // flag.
                atomic::fence(Ordering::SeqCst);
                self.shared.reader.waiting.load(Ordering::Relaxed)
                    && self.shared.reader.waiting.swap(false, Ordering::Acquire)
            }
        };
        self.written += 1;
        reader_waiting
    }

    /// Ready once an item can be queued, or with `ReaderGone` once the
    /// reader is gone.
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ReaderGone>> {
        if let Poll::Ready(ready) = self.ready() {
            return Poll::Ready(ready);
        }
        // Register, then check again so a read in between is not missed.
        self.shared.writer_waker.register(cx.waker());
        self.ready()
    }

    /// Queues `item`, blocking the thread while the pipe is full.
    pub fn send_blocking(&mut self, mut item: T) -> Result<(), Closed<T>> {
        loop {
            if block_on_poll(|cx| self.poll_ready(cx)).is_err() {
                return Err(Closed(item));
            }
            match self.try_send(item) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(rejected)) => item = rejected,
                Err(TrySendError::Closed(rejected)) => return Err(Closed(rejected)),
            }
        }
    }

    /// Ready once the reader is gone, so a writer can stop waiting for room
    /// it will never get. Useful when the pipe is never full.
    pub fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.is_closed() {
            return Poll::Ready(());
        }
        // Register, then check again so a drop in between is not missed.
        self.shared.writer_waker.register(cx.waker());
        if self.is_closed() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// Whether the reader is gone.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.writer_notice.load(Ordering::Acquire) & READER_CLOSED != 0
    }

    /// Whether the reader is gone, as [`is_closed`](Self::is_closed), from
    /// a load that also tells of a mark changed since the last: the one
    /// load a send makes of anything the reader's end writes.
    fn notice(&mut self) -> bool {
        let notice = self.shared.writer_notice.load(Ordering::Acquire);
        if notice != self.seen {
            self.seen = notice;
            self.hwm = self.shared.hwm();
        }
        notice & READER_CLOSED != 0
    }

    /// Checks the high-water mark against the reader's progress as last
    /// heard, and looks again only when that makes the pipe full. As in
    /// libzmq, whose reader tells the writer how far it has got once in
    /// every low-water mark of items (`_peers_msgs_read`), progress
    /// counts only up to the last such point: a full pipe has room again
    /// once the reader has taken half the mark, not one item. It also
    /// keeps the writer from pulling the reader's cache line across
    /// cores on every send.
    #[inline]
    fn is_full(&mut self) -> bool {
        let Some(hwm) = self.hwm else {
            return false;
        };
        if self.written - self.peer_read < hwm {
            return false;
        }
        self.is_full_as_heard_now(hwm)
    }

    /// The rest of [`is_full`](Self::is_full), once the progress last
    /// heard makes the pipe full. Out of line, so that a send with room
    /// pays for no call.
    #[inline(never)]
    fn is_full_as_heard_now(&mut self, hwm: u64) -> bool {
        self.peer_read = self.heard(hwm);
        if self.written - self.peer_read < hwm {
            return false;
        }
        // Full unless the mark has changed since `notice` last looked.
        self.notice();
        let Some(hwm) = self.hwm else {
            return false;
        };
        self.peer_read = self.heard(hwm);
        self.written - self.peer_read >= hwm
    }

    /// How many items the reader had taken when it last passed a
    /// low-water mark's worth, for a high-water mark of `hwm`.
    fn heard(&self, hwm: u64) -> u64 {
        let read = self.shared.progress.read.load(Ordering::Acquire);
        read - read % low_water_mark(Some(hwm))
    }

    /// How many items libzmq would say are queued, for its
    /// `ZMQ_EVENT_PIPES_STATS`: those sent, less those the reader had
    /// taken when it last passed a low-water mark's worth, as libzmq's
    /// `_msgs_written - _peers_msgs_read`, which a reader brings up to
    /// date that often. Without a high-water mark it never does, and
    /// this is every item ever sent.
    #[must_use]
    pub fn backlog(&self) -> u64 {
        let heard = self.shared.hwm().map_or(0, |hwm| self.heard(hwm));
        self.written.saturating_sub(heard)
    }

    /// As [`poll_ready`](Self::poll_ready), registering no waker: `Pending`
    /// means the pipe is full now.
    pub fn ready(&mut self) -> Poll<Result<(), ReaderGone>> {
        if self.notice() {
            Poll::Ready(Err(ReaderGone))
        } else if self.is_full() {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
}

impl<T> Drop for Writer<T> {
    fn drop(&mut self) {
        self.shared
            .final_written
            .store(self.written, Ordering::Relaxed);
        self.shared.writer_closed.store(true, Ordering::Release);
        self.shared.reader.waker.wake();
    }
}

impl<T> Reader<T> {
    /// Sets what this end adds to the high-water mark, as
    /// [`Writer::set_hwm`] does from the other, and wakes a writer waiting
    /// for room.
    pub fn set_hwm(&mut self, hwm: Hwm) {
        if matches!(self.receiver, Receiver::Latest(_)) {
            return;
        }
        self.shared.set_hwm(|marks| marks.reader = Some(hwm));
        self.shared.writer_waker.wake();
    }

    /// Takes the next item if one is queued.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        self.take(false)
    }

    /// Takes the next item. With `sleep`, finding none tells the writer to
    /// wake the registered waker on its next send.
    fn take(&mut self, sleep: bool) -> Result<T, TryRecvError> {
        let item = match &mut self.receiver {
            Receiver::Queue(consumer) => match consumer.pop(sleep) {
                Some(item) => item,
                // Loaded after the miss: once closed, everything the writer
                // sent is published, so a second look is final.
                None if self.shared.writer_closed.load(Ordering::Acquire) => {
                    consumer.pop(false).ok_or(TryRecvError::Closed)?
                }
                None => return Err(TryRecvError::Empty),
            },
            Receiver::Latest(latest) => {
                // Loaded first: once closed, the last item is already stored.
                let closed = self.shared.writer_closed.load(Ordering::Acquire);
                match lock(latest).take() {
                    Some(item) => item,
                    None if closed => return Err(TryRecvError::Closed),
                    None => return Err(TryRecvError::Empty),
                }
            }
        };
        self.read += 1;
        self.shared
            .progress
            .read
            .store(self.read, Ordering::Release);
        // Loaded each time: a mark lowered since would otherwise leave a
        // full writer waiting for a wake too far off.
        let lwm = self.shared.progress.lwm.load(Ordering::Acquire);
        if lwm != UNLIMITED && self.read.is_multiple_of(lwm) {
            self.shared.writer_waker.wake();
        }
        Ok(item)
    }

    /// The next item, or `None` once the writer is gone and the pipe drained.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        if let Poll::Ready(item) = self.ready(false) {
            return Poll::Ready(item);
        }
        // Register and tell the writer we are waiting, then check again so
        // a send in between is not missed.
        self.shared.reader.waker.register(cx.waker());
        if let Receiver::Latest(_) = self.receiver {
            self.shared.reader.waiting.store(true, Ordering::Release);
            atomic::fence(Ordering::SeqCst);
        }
        self.ready(true)
    }

    /// Whether the writer is gone. Items it sent may still be queued.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.writer_closed.load(Ordering::Acquire)
    }

    /// Whether nothing is queued now. The writer may add more at any time
    /// unless it [is gone](Self::is_closed).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.receiver {
            Receiver::Queue(consumer) => consumer.is_empty(),
            Receiver::Latest(latest) => lock(latest).is_none(),
        }
    }

    /// Whether the writer is gone and every item it sent has been taken,
    /// found without taking one.
    #[must_use]
    pub fn is_drained(&self) -> bool {
        // Acquire pairs with the writer's release, publishing its count.
        if !self.is_closed() {
            return false;
        }
        match &self.receiver {
            Receiver::Queue(_) => self.read == self.shared.final_written.load(Ordering::Relaxed),
            Receiver::Latest(latest) => lock(latest).is_none(),
        }
    }

    /// Ready once the writer is gone, even if items are still queued.
    pub fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.is_closed() {
            return Poll::Ready(());
        }
        // Register, then check again so a drop in between is not missed.
        self.shared.reader.waker.register(cx.waker());
        if self.is_closed() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// The next item, waiting while the pipe is empty.
    pub async fn recv(&mut self) -> Option<T> {
        future::poll_fn(|cx| self.poll_recv(cx)).await
    }

    /// The next item, blocking the thread while the pipe is empty.
    pub fn recv_blocking(&mut self) -> Option<T> {
        block_on_poll(|cx| self.poll_recv(cx))
    }

    /// The next item, blocking the thread for at most `timeout` while the
    /// pipe is empty.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        match block_on_poll_until(Instant::now().checked_add(timeout), |cx| self.poll_recv(cx)) {
            Some(Some(item)) => Ok(item),
            Some(None) => Err(RecvTimeoutError::Closed),
            None => Err(RecvTimeoutError::Timeout),
        }
    }

    fn ready(&mut self, sleep: bool) -> Poll<Option<T>> {
        match self.take(sleep) {
            Ok(item) => Poll::Ready(Some(item)),
            Err(TryRecvError::Closed) => Poll::Ready(None),
            Err(TryRecvError::Empty) => Poll::Pending,
        }
    }
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        self.shared
            .writer_notice
            .fetch_or(READER_CLOSED, Ordering::Release);
        self.shared.writer_waker.wake();
    }
}

/// Polls until ready, parking the thread in between.
fn block_on_poll<R>(poll: impl FnMut(&mut Context<'_>) -> Poll<R>) -> R {
    block_on_poll_until(None, poll).expect("no deadline")
}

/// Polls until ready or until `deadline`, parking the thread in between.
/// `None` once a poll at or after the deadline is still pending; a `None`
/// deadline waits forever.
fn block_on_poll_until<R>(
    deadline: Option<Instant>,
    mut poll: impl FnMut(&mut Context<'_>) -> Poll<R>,
) -> Option<R> {
    struct Unpark(Thread);

    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    // One waker per thread: a fresh one per call is allocated here and,
    // once the peer's wake drops the last reference, freed on the peer's
    // thread, a cross-thread free per item that glibc handles badly.
    thread_local! {
        static WAKER: Waker = Waker::from(Arc::new(Unpark(thread::current())));
    }
    // Borrowed, not cloned: a clone and its drop are two atomic operations
    // on every call.
    let mut run = |waker: &Waker| {
        let mut cx = Context::from_waker(waker);
        loop {
            if let Poll::Ready(output) = poll(&mut cx) {
                return Some(output);
            }
            // Spurious wakeups are harmless: the loop polls again.
            match deadline {
                None => thread::park(),
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return None;
                    }
                    thread::park_timeout(deadline - now);
                }
            }
        }
    };
    match WAKER.try_with(|waker| run(waker)) {
        Ok(output) => output,
        Err(_) => run(&Waker::from(Arc::new(Unpark(thread::current())))),
    }
}

impl fmt::Display for TryRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "pipe is empty",
            Self::Closed => "pipe is closed",
        })
    }
}

impl std::error::Error for TryRecvError {}

impl fmt::Display for RecvTimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Timeout => "timed out waiting on the pipe",
            Self::Closed => "pipe is closed",
        })
    }
}

impl std::error::Error for RecvTimeoutError {}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full(_) => "pipe is full",
            Self::Closed(_) => "pipe is closed",
        })
    }
}

impl<T: fmt::Debug> std::error::Error for TrySendError<T> {}

impl<T> fmt::Display for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("pipe is closed")
    }
}

impl<T: fmt::Debug> std::error::Error for Closed<T> {}

impl fmt::Display for ReaderGone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("pipe is closed")
    }
}

impl std::error::Error for ReaderGone {}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    fn hwm(n: usize) -> Hwm {
        Hwm::Messages(NonZeroUsize::new(n).unwrap())
    }

    #[test]
    fn a_mark_is_made_from_a_number_with_zero_for_no_limit() {
        assert_eq!(Hwm::from(0), Hwm::Unlimited);
        assert_eq!(Hwm::from(4), hwm(4));
    }

    /// A waker that counts how often it was woken.
    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn counting_waker() -> (Arc<Count>, Waker) {
        let count = Arc::new(Count::default());
        (count.clone(), Waker::from(count))
    }

    fn wakes(count: &Count) -> usize {
        count.0.load(Ordering::SeqCst)
    }

    #[test]
    fn a_backlog_counts_from_the_last_low_water_mark_the_reader_passed() {
        // A mark of 4 has a low-water mark of 2.
        let (mut writer, mut reader) = pipe(hwm(4));
        assert_eq!(writer.backlog(), 0);
        for item in 0..3 {
            writer.try_send(item).unwrap();
        }
        assert_eq!(writer.backlog(), 3);
        reader.try_recv().unwrap();
        assert_eq!(writer.backlog(), 3, "one taken is not yet told");
        reader.try_recv().unwrap();
        assert_eq!(writer.backlog(), 1);
        reader.try_recv().unwrap();
        assert_eq!(writer.backlog(), 1);
    }

    #[test]
    fn a_backlog_without_a_mark_counts_everything_ever_sent() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        for item in 0..3 {
            writer.try_send(item).unwrap();
            reader.try_recv().unwrap();
        }
        assert_eq!(writer.backlog(), 3);
    }

    #[test]
    fn a_forced_send_goes_past_the_high_water_mark() {
        let (mut writer, mut reader) = pipe(hwm(1));
        writer.try_send(1).unwrap();
        assert_eq!(writer.force_send(2), Ok(()));
        assert_eq!(writer.try_send(3), Err(TrySendError::Full(3)));
        assert_eq!(reader.try_recv(), Ok(1));
        assert_eq!(
            writer.try_send(3),
            Err(TrySendError::Full(3)),
            "still at the mark"
        );
        assert_eq!(reader.try_recv(), Ok(2));
        assert_eq!(writer.try_send(3), Ok(()));
        drop(reader);
        assert_eq!(writer.force_send(4), Err(Closed(4)));
    }

    #[test]
    fn a_conflated_pipe_keeps_only_the_latest_item() {
        let (mut writer, mut reader) = pipe_conflated();
        for i in 0..100 {
            writer.try_send(i).unwrap();
        }
        assert_eq!(reader.try_recv(), Ok(99));
        assert_eq!(reader.try_recv(), Err(TryRecvError::Empty));
        writer.try_send(100).unwrap();
        assert_eq!(reader.try_recv(), Ok(100));
    }

    #[test]
    fn a_conflated_pipe_delivers_its_last_item_after_the_writer_drops() {
        let (mut writer, mut reader) = pipe_conflated();
        writer.try_send(1).unwrap();
        drop(writer);
        assert!(reader.is_closed());
        assert_eq!(reader.try_recv(), Ok(1));
        assert_eq!(reader.try_recv(), Err(TryRecvError::Closed));
    }

    #[test]
    fn a_conflated_pipe_wakes_its_reader_and_sees_it_drop() {
        let (mut writer, mut reader) = pipe_conflated();
        let (count, waker) = counting_waker();
        assert_eq!(
            reader.poll_recv(&mut Context::from_waker(&waker)),
            Poll::Pending
        );
        writer.try_send(1).unwrap();
        assert_eq!(wakes(&count), 1);
        assert_eq!(
            writer.poll_ready(&mut Context::from_waker(&waker)),
            Poll::Ready(Ok(()))
        );
        drop(reader);
        assert_eq!(writer.try_send(2), Err(TrySendError::Closed(2)));
    }

    #[test]
    fn a_conflated_pipe_wakes_a_waiting_reader_once() {
        let (mut writer, mut reader) = pipe_conflated();
        let (count, waker) = counting_waker();
        assert!(
            reader
                .poll_recv(&mut Context::from_waker(&waker))
                .is_pending()
        );
        writer.try_send(1).unwrap();
        writer.try_send(2).unwrap();
        assert_eq!(wakes(&count), 1, "until the reader waits again");
    }

    #[test]
    fn a_conflated_pipe_wakes_a_reader_waiting_for_close_only_on_close() {
        let (mut writer, mut reader) = pipe_conflated();
        let (count, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(reader.poll_recv(&mut cx).is_pending());
        writer.try_send(1).unwrap();
        assert_eq!(reader.try_recv(), Ok(1));
        assert!(reader.poll_closed(&mut cx).is_pending());
        writer.try_send(2).unwrap();
        assert_eq!(wakes(&count), 1);
        drop(writer);
        assert_eq!(wakes(&count), 2);
    }

    #[test]
    fn handles_are_send() {
        fn assert_send<T: Send>() {}
        assert_send::<Writer<Vec<u8>>>();
        assert_send::<Reader<Vec<u8>>>();
    }

    #[test]
    fn items_arrive_in_order() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        for i in 0..100 {
            writer.try_send(i).unwrap();
        }
        let received: Vec<i32> = std::iter::from_fn(|| reader.try_recv().ok()).collect();
        assert_eq!(received, (0..100).collect::<Vec<_>>());
        assert_eq!(reader.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn unlimited_pipe_is_never_full() {
        let (mut writer, _reader) = pipe(Hwm::Unlimited);
        for i in 0..100_000 {
            writer.try_send(i).unwrap();
        }
    }

    #[test]
    fn a_full_writer_has_room_again_once_half_the_mark_is_read() {
        let (mut writer, mut reader) = pipe(hwm(4));
        for i in 0..4 {
            writer.try_send(i).unwrap();
        }
        assert_eq!(writer.try_send(4), Err(TrySendError::Full(4)));
        assert_eq!(reader.try_recv(), Ok(0));
        assert_eq!(
            writer.try_send(4),
            Err(TrySendError::Full(4)),
            "the reader says how far it has got at the low-water mark, as libzmq's"
        );
        assert_eq!(reader.try_recv(), Ok(1));
        writer.try_send(4).unwrap();
        writer.try_send(5).unwrap();
        assert_eq!(
            writer.try_send(6),
            Err(TrySendError::Full(6)),
            "never more than 4 queued"
        );
    }

    #[test]
    fn the_reader_can_raise_the_mark_for_a_full_writer() {
        let (mut writer, mut reader) = pipe(hwm(1));
        writer.try_send(0).unwrap();
        let (woken, waker) = counting_waker();
        assert!(
            writer
                .poll_ready(&mut Context::from_waker(&waker))
                .is_pending()
        );
        reader.set_hwm(hwm(3));
        assert!(wakes(&woken) > 0, "the waiting writer is woken");
        writer.try_send(1).unwrap();
        writer.try_send(2).unwrap();
        assert_eq!(writer.try_send(3), Err(TrySendError::Full(3)));
    }

    #[test]
    fn a_raised_mark_counts_only_what_is_queued() {
        let (mut writer, mut reader) = pipe(hwm(2));
        for i in 0..100 {
            writer.try_send(i).unwrap();
            assert_eq!(reader.try_recv(), Ok(i));
        }
        writer.try_send(100).unwrap();
        writer.try_send(101).unwrap();
        assert_eq!(writer.try_send(102), Err(TrySendError::Full(102)));
        reader.set_hwm(hwm(4));
        writer.try_send(102).unwrap();
        writer.try_send(103).unwrap();
        assert_eq!(writer.try_send(104), Err(TrySendError::Full(104)));
    }

    #[test]
    fn the_writer_can_set_its_own_mark() {
        let (mut writer, _reader) = pipe(hwm(1));
        writer.set_hwm(hwm(2));
        writer.try_send(0).unwrap();
        writer.try_send(1).unwrap();
        assert_eq!(writer.try_send(2), Err(TrySendError::Full(2)));
    }

    #[test]
    fn setting_unlimited_lifts_the_mark() {
        let (mut writer, mut reader) = pipe(hwm(1));
        reader.set_hwm(Hwm::Unlimited);
        for i in 0..100 {
            writer.try_send(i).unwrap();
        }
    }

    #[test]
    fn an_unlimited_pipe_can_be_given_a_mark() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        reader.set_hwm(hwm(1));
        writer.try_send(0).unwrap();
        assert_eq!(writer.try_send(1), Err(TrySendError::Full(1)));
    }

    #[test]
    fn a_lowered_mark_keeps_what_is_queued_and_holds_from_then_on() {
        for from_writer in [true, false] {
            let (mut writer, mut reader) = pipe(hwm(4));
            for i in 0..3 {
                writer.try_send(i).unwrap();
            }
            if from_writer {
                writer.set_hwm(hwm(2));
            } else {
                reader.set_hwm(hwm(2));
            }
            assert_eq!(writer.try_send(3), Err(TrySendError::Full(3)));
            assert_eq!(reader.try_recv(), Ok(0));
            assert_eq!(writer.try_send(3), Err(TrySendError::Full(3)));
            assert_eq!(reader.try_recv(), Ok(1));
            writer.try_send(3).unwrap();
            assert_eq!(writer.try_send(4), Err(TrySendError::Full(4)));
        }
    }

    #[test]
    fn a_writer_full_at_a_lowered_mark_is_woken_at_its_low_water_mark() {
        let (mut writer, mut reader) = pipe(hwm(100));
        writer.set_hwm(hwm(2));
        writer.try_send(0).unwrap();
        writer.try_send(1).unwrap();
        let (woken, waker) = counting_waker();
        assert!(
            writer
                .poll_ready(&mut Context::from_waker(&waker))
                .is_pending()
        );
        reader.try_recv().unwrap();
        assert!(wakes(&woken) > 0, "at 1, not the 50 of the mark it had");
    }

    #[test]
    fn a_writer_waiting_is_woken_when_it_raises_its_own_mark() {
        let (mut writer, _reader) = pipe(hwm(1));
        writer.try_send(0).unwrap();
        let (woken, waker) = counting_waker();
        assert!(
            writer
                .poll_ready(&mut Context::from_waker(&waker))
                .is_pending()
        );
        writer.set_hwm(hwm(2));
        assert!(wakes(&woken) > 0);
    }

    #[test]
    fn the_two_ends_marks_add_up() {
        let (mut writer, mut reader) = pipe(hwm(1));
        writer.set_hwm(hwm(2));
        reader.set_hwm(hwm(3));
        for i in 0..5 {
            writer.try_send(i).unwrap();
        }
        assert_eq!(writer.try_send(5), Err(TrySendError::Full(5)));
        // Each end replaces only its own.
        writer.set_hwm(hwm(1));
        for _ in 0..2 {
            reader.try_recv().unwrap();
        }
        writer.try_send(5).unwrap();
        assert_eq!(writer.try_send(6), Err(TrySendError::Full(6)));
    }

    #[test]
    fn either_end_unlimited_makes_the_sum_unlimited() {
        let (mut writer, mut reader) = pipe(hwm(1));
        writer.set_hwm(hwm(1));
        reader.set_hwm(Hwm::Unlimited);
        for i in 0..100 {
            writer.try_send(i).unwrap();
        }
        let (mut writer, mut reader) = pipe(hwm(1));
        writer.set_hwm(Hwm::Unlimited);
        reader.set_hwm(hwm(1));
        for i in 0..100 {
            writer.try_send(i).unwrap();
        }
    }

    #[test]
    fn a_conflated_pipe_takes_no_mark() {
        let (mut writer, mut reader) = pipe_conflated();
        writer.set_hwm(hwm(1));
        reader.set_hwm(hwm(1));
        for i in 0..10 {
            writer.try_send(i).unwrap();
        }
        assert_eq!(reader.try_recv(), Ok(9));
    }

    #[test]
    fn reader_drains_then_sees_closed() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        writer.try_send(1).unwrap();
        drop(writer);
        assert_eq!(reader.try_recv(), Ok(1));
        assert_eq!(reader.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(reader.recv_blocking(), None);
    }

    #[test]
    fn empty_until_something_is_queued_and_again_once_it_is_taken() {
        for (mut writer, mut reader) in [pipe(Hwm::Unlimited), pipe_conflated()] {
            assert!(reader.is_empty());
            writer.try_send(1).unwrap();
            assert!(!reader.is_empty());
            assert_eq!(reader.try_recv(), Ok(1));
            assert!(reader.is_empty());
        }
    }

    #[test]
    fn an_unflushed_send_wakes_a_waiting_reader_only_at_the_flush() {
        for (mut writer, mut reader) in [pipe(Hwm::Unlimited), pipe_conflated()] {
            let (count, waker) = counting_waker();
            let mut cx = Context::from_waker(&waker);
            assert!(reader.poll_recv(&mut cx).is_pending());
            writer.try_send_unflushed(1).unwrap();
            assert_eq!(wakes(&count), 0);
            writer.flush();
            assert_eq!(wakes(&count), 1);
            writer.flush();
            assert_eq!(wakes(&count), 1, "nothing is owed twice");
            assert_eq!(reader.try_recv(), Ok(1));
        }
    }

    #[test]
    fn a_send_pays_the_wake_an_unflushed_one_owes() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        let (count, waker) = counting_waker();
        assert!(
            reader
                .poll_recv(&mut Context::from_waker(&waker))
                .is_pending()
        );
        writer.try_send_unflushed(1).unwrap();
        writer.try_send(2).unwrap();
        assert_eq!(wakes(&count), 1);
        writer.flush();
        assert_eq!(wakes(&count), 1);
    }

    #[test]
    fn an_unflushed_send_respects_the_high_water_mark_and_a_gone_reader() {
        let (mut writer, reader) = pipe(Hwm::Messages(NonZeroUsize::new(1).unwrap()));
        writer.try_send_unflushed(1).unwrap();
        assert_eq!(writer.try_send_unflushed(2), Err(TrySendError::Full(2)));
        drop(reader);
        assert_eq!(writer.try_send_unflushed(3), Err(TrySendError::Closed(3)));
    }

    #[test]
    fn drained_once_the_writer_is_gone_and_nothing_is_left() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        assert!(!reader.is_drained());
        writer.try_send(1).unwrap();
        drop(writer);
        assert!(!reader.is_drained());
        assert_eq!(reader.try_recv(), Ok(1));
        assert!(reader.is_drained());

        let (mut writer, mut reader) = pipe_conflated();
        writer.try_send(1).unwrap();
        writer.try_send(2).unwrap();
        drop(writer);
        assert!(!reader.is_drained());
        assert_eq!(reader.try_recv(), Ok(2));
        assert!(reader.is_drained());
    }

    #[test]
    fn send_to_a_dropped_reader_returns_the_item() {
        let (mut writer, reader) = pipe(hwm(1));
        drop(reader);
        assert!(writer.is_closed());
        assert_eq!(writer.try_send(7), Err(TrySendError::Closed(7)));
        assert_eq!(writer.send_blocking(8), Err(Closed(8)));
    }

    #[test]
    fn pending_reader_is_woken_by_send() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        let (count, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(reader.poll_recv(&mut cx), Poll::Pending);
        writer.try_send(1).unwrap();
        assert_eq!(wakes(&count), 1);
        assert_eq!(reader.poll_recv(&mut cx), Poll::Ready(Some(1)));
    }

    #[test]
    fn pending_reader_is_woken_when_writer_drops() {
        let (writer, mut reader) = pipe::<i32>(Hwm::Unlimited);
        let (count, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(reader.poll_recv(&mut cx), Poll::Pending);
        drop(writer);
        assert_eq!(wakes(&count), 1);
        assert_eq!(reader.poll_recv(&mut cx), Poll::Ready(None));
    }

    #[test]
    fn writer_is_woken_when_reader_drops_even_with_room() {
        let (mut writer, reader) = pipe::<i32>(Hwm::Unlimited);
        let (count, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(writer.poll_closed(&mut cx), Poll::Pending);
        drop(reader);
        assert_eq!(wakes(&count), 1);
        assert_eq!(writer.poll_closed(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn reader_learns_the_writer_is_gone_before_draining() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        writer.try_send(1).unwrap();
        let (count, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(!reader.is_closed());
        assert_eq!(reader.poll_closed(&mut cx), Poll::Pending);
        drop(writer);
        assert_eq!(wakes(&count), 1);
        assert!(reader.is_closed());
        assert_eq!(reader.poll_closed(&mut cx), Poll::Ready(()));
        assert_eq!(reader.try_recv(), Ok(1), "queued items are still there");
        assert_eq!(reader.try_recv(), Err(TryRecvError::Closed));
    }

    #[test]
    fn full_writer_is_woken_at_the_low_water_mark() {
        let (mut writer, mut reader) = pipe(hwm(4)); // low-water mark 2
        for i in 0..4 {
            writer.try_send(i).unwrap();
        }
        let (count, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(writer.poll_ready(&mut cx), Poll::Pending);
        reader.try_recv().unwrap();
        assert_eq!(
            wakes(&count),
            0,
            "one read is not enough to wake the writer"
        );
        reader.try_recv().unwrap();
        assert_eq!(wakes(&count), 1, "woken at the low-water mark");
        assert_eq!(writer.poll_ready(&mut cx), Poll::Ready(Ok(())));
    }

    #[test]
    fn pending_writer_is_woken_when_reader_drops() {
        let (mut writer, reader) = pipe(hwm(1));
        writer.try_send(0).unwrap();
        let (count, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(writer.poll_ready(&mut cx), Poll::Pending);
        drop(reader);
        assert_eq!(wakes(&count), 1);
        assert_eq!(writer.poll_ready(&mut cx), Poll::Ready(Err(ReaderGone)));
    }

    /// A minimal `block_on`: polls with a waker that unparks this thread.
    fn block_on<F: Future>(future: F) -> F::Output {
        struct Unpark(thread::Thread);
        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = Waker::from(Arc::new(Unpark(thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
            thread::park();
        }
    }

    #[test]
    fn async_send_and_recv_need_no_runtime() {
        let (mut writer, mut reader) = pipe(hwm(1));
        let consumer = thread::spawn(move || {
            block_on(async {
                let mut received = Vec::new();
                while let Some(item) = reader.recv().await {
                    received.push(item);
                }
                received
            })
        });
        // As zmq-core sends: wait for room, then queue.
        block_on(async {
            for i in 0..1_000 {
                std::future::poll_fn(|cx| writer.poll_ready(cx))
                    .await
                    .unwrap();
                writer.try_send(i).unwrap();
            }
        });
        drop(writer);
        assert_eq!(consumer.join().unwrap(), (0..1_000).collect::<Vec<_>>());
    }

    #[test]
    fn blocking_threads_never_lose_a_wakeup() {
        for hwm_size in [1, 2, 3, 16] {
            let (mut writer, mut reader) = pipe(hwm(hwm_size));
            let consumer = thread::spawn(move || {
                let mut expected = 0u64;
                while let Some(item) = reader.recv_blocking() {
                    assert_eq!(item, expected);
                    expected += 1;
                }
                expected
            });
            let total = if cfg!(miri) { 2_000 } else { 200_000u64 };
            for i in 0..total {
                writer.send_blocking(i).unwrap();
            }
            drop(writer);
            assert_eq!(consumer.join().unwrap(), total, "hwm {hwm_size}");
        }
    }

    #[test]
    fn recv_timeout_times_out_then_receives_then_sees_the_close() {
        let (mut writer, mut reader) = pipe::<u32>(Hwm::Unlimited);
        let short = Duration::from_millis(50);
        let start = Instant::now();
        assert_eq!(reader.recv_timeout(short), Err(RecvTimeoutError::Timeout));
        assert!(start.elapsed() >= short);
        let late = thread::spawn(move || {
            thread::sleep(short);
            writer.try_send(7).unwrap();
        });
        assert_eq!(reader.recv_timeout(Duration::from_secs(60)), Ok(7));
        late.join().unwrap();
        assert_eq!(
            reader.recv_timeout(Duration::MAX),
            Err(RecvTimeoutError::Closed)
        );
    }

    #[test]
    fn blocking_recv_waits_for_a_late_writer() {
        let (mut writer, mut reader) = pipe(Hwm::Unlimited);
        let consumer = thread::spawn(move || reader.recv_blocking());
        thread::sleep(Duration::from_millis(20));
        writer.try_send("late").unwrap();
        assert_eq!(consumer.join().unwrap(), Some("late"));
    }

    #[test]
    fn hot_shared_fields_sit_on_separate_cache_lines() {
        // The reader writes `read` on every receive and both sides touch the
        // wakers; sharing a line makes it bounce between cores per message.
        const LINE: usize = 128;
        let shared = Shared::default();
        let lines = [
            std::ptr::from_ref(&shared.progress).addr() / LINE,
            std::ptr::from_ref(&shared.reader).addr() / LINE,
            std::ptr::from_ref(&shared.writer_waker).addr() / LINE,
        ];
        assert!(
            lines[0] != lines[1] && lines[1] != lines[2] && lines[0] != lines[2],
            "fields share a cache line: {lines:?}"
        );
    }

    #[test]
    fn error_messages() {
        assert_eq!(TryRecvError::Empty.to_string(), "pipe is empty");
        assert_eq!(TryRecvError::Closed.to_string(), "pipe is closed");
        assert_eq!(
            RecvTimeoutError::Timeout.to_string(),
            "timed out waiting on the pipe"
        );
        assert_eq!(RecvTimeoutError::Closed.to_string(), "pipe is closed");
        assert_eq!(TrySendError::Full(1).to_string(), "pipe is full");
        assert_eq!(TrySendError::Closed(1).to_string(), "pipe is closed");
        assert_eq!(Closed(1).to_string(), "pipe is closed");
        assert_eq!(ReaderGone.to_string(), "pipe is closed");
    }
}
