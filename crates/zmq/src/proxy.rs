//! The built-in proxy, as libzmq's `zmq_proxy_steerable`: forwards
//! messages between a frontend and a backend socket in both directions,
//! optionally copying them to a capture socket, and can be paused, resumed
//! and stopped through a [`ProxyControl`].

use std::fmt;
use std::future::poll_fn;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context as TaskContext, Poll, Waker};

use zmtp::{Frame, Message, Subscription};

use crate::socket::sealed;
use crate::{
    Dealer, Pair, Pub, Pull, Push, Rep, Router, RoutingId, Socket, Sub, XPub, XPubEvent, XSub, wait,
};

/// Messages a proxy moves in one direction before checking its control and
/// the other direction, so neither starves.
const BATCH: usize = 256;

mod end {
    use super::{Message, Poll, TaskContext, sealed};

    /// What a proxy does with a socket, in libzmq's raw form.
    pub trait End: sealed::Terminates + Send {
        /// The next message this socket received, or `Pending`. Always
        /// `Pending` for sockets that cannot receive.
        fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message>;

        /// Sends the message in `slot`, taking it once sent (or dropped,
        /// by patterns that drop). `Pending`, with `slot` kept, while
        /// there is no room. Sockets that cannot send drop it.
        fn poll_give(&mut self, slot: &mut Option<Message>, cx: &mut TaskContext<'_>) -> Poll<()>;

        /// As [`poll_give`](Self::poll_give), except that a PUB or XPUB
        /// waits until every subscriber that wants the message has room,
        /// as libzmq's `ZMQ_XPUB_NODROP`, rather than dropping it for
        /// those that have none.
        fn poll_give_all(
            &mut self,
            slot: &mut Option<Message>,
            cx: &mut TaskContext<'_>,
        ) -> Poll<()> {
            self.poll_give(slot, cx)
        }
    }
}

use end::End;

/// A socket a [`Proxy`] can forward from and to, in libzmq's raw form: a
/// ROUTER's messages carry the peer's routing id as their first frame (and
/// it sends to the peer the first frame names), and an XPUB's subscription
/// events are `0x01`/`0x00`-prefixed messages, which an XSUB sends upstream
/// as subscriptions. REQ and REP cannot be an end of two: libzmq's proxy
/// takes a REP, forwards its request and never returns the reply. A REP
/// can be [both ends](Proxy::single).
pub trait ProxyEnd: sealed::Sealed + End {}

/// A socket a [`Proxy`] can have as [both its ends](Proxy::single): any
/// [`ProxyEnd`], and a REP, which gives each request without its envelope
/// and takes one reply to it before it gives the next.
pub trait ProxyAlone: sealed::Sealed + End {}

impl<T: ProxyEnd> ProxyAlone for T {}
impl ProxyAlone for Socket<Rep> {}

/// A socket a [`Proxy`] can copy every message to: PUB, DEALER, PUSH or
/// PAIR, as libzmq allows.
pub trait Capture: sealed::Sealed + Send {
    /// Sends a copy of `message` if there is room, or drops it.
    #[doc(hidden)]
    fn capture(&mut self, message: &Message);
}

/// Forwards messages between two sockets until told to stop.
///
/// ```no_run
/// use zmq::{Context, Dealer, Proxy, Router};
///
/// let context = Context::new()?;
/// let mut frontend = context.socket::<Router>()?;
/// frontend.bind("tcp://*:5559")?;
/// let mut backend = context.socket::<Dealer>()?;
/// backend.bind("tcp://*:5560")?;
/// let mut proxy = Proxy::new(&mut frontend, &mut backend);
/// let control = proxy.control();
/// # std::thread::spawn(move || control.terminate());
/// let statistics = proxy.run();
/// println!("forwarded {} message parts", statistics.frontend.received.messages);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// Each direction holds at most one message in flight: while one side has
/// no room, the proxy stops reading from the other for that direction
/// only, so nothing is lost and the opposite direction keeps flowing.
pub struct Proxy<'a> {
    frontend: &'a mut dyn End,
    /// `None` for a proxy whose frontend is both ends.
    backend: Option<&'a mut dyn End>,
    capture: Option<&'a mut dyn Capture>,
    control: ProxyControl,
    no_drop: bool,
    to_backend: Option<Message>,
    to_frontend: Option<Message>,
}

/// Steers a running [`Proxy`] from any thread, as libzmq's control socket
/// does. Clones steer the same proxy.
#[derive(Clone)]
pub struct ProxyControl {
    shared: Arc<Shared>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    counters: [AtomicU64; 8],
}

#[derive(Default)]
struct State {
    mode: Mode,
    /// Wakes the proxy when its mode changes.
    waker: Option<Waker>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Mode {
    #[default]
    Running,
    Paused,
    Terminated,
}

/// What a proxy has moved, as libzmq's STATISTICS reports it. Each part of
/// a multipart message counts as one message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct ProxyStatistics {
    pub frontend: SideStatistics,
    pub backend: SideStatistics,
}

/// One side of a proxy's traffic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct SideStatistics {
    /// Received by this side's socket.
    pub received: Count,
    /// Sent by this side's socket.
    pub sent: Count,
}

/// Message parts and their octets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct Count {
    /// Message parts: a multipart message counts once for each part.
    pub messages: u64,
    /// Octets in those parts.
    pub bytes: u64,
}

/// Which counters a forwarded message updates.
#[derive(Clone, Copy)]
enum Direction {
    ToBackend,
    ToFrontend,
}

/// Which step of a forward a counter update is for.
#[derive(Debug, Clone, Copy)]
enum Counted {
    Received,
    Sent,
}

/// How messages go one way: which counters they update, and whether a PUB
/// or XPUB they go to may drop them.
#[derive(Clone, Copy)]
struct Route {
    direction: Direction,
    no_drop: bool,
}

impl<'a> Proxy<'a> {
    /// A proxy between `frontend` and `backend`, which should already be
    /// bound or connected.
    pub fn new(frontend: &'a mut impl ProxyEnd, backend: &'a mut impl ProxyEnd) -> Self {
        Self::between(frontend, Some(backend))
    }

    /// A proxy with `socket` as both ends, as libzmq's `zmq_proxy` given one
    /// socket twice: what the socket receives it is sent back. A REP so
    /// answers each request with the request, and a ROUTER returns each
    /// message to its sender. Counted as received by the frontend and
    /// sent by the backend, as libzmq counts it.
    pub fn single(socket: &'a mut impl ProxyAlone) -> Self {
        Self::between(socket, None)
    }

    fn between(frontend: &'a mut dyn End, backend: Option<&'a mut dyn End>) -> Self {
        Self {
            frontend,
            backend,
            capture: None,
            no_drop: false,
            control: ProxyControl {
                shared: Arc::default(),
            },
            to_backend: None,
            to_frontend: None,
        }
    }

    /// Also sends a copy of every message, in both directions, to
    /// `capture`. A copy the capture socket has no room for is dropped,
    /// so a slow capture never holds up the proxy.
    pub fn capture(mut self, capture: &'a mut impl Capture) -> Self {
        self.capture = Some(capture);
        self
    }

    /// Forwarding into a PUB or XPUB waits until every subscriber that
    /// wants a message has room, as libzmq's proxy does when its XPUB has
    /// `ZMQ_XPUB_NODROP`, rather than dropping it for those that have none.
    /// The proxy stops reading the other side meanwhile, so a slow
    /// subscriber holds back its publishers. Off by default.
    pub fn no_drop(mut self) -> Self {
        self.no_drop = true;
        self
    }

    /// A handle to pause, resume or stop this proxy, and read its
    /// statistics.
    pub fn control(&self) -> ProxyControl {
        self.control.clone()
    }

    /// Forwards messages, blocking the thread, until
    /// [`ProxyControl::terminate`] is called or a socket's context is
    /// [shut down](crate::Context::shutdown). Returns the final statistics.
    pub fn run(&mut self) -> ProxyStatistics {
        wait::block_on(|cx| self.poll(cx))
    }

    /// Forwards messages until [`ProxyControl::terminate`] is called or a
    /// socket's context is [shut down](crate::Context::shutdown).
    pub async fn run_async(&mut self) -> ProxyStatistics {
        poll_fn(|cx| self.poll(cx)).await
    }

    fn poll(&mut self, cx: &mut TaskContext<'_>) -> Poll<ProxyStatistics> {
        match self.control.register(cx) {
            Mode::Terminated => return Poll::Ready(self.control.statistics()),
            // The control's waker brings us back on resume.
            Mode::Paused => return Poll::Pending,
            Mode::Running => {}
        }
        let backend_terminated = self
            .backend
            .as_deref()
            .is_some_and(|backend| backend.poll_terminated(cx));
        if self.frontend.poll_terminated(cx) || backend_terminated {
            return Poll::Ready(self.control.statistics());
        }
        let shared = &*self.control.shared;
        let to_backend = match &mut self.backend {
            Some(backend) => Path::Between(&mut *self.frontend, &mut **backend),
            None => Path::Back(&mut *self.frontend),
        };
        let busy_backwards = pump(
            to_backend,
            &mut self.to_backend,
            &mut self.capture,
            shared,
            Route {
                direction: Direction::ToBackend,
                no_drop: self.no_drop,
            },
            cx,
        );
        // With one socket there is no other way: libzmq forwards from its
        // frontend only.
        let busy_forwards = self.backend.as_deref_mut().is_some_and(|backend| {
            pump(
                Path::Between(backend, &mut *self.frontend),
                &mut self.to_frontend,
                &mut self.capture,
                shared,
                Route {
                    direction: Direction::ToFrontend,
                    no_drop: self.no_drop,
                },
                cx,
            )
        });
        if busy_backwards || busy_forwards {
            // A full batch: there may be more. Yield, so control commands
            // and other tasks get a turn, and come straight back.
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

/// Where a [`pump`] takes messages and where it gives them.
enum Path<'a> {
    Between(&'a mut dyn End, &'a mut dyn End),
    /// Back to the socket they came from.
    Back(&'a mut dyn End),
}

impl Path<'_> {
    fn from(&mut self) -> &mut dyn End {
        match self {
            Self::Between(from, _) | Self::Back(from) => &mut **from,
        }
    }

    fn to(&mut self) -> &mut dyn End {
        match self {
            Self::Between(_, to) | Self::Back(to) => &mut **to,
        }
    }
}

/// Moves up to a batch of messages along `path`. Returns whether it
/// stopped only because the batch was full. Every socket polled has `cx`
/// registered, so the proxy is woken when either can make progress.
fn pump(
    mut path: Path<'_>,
    in_flight: &mut Option<Message>,
    capture: &mut Option<&mut dyn Capture>,
    shared: &Shared,
    route: Route,
    cx: &mut TaskContext<'_>,
) -> bool {
    let Route { direction, no_drop } = route;
    for _ in 0..BATCH {
        let message = match in_flight {
            Some(message) => message,
            None => {
                let Poll::Ready(message) = path.from().poll_take(cx) else {
                    return false;
                };
                shared.count(direction, Counted::Received, &message);
                if let Some(capture) = capture {
                    capture.capture(&message);
                }
                in_flight.insert(message)
            }
        };
        let (parts, bytes) = size(message);
        let to = path.to();
        let given = if no_drop {
            to.poll_give_all(in_flight, cx)
        } else {
            to.poll_give(in_flight, cx)
        };
        if given.is_pending() {
            return false;
        }
        shared.add(direction, Counted::Sent, parts, bytes);
    }
    true
}

fn size(message: &Message) -> (u64, u64) {
    let parts = message.len().get() as u64;
    let bytes = message.iter().map(|frame| frame.len() as u64).sum();
    (parts, bytes)
}

impl Shared {
    fn count(&self, direction: Direction, counted: Counted, message: &Message) {
        let (parts, bytes) = size(message);
        self.add(direction, counted, parts, bytes);
    }

    /// Counters are in libzmq's STATISTICS order: frontend received and
    /// sent, then backend received and sent, each as messages then bytes.
    fn add(&self, direction: Direction, counted: Counted, parts: u64, bytes: u64) {
        let side = match (direction, counted) {
            // Received by the frontend, or sent by the backend, and back.
            (Direction::ToBackend, Counted::Received) => 0,
            (Direction::ToFrontend, Counted::Sent) => 1,
            (Direction::ToFrontend, Counted::Received) => 2,
            (Direction::ToBackend, Counted::Sent) => 3,
        };
        self.counters[2 * side].fetch_add(parts, Ordering::Relaxed);
        self.counters[2 * side + 1].fetch_add(bytes, Ordering::Relaxed);
    }
}

impl ProxyControl {
    /// Stops forwarding. Messages wait in the sockets' queues until
    /// [`resume`](Self::resume).
    pub fn pause(&self) {
        self.set(Mode::Paused);
    }

    /// Starts forwarding again after [`pause`](Self::pause).
    pub fn resume(&self) {
        self.set(Mode::Running);
    }

    /// Makes [`Proxy::run`] return. A message already taken from one
    /// socket but not yet sent to the other is dropped.
    pub fn terminate(&self) {
        self.set(Mode::Terminated);
    }

    /// What the proxy has moved so far.
    #[must_use]
    pub fn statistics(&self) -> ProxyStatistics {
        let read = |i: usize| self.shared.counters[i].load(Ordering::Relaxed);
        let count = |i: usize| Count {
            messages: read(i),
            bytes: read(i + 1),
        };
        ProxyStatistics {
            frontend: SideStatistics {
                received: count(0),
                sent: count(2),
            },
            backend: SideStatistics {
                received: count(4),
                sent: count(6),
            },
        }
    }

    fn set(&self, mode: Mode) {
        let mut state = self.state();
        // Once terminated, a proxy stays terminated.
        if state.mode != Mode::Terminated {
            state.mode = mode;
        }
        if let Some(waker) = state.waker.take() {
            waker.wake();
        }
    }

    /// The current mode, registering `cx` to hear of changes.
    fn register(&self, cx: &mut TaskContext<'_>) -> Mode {
        let mut state = self.state();
        state.waker = Some(cx.waker().clone());
        state.mode
    }

    /// Ignores poisoning: `mode` and `waker` are each replaced whole, so a
    /// panic while holding the lock cannot leave either half updated.
    fn state(&self) -> MutexGuard<'_, State> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// A subscription event in the message form an XSUB sends upstream.
fn raw_event(event: XPubEvent) -> Message {
    match event {
        XPubEvent::Subscribe(topic) => Subscription::Subscribe(topic).to_message(),
        XPubEvent::Cancel(topic) => Subscription::Cancel(topic).to_message(),
        XPubEvent::Message(message) => message,
    }
}

/// Splits off the routing id a ROUTER sends to, if the message has a body.
fn routed(message: Message) -> Option<(RoutingId, Message)> {
    let mut frames = message.into_iter();
    // A first frame no peer could have as its id is unroutable.
    let id = RoutingId::new(frames.next()?).ok()?;
    let body = Message::try_from(frames.collect::<Vec<Frame>>()).ok()?;
    Some((id, body))
}

/// Drops the message in `slot`, for sockets that cannot send.
fn drop_it(slot: &mut Option<Message>) -> Poll<()> {
    slot.take();
    Poll::Ready(())
}

impl ProxyEnd for Socket<Router> {}

impl End for Socket<Router> {
    fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        self.poll_recv(cx).map(|(id, body)| {
            let mut frames = vec![Frame::from(id)];
            frames.extend(body);
            Message::try_from(frames).expect("at least the routing id")
        })
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, _: &mut TaskContext<'_>) -> Poll<()> {
        // ROUTER never blocks: an unroutable or unaddressed message is
        // dropped, as libzmq's ROUTER drops it.
        if let Some((id, body)) = slot.take().and_then(routed) {
            let _ = self.try_send(&id, body);
        }
        Poll::Ready(())
    }
}

impl End for Socket<Rep> {
    fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        self.poll_take_request(cx)
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, cx: &mut TaskContext<'_>) -> Poll<()> {
        // A REP sends only a reply. With no request to answer the message
        // waits, as libzmq's proxy waits for its REP to be writable.
        if !self.owes_reply() {
            return Poll::Pending;
        }
        if let Some(reply) = slot.take() {
            self.give_reply(reply);
        }
        // The next request can be taken now, by a direction that may have
        // been polled already and found the REP owing this reply.
        cx.waker().wake_by_ref();
        Poll::Ready(())
    }
}

impl ProxyEnd for Socket<Dealer> {}

impl End for Socket<Dealer> {
    fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        self.poll_recv(cx)
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, cx: &mut TaskContext<'_>) -> Poll<()> {
        self.poll_send(slot, cx)
    }
}

impl ProxyEnd for Socket<Pair> {}

impl End for Socket<Pair> {
    fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        self.poll_recv(cx)
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, cx: &mut TaskContext<'_>) -> Poll<()> {
        self.poll_send(slot, cx)
    }
}

impl ProxyEnd for Socket<Pull> {}

impl End for Socket<Pull> {
    fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        self.poll_recv(cx)
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, _: &mut TaskContext<'_>) -> Poll<()> {
        drop_it(slot)
    }
}

impl ProxyEnd for Socket<Push> {}

impl End for Socket<Push> {
    fn poll_take(&mut self, _: &mut TaskContext<'_>) -> Poll<Message> {
        Poll::Pending
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, cx: &mut TaskContext<'_>) -> Poll<()> {
        self.poll_send(slot, cx)
    }
}

impl ProxyEnd for Socket<Pub> {}

impl End for Socket<Pub> {
    fn poll_take(&mut self, _: &mut TaskContext<'_>) -> Poll<Message> {
        Poll::Pending
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, _: &mut TaskContext<'_>) -> Poll<()> {
        if let Some(message) = slot.take() {
            let _ = self.send(message);
        }
        Poll::Ready(())
    }

    fn poll_give_all(&mut self, slot: &mut Option<Message>, cx: &mut TaskContext<'_>) -> Poll<()> {
        self.poll_send_all(slot, cx).map(drop)
    }
}

impl ProxyEnd for Socket<Sub> {}

impl End for Socket<Sub> {
    fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        self.poll_recv(cx)
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, _: &mut TaskContext<'_>) -> Poll<()> {
        drop_it(slot)
    }
}

impl ProxyEnd for Socket<XPub> {}

impl End for Socket<XPub> {
    fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        self.poll_recv(cx).map(raw_event)
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, _: &mut TaskContext<'_>) -> Poll<()> {
        if let Some(message) = slot.take() {
            let _ = self.send(message);
        }
        Poll::Ready(())
    }

    fn poll_give_all(&mut self, slot: &mut Option<Message>, cx: &mut TaskContext<'_>) -> Poll<()> {
        self.poll_send_all(slot, cx).map(drop)
    }
}

impl ProxyEnd for Socket<XSub> {}

impl End for Socket<XSub> {
    fn poll_take(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        self.poll_recv(cx)
    }

    fn poll_give(&mut self, slot: &mut Option<Message>, _: &mut TaskContext<'_>) -> Poll<()> {
        // Subscription-shaped messages subscribe; others go upstream.
        if let Some(message) = slot.take() {
            let _ = self.send(message);
        }
        Poll::Ready(())
    }
}

impl Capture for Socket<Pub> {
    fn capture(&mut self, message: &Message) {
        let _ = self.send(message.clone());
    }
}

impl Capture for Socket<Dealer> {
    fn capture(&mut self, message: &Message) {
        let _ = self.try_send(message.clone());
    }
}

impl Capture for Socket<Push> {
    fn capture(&mut self, message: &Message) {
        let _ = self.try_send(message.clone());
    }
}

impl Capture for Socket<Pair> {
    fn capture(&mut self, message: &Message) {
        let _ = self.try_send(message.clone());
    }
}

impl fmt::Debug for Proxy<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Proxy")
            .field("capture", &self.capture.is_some())
            .field("statistics", &self.control.statistics())
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for ProxyControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyControl")
            .field("mode", &self.state().mode)
            .finish_non_exhaustive()
    }
}
