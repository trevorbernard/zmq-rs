//! Typed sockets: each type has only the operations its pattern allows.

use std::convert::Infallible;
use std::fmt;
use std::future;
use std::marker::PhantomData;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use zmq_core::{
    ConnectionConfig, EndpointId, FairQueue, Linger, LoadBalancer, Outstanding,
    Pair as PairRouting, PeerGone, PeerList, Peers, Publisher, Received, Replier, ReplyError,
    Requester, RouterTable, SendError, SharedLinger, SocketSlot, Subscriber, Verbosity, XPubEvent,
};
use zmtp::{Frame, Message, Subscription};

use crate::endpoint::Target;
use crate::events::Signal;
use crate::polling::{PollItem, PollReadable, PollWritable};
use crate::{Endpoint, Error, RoutingId, SocketOptions, ToEndpoint, endpoint, wait};

pub(crate) mod sealed {
    pub trait Sealed {}

    /// A socket that learns when its context is shut down.
    pub trait Terminates {
        /// Whether the context is shut down; if not, a shutdown wakes `cx`.
        fn poll_terminated(&self, cx: &mut std::task::Context<'_>) -> bool;
    }
}

impl<T: SocketType> sealed::Sealed for Socket<T> {}

impl<T: SocketType> sealed::Terminates for Socket<T> {
    fn poll_terminated(&self, cx: &mut TaskContext<'_>) -> bool {
        self.peers.poll_terminated(cx)
    }
}

/// A ZeroMQ socket type. Implemented by [`Push`], [`Pull`] and the other
/// markers; cannot be implemented outside this crate.
pub trait SocketType: sealed::Sealed + 'static {
    /// The type announced in the handshake.
    #[doc(hidden)]
    const KIND: zmtp::SocketType;
    /// How the socket routes messages among its peers.
    #[doc(hidden)]
    type Routing: Routing;
    /// What one receive yields, as a poll holds it until it is taken.
    #[doc(hidden)]
    type Received: Send;

    /// A new socket's routing. Types that share a routing but set it up
    /// differently, as XPUB does a PUB's, say how.
    #[doc(hidden)]
    fn routing() -> Self::Routing {
        Self::Routing::default()
    }
}

/// A socket type that can keep only the latest message, as libzmq's
/// `ZMQ_CONFLATE`: PUSH, PULL, PUB, SUB and DEALER.
pub trait Conflatable: SocketType {
    /// Whether messages from peers conflate.
    #[doc(hidden)]
    const INBOUND: bool;
    /// Whether messages towards peers conflate.
    #[doc(hidden)]
    const OUTBOUND: bool;
}

// Subscriptions are never conflated, unlike libzmq, which can lose all but
// the last of them.
impl Conflatable for Push {
    const INBOUND: bool = false;
    const OUTBOUND: bool = true;
}

impl Conflatable for Pull {
    const INBOUND: bool = true;
    const OUTBOUND: bool = false;
}

impl Conflatable for Pub {
    const INBOUND: bool = false;
    const OUTBOUND: bool = true;
}

impl Conflatable for Sub {
    const INBOUND: bool = true;
    const OUTBOUND: bool = false;
}

impl Conflatable for Dealer {
    const INBOUND: bool = true;
    const OUTBOUND: bool = true;
}

impl<T: Conflatable> Socket<T> {
    /// Whether connections bound or connected from now on keep only the
    /// latest message in each queue, as libzmq's `ZMQ_CONFLATE`: a newer
    /// message replaces one not yet delivered, and the high-water marks no
    /// longer apply. Off by default.
    pub fn set_conflate(&mut self, on: bool) {
        let config = self.peers.config_mut();
        config.conflate_inbound = on && T::INBOUND;
        config.conflate_outbound = on && T::OUTBOUND;
    }
}

/// How a socket type routes messages among its peers.
#[doc(hidden)]
pub trait Routing: Default + fmt::Debug + Send {
    /// Called when [`Socket::connect`] has added a peer.
    fn connected(&mut self, _peers: &mut PeerList) {}
}

impl Routing for LoadBalancer {}
impl Routing for FairQueue {}
impl Routing for ReqRouting {}
impl Routing for Replier {}
impl Routing for DealerRouting {}
impl Routing for RouterRouting {}
impl Routing for Publisher {}
impl Routing for PairRouting {}

impl Routing for Subscriber {
    /// Subscriptions go to a peer as soon as it is connected, as in libzmq,
    /// so it publishes to us even before we next receive.
    fn connected(&mut self, peers: &mut PeerList) {
        self.greet(peers);
    }
}

/// A socket type that receives, so its sockets can be
/// [polled](crate::poll) until a receive would not wait, with
/// [`Socket::readable`]. For a REQ that is the reply to the request it
/// sent; types that only send, such as PUSH, have none.
///
/// ```compile_fail
/// # let context = zmq::Context::new().unwrap();
/// let mut push = context.socket::<zmq::Push>().unwrap();
/// zmq::poll([push.readable()]);
/// ```
pub trait Receives: SocketType + Sized {
    /// The next item from the socket's peers, as the type's receives
    /// produce it. What a poll already holds is the caller's to return.
    #[doc(hidden)]
    fn poll_next(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Received>;
}

/// A socket type whose sends wait for a peer with room, so its sockets can
/// be [polled](crate::poll) until a send would not wait, with
/// [`Socket::writable`]. Types whose sends never wait, such as PUB and
/// ROUTER, have none.
///
/// ```compile_fail
/// # let context = zmq::Context::new().unwrap();
/// let mut publisher = context.socket::<zmq::Pub>().unwrap();
/// zmq::poll([publisher.writable()]);
/// ```
pub trait WaitsForRoom: SocketType + Sized {
    /// Whether a send would succeed now; registers `cx` if not.
    #[doc(hidden)]
    fn poll_room(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<()>;

    /// Sends the message in `slot` to a peer with room, or puts it back and
    /// returns `Pending`, with `cx` registered.
    #[doc(hidden)]
    fn poll_send(
        socket: &mut Socket<Self>,
        slot: &mut Option<Message>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<()>;
}

// The receives and waiting sends behind each type's own `try_recv`, `recv`,
// `recv_timeout` and `recv_async`, and `try_send`, `send`, `send_timeout` and
// `send_async`. Those are written out per type, so that each documents what
// it takes and returns.

impl<T: SocketType> Socket<T> {
    /// Fails once the context is shut down.
    pub(crate) fn alive(&self) -> Result<(), Terminated> {
        if self.peers.is_terminated() {
            Err(Terminated)
        } else {
            Ok(())
        }
    }

    /// Polls `poll` unless the context is shut down. While it is pending, a
    /// shutdown wakes `cx`, and the next poll fails.
    pub(crate) fn poll_alive<R>(
        &mut self,
        cx: &mut TaskContext<'_>,
        poll: impl FnOnce(&mut Self, &mut TaskContext<'_>) -> Poll<R>,
    ) -> Poll<Result<R, Terminated>> {
        self.alive()?;
        match poll(self, cx) {
            Poll::Ready(output) => Poll::Ready(Ok(output)),
            Poll::Pending if self.peers.poll_terminated(cx) => Poll::Ready(Err(Terminated)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<T: SocketType> Socket<T> {
    /// Polls `poll` for a call that does not wait. With a file descriptor,
    /// what a pending poll waits for makes the descriptor readable, as a
    /// shutdown does.
    fn poll_once<R>(
        &mut self,
        mut poll: impl FnMut(&mut Self, &mut TaskContext<'_>) -> Poll<R>,
    ) -> Poll<Result<R, Terminated>> {
        self.alive()?;
        let Some(signal) = self.signal.clone() else {
            return poll(self, &mut noop()).map(Ok);
        };
        let mut cx = TaskContext::from_waker(&signal.waker);
        if let Poll::Ready(output) = poll(self, &mut cx) {
            return Poll::Ready(Ok(output));
        }
        // The socket has been found not ready, so the descriptor is
        // emptied: only what follows is news. A wake since the poll is
        // emptied with it, hence the second poll.
        signal.drain();
        self.poll_alive(&mut cx, poll)
    }
}

impl<T: Receives> Socket<T> {
    /// What a poll for readability received, or else the next.
    pub(crate) fn poll_recv(&mut self, cx: &mut TaskContext<'_>) -> Poll<T::Received> {
        if let Some(received) = self.pending.take() {
            return Poll::Ready(received);
        }
        T::poll_next(self, cx)
    }

    pub(crate) fn try_recv_next(&mut self) -> Result<Option<T::Received>, Terminated> {
        ready(self.poll_once(|socket, cx| socket.poll_recv(cx))).transpose()
    }

    pub(crate) fn recv_next(&mut self) -> Result<T::Received, Terminated> {
        wait::block_on(|cx| self.poll_alive(cx, |socket, cx| socket.poll_recv(cx)))
    }

    pub(crate) fn recv_next_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<T::Received>, Terminated> {
        wait::block_on_until(wait::deadline(timeout), |cx| {
            self.poll_alive(cx, |socket, cx| socket.poll_recv(cx))
        })
        .transpose()
    }

    pub(crate) async fn recv_next_async(&mut self) -> Result<T::Received, Terminated> {
        future::poll_fn(|cx| self.poll_alive(cx, |socket, cx| socket.poll_recv(cx))).await
    }
}

impl<T: WaitsForRoom> Socket<T> {
    pub(crate) fn poll_send(
        &mut self,
        slot: &mut Option<Message>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<()> {
        T::poll_send(self, slot, cx)
    }

    pub(crate) fn try_send_message(
        &mut self,
        message: Message,
    ) -> Result<(), TrySendError<Message>> {
        let mut slot = Some(message);
        let sent = ready(self.poll_once(|socket, cx| socket.poll_send(&mut slot, cx)));
        unsent(sent, &mut slot)
    }

    pub(crate) fn send_message(&mut self, message: Message) -> Result<(), Terminated> {
        let mut slot = Some(message);
        wait::block_on(|cx| self.poll_alive(cx, |socket, cx| socket.poll_send(&mut slot, cx)))
    }

    pub(crate) fn send_message_timeout(
        &mut self,
        message: Message,
        timeout: Duration,
    ) -> Result<(), TrySendError<Message>> {
        let mut slot = Some(message);
        let sent = wait::block_on_until(wait::deadline(timeout), |cx| {
            self.poll_alive(cx, |socket, cx| socket.poll_send(&mut slot, cx))
        });
        unsent(sent, &mut slot)
    }

    pub(crate) async fn send_message_async(&mut self, message: Message) -> Result<(), Terminated> {
        let mut slot = Some(message);
        future::poll_fn(|cx| self.poll_alive(cx, |socket, cx| socket.poll_send(&mut slot, cx)))
            .await
    }
}

/// What a send that waited until a deadline came to: `None` if it was still
/// waiting. A send that did not go through left its message in `slot`.
pub(crate) fn unsent<R, M>(
    sent: Option<Result<R, Terminated>>,
    slot: &mut Option<M>,
) -> Result<R, TrySendError<M>> {
    let mut kept = || slot.take().expect("kept while pending");
    match sent {
        Some(Ok(sent)) => Ok(sent),
        Some(Err(Terminated)) => Err(TrySendError::Terminated(kept())),
        None => Err(TrySendError::Full(kept())),
    }
}

impl Receives for Pair {
    fn poll_next(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<Message> {
        socket.peers.accept(cx);
        socket.routing.poll_recv(socket.peers.list_mut(), cx)
    }
}

impl Receives for Sub {
    fn poll_next(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<Message> {
        socket.peers.accept(cx);
        socket.routing.poll_recv(socket.peers.list_mut(), cx)
    }
}

impl Receives for XPub {
    fn poll_next(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<XPubEvent> {
        socket.peers.accept(cx);
        socket.routing.poll_event(socket.peers.list_mut(), cx)
    }
}

impl Receives for ManualXPub {
    fn poll_next(
        socket: &mut Socket<Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<(zmq_core::PeerKey, XPubEvent)> {
        socket.peers.accept(cx);
        socket.routing.poll_request(socket.peers.list_mut(), cx)
    }
}

impl Receives for XSub {
    fn poll_next(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<Message> {
        socket.peers.accept(cx);
        socket.routing.poll_recv(socket.peers.list_mut(), cx)
    }
}

impl Receives for Pull {
    fn poll_next(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<Message> {
        poll_fair_queued(&mut socket.peers, &mut socket.routing, cx)
    }
}

impl Receives for Rep {
    fn poll_next(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<Received> {
        socket.peers.accept(cx);
        socket.routing.poll_recv(socket.peers.list_mut(), cx)
    }
}

impl Receives for Req {
    /// The reply to the request a send started, or that its peer is gone.
    /// Pending while nothing is asked: libzmq's REQ is not readable then.
    fn poll_next(
        socket: &mut Socket<Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<Message, PeerGone>> {
        socket.peers.accept(cx);
        let ReqRouting { requester, awaited } = &mut socket.routing;
        let Some(outstanding) = awaited else {
            return Poll::Pending;
        };
        let Poll::Ready(reply) = requester.poll_reply(socket.peers.list_mut(), outstanding, cx)
        else {
            return Poll::Pending;
        };
        *awaited = None;
        Poll::Ready(reply)
    }
}

impl Receives for Dealer {
    fn poll_next(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<Message> {
        poll_fair_queued(&mut socket.peers, &mut socket.routing.recv, cx)
    }
}

impl Receives for Router {
    fn poll_next(
        socket: &mut Socket<Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<(RoutingId, Message)> {
        socket.peers.accept(cx);
        let RouterRouting { recv, table } = &mut socket.routing;
        let peers = socket.peers.list_mut();
        table.sync(peers);
        loop {
            let Poll::Ready((peer, message)) = recv.poll_recv(peers, cx) else {
                return Poll::Pending;
            };
            if table.routing_id(peer).is_none() {
                table.sync(peers);
            }
            // A peer whose identity duplicates another's is ignored, as in
            // libzmq: its messages are dropped.
            if let Some(routing_id) = table.routing_id(peer) {
                return Poll::Ready((RoutingId::trusted(routing_id.clone()), message));
            }
        }
    }
}

impl WaitsForRoom for Push {
    fn poll_room(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        socket.peers.accept(cx);
        socket.routing.poll_ready(socket.peers.list_mut(), cx)
    }

    fn poll_send(
        socket: &mut Socket<Self>,
        slot: &mut Option<Message>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<()> {
        socket.peers.accept(cx);
        poll_load_balanced(socket.peers.list_mut(), &mut socket.routing, slot, cx)
    }
}

impl WaitsForRoom for Pair {
    fn poll_room(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        socket.peers.accept(cx);
        socket.routing.poll_ready(socket.peers.list_mut(), cx)
    }

    fn poll_send(
        socket: &mut Socket<Self>,
        slot: &mut Option<Message>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<()> {
        socket.peers.accept(cx);
        let Some(message) = slot.take() else {
            return Poll::Ready(());
        };
        match socket
            .routing
            .poll_send(socket.peers.list_mut(), message, cx)
        {
            Ok(()) => Poll::Ready(()),
            Err(message) => {
                *slot = Some(message);
                Poll::Pending
            }
        }
    }
}

impl WaitsForRoom for Dealer {
    fn poll_room(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        socket.peers.accept(cx);
        socket.routing.send.poll_ready(socket.peers.list_mut(), cx)
    }

    fn poll_send(
        socket: &mut Socket<Self>,
        slot: &mut Option<Message>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<()> {
        socket.peers.accept(cx);
        poll_load_balanced(socket.peers.list_mut(), &mut socket.routing.send, slot, cx)
    }
}

impl WaitsForRoom for Req {
    fn poll_room(socket: &mut Socket<Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        socket.peers.accept(cx);
        socket
            .routing
            .requester
            .poll_ready(socket.peers.list_mut(), cx)
    }

    /// The request awaited is abandoned whether or not this one goes
    /// through, as libzmq's relaxed REQ leaves its receiving state before
    /// it looks for a peer with room.
    fn poll_send(
        socket: &mut Socket<Self>,
        slot: &mut Option<Message>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<()> {
        socket.peers.accept(cx);
        let Some(body) = slot.take() else {
            return Poll::Ready(());
        };
        socket.abandon();
        let ReqRouting { requester, awaited } = &mut socket.routing;
        match requester.poll_send(socket.peers.list_mut(), body, cx) {
            Ok(outstanding) => {
                *awaited = Some(outstanding);
                socket.watch_for_reply();
                Poll::Ready(())
            }
            Err(body) => {
                *slot = Some(body);
                Poll::Pending
            }
        }
    }
}

impl<T: Receives> Socket<T> {
    /// This socket, to [`poll`](crate::poll()) until a receive would not
    /// wait. Once the poll reports it, `try_recv` returns at once.
    pub fn readable(&mut self) -> PollItem<'_> {
        PollItem::readable(self)
    }
}

impl<T: WaitsForRoom> Socket<T> {
    /// This socket, to [`poll`](crate::poll()) until a send would not wait.
    /// Once the poll reports it, `try_send` succeeds, unless the peer with
    /// room leaves first.
    pub fn writable(&mut self) -> PollItem<'_> {
        PollItem::writable(self)
    }
}

impl<T: Receives + WaitsForRoom> Socket<T> {
    /// This socket twice, to [`poll`](crate::poll()) until a receive would
    /// not wait and until a send would not, as libzmq's
    /// `ZMQ_POLLIN | ZMQ_POLLOUT`: the poll says which, as `zmq_poll`'s
    /// `revents` does. Either can be left out with
    /// [`when`](PollItem::when).
    ///
    /// ```
    /// # use zmq::{Context, Dealer};
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let context = Context::new()?;
    /// let mut a = context.socket::<Dealer>()?;
    /// a.bind("inproc://both")?;
    /// let mut b = context.socket::<Dealer>()?;
    /// b.connect("inproc://both")?;
    /// // Nothing to receive yet, but room to send.
    /// let (readable, writable) = b.readable_and_writable();
    /// assert_eq!(zmq::poll([readable, writable])?, [false, true]);
    /// assert!(b.try_send("hello").is_ok());
    /// # Ok(())
    /// # }
    /// ```
    pub fn readable_and_writable(&mut self) -> (PollItem<'_>, PollItem<'_>) {
        PollItem::both(self)
    }
}

impl<T: Receives> PollReadable for Socket<T> {
    /// Receives into `pending` rather than peeking: SUB, DISH and others
    /// drop messages as they receive, so a message in a pipe does not mean
    /// a receive would return one.
    fn poll_readable(&mut self, cx: &mut TaskContext<'_>) -> Poll<()> {
        if self.pending.is_none() {
            let Poll::Ready(received) = T::poll_next(self, cx) else {
                return Poll::Pending;
            };
            self.pending = Some(received);
        }
        Poll::Ready(())
    }
}

impl<T: WaitsForRoom> PollWritable for Socket<T> {
    fn poll_writable(&mut self, cx: &mut TaskContext<'_>) -> Poll<()> {
        T::poll_room(self, cx)
    }
}

/// Sends each message to every SUB peer subscribed to a prefix of its
/// first frame (RFC 29). Never blocks: a subscriber whose queue is full
/// misses the message, as in libzmq.
#[derive(Debug)]
pub enum Pub {}

/// Receives what its PUB peers publish on the topics it subscribes to
/// (RFC 29). Subscribed to nothing at first, so it receives nothing until
/// [`subscribe`](Socket::subscribe) is called. Its subscriptions are never
/// dropped: they go to peers whatever its send HWM.
#[derive(Debug)]
pub enum Sub {}

/// A PUB that also receives: each topic's first subscription and last
/// cancellation across its peers, and whatever XSUB peers send upstream,
/// as [`XPubEvent`]s (RFC 29). Used to build proxies and to see what
/// subscribers want.
#[derive(Debug)]
pub enum XPub {}

/// A SUB that also sends: [`send`](Socket::send) goes to every publisher
/// (RFC 29). Used with [`XPub`] to build proxies. Subscriptions are never
/// dropped; other messages are, for a publisher at the send HWM, as in
/// libzmq.
///
/// It delivers every message that arrives, so it has no matching to
/// invert: that is its publishers' to do.
///
/// ```compile_fail,E0599
/// # let context = zmq::Context::new().unwrap();
/// let mut xsub = context.socket::<zmq::XSub>().unwrap();
/// xsub.set_invert_matching(true);
/// ```
#[derive(Debug)]
pub enum XSub {}

impl sealed::Sealed for XPub {}
impl SocketType for XPub {
    const KIND: zmtp::SocketType = zmtp::SocketType::XPub;
    type Routing = Publisher;
    type Received = XPubEvent;

    /// A publisher that keeps its peers' events.
    fn routing() -> Publisher {
        Publisher::with_events()
    }
}

/// An XPUB that decides its peers' subscriptions, as libzmq's
/// `ZMQ_XPUB_MANUAL`: each subscription and cancel a peer sends arrives as
/// a [`SubscriptionRequest`] and has no effect until the application acts
/// on it, by accepting it or subscribing that peer to something else. It
/// announces itself as XPUB.
#[derive(Debug)]
pub enum ManualXPub {}

impl sealed::Sealed for ManualXPub {}
impl SocketType for ManualXPub {
    const KIND: zmtp::SocketType = zmtp::SocketType::XPub;
    type Routing = Publisher;
    type Received = (zmq_core::PeerKey, XPubEvent);

    /// A publisher that leaves subscriptions to the application.
    fn routing() -> Publisher {
        Publisher::manual()
    }
}

impl sealed::Sealed for XSub {}
impl SocketType for XSub {
    const KIND: zmtp::SocketType = zmtp::SocketType::XSub;
    type Routing = Subscriber;
    type Received = Message;

    /// SUB's, delivering every message, as libzmq's XSUB does. Only SUB
    /// filters by topic.
    fn routing() -> Subscriber {
        let mut subscriber = Subscriber::default();
        subscriber.set_deliver_all(true);
        subscriber
    }
}

/// Talks to exactly one other PAIR socket, both ways (RFC 31). The first
/// peer to arrive is the one; others are turned away until its session
/// ends for good. Waits while there is no peer or it has no room; never
/// drops a message.
#[derive(Debug)]
pub enum Pair {}

impl sealed::Sealed for Pair {}
impl SocketType for Pair {
    const KIND: zmtp::SocketType = zmtp::SocketType::Pair;
    type Routing = PairRouting;
    type Received = Message;
}

impl sealed::Sealed for Pub {}
impl SocketType for Pub {
    const KIND: zmtp::SocketType = zmtp::SocketType::Pub;
    type Routing = Publisher;
    type Received = Infallible;
}

impl sealed::Sealed for Sub {}
impl SocketType for Sub {
    const KIND: zmtp::SocketType = zmtp::SocketType::Sub;
    type Routing = Subscriber;
    type Received = Message;
}

/// Sends messages round robin to its PULL peers (RFC 30). Waits while no
/// peer has room; never drops a message.
#[derive(Debug)]
pub enum Push {}

/// Receives messages fairly from its PUSH peers (RFC 30).
#[derive(Debug)]
pub enum Pull {}

impl sealed::Sealed for Push {}
impl SocketType for Push {
    const KIND: zmtp::SocketType = zmtp::SocketType::Push;
    type Routing = LoadBalancer;
    type Received = Infallible;

    /// PUSH never receives: what peers send is discarded.
    fn routing() -> LoadBalancer {
        LoadBalancer::send_only()
    }
}

impl sealed::Sealed for Pull {}
impl SocketType for Pull {
    const KIND: zmtp::SocketType = zmtp::SocketType::Pull;
    type Routing = FairQueue;
    type Received = Message;
}

/// Sends round robin to, and receives fairly from, its peers (RFC 28):
/// REP, ROUTER or other DEALERs. Waits while no peer has room.
#[derive(Debug)]
pub enum Dealer {}

/// Receives from its peers tagged with their [`RoutingId`], and sends to a
/// peer by routing id (RFC 28). Sending to an unknown routing id fails
/// rather than dropping the message, as libzmq's `ZMQ_ROUTER_MANDATORY`;
/// [`try_send`](Socket::try_send) and ignoring the error is libzmq's
/// default, which drops it.
#[derive(Debug)]
pub enum Router {}

/// Sends requests and receives their replies in lockstep (RFC 28): each
/// [`request`](Socket::request) goes to the next REP or ROUTER peer with
/// room, and only that peer's reply is accepted. `send` and
/// `try_recv` are its two halves, for a loop that
/// [polls](crate::poll()) the socket among others.
#[derive(Debug)]
pub enum Req {}

/// Receives requests fairly and answers each with one reply (RFC 28). The
/// [`Request`] returned by [`recv`](Socket::recv) borrows the socket until
/// it is answered or dropped.
#[derive(Debug)]
pub enum Rep {}

/// REQ's routing, and the request it awaits a reply to.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct ReqRouting {
    requester: Requester,
    /// The request a send started, until its reply is taken or another
    /// send or request abandons it.
    awaited: Option<Outstanding>,
}

impl sealed::Sealed for Req {}
impl SocketType for Req {
    const KIND: zmtp::SocketType = zmtp::SocketType::Req;
    type Routing = ReqRouting;
    type Received = Result<Message, PeerGone>;
}

impl sealed::Sealed for Rep {}
impl SocketType for Rep {
    const KIND: zmtp::SocketType = zmtp::SocketType::Rep;
    type Routing = Replier;
    type Received = Received;
}

/// DEALER's routing: load-balanced sends, fair-queued receives.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct DealerRouting {
    pub(crate) send: LoadBalancer,
    pub(crate) recv: FairQueue,
}

/// ROUTER's routing: fair-queued receives tagged by routing id.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct RouterRouting {
    recv: FairQueue,
    table: RouterTable,
}

impl sealed::Sealed for Dealer {}
impl SocketType for Dealer {
    const KIND: zmtp::SocketType = zmtp::SocketType::Dealer;
    type Routing = DealerRouting;
    type Received = Message;
}

impl sealed::Sealed for Router {}
impl SocketType for Router {
    const KIND: zmtp::SocketType = zmtp::SocketType::Router;
    type Routing = RouterRouting;
    type Received = (RoutingId, Message);
}

/// A socket of type `T`. What it can do depends on `T`: a
/// `Socket<Push>` can only send and a `Socket<Pull>` can only receive.
pub struct Socket<T: SocketType> {
    peers: Peers,
    routing: T::Routing,
    /// Where its last bind or connect went, as libzmq's
    /// `ZMQ_LAST_ENDPOINT`.
    last_endpoint: Option<String>,
    /// Where it is bound, as `bind` reported it, for `unbind`.
    bound: Vec<(Endpoint, EndpointId)>,
    /// What it connected to, as written and as parsed, for `disconnect`.
    connected: Vec<(String, Target, EndpointId)>,
    /// What a poll for readability received, which the next receive
    /// returns.
    pub(crate) pending: Option<T::Received>,
    /// Its file descriptor, once [`fd`](Self::fd) has made one.
    pub(crate) signal: Option<Signal>,
    /// Its place among the sockets its context may have open.
    _slot: SocketSlot,
    _type: PhantomData<T>,
}

/// libzmq's `xsub_t` and `dish_t` start with a linger of zero, so that a
/// socket being closed does not wait for its subscriptions to be sent.
fn default_linger<T: SocketType>() -> Linger {
    use zmtp::SocketType::{Dish, Sub, XSub};
    match T::KIND {
        Sub | XSub | Dish => Linger::For(Duration::ZERO),
        _ => Linger::Forever,
    }
}

/// libzmq's `is_single_connect`: a DEALER, SUB, PUB or REQ ignores a
/// connect to an endpoint it holds, over any transport but `inproc`.
fn connects_once<T: SocketType>() -> bool {
    use zmtp::SocketType::{Dealer, Pub, Req, Sub};
    matches!(T::KIND, Dealer | Sub | Pub | Req)
}

impl<T: SocketType> Socket<T> {
    pub(crate) fn new(
        context: zmq_core::Context,
        options: SocketOptions,
        slot: SocketSlot,
    ) -> Self {
        // As libzmq's `ZMQ_BLOCKY`: a socket of a context that does not
        // block lingers only if told to.
        let linger = options.linger.unwrap_or_else(|| {
            if context.blocky() {
                default_linger::<T>()
            } else {
                Linger::For(Duration::ZERO)
            }
        });
        let config = ConnectionConfig {
            identity: options.identity,
            send_hwm: options.send_hwm,
            recv_hwm: options.recv_hwm,
            immediate: options.immediate,
            linger: SharedLinger::new(linger),
            reconnect: options.reconnect,
            max_message_size: options.max_message_size,
            max_multipart_size: options.max_multipart_size,
            message_properties: options.message_properties,
            security: options.security,
            zap_domain: options.zap_domain,
            zap_enforce_domain: options.zap_enforce_domain,
            heartbeat: options.heartbeat,
            tcp_keepalive: options.tcp_keepalive,
            tcp: zmq_core::TcpTuning {
                type_of_service: options.type_of_service,
                bind_to_device: options.bind_to_device,
                busy_poll: None,
                send_buffer: options.send_buffer,
                recv_buffer: options.recv_buffer,
                priority: 0,
                max_retransmit: options.tcp_max_retransmit,
                ipv6: options.ipv6.unwrap_or_else(|| context.ipv6()),
            },
            backlog: options.backlog,
            socks_proxy: options.socks_proxy.map(|proxy| proxy.0),
            handshake_timeout: options.handshake_timeout,
            connect_timeout: options.connect_timeout,
            affinity: options.affinity,
            ..ConnectionConfig::new(T::KIND)
        };
        Self {
            peers: Peers::new(context, config),
            routing: T::routing(),
            last_endpoint: None,
            bound: Vec::new(),
            connected: Vec::new(),
            pending: None,
            signal: None,
            _slot: slot,
            _type: PhantomData,
        }
    }

    /// Takes in peers the socket's listeners accepted, registering `cx`
    /// with them, then lends out the peers and the routing state together.
    #[cfg(feature = "draft")]
    pub(crate) fn parts_accepting(
        &mut self,
        cx: &mut TaskContext<'_>,
    ) -> (&mut PeerList, &mut T::Routing) {
        self.peers.accept(cx);
        (self.peers.list_mut(), &mut self.routing)
    }

    /// Changes [`SocketOptions::linger`], as libzmq's `ZMQ_LINGER` does on a
    /// live socket: for every connection the socket has or makes, since
    /// the linger is read when the socket is dropped. Set it to zero just
    /// before dropping the socket to abandon what is queued.
    pub fn set_linger(&mut self, linger: Linger) {
        self.peers.config_mut().linger.set(linger);
    }

    /// Changes [`SocketOptions::send_hwm`], as libzmq's `ZMQ_SNDHWM` does
    /// on a live socket: for the connections the socket has, and for binds
    /// and connects made from now on. A lower mark discards nothing: sends
    /// wait, or drop, until the queue is below it. A listener already bound
    /// gives the peers it accepts from now on the mark it was bound with,
    /// as libzmq's does.
    pub fn set_send_hwm(&mut self, hwm: impl Into<crate::Hwm>) {
        self.peers.set_send_hwm(hwm.into());
    }

    /// Changes [`SocketOptions::recv_hwm`], as libzmq's `ZMQ_RCVHWM` does
    /// on a live socket, as [`set_send_hwm`](Self::set_send_hwm) does for
    /// the other direction.
    pub fn set_recv_hwm(&mut self, hwm: impl Into<crate::Hwm>) {
        self.peers.set_recv_hwm(hwm.into());
    }

    /// Changes [`SocketOptions::identity`] for binds and connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_identity(&mut self, identity: crate::Identity) {
        self.peers.config_mut().identity = identity;
    }

    /// Changes [`SocketOptions::reconnect`] for binds and connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_reconnect(&mut self, reconnect: crate::Reconnect) {
        self.peers.config_mut().reconnect = reconnect;
    }

    /// Changes [`SocketOptions::immediate`] for binds and connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_immediate(&mut self, immediate: bool) {
        self.peers.config_mut().immediate = immediate;
    }

    /// Changes [`SocketOptions::max_message_size`] for binds and connects
    /// made from now on; `None` is no limit again, libzmq's -1. Those
    /// already made keep what they had, as in libzmq.
    pub fn set_max_message_size(&mut self, octets: Option<u64>) {
        self.peers.config_mut().max_message_size = octets;
    }

    /// Changes [`SocketOptions::max_multipart_size`] for binds and connects
    /// made from now on; `None` is no limit again. Those already made
    /// keep what they had.
    pub fn set_max_multipart_size(&mut self, octets: Option<u64>) {
        self.peers.config_mut().max_multipart_size = octets;
    }

    /// Changes [`SocketOptions::message_properties`] for binds and connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_message_properties(&mut self, message_properties: crate::MessageProperties) {
        self.peers.config_mut().message_properties = message_properties;
    }

    /// Changes [`SocketOptions::security`] for binds and connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_security(&mut self, security: crate::Security) {
        self.peers.config_mut().security = security;
    }

    /// Changes [`SocketOptions::zap_domain`] for binds and connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_zap_domain(&mut self, domain: crate::ZapDomain) {
        self.peers.config_mut().zap_domain = domain;
    }

    /// Changes [`SocketOptions::zap_enforce_domain`] for binds and connects
    /// made from now on. Those already made keep what they had, as in
    /// libzmq.
    pub fn set_zap_enforce_domain(&mut self, enforce: bool) {
        self.peers.config_mut().zap_enforce_domain = enforce;
    }

    /// Changes [`SocketOptions::heartbeat`] for binds and connects made
    /// from now on; `None` is no heartbeats again, libzmq's interval of
    /// zero. Those already made keep what they had, as in libzmq.
    pub fn set_heartbeat(&mut self, heartbeat: Option<crate::Heartbeat>) {
        self.peers.config_mut().heartbeat = heartbeat;
    }

    /// Changes [`SocketOptions::tcp_keepalive`] for binds and connects
    /// made from now on; `None` leaves probes to the system again,
    /// libzmq's -1. Those already made keep what they had, as in libzmq.
    pub fn set_tcp_keepalive(&mut self, keepalive: Option<crate::TcpKeepalive>) {
        self.peers.config_mut().tcp_keepalive = keepalive;
    }

    /// Changes [`SocketOptions::backlog`] for binds made from now on. Those
    /// already made keep what they had, as in libzmq.
    pub fn set_backlog(&mut self, backlog: u32) {
        self.peers.config_mut().backlog = backlog;
    }

    /// Changes [`SocketOptions::type_of_service`] for binds and connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_type_of_service(&mut self, type_of_service: u8) {
        self.peers.config_mut().tcp.type_of_service = type_of_service;
    }

    /// Changes [`SocketOptions::bind_to_device`] for binds and connects
    /// made from now on; `None` is no interface again, libzmq's empty
    /// string. Those already made keep what they had, as in libzmq.
    pub fn set_bind_to_device(&mut self, device: Option<&str>) {
        self.peers.config_mut().tcp.bind_to_device = device.map(str::to_owned);
    }

    /// Changes [`SocketOptions::send_buffer`] for binds and connects made
    /// from now on; `None` leaves the system's. Those already made keep
    /// what they had, as in libzmq.
    pub fn set_send_buffer(&mut self, octets: Option<usize>) {
        self.peers.config_mut().tcp.send_buffer = octets;
    }

    /// Changes [`SocketOptions::recv_buffer`] for binds and connects made
    /// from now on; `None` leaves the system's. Those already made keep
    /// what they had, as in libzmq.
    pub fn set_recv_buffer(&mut self, octets: Option<usize>) {
        self.peers.config_mut().tcp.recv_buffer = octets;
    }

    /// Changes [`SocketOptions::tcp_max_retransmit`] for binds and connects
    /// made from now on. Those already made keep what they had, as in
    /// libzmq.
    pub fn set_tcp_max_retransmit(&mut self, limit: Duration) {
        self.peers.config_mut().tcp.max_retransmit = Some(limit);
    }

    /// Changes [`SocketOptions::affinity`] for binds and connects made
    /// from now on. Those already made stay on their threads, as in
    /// libzmq.
    pub fn set_affinity(&mut self, threads: u64) {
        self.peers.config_mut().affinity = threads;
    }

    /// Changes [`SocketOptions::connect_timeout`] for connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_connect_timeout(&mut self, timeout: Duration) {
        self.peers.config_mut().connect_timeout = Some(timeout);
    }

    /// Changes [`SocketOptions::ipv6`] for binds and connects made from now
    /// on. Those already made keep what they had, as in libzmq.
    pub fn set_ipv6(&mut self, ipv6: bool) {
        self.peers.config_mut().tcp.ipv6 = ipv6;
    }

    /// Changes [`SocketOptions::socks_proxy`] for connects made from now
    /// on; `None` is no proxy again, libzmq's empty string. Those
    /// already made keep what they had, as in libzmq.
    pub fn set_socks_proxy(&mut self, proxy: Option<crate::SocksProxy>) {
        self.peers.config_mut().socks_proxy = proxy.map(|proxy| proxy.0);
    }

    /// Changes [`SocketOptions::handshake_timeout`] for binds and connects made from
    /// now on. Those already made keep what they had, as in libzmq.
    pub fn set_handshake_timeout(&mut self, timeout: Duration) {
        self.peers.config_mut().handshake_timeout = Some(timeout);
    }

    /// When connections made from now on give up instead of reconnecting,
    /// as libzmq's `ZMQ_RECONNECT_STOP`, a draft option. Never by default:
    /// they retry as [`SocketOptions::reconnect`] says.
    ///
    /// A connection that gives up ends as one disconnected does. libzmq's
    /// `ZMQ_RECONNECT_STOP_AFTER_DISCONNECT` has no flag here:
    /// [`disconnect`](Self::disconnect) ends the retrying of its endpoint
    /// at once, and of no other.
    #[cfg(feature = "draft")]
    pub fn set_reconnect_stop(&mut self, stop: crate::ReconnectStop) {
        self.peers.config_mut().reconnect_stop = stop;
    }

    /// How long a blocking receive on a TCP socket busy-polls its device
    /// before sleeping, as libzmq's `ZMQ_BUSY_POLL`, a draft option
    /// (Linux's `SO_BUSY_POLL`), for binds and connects made from now on.
    /// `None`, the default, leaves the system's. Ignored where the system
    /// does not support or permit it.
    #[cfg(feature = "draft")]
    pub fn set_busy_poll(&mut self, busy_poll: Option<Duration>) {
        self.peers.config_mut().tcp.busy_poll = busy_poll;
    }

    /// The priority of what TCP connections send, as libzmq's
    /// `ZMQ_PRIORITY`, a draft option (Linux's `SO_PRIORITY`), for binds
    /// and connects made from now on. Zero, the default, leaves the
    /// system's. Ignored where the system does not support or permit it:
    /// above 6 it takes `CAP_NET_ADMIN`.
    #[cfg(feature = "draft")]
    pub fn set_priority(&mut self, priority: u32) {
        self.peers.config_mut().tcp.priority = priority;
    }

    /// Adds a property announced to the peers of binds and connects made
    /// from now on, as libzmq's `ZMQ_METADATA`, a draft option. A peer reads
    /// it from the messages it receives, with [`Message::property`].
    ///
    /// The name must start with `X-` and the value must not be empty. A
    /// name already added keeps its first value, as in libzmq.
    #[cfg(feature = "draft")]
    pub fn add_metadata(
        &mut self,
        name: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<(), crate::InvalidMetadata> {
        self.peers.config_mut().add_metadata(name, value)
    }

    /// A new monitor of this socket's events, as libzmq's
    /// `zmq_socket_monitor`: its listeners binding, accepting and closing,
    /// and its connections connecting, completing or failing handshakes,
    /// and disconnecting. Monitors hear events from when they are made, so
    /// make one before binding or connecting to hear everything.
    pub fn monitor(&self) -> crate::Monitor {
        crate::Monitor::new(self.peers.monitor())
    }

    /// A new monitor of only the kinds of event in `mask`, as the mask
    /// libzmq's `zmq_socket_monitor` takes. A kind that is not asked for
    /// takes no room in the monitor's queue, so that a busy socket's
    /// connects and handshakes do not crowd out the events wanted.
    ///
    /// ```
    /// use zmq::{Context, EventMask, Pull};
    ///
    /// let context = Context::new()?;
    /// let mut pull = context.socket::<Pull>()?;
    /// let mut failures = pull.monitor_of(EventMask::BIND_FAILED | EventMask::ACCEPT_FAILED);
    /// pull.bind("tcp://127.0.0.1:*")?;
    /// // Listening is not among them.
    /// assert_eq!(failures.try_recv()?, None);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn monitor_of(&self, mask: crate::EventMask) -> crate::Monitor {
        crate::Monitor::new(self.peers.monitor_of(mask))
    }

    /// Asks for an [`EventKind::PipesStats`](crate::EventKind::PipesStats)
    /// about each of the socket's connections, as libzmq's draft
    /// `zmq_socket_monitor_pipes_stats`: how many messages each has
    /// queued towards its peer and from it. The events reach monitors
    /// that ask for [`EventMask::PIPES_STATS`](crate::EventMask::PIPES_STATS),
    /// as [`monitor`](Self::monitor) does, shortly after the call.
    ///
    /// Fails if no monitor asks for them, or the socket has no
    /// connections. Like libzmq's, it asks about the connections the
    /// socket had taken in when it last sent or received. A connection
    /// not yet made reports too, with no local address. An `inproc`
    /// connection reports nothing.
    #[cfg(feature = "draft")]
    pub fn monitor_pipes_stats(&mut self) -> Result<(), crate::PipesStatsError> {
        self.peers.ask_pipes_stats()
    }

    /// Binds `endpoint`, such as `tcp://*:5555`, `tcp://127.0.0.1:*`,
    /// `tcp://eth0:5555` (an interface), `ipc:///tmp/feed`, `ipc://*`, `ipc://@name` (Linux, Android) or
    /// `inproc://name`, and accepts peers on it. Returns where it is bound:
    /// the actual port for `tcp://…:*`, and the fresh path for `ipc://*`.
    ///
    /// Dropping the socket, as [unbinding](Self::unbind), returns once its
    /// addresses are free to bind again, and removes an `ipc` path's socket
    /// file. A leftover socket file nobody listens on is replaced, but a
    /// live socket or any other file is `AddrInUse`. An abstract
    /// `ipc://@name` has no file: a live name is `AddrInUse`.
    ///
    /// Connections already waiting for an `inproc` name join the socket in
    /// the bind, as in libzmq, so a SUB that binds subscribes on them at
    /// once.
    pub fn bind(&mut self, endpoint: impl ToEndpoint) -> Result<Endpoint, Error> {
        let endpoint = endpoint.written();
        let endpoint = &*endpoint;
        self.alive()?;
        endpoint::compatible(endpoint, T::KIND, true)?;
        let ipv6 = self.ipv6();
        let target = endpoint::bind_target(endpoint, ipv6)?;
        self.served(&target)?;
        let (id, bound) = match target {
            Target::Tcp(addr) => self
                .peers
                .bind(addr, || {
                    endpoint::bind_addr(endpoint, false).map_err(std::io::Error::other)
                })
                .map(|(id, addr)| (id, Endpoint::Tcp(addr))),
            Target::TcpHost { .. } => unreachable!("a bind resolves its host at once"),
            #[cfg(unix)]
            Target::Ipc(path) => self
                .peers
                .bind_ipc(&path)
                .map(|id| (id, Endpoint::Ipc(path))),
            #[cfg(unix)]
            Target::IpcAnywhere => self
                .peers
                .bind_ipc_anywhere()
                .map(|(id, path)| (id, Endpoint::Ipc(path))),
            #[cfg(not(unix))]
            Target::Ipc(_) | Target::IpcAnywhere => unreachable!("ipc is refused when parsing"),
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Target::IpcAbstract(name) => self
                .peers
                .bind_ipc_abstract(&name)
                .map(|id| (id, Endpoint::IpcAbstract(name))),
            Target::Inproc(name) => self
                .peers
                .bind_inproc(&name)
                .map(|id| (id, Endpoint::Inproc(name))),
        }
        .map_err(Error::Io)?;
        self.bound.push((bound.clone(), id));
        self.last_endpoint = Some(bound.to_string());
        // Connections already waiting for an inproc name join now, as
        // libzmq attaches them in the bind, so a SUB subscribes on them at
        // once rather than when next used.
        self.peers.accept(&mut noop());
        self.routing.connected(self.peers.list_mut());
        Ok(bound)
    }

    /// Stops listening on `endpoint`, as libzmq's `zmq_unbind`, and closes
    /// the connections accepted there. What those peers sent is discarded;
    /// what was queued to them is still delivered within the
    /// [`linger`](SocketOptions::linger). An `inproc` name's connections
    /// stay, as in libzmq: only the name is freed.
    ///
    /// `endpoint` is as [`bind`](Self::bind) took it or as it returned it:
    /// `tcp://*:5555` and `tcp://0.0.0.0:5555` are the same bind, but a
    /// wildcard port or `ipc://*` must be given as bound. Returns once the
    /// address can be bound again. Fails with [`Error::UnknownEndpoint`] if
    /// the socket is not bound there.
    pub fn unbind(&mut self, endpoint: impl ToEndpoint) -> Result<(), Error> {
        let endpoint = endpoint.written();
        let endpoint = &*endpoint;
        endpoint::compatible(endpoint, T::KIND, true)?;
        let wanted = endpoint::bind_target(endpoint, self.ipv6())?.into_endpoint();
        let mut found = Vec::new();
        self.bound.retain(|(bound, id)| {
            let keep = Some(bound) != wanted.as_ref();
            if !keep {
                found.push((matches!(bound, Endpoint::Inproc(_)), *id));
            }
            keep
        });
        if found.is_empty() {
            return Err(Error::UnknownEndpoint(endpoint.to_owned()));
        }
        for (inproc, id) in found {
            if inproc {
                self.peers.unbind_inproc(id);
                self.routing.connected(self.peers.list_mut());
            } else {
                self.peers.close(id);
            }
        }
        Ok(())
    }

    /// Connects to `endpoint`, such as `tcp://localhost:5555`,
    /// `tcp://eth0:*;localhost:5555` (from an interface or address),
    /// `ipc:///tmp/feed`, `ipc://@name` (Linux, Android) or
    /// `inproc://name`, or to the [`Endpoint`] a [`bind`](Self::bind)
    /// returned. Returns at once; messages queue until the connection
    /// is up, and a TCP or IPC connection retries until something listens
    /// and reconnects if it breaks. An `inproc`
    /// connection waits for its name to be bound in this socket's context,
    /// and ends for good when the bound socket is dropped.
    ///
    /// A DEALER, SUB, PUB or REQ connects to an endpoint once, as in
    /// libzmq: connecting again to one written the same way succeeds and
    /// does nothing, until it is [disconnected](Self::disconnect). So does
    /// connecting to an endpoint the socket is bound to, written as
    /// [`bind`](Self::bind) returned it. Over `inproc`, and for every other
    /// socket type, each connect makes a connection.
    pub fn connect(&mut self, endpoint: impl ToEndpoint) -> Result<(), Error> {
        self.connect_key(&endpoint.written()).map(drop)
    }

    /// Where the last bind or connect went, as libzmq's
    /// `ZMQ_LAST_ENDPOINT`: what [`bind`](Self::bind) returned, or what
    /// [`connect`](Self::connect) was given, as it was written. `None`
    /// until there is one. A connect that did nothing, to an endpoint
    /// the socket holds, leaves it as it was.
    #[must_use]
    pub fn last_endpoint(&self) -> Option<&str> {
        self.last_endpoint.as_deref()
    }

    /// Accepts peers on a TCP listener the application made, as libzmq's
    /// `ZMQ_USE_FD` gives a bind a descriptor to use: one a service
    /// manager hands over, as systemd's socket activation does, or one
    /// that needs options set before it is bound. It is used as it is:
    /// the options a [`bind`](Self::bind) applies to its listener, such
    /// as the backlog, are the application's to have set. Returns where
    /// it is bound, as `bind` does. The listener is closed when that is
    /// [unbound](Self::unbind) or the socket dropped.
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    /// let context = zmq::Context::new()?;
    /// let mut pull = context.socket::<zmq::Pull>()?;
    /// let bound = pull.bind_tcp_listener(listener)?;
    /// let mut push = context.socket::<zmq::Push>()?;
    /// push.connect(bound)?;
    /// push.send("job")?;
    /// assert_eq!(pull.recv()?, zmq::Message::from("job"));
    /// # Ok(())
    /// # }
    /// ```
    pub fn bind_tcp_listener(
        &mut self,
        listener: std::net::TcpListener,
    ) -> Result<Endpoint, Error> {
        self.alive()?;
        if !self.peers.has_io_threads() {
            return Err(Error::NoIoThread);
        }
        let (id, addr) = self.peers.listen_on(listener).map_err(Error::Io)?;
        Ok(self.bound_at(Endpoint::Tcp(addr), id))
    }

    /// As [`bind_tcp_listener`](Self::bind_tcp_listener) for a Unix
    /// domain socket, over `ipc`. Its file is not removed when the
    /// listener closes: libzmq leaves that to whoever made it. Fails
    /// with `InvalidInput` if the listener is bound to no name.
    #[cfg(unix)]
    pub fn bind_unix_listener(
        &mut self,
        listener: std::os::unix::net::UnixListener,
    ) -> Result<Endpoint, Error> {
        self.alive()?;
        if !self.peers.has_io_threads() {
            return Err(Error::NoIoThread);
        }
        let bound = endpoint::of_unix_listener(&listener).map_err(Error::Io)?;
        let id = self
            .peers
            .listen_on_ipc(listener, bound.to_string())
            .map_err(Error::Io)?;
        Ok(self.bound_at(bound, id))
    }

    /// Records a listener the socket now has.
    fn bound_at(&mut self, bound: Endpoint, id: EndpointId) -> Endpoint {
        self.bound.push((bound.clone(), id));
        self.last_endpoint = Some(bound.to_string());
        bound
    }

    /// Whether [`SocketOptions::immediate`] is set for connects made now.
    #[cfg(feature = "draft")]
    pub(crate) fn is_immediate(&mut self) -> bool {
        self.peers.config_mut().immediate
    }

    /// Whether binds and connects made now resolve to IPv6
    /// ([`SocketOptions::ipv6`]).
    fn ipv6(&mut self) -> bool {
        self.peers.config_mut().tcp.ipv6
    }

    /// Fails if `target` needs an I/O thread and the context has none.
    fn served(&self, target: &Target) -> Result<(), Error> {
        if matches!(target, Target::Inproc(_)) || self.peers.has_io_threads() {
            Ok(())
        } else {
            Err(Error::NoIoThread)
        }
    }

    /// Whether `endpoint` is written as one the socket is connected or
    /// bound to. libzmq keeps both in one map, which its
    /// `is_single_connect` looks in.
    fn holds(&self, endpoint: &str) -> bool {
        self.connected
            .iter()
            .any(|(written, ..)| written == endpoint)
            || self
                .bound
                .iter()
                .any(|(bound, _)| bound.to_string() == endpoint)
    }

    /// Connects to `endpoint` and returns the new peer, unless
    /// [`immediate`](SocketOptions::immediate) defers it or the socket
    /// [connects once](connects_once) and holds the endpoint already.
    pub(crate) fn connect_key(
        &mut self,
        endpoint: &str,
    ) -> Result<Option<zmq_core::PeerKey>, Error> {
        self.alive()?;
        endpoint::compatible(endpoint, T::KIND, false)?;
        let target = endpoint::connect_target(endpoint, self.ipv6())?;
        self.served(&target)?;
        if connects_once::<T>() && !matches!(target, Target::Inproc(_)) && self.holds(endpoint) {
            return Ok(None);
        }
        let (id, key) = match &target {
            Target::Tcp(addr) => self.peers.connect(*addr),
            Target::TcpHost { host, port, source } => self.peers.connect_host(host, *port, *source),
            #[cfg(unix)]
            Target::Ipc(path) => self.peers.connect_ipc(path),
            #[cfg(not(unix))]
            Target::Ipc(_) => unreachable!("ipc is refused when parsing"),
            Target::IpcAnywhere => unreachable!("refused when parsing"),
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Target::IpcAbstract(name) => self.peers.connect_ipc_abstract(name),
            Target::Inproc(name) => {
                let (id, key) = self.peers.connect_inproc(name);
                (id, Some(key))
            }
        };
        self.connected.push((endpoint.to_owned(), target, id));
        self.last_endpoint = Some(endpoint.to_owned());
        self.routing.connected(self.peers.list_mut());
        Ok(key)
    }

    /// Stops connecting to `endpoint`, as libzmq's `zmq_disconnect`: closes
    /// each connection made to it, so they no longer reconnect. What those
    /// peers sent is discarded; what was queued to them is still delivered
    /// within the [`linger`](SocketOptions::linger), if they are connected.
    ///
    /// `endpoint` is as [`connect`](Self::connect) took it, or resolves to
    /// the same address. Fails with [`Error::UnknownEndpoint`] if the socket
    /// has no connection to it.
    pub fn disconnect(&mut self, endpoint: impl ToEndpoint) -> Result<(), Error> {
        let endpoint = endpoint.written();
        let endpoint = &*endpoint;
        let ipv6 = self.ipv6();
        let as_written = self
            .connected
            .iter()
            .any(|(written, ..)| written == endpoint);
        // Parsed and resolved only when not given as written, sparing a
        // lookup.
        let wanted = if as_written {
            None
        } else {
            endpoint::compatible(endpoint, T::KIND, false)?;
            Some(endpoint::connect_target(endpoint, ipv6)?)
        };
        let wanted_addr = wanted.as_ref().and_then(|wanted| wanted.resolve(ipv6));
        let mut found = Vec::new();
        self.connected.retain(|(written, connected, id)| {
            let keep = match &wanted {
                None => written != endpoint,
                Some(wanted) => !connected.names(wanted, wanted_addr, ipv6),
            };
            if !keep {
                found.push(*id);
            }
            keep
        });
        if found.is_empty() {
            return Err(Error::UnknownEndpoint(endpoint.to_owned()));
        }
        for id in found {
            self.peers.close(id);
        }
        Ok(())
    }
}

impl Socket<Push> {
    /// Sends `message` if a peer has room, otherwise hands it back.
    pub fn try_send(&mut self, message: impl Into<Message>) -> Result<(), TrySendError<Message>> {
        self.try_send_message(message.into())
    }

    /// Sends `message`, blocking while no peer has room.
    ///
    /// `message` is anything a [`Message`] is made from. Bytes borrowed for
    /// less than `'static` are copied in with
    /// [`Frame::copy_from_slice`](crate::Frame::copy_from_slice).
    pub fn send(&mut self, message: impl Into<Message>) -> Result<(), Terminated> {
        self.send_message(message.into())
    }

    /// Sends `message`, blocking for at most `timeout` while no peer has
    /// room. Hands it back if there is still no room.
    pub fn send_timeout(
        &mut self,
        message: impl Into<Message>,
        timeout: Duration,
    ) -> Result<(), TrySendError<Message>> {
        self.send_message_timeout(message.into(), timeout)
    }

    /// Sends `message`, waiting while no peer has room.
    pub async fn send_async(&mut self, message: impl Into<Message>) -> Result<(), Terminated> {
        self.send_message_async(message.into()).await
    }
}

impl Socket<Pair> {
    /// Sends `message` if there is a peer with room, otherwise hands it
    /// back.
    pub fn try_send(&mut self, message: impl Into<Message>) -> Result<(), TrySendError<Message>> {
        self.try_send_message(message.into())
    }

    /// Sends `message`, blocking until there is a peer with room.
    ///
    /// `message` is anything a [`Message`] is made from. Bytes borrowed for
    /// less than `'static` are copied in with
    /// [`Frame::copy_from_slice`](crate::Frame::copy_from_slice).
    pub fn send(&mut self, message: impl Into<Message>) -> Result<(), Terminated> {
        self.send_message(message.into())
    }

    /// Sends `message`, blocking for at most `timeout` while there is no
    /// peer with room. Hands it back if there is still no room.
    pub fn send_timeout(
        &mut self,
        message: impl Into<Message>,
        timeout: Duration,
    ) -> Result<(), TrySendError<Message>> {
        self.send_message_timeout(message.into(), timeout)
    }

    /// Sends `message`, waiting until there is a peer with room.
    pub async fn send_async(&mut self, message: impl Into<Message>) -> Result<(), Terminated> {
        self.send_message_async(message.into()).await
    }

    /// The next message, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Message>, Terminated> {
        self.try_recv_next()
    }

    /// The next message, blocking until one arrives.
    pub fn recv(&mut self) -> Result<Message, Terminated> {
        self.recv_next()
    }

    /// The next message, blocking for at most `timeout`; `None` if none
    /// arrives in time.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Message>, Terminated> {
        self.recv_next_timeout(timeout)
    }

    /// The next message, waiting until one arrives.
    pub async fn recv_async(&mut self) -> Result<Message, Terminated> {
        self.recv_next_async().await
    }
}

/// A socket type that can greet each peer, as libzmq's `ZMQ_HELLO_MSG`
/// lets these do: DEALER, ROUTER, CLIENT, SERVER and PEER.
#[cfg(feature = "draft")]
pub trait SendsHello: SocketType {}

/// A socket type that can hear of a peer it accepted leaving, as libzmq's
/// `ZMQ_DISCONNECT_MSG` lets these do: ROUTER, SERVER and PEER.
#[cfg(feature = "draft")]
pub trait HearsDisconnects: SocketType {}

/// A socket type that can hear of a connection it made breaking, as
/// libzmq's `ZMQ_HICCUP_MSG` lets these do: DEALER, CLIENT and PEER.
#[cfg(feature = "draft")]
pub trait HearsHiccups: SocketType {}

#[cfg(feature = "draft")]
mod farewells {
    use super::{Dealer, HearsDisconnects, HearsHiccups, Router, SendsHello};
    use crate::draft::{Client, Peer, Server};

    impl SendsHello for Dealer {}
    impl SendsHello for Router {}
    impl SendsHello for Client {}
    impl SendsHello for Server {}
    impl SendsHello for Peer {}

    impl HearsDisconnects for Router {}
    impl HearsDisconnects for Server {}
    impl HearsDisconnects for Peer {}

    impl HearsHiccups for Dealer {}
    impl HearsHiccups for Client {}
    impl HearsHiccups for Peer {}
}

#[cfg(feature = "draft")]
impl<T: SendsHello> Socket<T> {
    /// What each peer of the binds and connects made from now on is sent
    /// first, on every connection and so again after each reconnection, as
    /// libzmq's `ZMQ_HELLO_MSG`, a draft option. One frame; empty, the
    /// default, sends nothing.
    pub fn set_hello_message(&mut self, hello: impl AsRef<[u8]>) {
        self.peers.config_mut().hello_message = Frame::copy_from_slice(hello.as_ref());
    }
}

#[cfg(feature = "draft")]
impl<T: HearsDisconnects> Socket<T> {
    /// What this socket receives from a peer when that peer's connection
    /// ends, after everything the peer sent, as libzmq's
    /// `ZMQ_DISCONNECT_MSG`, a draft option. One frame; empty, the default,
    /// delivers nothing.
    ///
    /// As in libzmq, only peers this socket accepted leave it, and only
    /// those whose handshake had completed: over `inproc`, those that
    /// connected to a name this socket bound. It applies to binds made
    /// from now on.
    pub fn set_disconnect_message(&mut self, disconnect: impl AsRef<[u8]>) {
        self.peers.config_mut().disconnect_message = Frame::copy_from_slice(disconnect.as_ref());
    }
}

#[cfg(feature = "draft")]
impl<T: HearsHiccups> Socket<T> {
    /// What this socket receives from a peer it connected to each time that
    /// connection breaks, before it reconnects, as libzmq's
    /// `ZMQ_HICCUP_MSG`, a draft option. One frame; empty, the default,
    /// delivers nothing.
    ///
    /// As in libzmq, only a connection whose handshake had completed leaves
    /// it, and `inproc` connections, which never break, never do. It
    /// applies to connects made from now on.
    pub fn set_hiccup_message(&mut self, hiccup: impl AsRef<[u8]>) {
        self.peers.config_mut().hiccup_message = Frame::copy_from_slice(hiccup.as_ref());
    }
}

/// A socket type that publishes to subscribers: PUB, XPUB and
/// [`ManualXPub`].
pub trait Publishes: SocketType {
    /// The type's routing, as the publisher it is.
    #[doc(hidden)]
    fn publisher(routing: &mut Self::Routing) -> &mut Publisher;
}

impl Publishes for Pub {
    fn publisher(routing: &mut Publisher) -> &mut Publisher {
        routing
    }
}

impl Publishes for XPub {
    fn publisher(routing: &mut Publisher) -> &mut Publisher {
        routing
    }
}

impl Publishes for ManualXPub {
    fn publisher(routing: &mut Publisher) -> &mut Publisher {
        routing
    }
}

impl<T: Publishes> Socket<T> {
    /// Sends `message` to every subscriber that wants it and has room.
    /// Never blocks. Returns how many subscribers it was queued for: none if
    /// nobody has subscribed to it yet, as subscriptions take a moment to
    /// arrive after connecting.
    ///
    /// `message` is anything a [`Message`] is made from. Bytes borrowed for
    /// less than `'static` are copied in with
    /// [`Frame::copy_from_slice`](crate::Frame::copy_from_slice).
    pub fn send(&mut self, message: impl Into<Message>) -> Result<usize, Terminated> {
        self.alive()?;
        self.peers.accept(&mut noop());
        Ok(T::publisher(&mut self.routing).send(self.peers.list_mut(), message.into()))
    }

    /// Sends `message` to every subscriber that wants it if all of them
    /// have room, otherwise hands it back, as libzmq's `ZMQ_XPUB_NODROP`.
    /// Returns how many subscribers it was queued for.
    pub fn try_send_all(
        &mut self,
        message: impl Into<Message>,
    ) -> Result<usize, TrySendError<Message>> {
        let mut slot = Some(message.into());
        let sent = match self.alive() {
            Ok(()) => ready(self.poll_send_all(&mut slot, &mut noop())).map(Ok),
            Err(terminated) => Some(Err(terminated)),
        };
        unsent(sent, &mut slot)
    }

    /// Sends `message` to every subscriber that wants it, blocking until
    /// all of them have room, as libzmq's `ZMQ_XPUB_NODROP`. Returns how
    /// many subscribers it was queued for.
    pub fn send_all(&mut self, message: impl Into<Message>) -> Result<usize, Terminated> {
        let mut slot = Some(message.into());
        wait::block_on(|cx| self.poll_alive(cx, |socket, cx| socket.poll_send_all(&mut slot, cx)))
    }

    /// Sends `message` to every subscriber that wants it, blocking for at
    /// most `timeout` until all of them have room, as libzmq's
    /// `ZMQ_XPUB_NODROP`. Returns how many subscribers it was queued for,
    /// or hands it back if one still has no room.
    pub fn send_all_timeout(
        &mut self,
        message: impl Into<Message>,
        timeout: Duration,
    ) -> Result<usize, TrySendError<Message>> {
        let mut slot = Some(message.into());
        let sent = wait::block_on_until(wait::deadline(timeout), |cx| {
            self.poll_alive(cx, |socket, cx| socket.poll_send_all(&mut slot, cx))
        });
        unsent(sent, &mut slot)
    }

    /// Sends `message` to every subscriber that wants it, waiting until all
    /// of them have room, as libzmq's `ZMQ_XPUB_NODROP`. Returns how many
    /// subscribers it was queued for.
    pub async fn send_all_async(
        &mut self,
        message: impl Into<Message>,
    ) -> Result<usize, Terminated> {
        let mut slot = Some(message.into());
        future::poll_fn(|cx| self.poll_alive(cx, |socket, cx| socket.poll_send_all(&mut slot, cx)))
            .await
    }

    pub(crate) fn poll_send_all(
        &mut self,
        slot: &mut Option<Message>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<usize> {
        self.peers.accept(cx);
        T::publisher(&mut self.routing).poll_send_all(self.peers.list_mut(), slot, cx)
    }

    /// Whether messages go to the subscribers that want none of their
    /// prefixes instead, as libzmq's `ZMQ_INVERT_MATCHING`. Its SUB peers
    /// should invert too, as they filter what arrives. Off by default.
    pub fn set_invert_matching(&mut self, on: bool) {
        T::publisher(&mut self.routing).set_invert_matching(on);
    }

    /// Whether the later frames of a message a subscriber sends are read
    /// as subscriptions only when its first frame is one, as libzmq's
    /// `ZMQ_ONLY_FIRST_SUBSCRIBE`, a draft option. Off by default: every
    /// frame that starts with `0x01` or `0x00` is read as one.
    #[cfg(feature = "draft")]
    pub fn set_only_first_subscribe(&mut self, on: bool) {
        T::publisher(&mut self.routing).set_only_first_subscribe(on);
    }

    /// How many distinct topics its subscribers hold between them, as
    /// libzmq's `ZMQ_TOPICS_COUNT`, a draft option. Subscriptions take a
    /// moment to arrive; those that have are counted.
    #[cfg(feature = "draft")]
    pub fn topics_count(&mut self) -> usize {
        self.peers.accept(&mut noop());
        let publisher = T::publisher(&mut self.routing);
        publisher.sync(self.peers.list_mut());
        publisher.topics_count()
    }
}

impl Socket<Sub> {
    /// How many distinct topics it is subscribed to, as libzmq's
    /// `ZMQ_TOPICS_COUNT`, a draft option. A topic subscribed twice counts
    /// once.
    #[cfg(feature = "draft")]
    #[must_use]
    pub fn topics_count(&self) -> usize {
        self.routing.topics_count()
    }

    /// Whether messages starting with none of the topics are received
    /// instead, as libzmq's `ZMQ_INVERT_MATCHING`. Its PUB peers must invert
    /// too, or they send only what is then dropped. Off by default.
    pub fn set_invert_matching(&mut self, on: bool) {
        self.routing.set_invert_matching(on);
    }

    /// Subscribes to messages whose first frame starts with `topic`. The
    /// empty topic matches everything. Subscribing to a topic again needs
    /// another [`unsubscribe`](Self::unsubscribe) to undo.
    pub fn subscribe(&mut self, topic: impl AsRef<[u8]>) {
        self.peers.accept(&mut noop());
        self.routing
            .subscribe(self.peers.list_mut(), topic.as_ref());
    }

    /// Removes one subscription to `topic`. Returns whether there was one.
    /// Messages already queued that no longer match are dropped.
    pub fn unsubscribe(&mut self, topic: impl AsRef<[u8]>) -> bool {
        self.peers.accept(&mut noop());
        let removed = self
            .routing
            .unsubscribe(self.peers.list_mut(), topic.as_ref());
        // One that a poll already took counts as queued.
        if self
            .pending
            .as_ref()
            .is_some_and(|message| !self.routing.wants(message))
        {
            self.pending = None;
        }
        removed
    }

    /// The next message on a subscribed topic, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Message>, Terminated> {
        self.try_recv_next()
    }

    /// The next message on a subscribed topic, blocking until one arrives.
    pub fn recv(&mut self) -> Result<Message, Terminated> {
        self.recv_next()
    }

    /// The next message on a subscribed topic, blocking for at most
    /// `timeout`; `None` if none arrives in time.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Message>, Terminated> {
        self.recv_next_timeout(timeout)
    }

    /// The next message on a subscribed topic, waiting until one arrives.
    pub async fn recv_async(&mut self) -> Result<Message, Terminated> {
        self.recv_next_async().await
    }
}

impl Socket<Pub> {
    /// What each peer connected or accepted from now on is sent first, as
    /// libzmq's `ZMQ_XPUB_WELCOME_MSG`, which its PUB takes too. A SUB
    /// receives it only if subscribed to it. None by default.
    pub fn set_welcome(&mut self, welcome: Option<Message>) {
        self.peers.set_greeting(welcome);
    }
}

impl Socket<XPub> {
    /// Which subscriptions and cancels [`recv`](Self::recv) reports, as
    /// libzmq's `ZMQ_XPUB_VERBOSE` and `ZMQ_XPUB_VERBOSER`. By default only
    /// a topic's first subscription and last cancel.
    pub fn set_verbosity(&mut self, verbosity: Verbosity) {
        self.routing.set_verbosity(verbosity);
    }

    /// What each peer connected or accepted from now on is sent first, as
    /// libzmq's `ZMQ_XPUB_WELCOME_MSG`. A SUB receives it only if
    /// subscribed to it. None by default.
    pub fn set_welcome(&mut self, welcome: Option<Message>) {
        self.peers.set_greeting(welcome);
    }

    /// The next event, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<XPubEvent>, Terminated> {
        self.try_recv_next()
    }

    /// The next event, blocking until one arrives.
    pub fn recv(&mut self) -> Result<XPubEvent, Terminated> {
        self.recv_next()
    }

    /// The next event, blocking for at most `timeout`; `None` if none
    /// arrives in time.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<XPubEvent>, Terminated> {
        self.recv_next_timeout(timeout)
    }

    /// The next event, waiting until one arrives.
    pub async fn recv_async(&mut self) -> Result<XPubEvent, Terminated> {
        self.recv_next_async().await
    }
}

impl Socket<ManualXPub> {
    /// What each peer connected or accepted from now on is sent first, as
    /// libzmq's `ZMQ_XPUB_WELCOME_MSG`. None by default.
    pub fn set_welcome(&mut self, welcome: Option<Message>) {
        self.peers.set_greeting(welcome);
    }

    /// The next request, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<SubscriptionRequest<'_>>, Terminated> {
        Ok(self
            .try_recv_next()?
            .map(|(peer, event)| self.lend(peer, event)))
    }

    /// The next request, blocking until one arrives.
    pub fn recv(&mut self) -> Result<SubscriptionRequest<'_>, Terminated> {
        let (peer, event) = self.recv_next()?;
        Ok(self.lend(peer, event))
    }

    /// The next request, blocking for at most `timeout`; `None` if none
    /// arrives in time.
    pub fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<SubscriptionRequest<'_>>, Terminated> {
        Ok(self
            .recv_next_timeout(timeout)?
            .map(|(peer, event)| self.lend(peer, event)))
    }

    /// The next request, waiting until one arrives.
    pub async fn recv_async(&mut self) -> Result<SubscriptionRequest<'_>, Terminated> {
        let (peer, event) = self.recv_next_async().await?;
        Ok(self.lend(peer, event))
    }

    /// Lends the socket to what a peer sent, to act on it.
    fn lend(&mut self, peer: zmq_core::PeerKey, event: XPubEvent) -> SubscriptionRequest<'_> {
        SubscriptionRequest {
            socket: self,
            peer,
            event,
        }
    }
}

/// What a peer of a [`ManualXPub`] sent: a subscription or cancel to decide
/// on, or a message. Acting on it affects that peer alone; dropping it
/// leaves the peer's subscriptions as they were. Once the peer has gone,
/// acting on it does nothing.
#[must_use = "a subscription has no effect until accepted"]
pub struct SubscriptionRequest<'a> {
    socket: &'a mut Socket<ManualXPub>,
    peer: zmq_core::PeerKey,
    event: XPubEvent,
}

impl SubscriptionRequest<'_> {
    /// What the peer sent.
    pub fn event(&self) -> &XPubEvent {
        &self.event
    }

    /// Does what the peer asked: subscribes or unsubscribes it. Returns
    /// whether the peer is still there; a message asks for nothing, so
    /// accepting it does nothing.
    pub fn accept(&mut self) -> bool {
        match &self.event {
            XPubEvent::Subscribe(topic) => self.apply(Subscription::Subscribe(topic.clone())),
            XPubEvent::Cancel(topic) => self.apply(Subscription::Cancel(topic.clone())),
            XPubEvent::Message(_) => self.socket.peers.list_mut().get(self.peer).is_some(),
        }
    }

    /// Subscribes the peer to `topic`. Returns whether the peer is still
    /// there.
    pub fn subscribe(&mut self, topic: impl Into<Frame>) -> bool {
        self.apply(Subscription::Subscribe(topic.into()))
    }

    /// Unsubscribes the peer from `topic`. Returns whether the peer is
    /// still there.
    pub fn unsubscribe(&mut self, topic: impl Into<Frame>) -> bool {
        self.apply(Subscription::Cancel(topic.into()))
    }

    /// Sends `message` to this peer alone, if it is subscribed to it and
    /// has room, as libzmq's `ZMQ_XPUB_MANUAL_LAST_VALUE` does after a
    /// subscription. Returns whether it was queued.
    ///
    /// `message` is anything a [`Message`] is made from. Bytes borrowed for
    /// less than `'static` are copied in with
    /// [`Frame::copy_from_slice`](crate::Frame::copy_from_slice).
    pub fn send(&mut self, message: impl Into<Message>) -> bool {
        let socket = &mut *self.socket;
        socket
            .routing
            .send_to(socket.peers.list_mut(), self.peer, message.into())
    }

    fn apply(&mut self, subscription: Subscription) -> bool {
        self.socket.routing.apply(self.peer, subscription)
    }
}

impl fmt::Debug for SubscriptionRequest<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscriptionRequest")
            .field("event", &self.event)
            .finish_non_exhaustive()
    }
}

impl Socket<XSub> {
    /// Whether the later frames of a message [`send`](Self::send) is given
    /// are read as subscriptions only when its first frame is one, as
    /// libzmq's `ZMQ_ONLY_FIRST_SUBSCRIBE`, a draft option. Off by default:
    /// every frame that starts with `0x01` or `0x00` is read as one.
    #[cfg(feature = "draft")]
    pub fn set_only_first_subscribe(&mut self, on: bool) {
        self.routing.set_only_first_subscribe(on);
    }

    /// Whether every unsubscription goes to the publishers, as libzmq's
    /// `ZMQ_XSUB_VERBOSE_UNSUBSCRIBE`, a draft option: even one of a topic
    /// subscribed more than once, or not at all. Off by default: only the
    /// unsubscription that ends a topic does.
    #[cfg(feature = "draft")]
    pub fn set_verbose_unsubscribe(&mut self, on: bool) {
        self.routing.set_verbose_unsubscribe(on);
    }

    /// How many distinct topics it is subscribed to, as libzmq's
    /// `ZMQ_TOPICS_COUNT`, a draft option. A topic subscribed twice counts
    /// once.
    #[cfg(feature = "draft")]
    #[must_use]
    pub fn topics_count(&self) -> usize {
        self.routing.topics_count()
    }

    /// Asks its publishers for messages whose first frame starts with
    /// `topic`, as [`Socket<Sub>::subscribe`] does. Unlike SUB, it does not
    /// filter what arrives: as libzmq's XSUB, it delivers every message.
    pub fn subscribe(&mut self, topic: impl AsRef<[u8]>) {
        self.peers.accept(&mut noop());
        self.routing
            .subscribe(self.peers.list_mut(), topic.as_ref());
    }

    /// Removes one subscription to `topic`. Returns whether there was one.
    pub fn unsubscribe(&mut self, topic: impl AsRef<[u8]>) -> bool {
        self.peers.accept(&mut noop());
        self.routing
            .unsubscribe(self.peers.list_mut(), topic.as_ref())
    }

    /// Sends `message` to every publisher. Never blocks. As in libzmq, a
    /// frame starting with `0x01` or `0x00` is a subscription and
    /// subscribes or unsubscribes to the rest of it, so one message can
    /// hold several; a publisher reads them the same way. An
    /// unsubscription the publishers are not to hear of, there being
    /// another subscription to its topic or none, is left out of what is
    /// sent.
    ///
    /// `message` is anything a [`Message`] is made from. Bytes borrowed for
    /// less than `'static` are copied in with
    /// [`Frame::copy_from_slice`](crate::Frame::copy_from_slice).
    pub fn send(&mut self, message: impl Into<Message>) -> Result<(), Terminated> {
        self.alive()?;
        self.peers.accept(&mut noop());
        self.routing
            .send_upstream(self.peers.list_mut(), message.into());
        Ok(())
    }

    /// Passes on what an [`XPub`] heard, as a proxy does: subscriptions
    /// become ours, and messages are sent upstream.
    pub fn forward(&mut self, event: XPubEvent) -> Result<(), Terminated> {
        match event {
            XPubEvent::Subscribe(topic) => self.subscribe(topic),
            XPubEvent::Cancel(topic) => {
                self.unsubscribe(topic);
            }
            XPubEvent::Message(message) => return self.send(message),
        }
        Ok(())
    }

    /// The next message, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Message>, Terminated> {
        self.try_recv_next()
    }

    /// The next message, blocking until one arrives.
    pub fn recv(&mut self) -> Result<Message, Terminated> {
        self.recv_next()
    }

    /// The next message, blocking for at most `timeout`; `None` if none
    /// arrives in time.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Message>, Terminated> {
        self.recv_next_timeout(timeout)
    }

    /// The next message, waiting until one arrives.
    pub async fn recv_async(&mut self) -> Result<Message, Terminated> {
        self.recv_next_async().await
    }
}

impl Socket<Pull> {
    /// The next message, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Message>, Terminated> {
        self.try_recv_next()
    }

    /// The next message, blocking until one arrives.
    pub fn recv(&mut self) -> Result<Message, Terminated> {
        self.recv_next()
    }

    /// The next message, blocking for at most `timeout`; `None` if none
    /// arrives in time.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Message>, Terminated> {
        self.recv_next_timeout(timeout)
    }

    /// The next message, waiting until one arrives.
    pub async fn recv_async(&mut self) -> Result<Message, Terminated> {
        self.recv_next_async().await
    }
}

impl Socket<Dealer> {
    /// Sends `message` if a peer has room, otherwise hands it back.
    pub fn try_send(&mut self, message: impl Into<Message>) -> Result<(), TrySendError<Message>> {
        self.try_send_message(message.into())
    }

    /// Sends `message`, blocking while no peer has room.
    ///
    /// `message` is anything a [`Message`] is made from. Bytes borrowed for
    /// less than `'static` are copied in with
    /// [`Frame::copy_from_slice`](crate::Frame::copy_from_slice).
    pub fn send(&mut self, message: impl Into<Message>) -> Result<(), Terminated> {
        self.send_message(message.into())
    }

    /// Sends `message`, blocking for at most `timeout` while no peer has
    /// room. Hands it back if there is still no room.
    pub fn send_timeout(
        &mut self,
        message: impl Into<Message>,
        timeout: Duration,
    ) -> Result<(), TrySendError<Message>> {
        self.send_message_timeout(message.into(), timeout)
    }

    /// Sends `message`, waiting while no peer has room.
    pub async fn send_async(&mut self, message: impl Into<Message>) -> Result<(), Terminated> {
        self.send_message_async(message.into()).await
    }

    /// The next message, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Message>, Terminated> {
        self.try_recv_next()
    }

    /// The next message, blocking until one arrives.
    pub fn recv(&mut self) -> Result<Message, Terminated> {
        self.recv_next()
    }

    /// The next message, blocking for at most `timeout`; `None` if none
    /// arrives in time.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Message>, Terminated> {
        self.recv_next_timeout(timeout)
    }

    /// The next message, waiting until one arrives.
    pub async fn recv_async(&mut self) -> Result<Message, Terminated> {
        self.recv_next_async().await
    }
    /// Whether each peer connected or accepted from now on is first sent an
    /// empty message, as libzmq's `ZMQ_PROBE_ROUTER`, so a ROUTER peer
    /// learns our routing id at once. Off by default.
    pub fn set_probe(&mut self, on: bool) {
        self.peers
            .set_greeting(on.then(|| Message::new(zmtp::Frame::new())));
    }
}

impl Socket<Req> {
    /// Whether each connection made from now on first sends an empty
    /// message, so that a ROUTER peer learns this socket's routing id
    /// before any request, as libzmq's `ZMQ_PROBE_ROUTER`. Off by
    /// default. A REP peer takes it for a request it cannot read, and
    /// drops it.
    pub fn set_probe(&mut self, on: bool) {
        self.peers
            .set_greeting(on.then(|| Message::new(zmtp::Frame::new())));
    }

    /// Tags requests with an id so that a reply to an abandoned request,
    /// such as a dropped [`request_async`](Self::request_async) future or
    /// one that another `send` followed, is
    /// recognised and dropped (libzmq's `ZMQ_REQ_CORRELATE`). Off by default.
    ///
    /// Without it, the next request to the same peer may receive the reply
    /// meant for the abandoned one. Peers echo the id as part of the
    /// envelope; a ROUTER application sees it as an extra frame.
    pub fn set_correlation(&mut self, on: bool) {
        self.routing.requester.set_correlate(on);
    }

    /// Sends `message` to the next peer with room and waits for its reply,
    /// blocking the thread. Fails if that peer's connection closes first.
    /// A request that `send` started is abandoned.
    pub fn request(&mut self, message: impl Into<Message>) -> Result<Message, RequestError> {
        self.abandon();
        let mut state = RequestState::Sending(Some(message.into()));
        RequestError::from_poll(wait::block_on(|cx| {
            self.poll_alive(cx, |socket, cx| socket.poll_request(&mut state, cx))
        }))
    }

    /// Sends `message` to the next peer with room and waits for its reply,
    /// blocking the thread for at most `timeout` in all. On timeout the
    /// request is abandoned and the socket stays usable, unlike libzmq's
    /// REQ after `ZMQ_RCVTIMEO`.
    ///
    /// Turns [correlation](Self::set_correlation) on for good, so that the
    /// reply to a timed-out request is never taken for a later one's. From
    /// then on a ROUTER application serving this socket sees the request
    /// id as an extra envelope frame; REP peers do not notice.
    pub fn request_timeout(
        &mut self,
        message: impl Into<Message>,
        timeout: Duration,
    ) -> Result<Message, RequestError> {
        self.set_correlation(true);
        self.abandon();
        let mut state = RequestState::Sending(Some(message.into()));
        match wait::block_on_until(wait::deadline(timeout), |cx| {
            self.poll_alive(cx, |socket, cx| socket.poll_request(&mut state, cx))
        }) {
            Some(reply) => RequestError::from_poll(reply),
            None => Err(RequestError::TimedOut),
        }
    }

    /// Sends `message` to the next peer with room and waits for its reply.
    /// If this future is dropped before the reply arrives, the request is
    /// abandoned; see [`set_correlation`](Self::set_correlation).
    pub async fn request_async(
        &mut self,
        message: impl Into<Message>,
    ) -> Result<Message, RequestError> {
        self.abandon();
        let mut state = RequestState::Sending(Some(message.into()));
        RequestError::from_poll(
            future::poll_fn(|cx| {
                self.poll_alive(cx, |socket, cx| socket.poll_request(&mut state, cx))
            })
            .await,
        )
    }

    /// Sends `request` to the next peer with room and returns without
    /// waiting for its reply, blocking only while no peer has room: the
    /// first half of [`request`](Self::request), as libzmq's `zmq_send` on
    /// a REQ. The reply is taken with `try_recv`, once a
    /// [poll](crate::poll()) of [`readable`](Self::readable) says it is
    /// in, so that a loop serves its other sockets meanwhile:
    ///
    /// ```
    /// # use zmq::{Context, Pull, Rep, Req};
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let context = Context::new()?;
    /// # let mut service = context.socket::<Rep>()?;
    /// # service.bind("inproc://service")?;
    /// # let mut jobs = context.socket::<Pull>()?;
    /// let mut req = context.socket::<Req>()?;
    /// req.connect("inproc://service")?;
    /// req.send("ask")?;
    /// # service.recv()?.reply("answer")?;
    /// let reply = loop {
    ///     let [replied, job] = zmq::poll([req.readable(), jobs.readable()])?;
    ///     if job {
    ///         let _job = jobs.try_recv()?.expect("readable");
    ///     }
    ///     if replied {
    ///         break req.try_recv()?.expect("readable");
    ///     }
    /// };
    /// assert_eq!(reply, "answer");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A request still awaiting its reply is abandoned, whether or not
    /// this one is sent, as by libzmq's REQ with `ZMQ_REQ_RELAXED`; see
    /// [`set_correlation`](Self::set_correlation). So the socket is
    /// [`writable`](Self::writable) whenever a peer has room, a reply
    /// awaited or not.
    ///
    /// With a [file descriptor](Self::fd), the reply makes it readable
    /// though the socket's [`events`](Self::events) were not looked at
    /// since the request was sent, as libzmq's does.
    pub fn send(&mut self, request: impl Into<Message>) -> Result<(), Terminated> {
        self.send_message(request.into())
    }

    /// Sends `request` as `send` does if a peer has room,
    /// otherwise hands it back. Never blocks.
    pub fn try_send(&mut self, request: impl Into<Message>) -> Result<(), TrySendError<Message>> {
        self.try_send_message(request.into())
    }

    /// Sends `request` as `send` does, blocking for at most
    /// `timeout` while no peer has room. Hands it back if there is still
    /// no room.
    pub fn send_timeout(
        &mut self,
        request: impl Into<Message>,
        timeout: Duration,
    ) -> Result<(), TrySendError<Message>> {
        self.send_message_timeout(request.into(), timeout)
    }

    /// Sends `request` as `send` does, waiting while no peer
    /// has room.
    pub async fn send_async(&mut self, request: impl Into<Message>) -> Result<(), Terminated> {
        self.send_message_async(request.into()).await
    }

    /// The reply to the request last sent, if it is in: the
    /// second half of [`request`](Self::request). `None` while it is
    /// awaited, and when no request awaits one. Fails if the peer the
    /// request went to closed first; the request is then over.
    ///
    /// There is no receive that waits, as libzmq's `zmq_recv` does:
    /// [`request`](Self::request) sends and waits, and a
    /// [poll](crate::poll()) of [`readable`](Self::readable) waits for a
    /// reply among other sockets.
    pub fn try_recv(&mut self) -> Result<Option<Message>, RequestError> {
        match self.try_recv_next() {
            Ok(Some(reply)) => RequestError::from_poll(Ok(reply)).map(Some),
            Ok(None) => Ok(None),
            Err(Terminated) => Err(RequestError::Terminated),
        }
    }

    /// With a file descriptor, has the reply to the request just sent make
    /// it readable, as libzmq's does: until the request there was nothing
    /// to wait for, whatever the socket's events were last seen to be.
    fn watch_for_reply(&mut self) {
        let Some(signal) = self.signal.clone() else {
            return;
        };
        let mut cx = TaskContext::from_waker(&signal.waker);
        if self.poll_readable(&mut cx).is_ready() {
            signal.waker.wake_by_ref();
        }
    }

    /// Forgets the request a send started, and its reply if a poll found
    /// it.
    fn abandon(&mut self) {
        self.routing.awaited = None;
        self.pending = None;
    }

    fn poll_request(
        &mut self,
        state: &mut RequestState,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<Message, PeerGone>> {
        self.peers.accept(cx);
        let peers = self.peers.list_mut();
        loop {
            match state {
                RequestState::Sending(slot) => {
                    let body = slot.take().expect("a send put back its message to retry");
                    match self.routing.requester.poll_send(peers, body, cx) {
                        Ok(outstanding) => *state = RequestState::Waiting(outstanding),
                        Err(body) => {
                            *slot = Some(body);
                            return Poll::Pending;
                        }
                    }
                }
                RequestState::Waiting(outstanding) => {
                    return self.routing.requester.poll_reply(peers, outstanding, cx);
                }
            }
        }
    }
}

/// Where a request is: waiting for a peer with room, then for the reply.
enum RequestState {
    /// Always `Some` between polls: taken only to send, and put back if no
    /// peer has room.
    Sending(Option<Message>),
    Waiting(Outstanding),
}

impl Socket<Rep> {
    /// The next request, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Request<'_>>, Terminated> {
        Ok(self.try_recv_next()?.map(|received| self.lend(received)))
    }

    /// The next request, blocking until one arrives.
    pub fn recv(&mut self) -> Result<Request<'_>, Terminated> {
        let received = self.recv_next()?;
        Ok(self.lend(received))
    }

    /// The next request, blocking for at most `timeout`; `None` if none
    /// arrives in time.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Request<'_>>, Terminated> {
        Ok(self
            .recv_next_timeout(timeout)?
            .map(|received| self.lend(received)))
    }

    /// The next request, waiting until one arrives.
    pub async fn recv_async(&mut self) -> Result<Request<'_>, Terminated> {
        let received = self.recv_next_async().await?;
        Ok(self.lend(received))
    }

    /// The body of the next request, for a [`Proxy`](crate::Proxy), which
    /// answers it with [`give_reply`](Self::give_reply) before it takes
    /// another.
    pub(crate) fn poll_take_request(&mut self, cx: &mut TaskContext<'_>) -> Poll<Message> {
        if self.routing.owes_reply() {
            return Poll::Pending;
        }
        let Poll::Ready(Received {
            peer,
            envelope,
            body,
        }) = self.poll_recv(cx)
        else {
            return Poll::Pending;
        };
        self.routing.owe(peer, envelope);
        Poll::Ready(body)
    }

    pub(crate) fn owes_reply(&self) -> bool {
        self.routing.owes_reply()
    }

    /// Answers the request a proxy took. Never blocks: a reply its
    /// requester has gone from, or has no room for, is dropped.
    pub(crate) fn give_reply(&mut self, reply: Message) {
        self.routing.give(self.peers.list_mut(), reply);
    }

    /// Lends the socket to a request, to answer it.
    fn lend(&mut self, received: Received) -> Request<'_> {
        Request {
            socket: self,
            received,
        }
    }
}

/// A request received by a REP socket. Answer it with
/// [`reply`](Self::reply); until then the socket cannot receive another.
/// Dropping it unanswered discards the request, and the requester waits.
#[must_use = "the requester waits for a reply"]
pub struct Request<'a> {
    socket: &'a mut Socket<Rep>,
    received: Received,
}

impl Request<'_> {
    /// The request's message, without its envelope.
    pub fn body(&self) -> &Message {
        &self.received.body
    }

    /// Answers the request. Never blocks: if the requester is gone or its
    /// queue is full, the reply is dropped, as libzmq drops it, and the
    /// error says so.
    pub fn reply(self, reply: impl Into<Message>) -> Result<(), ReplyError> {
        self.socket
            .alive()
            .map_err(|Terminated| ReplyError::Terminated)?;
        let Received { peer, envelope, .. } = self.received;
        Replier::reply(self.socket.peers.list_mut(), peer, envelope, reply.into())
    }
}

impl fmt::Debug for Request<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("envelope", &self.received.envelope)
            .field("body", &self.received.body)
            .finish()
    }
}

/// The socket's context was shut down with
/// [`Context::shutdown`](crate::Context::shutdown), as libzmq's `ETERM`:
/// every send and receive on its sockets fails from then on, and those
/// waiting are woken to fail. Drop the socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Terminated;

impl fmt::Display for Terminated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the context was shut down")
    }
}

impl std::error::Error for Terminated {}

/// Why a send that does not wait, or waits only so long, did not go
/// through. What was being sent is handed back.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TrySendError<T> {
    /// No peer has room (libzmq's `EAGAIN`).
    Full(T),
    /// The context was shut down (libzmq's `ETERM`).
    Terminated(T),
}

impl<T> TrySendError<T> {
    /// What was being sent.
    pub fn into_inner(self) -> T {
        match self {
            Self::Full(unsent) | Self::Terminated(unsent) => unsent,
        }
    }

    #[cfg(feature = "draft")]
    pub(crate) fn map<U>(self, f: impl FnOnce(T) -> U) -> TrySendError<U> {
        match self {
            Self::Full(unsent) => TrySendError::Full(f(unsent)),
            Self::Terminated(unsent) => TrySendError::Terminated(f(unsent)),
        }
    }
}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("no peer has room"),
            Self::Terminated(_) => Terminated.fmt(f),
        }
    }
}

impl<T: fmt::Debug> std::error::Error for TrySendError<T> {}

/// What a send to one peer came to: `None` if it was still waiting at its
/// deadline. A send that did not go through left what it was sending in
/// `slot`, unless there is no such peer, which hands it back.
pub(crate) fn routed<M>(
    sent: Option<Result<Result<(), M>, Terminated>>,
    slot: &mut Option<M>,
) -> Result<(), SendError<M>> {
    let mut kept = || slot.take().expect("kept while pending");
    match sent {
        Some(Ok(Ok(()))) => Ok(()),
        Some(Ok(Err(unsent))) => Err(SendError::UnknownPeer(unsent)),
        Some(Err(Terminated)) => Err(SendError::Terminated(kept())),
        None => Err(SendError::Full(kept())),
    }
}

/// Why a request got no reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequestError {
    /// The peer the request went to closed before replying.
    PeerGone,
    /// No reply arrived in time. The request is abandoned.
    TimedOut,
    /// The context was shut down (libzmq's `ETERM`).
    Terminated,
}

impl RequestError {
    fn from_poll(reply: Result<Result<Message, PeerGone>, Terminated>) -> Result<Message, Self> {
        match reply {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(PeerGone)) => Err(Self::PeerGone),
            Err(Terminated) => Err(Self::Terminated),
        }
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PeerGone => PeerGone.fmt(f),
            Self::TimedOut => f.write_str("no reply in time"),
            Self::Terminated => Terminated.fmt(f),
        }
    }
}

impl std::error::Error for RequestError {}

impl Socket<Router> {
    /// Whether the peer with routing id `id` has room for a message, as
    /// libzmq's `zmq_socket_get_peer_state`, a draft call, reports
    /// `ZMQ_POLLOUT` for it: what a [`try_send`](Self::try_send) to it
    /// would find, without sending. `None` if no peer has that id
    /// (libzmq's `EHOSTUNREACH`). Like libzmq's, it knows the peers the
    /// socket had taken in when it last sent or received, and takes in
    /// none itself.
    #[cfg(feature = "draft")]
    pub fn peer_has_room(&mut self, id: &RoutingId) -> Option<bool> {
        let RouterRouting { table, .. } = &mut self.routing;
        table.has_room(self.peers.list_mut(), id.as_bytes())
    }

    /// Sends `message` to the peer with routing id `to` if it is known and
    /// has room, otherwise hands it back. Never blocks.
    pub fn try_send(
        &mut self,
        to: &RoutingId,
        message: impl Into<Message>,
    ) -> Result<(), SendError<Message>> {
        if self.peers.is_terminated() {
            return Err(SendError::Terminated(message.into()));
        }
        self.peers.accept(&mut noop());
        let RouterRouting { table, .. } = &mut self.routing;
        let peers = self.peers.list_mut();
        table.sync(peers);
        table.try_send(peers, to.as_bytes(), message.into())
    }

    /// Sends `message` to the peer with routing id `to`, blocking while its
    /// queue is full. Fails if no peer has that routing id, or it goes away
    /// meanwhile.
    ///
    /// `message` is anything a [`Message`] is made from. Bytes borrowed for
    /// less than `'static` are copied in with
    /// [`Frame::copy_from_slice`](crate::Frame::copy_from_slice).
    pub fn send(
        &mut self,
        to: &RoutingId,
        message: impl Into<Message>,
    ) -> Result<(), SendError<Message>> {
        let mut slot = Some(message.into());
        let sent = wait::block_on(|cx| {
            self.poll_alive(cx, |socket, cx| socket.poll_send(to, &mut slot, cx))
        });
        routed(Some(sent), &mut slot)
    }

    /// Sends `message` to the peer with routing id `to`, blocking for at
    /// most `timeout` while its queue is full. Fails at once if no peer has
    /// that routing id, and with `Full` if there is still no room.
    pub fn send_timeout(
        &mut self,
        to: &RoutingId,
        message: impl Into<Message>,
        timeout: Duration,
    ) -> Result<(), SendError<Message>> {
        let mut slot = Some(message.into());
        let sent = wait::block_on_until(wait::deadline(timeout), |cx| {
            self.poll_alive(cx, |socket, cx| socket.poll_send(to, &mut slot, cx))
        });
        routed(sent, &mut slot)
    }

    /// Sends `message` to the peer with routing id `to`, waiting while its
    /// queue is full. Fails if no peer has that routing id, or it goes away
    /// meanwhile.
    pub async fn send_async(
        &mut self,
        to: &RoutingId,
        message: impl Into<Message>,
    ) -> Result<(), SendError<Message>> {
        let mut slot = Some(message.into());
        let sent = future::poll_fn(|cx| {
            self.poll_alive(cx, |socket, cx| socket.poll_send(to, &mut slot, cx))
        })
        .await;
        routed(Some(sent), &mut slot)
    }

    fn poll_send(
        &mut self,
        to: &RoutingId,
        slot: &mut Option<Message>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<(), Message>> {
        self.peers.accept(cx);
        let RouterRouting { table, .. } = &mut self.routing;
        let peers = self.peers.list_mut();
        table.sync(peers);
        table.poll_send(peers, to.as_bytes(), slot, cx)
    }

    /// Connects to `endpoint` as [`connect`](Self::connect) does, giving
    /// the peer there the routing id `peer`, as libzmq's
    /// `ZMQ_CONNECT_ROUTING_ID` set before a `zmq_connect`. Messages can be
    /// sent to `peer` at once, queuing until the connection is up, which
    /// lets a ROUTER talk first to a ROUTER it connects to. What the peer
    /// announces as its identity is not looked at.
    ///
    /// Fails with [`Error::RoutingIdInUse`] if a peer of this socket has
    /// that routing id already; libzmq does not allow it and aborts.
    ///
    /// ```
    /// use zmq::{Context, Router, RoutingId};
    ///
    /// let context = Context::new()?;
    /// let mut bound = context.socket::<Router>()?;
    /// bound.bind("inproc://routers")?;
    /// let mut connecting = context.socket::<Router>()?;
    /// let peer = RoutingId::new("bound")?;
    /// connecting.connect_with_routing_id("inproc://routers", peer.clone())?;
    /// connecting.send(&peer, "hello")?;
    /// let (_from, message) = bound.recv()?;
    /// assert_eq!(message, "hello");
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn connect_with_routing_id(
        &mut self,
        endpoint: impl ToEndpoint,
        peer: RoutingId,
    ) -> Result<(), Error> {
        self.alive()?;
        self.peers.accept(&mut noop());
        self.routing.table.sync(self.peers.list_mut());
        let connected = &self.connected;
        let taken = self.routing.table.is_taken(peer.as_bytes(), |endpoint| {
            connected.iter().any(|&(_, _, id)| id == endpoint)
        });
        if taken {
            return Err(Error::RoutingIdInUse);
        }
        self.connect_key(&endpoint.written())?;
        let &(_, _, id) = self.connected.last().expect("just connected");
        self.routing
            .table
            .assign(id, zmtp::Frame::copy_from_slice(peer.as_bytes()));
        Ok(())
    }

    /// Whether a peer announcing a routing id already in use takes it over,
    /// disconnecting the peer that had it, as libzmq's
    /// `ZMQ_ROUTER_HANDOVER`. Off by default: the newcomer is ignored.
    pub fn set_handover(&mut self, on: bool) {
        self.routing.table.set_handover(on);
    }

    /// Which changes to connections bound or connected from now on this
    /// socket is told of, as libzmq's `ZMQ_ROUTER_NOTIFY`, a draft option:
    /// an empty message from the peer's routing id once its handshake has
    /// completed, when it disconnects, or both. None by default. Over TCP
    /// and IPC only: an `inproc` peer is never announced.
    ///
    /// A disconnection is told only of a peer whose handshake completed,
    /// after everything it sent.
    #[cfg(feature = "draft")]
    pub fn set_notify(&mut self, notify: crate::RouterNotify) {
        self.peers.config_mut().router_notify = notify;
    }

    /// Whether each peer connected or accepted from now on is first sent an
    /// empty message, as libzmq's `ZMQ_PROBE_ROUTER`, so a ROUTER peer
    /// learns our routing id at once. Off by default.
    pub fn set_probe(&mut self, on: bool) {
        self.peers
            .set_greeting(on.then(|| Message::new(zmtp::Frame::new())));
    }

    /// The next message and the routing id of the peer that sent it, if
    /// one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<(RoutingId, Message)>, Terminated> {
        self.try_recv_next()
    }

    /// The next message and its sender's routing id, blocking until one
    /// arrives.
    pub fn recv(&mut self) -> Result<(RoutingId, Message), Terminated> {
        self.recv_next()
    }

    /// The next message and its sender's routing id, blocking for at most
    /// `timeout`; `None` if none arrives in time.
    pub fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<(RoutingId, Message)>, Terminated> {
        self.recv_next_timeout(timeout)
    }

    /// The next message and its sender's routing id, waiting until one
    /// arrives.
    pub async fn recv_async(&mut self) -> Result<(RoutingId, Message), Terminated> {
        self.recv_next_async().await
    }
}

/// Sends the message in `slot` to the next peer with room, putting it back
/// and returning `Pending` if none has room. Shared by the load-balancing
/// sockets: PUSH, DEALER, CLIENT and SCATTER.
pub(crate) fn poll_load_balanced(
    peers: &mut PeerList,
    balancer: &mut LoadBalancer,
    slot: &mut Option<Message>,
    cx: &mut TaskContext<'_>,
) -> Poll<()> {
    let Some(message) = slot.take() else {
        return Poll::Ready(());
    };
    match balancer.poll_send(peers, message, cx) {
        Ok(_) => Poll::Ready(()),
        Err(message) => {
            *slot = Some(message);
            Poll::Pending
        }
    }
}

/// The next message from any peer, fairly. Shared by PULL and DEALER.
fn poll_fair_queued(
    peers: &mut Peers,
    queue: &mut FairQueue,
    cx: &mut TaskContext<'_>,
) -> Poll<Message> {
    peers.accept(cx);
    queue
        .poll_recv(peers.list_mut(), cx)
        .map(|(_, message)| message)
}

pub(crate) fn noop() -> TaskContext<'static> {
    zmq_core::noop_context()
}

pub(crate) fn ready<T>(poll: Poll<T>) -> Option<T> {
    match poll {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

impl<T: SocketType> fmt::Debug for Socket<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Socket")
            .field("type", &T::KIND)
            .field("peers", &self.peers.len())
            .field("routing", &self.routing)
            .finish()
    }
}
