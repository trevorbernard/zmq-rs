//! A listener's accept queue: where its connections wait for their socket
//! to take them. Whoever queues them forgets those that have left, so that
//! a socket never called does not keep every peer it has had.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use atomic_waker::AtomicWaker;
use zmq_pipe::{ReaderGone, TryRecvError};
use zmtp::SocketType;

use crate::Connection;

/// The fewest connections waiting when those that have left are looked for.
const FIRST_LOOK: usize = 16;

/// A queue for the connections of a socket of type `owner`, as its two
/// ends: the one that queues them and the one the socket takes them from.
pub(crate) fn accept_queue(owner: SocketType) -> (Accepting, Accepted) {
    let shared = Arc::new(Shared {
        waiting: Mutex::new(Waiting {
            connections: VecDeque::new(),
            look_at: FIRST_LOOK,
        }),
        reads_nothing: reads_nothing(owner),
        taker: AtomicWaker::new(),
        queuer: AtomicWaker::new(),
        taker_gone: AtomicBool::new(false),
        queuer_gone: AtomicBool::new(false),
    });
    (Accepting(shared.clone()), Accepted(shared))
}

/// Whether a socket of this type hands its application nothing of what a
/// peer sends: a subscription, or a group joined, means nothing once its
/// peer has left.
fn reads_nothing(owner: SocketType) -> bool {
    use SocketType::{Pub, Push, Radio, Scatter};
    matches!(owner, Pub | Push | Radio | Scatter)
}

#[derive(Debug)]
struct Shared {
    waiting: Mutex<Waiting>,
    reads_nothing: bool,
    /// Woken when a connection is queued, or nothing more will be.
    taker: AtomicWaker,
    /// Woken when the socket will take no more.
    queuer: AtomicWaker,
    taker_gone: AtomicBool,
    queuer_gone: AtomicBool,
}

#[derive(Debug)]
struct Waiting {
    connections: VecDeque<Connection>,
    /// How many are waiting when those that have left are next looked for:
    /// twice what the last look kept, so that looking costs each connection
    /// a constant, and those kept after leaving are fewer than those there.
    look_at: usize,
}

impl Shared {
    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `connection`'s peer has left, with nothing the socket would
    /// hand its application: libzmq delivers what a peer sent before it
    /// left.
    fn has_left(&self, connection: &Connection) -> bool {
        if self.reads_nothing {
            connection.rx.is_closed()
        } else {
            connection.rx.is_drained()
        }
    }
}

/// The end of an accept queue that connections are queued on.
#[derive(Debug)]
pub(crate) struct Accepting(Arc<Shared>);

impl Accepting {
    /// Queues `connection` for the socket, unless the socket will take no
    /// more.
    pub(crate) fn try_send(&mut self, connection: Connection) -> Result<(), ReaderGone> {
        if self.is_closed() {
            return Err(ReaderGone);
        }
        let mut left = Vec::new();
        {
            let mut waiting = self.0.waiting();
            if waiting.connections.len() >= waiting.look_at {
                for connection in std::mem::take(&mut waiting.connections) {
                    if self.0.has_left(&connection) {
                        left.push(connection);
                    } else {
                        waiting.connections.push_back(connection);
                    }
                }
                waiting.look_at = (waiting.connections.len() * 2).max(FIRST_LOOK);
            }
            waiting.connections.push_back(connection);
        }
        // Dropped outside the lock: closing a pipe wakes whoever waits on
        // it.
        drop(left);
        self.0.taker.wake();
        Ok(())
    }

    /// Whether the socket will take no more.
    pub(crate) fn is_closed(&self) -> bool {
        self.0.taker_gone.load(Ordering::Acquire)
    }

    /// Ready once the socket will take no more; until then, that wakes
    /// `cx`.
    pub(crate) fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.is_closed() {
            return Poll::Ready(());
        }
        self.0.queuer.register(cx.waker());
        if self.is_closed() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl Drop for Accepting {
    fn drop(&mut self) {
        self.0.queuer_gone.store(true, Ordering::Release);
        self.0.taker.wake();
    }
}

/// The end of an accept queue that a socket takes its connections from.
#[derive(Debug)]
pub(crate) struct Accepted(Arc<Shared>);

impl Accepted {
    /// How many connections wait to be taken.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.0.waiting().connections.len()
    }

    /// The next connection, if one is waiting.
    pub(crate) fn try_recv(&mut self) -> Result<Connection, TryRecvError> {
        // Read before the queue is looked at: nothing is queued after it.
        let closed = self.0.queuer_gone.load(Ordering::Acquire);
        match self.0.waiting().connections.pop_front() {
            Some(connection) => Ok(connection),
            None if closed => Err(TryRecvError::Closed),
            None => Err(TryRecvError::Empty),
        }
    }

    /// The next connection, or `None` once no more will be queued. Until
    /// either, a connection being queued wakes `cx`.
    pub(crate) fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Connection>> {
        self.0.taker.register(cx.waker());
        match self.try_recv() {
            Ok(connection) => Poll::Ready(Some(connection)),
            Err(TryRecvError::Closed) => Poll::Ready(None),
            Err(TryRecvError::Empty) => Poll::Pending,
        }
    }

    /// The next connection, waiting for one to be queued.
    pub(crate) async fn recv(&mut self) -> Option<Connection> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    /// The next connection, blocking the thread until one is queued.
    pub(crate) fn recv_blocking(&mut self) -> Option<Connection> {
        struct Unpark(Thread);

        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }

        let waker = Waker::from(Arc::new(Unpark(thread::current())));
        let mut cx = Context::from_waker(&waker);
        loop {
            if let Poll::Ready(next) = self.poll_recv(&mut cx) {
                return next;
            }
            thread::park();
        }
    }
}

impl Drop for Accepted {
    fn drop(&mut self) {
        self.0.taker_gone.store(true, Ordering::Release);
        // Nobody will take those still waiting.
        let waiting = std::mem::take(&mut self.0.waiting().connections);
        drop(waiting);
        self.0.queuer.wake();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{connection, msg};

    /// A peer that connects and leaves, having sent `sent` if anything.
    fn visit(accepting: &mut Accepting, sent: Option<&'static str>) {
        let (connection, mut session) = connection(10);
        if let Some(text) = sent {
            session.to_socket.try_send(msg(text)).unwrap();
        }
        drop(session);
        accepting.try_send(connection).unwrap();
    }

    #[test]
    fn peers_that_left_having_sent_nothing_do_not_pile_up() {
        let (mut accepting, accepted) = accept_queue(SocketType::Router);
        for _ in 0..1000 {
            visit(&mut accepting, None);
        }
        assert!(accepted.waiting() <= FIRST_LOOK, "{}", accepted.waiting());
    }

    #[test]
    fn what_a_peer_sent_before_it_left_is_still_delivered() {
        let (mut accepting, mut accepted) = accept_queue(SocketType::Router);
        visit(&mut accepting, Some("kept"));
        for _ in 0..100 {
            visit(&mut accepting, None);
        }
        let mut first = accepted.try_recv().expect("the peer that sent");
        assert_eq!(first.rx.try_recv().unwrap(), msg("kept"));
    }

    #[test]
    fn a_pub_forgets_a_peer_that_left_though_it_subscribed() {
        let (mut accepting, accepted) = accept_queue(SocketType::Pub);
        for _ in 0..1000 {
            visit(&mut accepting, Some("subscription"));
        }
        assert!(accepted.waiting() <= FIRST_LOOK, "{}", accepted.waiting());
    }

    #[test]
    fn peers_still_there_all_wait_to_be_taken() {
        for owner in [SocketType::Router, SocketType::Pub] {
            let (mut accepting, mut accepted) = accept_queue(owner);
            let sessions: Vec<_> = (0..100)
                .map(|_| {
                    let (connection, session) = connection(10);
                    accepting.try_send(connection).unwrap();
                    session
                })
                .collect();
            let taken = std::iter::from_fn(|| accepted.try_recv().ok()).count();
            assert_eq!(taken, sessions.len(), "{owner:?}");
        }
    }
}
