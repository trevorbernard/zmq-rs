//! A socket's events, received and polled as a socket's messages are:
//! libzmq's `zmq_socket_monitor`.

use std::io;
use std::task::{Context, Poll};
use std::time::Duration;

use zmq_core::{Event, MonitorStopped};

use crate::events::{Signal, SocketFd};
use crate::polling::{PollItem, PollReadable};
use crate::socket::sealed::Terminates;

/// Receives a socket's events from the moment
/// [`Socket::monitor`](crate::Socket::monitor) makes it. Each monitor hears
/// every event; one that falls 1000 events behind misses new ones until it
/// catches up, as libzmq's does.
///
/// It receives as a socket does: `None` when nothing is waiting or the
/// timeout ran out, and an error, [`MonitorStopped`], when nothing ever
/// will be. It is [polled](crate::poll()) as one too, with
/// [`readable`](Self::readable), and has a [file descriptor](Self::fd) as
/// one has.
#[derive(Debug)]
pub struct Monitor {
    events: zmq_core::Monitor,
    /// What a poll for readability received, which the next receive
    /// returns.
    pending: Option<Event>,
    /// Its file descriptor, once [`fd`](Self::fd) has made one.
    signal: Option<Signal>,
}

impl Monitor {
    pub(crate) fn new(events: zmq_core::Monitor) -> Self {
        Self {
            events,
            pending: None,
            signal: None,
        }
    }

    /// The next event, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Event>, MonitorStopped> {
        if let Some(event) = self.pending.take() {
            return Ok(Some(event));
        }
        let Some(signal) = &self.signal else {
            return self.events.try_recv();
        };
        let mut cx = Context::from_waker(&signal.waker);
        if let Poll::Ready(event) = self.events.poll_recv(&mut cx) {
            return event.map(Some);
        }
        // Found with nothing to give, so the descriptor is emptied: only
        // what follows is news. A wake since the poll is emptied with it,
        // hence the second poll.
        signal.drain();
        match self.events.poll_recv(&mut cx) {
            Poll::Ready(event) => event.map(Some),
            Poll::Pending => Ok(None),
        }
    }

    /// The next event, waking `cx` for it if none is waiting.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<Event, MonitorStopped>> {
        match self.pending.take() {
            Some(event) => Poll::Ready(Ok(event)),
            None => self.events.poll_recv(cx),
        }
    }

    /// The next event, blocking the thread, as a socket's `recv` does.
    pub fn recv(&mut self) -> Result<Event, MonitorStopped> {
        match self.pending.take() {
            Some(event) => Ok(event),
            None => self.events.recv(),
        }
    }

    /// The next event, waiting for one without blocking the thread, as a
    /// socket's `recv_async` does.
    pub async fn recv_async(&mut self) -> Result<Event, MonitorStopped> {
        match self.pending.take() {
            Some(event) => Ok(event),
            None => self.events.recv_async().await,
        }
    }

    /// The next event, blocking the thread for at most `timeout`: `None` if
    /// it ran out.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Event>, MonitorStopped> {
        match self.pending.take() {
            Some(event) => Ok(Some(event)),
            None => self.events.recv_timeout(timeout),
        }
    }

    /// This monitor, to [`poll`](crate::poll()) with sockets until an event
    /// waits, as libzmq's monitor socket is given to `zmq_poll`. Once the
    /// poll reports it, `try_recv` returns at once: an event, or
    /// [`MonitorStopped`] if the monitor has stopped, which a poll reports
    /// too.
    ///
    /// ```
    /// # use zmq::{Context, Pull};
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let context = Context::new()?;
    /// let mut jobs = context.socket::<Pull>()?;
    /// let mut monitor = jobs.monitor();
    /// jobs.bind("tcp://127.0.0.1:*")?;
    ///
    /// let [event, job] = zmq::poll([monitor.readable(), jobs.readable()])?;
    /// assert!(event && !job);
    /// let listening = monitor.try_recv()?.expect("readable");
    /// assert_eq!(listening.kind, zmq::EventKind::Listening);
    /// # Ok(())
    /// # }
    /// ```
    pub fn readable(&mut self) -> PollItem<'_> {
        PollItem::readable(self)
    }

    /// The monitor's file descriptor, for an event loop that waits on
    /// descriptors, as [`Socket::fd`](crate::Socket::fd) is a socket's and
    /// as libzmq's monitor socket has a `ZMQ_FD`. It is made by the first
    /// call, and every call returns the same one.
    ///
    /// It is edge-triggered, as a socket's is. It turns readable when an
    /// event may be waiting and when the monitor stops, and once the
    /// monitor is used it stays quiet until [`try_recv`](Self::try_recv)
    /// has returned `None`. So a loop takes events until there are no
    /// more before it waits. It starts readable, so that a loop that
    /// waits first looks at the monitor once.
    ///
    /// ```
    /// # use std::os::fd::AsFd;
    /// # use zmq::{Context, EventKind, PollItem, Pull};
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let context = Context::new()?;
    /// let mut jobs = context.socket::<Pull>()?;
    /// let mut monitor = jobs.monitor();
    /// let fd = monitor.fd()?;
    /// jobs.bind("tcp://127.0.0.1:*")?;
    /// let mut listening = false;
    /// while !listening {
    ///     // An event loop of your own waits on `fd` here, among its
    ///     // other descriptors.
    ///     zmq::poll([PollItem::fd_readable(fd.as_fd())?])?;
    ///     while let Some(event) = monitor.try_recv()? {
    ///         listening |= event.kind == EventKind::Listening;
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// If the descriptor cannot be made, as when the process has none
    /// left.
    pub fn fd(&mut self) -> io::Result<SocketFd> {
        if let Some(signal) = &self.signal {
            return Ok(signal.fd());
        }
        let signal = Signal::new()?;
        let fd = signal.fd();
        self.signal = Some(signal);
        Ok(fd)
    }
}

impl PollReadable for Monitor {
    /// Receives into `pending`, as a socket does. Once stopped it is ready
    /// each time, with the error left for the receive to find.
    fn poll_readable(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.pending.is_none() {
            match self.events.poll_recv(cx) {
                Poll::Ready(Ok(event)) => self.pending = Some(event),
                Poll::Ready(Err(MonitorStopped)) => {}
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(())
    }
}

impl Terminates for Monitor {
    /// A monitor knows nothing of its socket's context: it stops when the
    /// socket is dropped, shut down or not.
    fn poll_terminated(&self, _: &mut Context<'_>) -> bool {
        false
    }
}
