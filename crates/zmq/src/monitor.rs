//! A socket's events, received and polled as a socket's messages are:
//! libzmq's `zmq_socket_monitor`.

use std::task::{Context, Poll};
use std::time::Duration;

use zmq_core::{Event, MonitorStopped};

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
/// [`readable`](Self::readable).
#[derive(Debug)]
pub struct Monitor {
    events: zmq_core::Monitor,
    /// What a poll for readability received, which the next receive
    /// returns.
    pending: Option<Event>,
}

impl Monitor {
    pub(crate) fn new(events: zmq_core::Monitor) -> Self {
        Self {
            events,
            pending: None,
        }
    }

    /// The next event, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Event>, MonitorStopped> {
        match self.pending.take() {
            Some(event) => Ok(Some(event)),
            None => self.events.try_recv(),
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
