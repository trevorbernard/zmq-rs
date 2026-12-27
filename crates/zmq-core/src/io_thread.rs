//! I/O threads: one mio event loop each, driven by socket readiness, pipe
//! wakeups and commands from other threads.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::io;
use std::mem;
use std::process;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::task::{Context, Wake, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use mio::{Events, Interest, Token};
use zmq_pipe::{Reader, Writer};
use zmtp::Message;

use crate::accept_queue::Accepting;
use crate::context::{PeerSlot, message_pipe};
use crate::engine::{Engine, EngineError, Pipes};
use crate::monitor::Ends;
use crate::reconnect::Retry;
use crate::socks::SocksClient;
use crate::transport::{Address, Connecting, IpcCleanup, Stream, StreamListener};
use crate::{Connection, ConnectionConfig, EventKind, HandshakeFailure, Inbound, Linger, Topics};

/// Token of the waker that reports commands and pipe wakeups.
const WAKER: Token = Token(0);

/// How soon a listener tries again after an accept fails, as when the
/// process is out of file descriptors.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// Work sent to an I/O thread.
pub(crate) enum IoCommand {
    /// Connect and serve the pipes in the request.
    Connect(Box<ConnectRequest>),
    /// Accept peers on a bound listener.
    Listen(Box<ListenRequest>),
    /// Close listeners, let connections deliver what they have queued until
    /// `deadline`, or for as long as their linger allows if `None`, then
    /// exit and report how many were cut off.
    Shutdown {
        deadline: Option<Instant>,
        done: mpsc::Sender<usize>,
    },
    /// Close every connection and listener at once, and exit.
    Stop,
}

/// A connection to start: where to, as whom, and the session's pipe ends.
pub(crate) struct ConnectRequest {
    pub(crate) addr: Address,
    pub(crate) config: ConnectionConfig,
    pub(crate) pipes: ConnectPipes,
}

/// The pipes a connecting session serves.
pub(crate) enum ConnectPipes {
    /// The same pipes for the session's whole life.
    Now(SessionPipes),
    /// New pipes for each completed handshake, delivered here
    /// (`ZMQ_IMMEDIATE`).
    Immediate(Accepting),
}

/// A bound listener to serve, and where to deliver accepted connections.
pub(crate) struct ListenRequest {
    pub(crate) listener: StreamListener,
    pub(crate) config: ConnectionConfig,
    pub(crate) connections: Accepting,
    /// What to remove once the listener closes.
    pub(crate) cleanup: Option<IpcCleanup>,
    /// The bound endpoint, for monitor events.
    pub(crate) endpoint: String,
    /// Dropped once the listener is closed, telling the socket its
    /// address is free.
    pub(crate) closed: mpsc::Sender<()>,
}

/// A running I/O thread. Dropping it stops and joins the thread.
#[derive(Debug)]
pub(crate) struct IoThread {
    commands: mpsc::Sender<IoCommand>,
    waker: Arc<mio::Waker>,
    thread: Mutex<Option<JoinHandle<()>>>,
    /// The process that spawned the thread: a forked child has the
    /// handle but no thread, as libzmq's objects remember their pid.
    pid: u32,
}

/// How a context's I/O threads are started, as libzmq's thread options.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ThreadOptions {
    /// What each thread's name starts with, before a `/`
    /// (`ZMQ_THREAD_NAME_PREFIX`): 1 to 16 octets, as libzmq takes.
    pub name_prefix: Option<String>,
    /// The CPUs the threads may run on (`ZMQ_THREAD_AFFINITY_CPU_ADD`),
    /// or none for those the system gives them.
    pub affinity: BTreeSet<usize>,
}

impl ThreadOptions {
    /// libzmq's `EINVAL` for a prefix it does not take. A NUL cannot be in
    /// a thread's name.
    pub(crate) fn check(&self) -> io::Result<()> {
        match &self.name_prefix {
            Some(prefix) if !(1..=16).contains(&prefix.len()) || prefix.contains('\0') => {
                Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "a thread name prefix is 1 to 16 octets, none of them NUL",
                ))
            }
            _ => Ok(()),
        }
    }

    /// What libzmq names I/O thread `index`: `ZMQbg/IO/0`, after the
    /// prefix and a `/` if there is one. The system may keep less of
    /// it: Linux keeps 15 octets.
    pub(crate) fn name(&self, index: usize) -> String {
        match &self.name_prefix {
            Some(prefix) => format!("{prefix}/ZMQbg/IO/{index}"),
            None => format!("ZMQbg/IO/{index}"),
        }
    }

    /// Keeps the calling thread to the CPUs asked for, where the system
    /// has such a call. libzmq aborts if the system refuses, as for a
    /// CPU the machine does not have; the thread then keeps its own.
    fn pin(&self) {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if !self.affinity.is_empty() {
            use rustix::thread::{CpuSet, sched_setaffinity};
            let mut cpus = CpuSet::new();
            for &cpu in self.affinity.range(..CpuSet::MAX_CPU) {
                cpus.set(cpu);
            }
            let _ = sched_setaffinity(None, &cpus);
        }
    }
}

impl IoThread {
    pub(crate) fn spawn(index: usize, options: &ThreadOptions) -> io::Result<Self> {
        let poll = mio::Poll::new()?;
        let waker = Arc::new(mio::Waker::new(poll.registry(), WAKER)?);
        let (commands, command_rx) = mpsc::channel();
        let (ready, ready_rx) = mpsc::channel();
        let event_loop = EventLoop {
            poll,
            waker: waker.clone(),
            commands: command_rx,
            ready,
            ready_rx,
            sessions: HashMap::new(),
            listeners: HashMap::new(),
            timers: BinaryHeap::new(),
            busy: Vec::new(),
            shutdown: None,
            next_id: WAKER.0 + 1,
        };
        let pinned = options.clone();
        let thread = thread::Builder::new()
            .name(options.name(index))
            .spawn(move || {
                pinned.pin();
                event_loop.run();
            })?;
        Ok(Self {
            commands,
            waker,
            thread: Mutex::new(Some(thread)),
            pid: process::id(),
        })
    }

    /// Whether this is a forked child of the process that spawned the
    /// thread, where the thread does not run and must not be waited for.
    pub(crate) fn forked(&self) -> bool {
        process::id() != self.pid
    }

    /// Hands `command` to the thread. If the thread is gone, the command and
    /// any pipes or sockets in it are dropped, which closes them, as in a
    /// forked child, whose wake would reach the parent's thread.
    pub(crate) fn send(&self, command: IoCommand) {
        if !self.forked() && self.commands.send(command).is_ok() {
            let _ = self.waker.wake();
        }
    }

    /// Waits for the thread to exit, if it has not been joined already.
    /// Ignores poisoning: `Drop` calls this, where a second panic would
    /// abort, and taking the handle cannot leave it half updated.
    pub(crate) fn join(&self) {
        let thread = self
            .thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if self.forked() {
            // Nothing to join, and no thread to detach either.
            mem::forget(thread);
        } else if let Some(thread) = thread {
            let _ = thread.join();
        }
    }
}

impl Drop for IoThread {
    fn drop(&mut self) {
        self.send(IoCommand::Stop);
        self.join();
    }
}

struct EventLoop {
    poll: mio::Poll,
    waker: Arc<mio::Waker>,
    commands: mpsc::Receiver<IoCommand>,
    /// Ids whose pipes woke them, sent by [`TokenWaker`].
    ready: mpsc::Sender<usize>,
    ready_rx: mpsc::Receiver<usize>,
    sessions: HashMap<usize, Session>,
    listeners: HashMap<usize, ListenerEntry>,
    /// Deadlines, such as reconnection attempts. A timer for something that
    /// has since changed state is harmless: driving it finds nothing to do.
    timers: BinaryHeap<Reverse<(Instant, usize)>>,
    /// Sessions whose last round got work done, to drive again after the
    /// others, without waiting for an event.
    busy: Vec<usize>,
    /// Set once shutdown starts.
    shutdown: Option<Shutdown>,
    /// Ids are never reused, so a late wakeup for something closed cannot
    /// reach a newcomer.
    next_id: usize,
}

/// A shutdown under way.
struct Shutdown {
    /// When it must end; `None` waits as long as each linger allows.
    deadline: Option<Instant>,
    /// Where to report how many connections were cut off: one for each
    /// [`IoCommand::Shutdown`], as clones of a context may each shut it down.
    done: Vec<mpsc::Sender<usize>>,
}

impl EventLoop {
    fn run(mut self) {
        let mut events = Events::with_capacity(256);
        let mut due = Vec::new();
        loop {
            let timeout = if self.busy.is_empty() {
                self.timers
                    .peek()
                    .map(|Reverse((at, _))| at.saturating_duration_since(Instant::now()))
            } else {
                Some(Duration::ZERO)
            };
            if let Err(err) = self.poll.poll(&mut events, timeout) {
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                // Nothing can be driven any more: every open connection is
                // cut off.
                self.report_shutdown();
                return;
            }
            due.append(&mut self.busy);
            due.extend(
                events
                    .iter()
                    .map(|event| event.token())
                    .filter(|&token| token != WAKER)
                    .map(|token| token.0),
            );
            let now = Instant::now();
            while let Some(&Reverse((at, id))) = self.timers.peek()
                && at <= now
            {
                self.timers.pop();
                due.push(id);
            }
            loop {
                match self.commands.try_recv() {
                    // Once shutting down, new work is dropped, closing its pipes.
                    Ok(IoCommand::Connect(_) | IoCommand::Listen(_)) if self.shutdown.is_some() => {
                    }
                    Ok(IoCommand::Connect(request)) => due.extend(self.connect(*request)),
                    Ok(IoCommand::Listen(request)) => due.extend(self.listen(*request)),
                    Ok(IoCommand::Shutdown { deadline, done }) => {
                        due.extend(self.start_shutdown(deadline, done));
                    }
                    Ok(IoCommand::Stop) | Err(mpsc::TryRecvError::Disconnected) => return,
                    Err(mpsc::TryRecvError::Empty) => break,
                }
            }
            while let Ok(id) = self.ready_rx.try_recv() {
                let waker = match (self.sessions.get(&id), self.listeners.get(&id)) {
                    (Some(session), _) => &session.waker,
                    (None, Some(listener)) => &listener.waker,
                    (None, None) => continue,
                };
                // Cleared before driving, so a wakeup during the drive
                // queues the id again.
                waker.queued.store(false, Ordering::Release);
                due.push(id);
            }
            // An id can be due several ways at once: busy, readable, timed
            // out and woken. One drive serves them all.
            due.sort_unstable();
            due.dedup();
            for id in due.drain(..) {
                if self.sessions.contains_key(&id) {
                    self.drive_session(id);
                } else if self.listeners.contains_key(&id) {
                    self.drive_listener(id);
                }
            }
            if let Some(shutdown) = &self.shutdown {
                let finished = self.sessions.is_empty();
                let expired = shutdown.deadline.is_some_and(|at| Instant::now() >= at);
                if finished || expired {
                    self.report_shutdown();
                    return;
                }
            }
        }
    }

    /// Tells everyone waiting for the shutdown how many connections are
    /// still open, about to be cut off as the thread exits.
    fn report_shutdown(&self) {
        for done in self.shutdown.iter().flat_map(|shutdown| &shutdown.done) {
            let _ = done.send(self.sessions.len());
        }
    }

    /// Closes the listeners and starts closing every session: each delivers
    /// what it has queued, within its linger and the shutdown deadline.
    fn start_shutdown(
        &mut self,
        deadline: Option<Instant>,
        done: mpsc::Sender<usize>,
    ) -> Vec<usize> {
        // A later shutdown can only bring the end forward.
        let deadline = match self.shutdown.as_ref().map(|shutdown| shutdown.deadline) {
            Some(Some(earlier)) => Some(deadline.map_or(earlier, |deadline| deadline.min(earlier))),
            _ => deadline,
        };
        let listeners: Vec<_> = self.listeners.drain().map(|(_, entry)| entry).collect();
        for entry in listeners {
            self.close_listener(entry);
        }
        let now = Instant::now();
        let mut due = Vec::with_capacity(self.sessions.len());
        for (&id, session) in &mut self.sessions {
            // Sessions still open at the shutdown deadline count as cut off,
            // so only a shorter linger gets a deadline of its own.
            let linger = session
                .config
                .linger
                .get()
                .deadline(now)
                .filter(|&at| deadline.is_none_or(|deadline| at < deadline));
            let at = match session.closing {
                Some(Closing {
                    deadline: Some(existing),
                }) => Some(existing),
                _ => linger,
            };
            session.closing = Some(Closing { deadline: at });
            if let Some(at) = at {
                self.timers.push(Reverse((at, id)));
            }
            due.push(id);
        }
        // Wake at the deadline even if no session has a timer of its own.
        if let Some(deadline) = deadline {
            self.timers.push(Reverse((deadline, WAKER.0)));
        }
        let shutdown = self.shutdown.get_or_insert_with(|| Shutdown {
            deadline,
            done: Vec::new(),
        });
        shutdown.deadline = deadline;
        shutdown.done.push(done);
        due
    }

    fn take_id(&mut self) -> usize {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn token_waker(&self, id: usize) -> Arc<TokenWaker> {
        Arc::new(TokenWaker {
            id,
            queued: AtomicBool::new(false),
            ready: self.ready.clone(),
            mio: self.waker.clone(),
        })
    }

    /// Adds a session that connects to `addr`; driving it makes the first
    /// attempt straight away.
    fn connect(&mut self, request: ConnectRequest) -> Option<usize> {
        let ConnectRequest {
            addr,
            config,
            pipes,
        } = request;
        let endpoint = addr.to_string();
        let (pipes, immediate) = match pipes {
            ConnectPipes::Now(pipes) => (pipes, None),
            ConnectPipes::Immediate(connections) => {
                let (pending, pipes) = SessionPipes::new(&config);
                let immediate = Immediate {
                    connections,
                    pending: Some(pending),
                };
                (pipes, Some(immediate))
            }
        };
        let id = self.add_session(Origin::Connect(addr), None, config, pipes, endpoint)?;
        if let Some(session) = self.sessions.get_mut(&id) {
            session.immediate = immediate;
        }
        Some(id)
    }

    /// Stops listening. What an `ipc` listener leaves behind is removed
    /// here, so that monitors hear whether it could be.
    fn close_listener(&self, mut entry: ListenerEntry) {
        let _ = self.poll.registry().deregister(&mut entry.listener);
        let kind = match entry.cleanup.as_mut().map(IpcCleanup::remove) {
            Some(Err(err)) => EventKind::CloseFailed(err.kind()),
            _ => EventKind::Closed,
        };
        entry
            .config
            .monitor
            .emit(Ends::bound(&entry.endpoint), kind);
    }

    fn listen(&mut self, request: ListenRequest) -> Option<usize> {
        let ListenRequest {
            mut listener,
            config,
            connections,
            cleanup,
            endpoint,
            closed,
        } = request;
        let id = self.take_id();
        let registered =
            self.poll
                .registry()
                .register(&mut listener, Token(id), Interest::READABLE);
        if let Err(err) = registered {
            // The bind returned before this, and the monitor has seen it
            // listening: say why it closes at once.
            config
                .monitor
                .emit(Ends::bound(&endpoint), EventKind::BindFailed(err.kind()));
            config
                .monitor
                .emit(Ends::bound(&endpoint), EventKind::Closed);
            return None;
        }
        let waker = self.token_waker(id);
        let entry = ListenerEntry {
            listener,
            config,
            connections,
            cleanup,
            endpoint,
            task_waker: Waker::from(waker.clone()),
            waker,
            _closed: closed,
        };
        self.listeners.insert(id, entry);
        Some(id)
    }

    fn add_session(
        &mut self,
        origin: Origin,
        stream: Option<Stream>,
        config: ConnectionConfig,
        pipes: SessionPipes,
        endpoint: String,
    ) -> Option<usize> {
        let SessionPipes {
            inbound,
            outbound,
            peer,
        } = pipes;
        let id = self.take_id();
        let waker = self.token_waker(id);
        let mut session = Session {
            engine: None,
            retry: Retry::new(config.reconnect),
            reconnect_at: None,
            closing: None,
            scheduled: None,
            origin,
            config,
            inbound,
            outbound,
            peer,
            subscriptions: Topics::default(),
            immediate: None,
            endpoint,
            other_end: None,
            progress: Progress::default(),
            task_waker: Waker::from(waker.clone()),
            waker,
        };
        session.peer.serve(session.task_waker.clone());
        if let Some(stream) = stream {
            session.engine = Some(self.start_engine(id, stream, &session.config, None)?);
        }
        self.sessions.insert(id, session);
        Some(id)
    }

    /// Starts connecting to `address`, or to the socket's SOCKS5 proxy
    /// for it if it has one and the address is a TCP one. `None` if the
    /// attempt failed already.
    fn open(&self, id: usize, address: &Address, config: &ConnectionConfig) -> Option<Engine> {
        let proxied = config
            .socks_proxy
            .as_ref()
            .and_then(|proxy| Some((proxy, address.through(proxy)?)));
        let Some((proxy, (proxy_address, host, port))) = proxied else {
            let Connecting { stream, delayed } = Stream::connect(address, &config.tcp).ok()?;
            self.report_delayed(id, delayed, config);
            return self.start_engine(id, stream, config, None);
        };
        let socks = SocksClient::new(proxy, &host, port).ok()?;
        let Connecting { stream, delayed } = Stream::connect(&proxy_address, &config.tcp).ok()?;
        self.report_delayed(id, delayed, config);
        self.start_engine(id, stream, config, Some(socks))
    }

    /// Tells monitors of a connect that did not complete at once.
    fn report_delayed(&self, id: usize, delayed: bool, config: &ConnectionConfig) {
        if delayed && let Some(session) = self.sessions.get(&id) {
            config.monitor.emit(
                Ends::connecting(&session.endpoint),
                EventKind::ConnectDelayed,
            );
        }
    }

    fn start_engine(
        &self,
        id: usize,
        mut stream: Stream,
        config: &ConnectionConfig,
        socks: Option<SocksClient>,
    ) -> Option<Engine> {
        stream.tune(config.tcp_keepalive.as_ref(), &config.tcp);
        self.poll
            .registry()
            .register(
                &mut stream,
                Token(id),
                Interest::READABLE | Interest::WRITABLE,
            )
            .ok()?;
        Some(Engine::new(stream, config.clone(), socks))
    }

    fn drive_session(&mut self, id: usize) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let now = Instant::now();
        if let Some(outbound) = session.peer.take_stats_asked() {
            let inbound = session.inbound.backlog();
            session
                .config
                .monitor
                .emit(session.ends(), EventKind::PipesStats { outbound, inbound });
        }
        let mut cx = Context::from_waker(&session.task_waker);
        // The socket is gone while it holds none of our pipes. Checked even
        // when closing, as a shutdown may start closing us before the
        // socket's drop is seen here.
        if let Some(immediate) = &mut session.immediate
            && immediate.connections.poll_closed(&mut cx).is_ready()
            && immediate.pending.is_some()
        {
            self.close_session(id);
            return;
        }
        if session.closing.is_none() {
            // The socket dropped its sender: deliver what is queued, within
            // the linger, then close.
            if session.outbound.poll_closed(&mut cx).is_ready() {
                let linger = session.config.linger.get();
                if linger == Linger::For(Duration::ZERO) {
                    self.close_session(id);
                    return;
                }
                let deadline = linger.deadline(now);
                if let Some(at) = deadline {
                    self.timers.push(Reverse((at, id)));
                }
                session.closing = Some(Closing { deadline });
            }
        }
        if session
            .closing
            .as_ref()
            .and_then(|closing| closing.deadline)
            .is_some_and(|at| at <= now)
        {
            self.close_session(id);
            return;
        }
        // Nothing left to deliver and no connection to deliver on, as
        // libzmq ends a session whose pipe has terminated: lingering would
        // reconnect forever for nothing. A shutdown does not wait for the
        // socket to go either: its listeners are closed, so a handshake
        // with a peer in this context would never finish.
        let established = session.engine.as_ref().is_some_and(Engine::is_established);
        let nothing_queued = if self.shutdown.is_some() {
            session.outbound.is_empty()
        } else {
            session.outbound.is_drained()
        };
        if session.closing.is_some() && !established && nothing_queued {
            self.close_session(id);
            return;
        }
        if session.engine.is_none() && !self.start_connecting(id, now) {
            return;
        }
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let result = session.drive();
        session.report_progress();
        match result {
            Ok(true) => self.busy.push(id),
            Ok(false) => {}
            Err(err) => {
                self.engine_failed(id, &err);
                return;
            }
        }
        session.schedule_deadline(id, &mut self.timers);
        // A closing session is finished once everything queued is written.
        // Shutdown also finishes sessions whose socket is still open. Once
        // the socket is gone, whether its pipe is drained is final; the
        // engine's last look at the pipe may predate its final messages.
        let engine = session.engine.as_ref();
        let finished = if session.outbound.is_closed() {
            session.outbound.is_drained() && engine.is_some_and(Engine::flushed)
        } else {
            self.shutdown.is_some() && engine.is_some_and(Engine::caught_up)
        };
        if finished {
            self.close_session(id);
            return;
        }
        if session.engine.as_ref().is_some_and(Engine::is_established) {
            self.established(id);
        }
    }

    /// Starts a connection attempt for a session with no engine, once its
    /// retry delay is up. Returns whether it now has an engine to drive.
    fn start_connecting(&mut self, id: usize, now: Instant) -> bool {
        let Some(session) = self.sessions.get_mut(&id) else {
            return false;
        };
        if session.reconnect_at.is_some_and(|at| at > now) {
            return false;
        }
        session.reconnect_at = None;
        let Origin::Connect(address) = &session.origin else {
            // Accepted sessions always have an engine until they end.
            self.close_session(id);
            return false;
        };
        let address = address.clone();
        let config = session.config.clone();
        let engine = self.open(id, &address, &config);
        let Some(engine) = engine else {
            // An `ipc` connection fails at once, on a socket that libzmq
            // reports closing. A `tcp` attempt that gets no further than
            // this never had one.
            if !matches!(address, Address::Tcp(_) | Address::TcpHost { .. }) {
                config.monitor.emit(
                    Ends::connecting(&self.sessions[&id].endpoint),
                    EventKind::Closed,
                );
            }
            self.retry_later(id);
            return false;
        };
        self.sessions
            .get_mut(&id)
            .expect("nothing closes the session while it connects")
            .engine = Some(engine);
        true
    }

    /// Ends a session's connection after its engine failed: it reconnects
    /// after a connection error, as libzmq does, but closes after a protocol
    /// error such as a failed handshake.
    fn engine_failed(&mut self, id: usize, err: &EngineError) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let stops = session.stops_reconnecting(err);
        session.report_failure(err);
        if let Some(mut engine) = session.engine.take() {
            let _ = self.poll.registry().deregister(engine.stream());
        }
        let reconnects =
            matches!(session.origin, Origin::Connect(_)) && err.is_connection_error() && !stops;
        if !reconnects {
            self.close_session(id);
            return;
        }
        if session.immediate.is_some() {
            // The socket's pipes close, discarding what it queued; the next
            // connection gets new ones.
            session.renew_pipes();
        }
        self.retry_later(id);
    }

    /// Once a session's handshake has completed: the connection is handed
    /// to the socket, if it waits for one.
    fn established(&mut self, id: usize) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        if let Some(immediate) = &mut session.immediate
            && let Some(connection) = immediate.pending.take()
            && immediate.connections.try_send(connection).is_err()
        {
            self.close_session(id);
            return;
        }
        // An accepted connection reaches its listener's owner only once the
        // handshake has succeeded, as in libzmq.
        if let Origin::Accepted(delivery) = &mut session.origin
            && let Some(Delivery {
                listener,
                connection,
            }) = delivery.take()
        {
            let delivered = self
                .listeners
                .get_mut(&listener)
                .is_some_and(|entry| entry.connections.try_send(connection).is_ok());
            if !delivered {
                self.close_session(id);
            }
        }
    }

    /// Schedules the session's next connection attempt, or closes it if its
    /// policy gives up.
    fn retry_later(&mut self, id: usize) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        // A delay too long for an `Instant` to reach is never: give up.
        let retry = session
            .retry
            .next_delay()
            .and_then(|delay| Some((delay, Instant::now().checked_add(delay)?)));
        match retry {
            Some((delay, at)) => {
                session.config.monitor.emit(
                    Ends::connecting(&session.endpoint),
                    EventKind::ConnectRetried { interval: delay },
                );
                session.reconnect_at = Some(at);
                self.timers.push(Reverse((at, id)));
            }
            None => self.close_session(id),
        }
    }

    fn close_session(&mut self, id: usize) {
        if let Some(session) = self.sessions.remove(&id)
            && let Some(mut engine) = session.engine
        {
            let _ = self.poll.registry().deregister(engine.stream());
        }
    }

    fn drive_listener(&mut self, id: usize) {
        let Some(entry) = self.listeners.get_mut(&id) else {
            return;
        };
        let mut cx = Context::from_waker(&entry.task_waker);
        if entry.connections.poll_closed(&mut cx).is_ready() {
            // The Listener was dropped: stop listening.
            if let Some(entry) = self.listeners.remove(&id) {
                self.close_listener(entry);
            }
            return;
        }
        let config = entry.config.clone();
        let endpoint = entry.endpoint.clone();
        let mut accepted = Vec::new();
        let mut failed = false;
        loop {
            match entry.listener.accept() {
                Ok(stream) => {
                    // A TCP connection is named by the address it was
                    // accepted at, which a listener on every interface
                    // does not have; an `ipc` one by its listener's.
                    let (local, remote) = stream.ends();
                    let local = match (&stream, local) {
                        (Stream::Tcp(_), Some(local)) => local,
                        _ => endpoint.clone(),
                    };
                    let remote = remote.unwrap_or_default();
                    config
                        .monitor
                        .emit(Ends::accepted(&local, &remote), EventKind::Accepted);
                    accepted.push((stream, local, remote));
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                // A transient error such as too many open files: try again
                // soon. Readiness is edge-triggered, so the connections
                // still waiting would otherwise wait for a new one to come.
                Err(err) => {
                    config
                        .monitor
                        .emit(Ends::bound(&endpoint), EventKind::AcceptFailed(err.kind()));
                    failed = true;
                    break;
                }
            }
        }
        if failed {
            self.timers
                .push(Reverse((Instant::now() + ACCEPT_RETRY, id)));
        }
        for (stream, local, remote) in accepted {
            let (connection, pipes) = SessionPipes::new(&config);
            let origin = Origin::Accepted(Some(Delivery {
                listener: id,
                connection,
            }));
            let session =
                self.add_session(origin, Some(stream), config.clone(), pipes, local.clone());
            match session {
                Some(id) => {
                    if let Some(session) = self.sessions.get_mut(&id) {
                        session.other_end = Some(remote);
                    }
                    self.drive_session(id);
                }
                // Registering its stream failed: the connection the monitor
                // saw accepted is gone.
                None => config
                    .monitor
                    .emit(Ends::accepted(&local, &remote), EventKind::Disconnected),
            }
        }
    }
}

/// A peer's pipes and, while connected, its engine. A connecting session
/// outlives individual connections: its pipes, and any messages queued in
/// them, survive until it gives up or is closed. Dropping it closes the
/// stream and both pipes.
struct Session {
    engine: Option<Engine>,
    origin: Origin,
    config: ConnectionConfig,
    retry: Retry,
    /// When the next connection attempt is due, while disconnected.
    reconnect_at: Option<Instant>,
    /// Set once the socket has dropped its sender, or shutdown has begun.
    closing: Option<Closing>,
    /// The engine deadline a timer is already set for.
    scheduled: Option<Instant>,
    inbound: Writer<Message>,
    outbound: Reader<Message>,
    /// Shared with the socket's [`Connection`].
    peer: PeerSlot,
    /// Subscriptions sent so far, replayed after reconnecting.
    subscriptions: Topics,
    /// Set for `ZMQ_IMMEDIATE` connections.
    immediate: Option<Immediate>,
    /// What monitor events call this connection: what we connected to, or
    /// the address a peer was accepted at.
    endpoint: String,
    /// The address at the other end of `endpoint`, once there is one:
    /// ours for a connection we made, while it is up, and the peer's for
    /// one accepted.
    other_end: Option<String>,
    /// How far the current engine has got, as monitors have been told.
    progress: Progress,
    waker: Arc<TokenWaker>,
    task_waker: Waker,
}

/// How far a session's current engine has got, in order.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Progress {
    #[default]
    Connecting,
    Connected,
    /// Messages flow, with a ZMTP 1.0 or 2.0 peer: it has no security
    /// handshake to complete.
    EstablishedLegacy,
    /// Messages flow, a security handshake completed.
    Handshaken,
}

impl Progress {
    fn of(engine: &Engine) -> Self {
        if engine.has_handshaken() {
            Self::Handshaken
        } else if engine.is_established() {
            Self::EstablishedLegacy
        } else if engine.is_connected() {
            Self::Connected
        } else {
            Self::Connecting
        }
    }

    fn is_established(self) -> bool {
        self >= Self::EstablishedLegacy
    }
}

/// The session's ends of a connection, and the slot for its peer.
pub(crate) struct SessionPipes {
    inbound: Writer<Message>,
    outbound: Reader<Message>,
    peer: PeerSlot,
}

impl SessionPipes {
    /// New pipes for a connection configured as `config`: the socket's
    /// ends, and the session's.
    pub(crate) fn new(config: &ConnectionConfig) -> (Connection, Self) {
        let (tx, outbound) = message_pipe(config.send_hwm, config.conflate_outbound);
        let (inbound, rx) = message_pipe(config.recv_hwm, config.conflate_inbound);
        let peer = PeerSlot::default();
        let connection = Connection {
            tx,
            rx: Inbound::new(rx),
            peer: peer.clone(),
        };
        let pipes = Self {
            inbound,
            outbound,
            peer,
        };
        (connection, pipes)
    }
}

/// A `ZMQ_IMMEDIATE` session's way to the socket.
struct Immediate {
    /// Where each established connection's pipes go.
    connections: Accepting,
    /// The socket's ends of the current pipes, until the handshake on them
    /// completes.
    pending: Option<Connection>,
}

/// A session delivering its last queued messages.
struct Closing {
    /// When to give up; `None` lingers until done.
    deadline: Option<Instant>,
}

/// How a session came about, which decides whether it reconnects.
enum Origin {
    /// We connected to this address, and reconnect to it.
    Connect(Address),
    /// A listener accepted it. It never reconnects, and its pipes go to the
    /// listener's owner once the handshake succeeds.
    Accepted(Option<Delivery>),
}

struct Delivery {
    listener: usize,
    connection: Connection,
}

impl Session {
    /// The two ends, for a monitor event.
    fn ends(&self) -> Ends<'_> {
        match (&self.origin, &self.other_end) {
            (Origin::Connect(_), Some(local)) => Ends::connected(local, &self.endpoint),
            (Origin::Connect(_), None) => Ends::connecting(&self.endpoint),
            (Origin::Accepted(_), remote) => {
                Ends::accepted(&self.endpoint, remote.as_deref().unwrap_or_default())
            }
        }
    }

    /// Replaces the pipes with new ones for the next connection, closing
    /// those the socket holds.
    fn renew_pipes(&mut self) {
        let (connection, pipes) = SessionPipes::new(&self.config);
        self.inbound = pipes.inbound;
        self.outbound = pipes.outbound;
        self.peer = pipes.peer;
        self.peer.serve(self.task_waker.clone());
        // The socket greets the new pipes as a new peer.
        self.subscriptions = Topics::default();
        if let Some(immediate) = &mut self.immediate {
            immediate.pending = Some(connection);
        }
    }

    /// Sets a timer for the engine's next deadline unless one is already
    /// set for it or earlier, so busy connections do not flood the heap.
    fn schedule_deadline(&mut self, id: usize, timers: &mut BinaryHeap<Reverse<(Instant, usize)>>) {
        let Some(deadline) = self.engine.as_ref().and_then(Engine::next_deadline) else {
            return;
        };
        let now = Instant::now();
        if self
            .scheduled
            .is_some_and(|scheduled| scheduled > now && scheduled <= deadline)
        {
            return;
        }
        self.scheduled = Some(deadline);
        timers.push(Reverse((deadline, id)));
    }

    /// Tells monitors what the engine has newly achieved. Once connected,
    /// retries start over, as libzmq makes a new connecter for each
    /// connection: a peer that accepts and then drops us before the
    /// handshake does not push the delay up to its cap.
    fn report_progress(&mut self) {
        let Some(engine) = &mut self.engine else {
            return;
        };
        let before = self.progress;
        // A failed engine may no longer say how far it had got.
        let now = before.max(Progress::of(engine));
        let connected = before < Progress::Connected && now >= Progress::Connected;
        let refused = engine.take_refusal();
        let connecting = matches!(self.origin, Origin::Connect(_));
        if connected && connecting {
            self.other_end = engine.stream().ends().0;
        }
        self.progress = now;
        let monitor = &self.config.monitor;
        if connected {
            self.retry.reset();
            // Accepted connections were reported by their listener.
            if connecting {
                monitor.emit(self.ends(), EventKind::Connected);
            }
        }
        if before < Progress::Handshaken && now == Progress::Handshaken {
            monitor.emit(self.ends(), EventKind::HandshakeSucceeded);
        }
        if refused {
            monitor.emit(
                self.ends(),
                EventKind::HandshakeFailed(HandshakeFailure::NoDetail),
            );
        }
    }

    /// Whether `err`, a connection error, is one the socket asked not to
    /// retry after (`ZMQ_RECONNECT_STOP`). As in libzmq, a refusal counts
    /// over TCP only, and a handshake has failed if the connection was up
    /// and broke or timed out before completing it.
    fn stops_reconnecting(&self, err: &EngineError) -> bool {
        let stop = self.config.reconnect_stop;
        if self.progress == Progress::Connecting {
            return stop.connection_refused
                && matches!(
                    self.origin,
                    Origin::Connect(Address::Tcp(_) | Address::TcpHost { .. })
                )
                && err.is_refusal();
        }
        stop.handshake_failed && self.progress != Progress::Handshaken
    }

    /// Tells monitors the engine has failed: a connection that was up is
    /// disconnected, after a failed handshake if it never completed one. A
    /// connection attempt that never connected reports nothing here.
    fn report_failure(&mut self, err: &EngineError) {
        let progress = std::mem::take(&mut self.progress);
        let monitor = &self.config.monitor;
        if progress == Progress::Connecting {
            // The attempt's socket closes, which libzmq reports before any
            // retry.
            if matches!(self.origin, Origin::Connect(_)) {
                monitor.emit(self.ends(), EventKind::Closed);
            }
            return;
        }
        let failure = if progress == Progress::Handshaken {
            err.after_handshake()
        } else {
            err.handshake_failure(&self.config.security)
        };
        if let Some(failure) = failure {
            monitor.emit(self.ends(), EventKind::HandshakeFailed(failure));
        }
        monitor.emit(self.ends(), EventKind::Disconnected);
        // A ROUTER told of disconnections hears of this one after
        // everything the peer sent, as libzmq's engine pushes an empty
        // message on an error past the handshake.
        if progress.is_established() && self.config.router_notify.disconnect {
            let _ = self.inbound.force_send(Message::new(zmtp::Frame::new()));
        }
        // Then, as libzmq's session does once a handshake had completed, a
        // peer we accepted leaves its disconnect message, and one we
        // connected to its hiccup message.
        if progress.is_established() {
            let farewell = match self.origin {
                Origin::Accepted(_) => &self.config.disconnect_message,
                Origin::Connect(_) => &self.config.hiccup_message,
            };
            if !farewell.is_empty() {
                let _ = self.inbound.force_send(Message::new(farewell.clone()));
            }
        }
        // What follows is about a connection yet to be made.
        if matches!(self.origin, Origin::Connect(_)) {
            self.other_end = None;
        }
    }

    /// One round of the engine's work. Returns whether there may be more.
    fn drive(&mut self) -> Result<bool, EngineError> {
        let Some(engine) = &mut self.engine else {
            return Ok(false);
        };
        let mut cx = Context::from_waker(&self.task_waker);
        let mut pipes = Pipes {
            inbound: &mut self.inbound,
            outbound: &mut self.outbound,
            peer: &self.peer,
            subscriptions: &mut self.subscriptions,
        };
        engine.drive(&mut pipes, &mut cx)
    }
}

/// A listening socket and the queue its accepted connections go to.
struct ListenerEntry {
    listener: StreamListener,
    config: ConnectionConfig,
    connections: Accepting,
    /// Removes an `ipc://` socket's file when the listener closes.
    cleanup: Option<IpcCleanup>,
    /// The bound endpoint, for monitor events.
    endpoint: String,
    waker: Arc<TokenWaker>,
    task_waker: Waker,
    /// Last, so that it drops once the listener and its file are gone.
    _closed: mpsc::Sender<()>,
}

/// Wakes a session or listener when one of its pipes becomes ready: queues
/// its id once and wakes the event loop.
struct TokenWaker {
    id: usize,
    queued: AtomicBool,
    ready: mpsc::Sender<usize>,
    mio: Arc<mio::Waker>,
}

impl Wake for TokenWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) && self.ready.send(self.id).is_ok() {
            let _ = self.mio.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prefixed(prefix: &str) -> ThreadOptions {
        ThreadOptions {
            name_prefix: Some(prefix.to_owned()),
            ..ThreadOptions::default()
        }
    }

    #[test]
    fn a_thread_is_named_as_libzmq_names_it() {
        assert_eq!(ThreadOptions::default().name(0), "ZMQbg/IO/0");
        assert_eq!(prefixed("app").name(3), "app/ZMQbg/IO/3");
    }

    #[test]
    fn a_prefix_is_1_to_16_octets_and_none_of_them_nul() {
        assert!(ThreadOptions::default().check().is_ok());
        for taken in ["p", "0123456789abcdef", &"é".repeat(8)] {
            assert!(prefixed(taken).check().is_ok(), "{taken:?}");
        }
        for refused in ["", "0123456789abcdefg", &"é".repeat(9), "a\0b"] {
            let err = prefixed(refused).check().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{refused:?}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_thread_keeps_to_the_cpus_asked_for_and_to_its_own_if_refused() {
        use rustix::thread::{CpuSet, sched_getaffinity};

        let allowed = |cpus: &CpuSet| -> Vec<usize> {
            (0..CpuSet::MAX_CPU)
                .filter(|&cpu| cpus.is_set(cpu))
                .collect()
        };
        let own = allowed(&sched_getaffinity(None).unwrap());
        let pinned = |cpus: Vec<usize>| {
            let options = ThreadOptions {
                affinity: cpus.into_iter().collect(),
                ..ThreadOptions::default()
            };
            thread::spawn(move || {
                options.pin();
                allowed(&sched_getaffinity(None).unwrap())
            })
            .join()
            .unwrap()
        };
        assert_eq!(pinned(vec![own[0]]), [own[0]]);
        assert_eq!(pinned(Vec::new()), own);
        // No machine has this one, and the system has no room for the next.
        let missing = (0..CpuSet::MAX_CPU).rev().find(|cpu| !own.contains(cpu));
        if let Some(missing) = missing {
            assert_eq!(pinned(vec![missing]), own);
        }
        assert_eq!(pinned(vec![CpuSet::MAX_CPU]), own);
    }
}
