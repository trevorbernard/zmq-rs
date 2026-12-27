//! A minimal safe binding to the reference libzmq, just enough to drive it
//! from tests. All of the workspace's `unsafe` FFI lives in this module.
#![allow(unsafe_code)]

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::io;
use std::net::SocketAddr;
use std::os::fd::BorrowedFd;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const ZMQ_IO_THREADS: c_int = 1;
const ZMQ_ROUTING_ID: c_int = 5;
const ZMQ_SUBSCRIBE: c_int = 6;
const ZMQ_SNDHWM: c_int = 23;
const ZMQ_RCVHWM: c_int = 24;
const ZMQ_UNSUBSCRIBE: c_int = 7;
const ZMQ_FD: c_int = 14;
const ZMQ_EVENTS: c_int = 15;
const ZMQ_LINGER: c_int = 17;
const ZMQ_RECONNECT_IVL: c_int = 18;
const ZMQ_RECONNECT_IVL_MAX: c_int = 21;
const ZMQ_MAXMSGSIZE: c_int = 22;
const ZMQ_RCVTIMEO: c_int = 27;
const ZMQ_IMMEDIATE: c_int = 39;
const ZMQ_IPV6: c_int = 42;
const ZMQ_LAST_ENDPOINT: c_int = 32;
const ZMQ_PLAIN_SERVER: c_int = 44;
const ZMQ_PLAIN_USERNAME: c_int = 45;
const ZMQ_PLAIN_PASSWORD: c_int = 46;
const ZMQ_CURVE_SERVER: c_int = 47;
const ZMQ_CURVE_PUBLICKEY: c_int = 48;
const ZMQ_CURVE_SECRETKEY: c_int = 49;
const ZMQ_CURVE_SERVERKEY: c_int = 50;
const ZMQ_PROBE_ROUTER: c_int = 51;
const ZMQ_ZAP_DOMAIN: c_int = 55;
const ZMQ_ROUTER_HANDOVER: c_int = 56;
const ZMQ_HEARTBEAT_IVL: c_int = 75;
const ZMQ_HEARTBEAT_TTL: c_int = 76;
const ZMQ_HEARTBEAT_TIMEOUT: c_int = 77;
const ZMQ_XPUB_WELCOME_MSG: c_int = 72;
/// Draft in libzmq 4.3, which the flake builds with drafts.
const ZMQ_METADATA: c_int = 95;
/// Draft.
const ZMQ_ONLY_FIRST_SUBSCRIBE: c_int = 108;
/// Draft.
const ZMQ_RECONNECT_STOP: c_int = 109;
const ZMQ_SNDMORE: c_int = 2;

const ZMQ_DONTWAIT: c_int = 1;

/// Socket options by their numbers in `zmq.h`, for [`Socket::set`] and
/// [`Socket::set_bytes_option`]; those marked draft need a libzmq with
/// drafts.
pub mod option {
    /// A `uint64_t`: set with `set_bytes_option`.
    pub const AFFINITY: i32 = 4;
    pub const SNDBUF: i32 = 11;
    pub const TCP_KEEPALIVE: i32 = 34;
    /// A string: set with `set_bytes_option`, cleared with `clear_option`.
    pub const BINDTODEVICE: i32 = 92;
    pub const RCVBUF: i32 = 12;
    pub const IPV4ONLY: i32 = 31;
    pub const ROUTER_MANDATORY: i32 = 33;
    pub const IPV6: i32 = 42;
    pub const XPUB_VERBOSE: i32 = 40;
    pub const REQ_CORRELATE: i32 = 52;
    pub const SNDTIMEO: i32 = 28;
    pub const XPUB_NODROP: i32 = 69;
    pub const REQ_RELAXED: i32 = 53;
    pub const CONFLATE: i32 = 54;
    pub const CONNECT_ROUTING_ID: i32 = 61;
    pub const SOCKS_PROXY: i32 = 68;
    pub const USE_FD: i32 = 89;
    pub const CONNECT_TIMEOUT: i32 = 79;
    pub const TCP_MAXRT: i32 = 80;
    pub const INVERT_MATCHING: i32 = 74;
    pub const XPUB_VERBOSER: i32 = 78;
    /// Draft.
    pub const ROUTER_NOTIFY: i32 = 97;
    /// Draft.
    pub const HELLO_MSG: i32 = 110;
    /// Draft.
    pub const DISCONNECT_MSG: i32 = 111;
    /// Draft.
    pub const HICCUP_MSG: i32 = 114;
    /// Draft.
    pub const XSUB_VERBOSE_UNSUBSCRIBE: i32 = 115;
    /// A context's.
    pub const MAX_SOCKETS: i32 = 2;
    /// A context's.
    pub const SOCKET_LIMIT: i32 = 3;
    /// A context's.
    pub const THREAD_AFFINITY_CPU_ADD: i32 = 7;
    /// A context's.
    pub const THREAD_AFFINITY_CPU_REMOVE: i32 = 8;
    /// A context's.
    pub const THREAD_NAME_PREFIX: i32 = 9;
    /// A context's.
    pub const BLOCKY: i32 = 70;
}

/// `zmq_msg_t`: 64 opaque octets, pointer-aligned.
#[repr(C, align(8))]
struct RawMsg([u8; 64]);

#[link(name = "zmq")]
unsafe extern "C" {
    fn zmq_ctx_new() -> *mut c_void;
    fn zmq_ctx_term(context: *mut c_void) -> c_int;
    fn zmq_ctx_shutdown(context: *mut c_void) -> c_int;
    fn zmq_ctx_set(context: *mut c_void, option: c_int, value: c_int) -> c_int;
    fn zmq_ctx_get(context: *mut c_void, option: c_int) -> c_int;
    fn zmq_socket(context: *mut c_void, socket_type: c_int) -> *mut c_void;
    fn zmq_close(socket: *mut c_void) -> c_int;
    fn zmq_setsockopt(
        socket: *mut c_void,
        option: c_int,
        value: *const c_void,
        len: usize,
    ) -> c_int;
    fn zmq_getsockopt(
        socket: *mut c_void,
        option: c_int,
        value: *mut c_void,
        len: *mut usize,
    ) -> c_int;
    fn zmq_bind(socket: *mut c_void, endpoint: *const c_char) -> c_int;
    fn zmq_connect(socket: *mut c_void, endpoint: *const c_char) -> c_int;
    fn zmq_unbind(socket: *mut c_void, endpoint: *const c_char) -> c_int;
    fn zmq_disconnect(socket: *mut c_void, endpoint: *const c_char) -> c_int;
    fn zmq_send(socket: *mut c_void, buf: *const c_void, len: usize, flags: c_int) -> c_int;
    fn zmq_msg_init(msg: *mut RawMsg) -> c_int;
    fn zmq_msg_recv(msg: *mut RawMsg, socket: *mut c_void, flags: c_int) -> c_int;
    fn zmq_msg_data(msg: *mut RawMsg) -> *mut c_void;
    fn zmq_msg_size(msg: *const RawMsg) -> usize;
    fn zmq_msg_more(msg: *const RawMsg) -> c_int;
    fn zmq_msg_close(msg: *mut RawMsg) -> c_int;
    fn zmq_msg_gets(msg: *const RawMsg, property: *const c_char) -> *const c_char;
    fn zmq_msg_get(msg: *const RawMsg, property: c_int) -> c_int;
    fn zmq_poll(items: *mut RawPollItem, count: c_int, timeout: std::ffi::c_long) -> c_int;
    fn zmq_proxy(frontend: *mut c_void, backend: *mut c_void, capture: *mut c_void) -> c_int;
    fn send(fd: c_int, octets: *const c_void, len: usize, flags: c_int) -> isize;
    fn zmq_errno() -> c_int;
    fn zmq_has(capability: *const c_char) -> c_int;
    fn zmq_version(major: *mut c_int, minor: *mut c_int, patch: *mut c_int);
    fn zmq_z85_encode(dest: *mut c_char, data: *const u8, size: usize) -> *mut c_char;
    fn zmq_z85_decode(dest: *mut u8, string: *const c_char) -> *mut u8;
    fn zmq_curve_keypair(public: *mut c_char, secret: *mut c_char) -> c_int;
    fn zmq_curve_public(public: *mut c_char, secret: *const c_char) -> c_int;
    fn zmq_msg_init_size(msg: *mut RawMsg, size: usize) -> c_int;
    fn zmq_msg_send(msg: *mut RawMsg, socket: *mut c_void, flags: c_int) -> c_int;
    fn zmq_strerror(errnum: c_int) -> *const c_char;
    fn zmq_socket_monitor(socket: *mut c_void, endpoint: *const c_char, events: c_int) -> c_int;
}

// libzmq's draft API is exported under these names only by a build with
// drafts; a build without them has C++-mangled ones. Linking them would
// fail against such a libzmq, so they are looked up when first used.
unsafe extern "C" {
    fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
}

/// `RTLD_DEFAULT`: search every loaded library.
#[cfg(target_os = "macos")]
const RTLD_DEFAULT: *mut c_void = -2isize as *mut c_void;
#[cfg(not(target_os = "macos"))]
const RTLD_DEFAULT: *mut c_void = std::ptr::null_mut();

/// The address of libzmq's draft function `name`, which must exist: check
/// [`has`]`("draft")` first.
fn draft_function(name: &str) -> *mut c_void {
    let symbol = CString::new(name).unwrap();
    // SAFETY: `symbol` is a valid C string; RTLD_DEFAULT searches every
    // loaded library.
    let address = unsafe { dlsym(RTLD_DEFAULT, symbol.as_ptr()) };
    assert!(
        !address.is_null(),
        "this libzmq has no {name}: built without drafts"
    );
    address
}

/// A failure of libzmq's: its `errno`, and what `zmq_strerror` says of it.
#[derive(Debug)]
struct Failure {
    errno: c_int,
    message: String,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "libzmq error {}: {}", self.errno, self.message)
    }
}

impl std::error::Error for Failure {}

fn last_error() -> io::Error {
    // SAFETY: both functions are always safe to call; strerror returns a
    // static NUL-terminated string.
    let (errno, message) = unsafe {
        let errno = zmq_errno();
        (errno, CStr::from_ptr(zmq_strerror(errno)))
    };
    io::Error::other(Failure {
        errno,
        message: message.to_string_lossy().into_owned(),
    })
}

/// libzmq's `EMTHREAD`: no I/O thread is available.
pub const EMTHREAD: i32 = 156_384_712 + 54;

/// `EINVAL`, the same number on Linux and macOS.
pub const EINVAL: i32 = 22;

/// `EAGAIN`.
#[cfg(target_os = "linux")]
pub const EAGAIN: i32 = 11;
#[cfg(not(target_os = "linux"))]
pub const EAGAIN: i32 = 35;

/// `EHOSTUNREACH`, which libzmq takes from the system where it has one.
#[cfg(target_os = "linux")]
pub const EHOSTUNREACH: i32 = 113;
#[cfg(not(target_os = "linux"))]
pub const EHOSTUNREACH: i32 = 65;

/// The `errno` libzmq failed with, if `err` is a failure of its own.
pub fn errno(err: &io::Error) -> Option<i32> {
    Some(err.get_ref()?.downcast_ref::<Failure>()?.errno)
}

fn check(rc: c_int) -> io::Result<c_int> {
    if rc < 0 { Err(last_error()) } else { Ok(rc) }
}

/// A libzmq socket type, numbered as in `zmq.h`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Pair = 0,
    Pub = 1,
    Sub = 2,
    Req = 3,
    Rep = 4,
    Dealer = 5,
    Router = 6,
    Pull = 7,
    Push = 8,
    XPub = 9,
    XSub = 10,
    Server = 12,
    Client = 13,
    Radio = 14,
    Dish = 15,
    Gather = 16,
    Scatter = 17,
    Peer = 19,
    Channel = 20,
}

/// A libzmq context, shared by sockets that talk over `inproc`, such as a
/// server and its ZAP handler.
#[derive(Debug, Clone)]
pub struct Context(Arc<RawContext>);

#[derive(Debug)]
struct RawContext(NonNull<c_void>);

// SAFETY: a libzmq context is thread-safe.
unsafe impl Send for RawContext {}
// SAFETY: as above.
unsafe impl Sync for RawContext {}

impl Context {
    /// A new context.
    pub fn new() -> Self {
        // SAFETY: plain constructor call; the result is checked for null.
        let raw = NonNull::new(unsafe { zmq_ctx_new() }).expect("zmq_ctx_new failed");
        Self(Arc::new(RawContext(raw)))
    }
}

impl Context {
    /// A context with `threads` I/O threads (`ZMQ_IO_THREADS`).
    pub fn with_io_threads(threads: i32) -> Self {
        let context = Self::new();
        // SAFETY: the context is live and has no sockets yet.
        check(unsafe { zmq_ctx_set(context.0.0.as_ptr(), ZMQ_IO_THREADS, threads) })
            .unwrap_or_else(|err| panic!("zmq_ctx_set(ZMQ_IO_THREADS, {threads}): {err}"));
        context
    }

    /// `zmq_ctx_set` of `option`, one of [`option`]'s that a context has.
    pub fn set(&self, option: i32, value: i32) {
        // SAFETY: the context is live.
        check(unsafe { zmq_ctx_set(self.0.0.as_ptr(), option, value) })
            .unwrap_or_else(|err| panic!("zmq_ctx_set({option}, {value}): {err}"));
    }

    /// `zmq_ctx_set` of `option`, or why libzmq would not.
    pub fn try_set(&self, option: i32, value: i32) -> io::Result<()> {
        // SAFETY: the context is live.
        check(unsafe { zmq_ctx_set(self.0.0.as_ptr(), option, value) }).map(drop)
    }

    /// Sets `ZMQ_THREAD_NAME_PREFIX` to `prefix` (`zmq_ctx_set_ext`), or
    /// says why libzmq would not. Needs a libzmq with drafts.
    pub fn set_thread_name_prefix(&self, prefix: &[u8]) -> io::Result<()> {
        // SAFETY: zmq_ctx_set_ext has this signature in zmq.h's draft API.
        let set_ext: unsafe extern "C" fn(*mut c_void, c_int, *const c_void, usize) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_ctx_set_ext")) };
        // SAFETY: the context is live and `prefix` is valid for its length.
        check(unsafe {
            set_ext(
                self.0.0.as_ptr(),
                option::THREAD_NAME_PREFIX,
                prefix.as_ptr().cast(),
                prefix.len(),
            )
        })
        .map(drop)
    }

    /// The `ZMQ_LINGER`, in milliseconds, that a socket made now starts
    /// with: -1 is for ever. [`Socket`]s made here are given zero.
    pub fn initial_linger(&self) -> i32 {
        // SAFETY: the context is live; the result is checked for null.
        let raw = NonNull::new(unsafe { zmq_socket(self.0.0.as_ptr(), Kind::Push as c_int) })
            .unwrap_or_else(|| panic!("zmq_socket failed: {}", last_error()));
        let socket = Socket {
            raw,
            _context: self.clone(),
        };
        let linger = socket.get(ZMQ_LINGER);
        socket.set_int(ZMQ_LINGER, 0);
        linger
    }

    /// `zmq_ctx_get` of `option`.
    pub fn get(&self, option: i32) -> i32 {
        // SAFETY: the context is live.
        unsafe { zmq_ctx_get(self.0.0.as_ptr(), option) }
    }

    /// `zmq_ctx_shutdown`: every call on the context's sockets fails from
    /// now on.
    pub fn shutdown(&self) {
        // SAFETY: the context is live.
        check(unsafe { zmq_ctx_shutdown(self.0.0.as_ptr()) })
            .unwrap_or_else(|err| panic!("zmq_ctx_shutdown: {err}"));
    }
}

impl Default for Context {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for RawContext {
    fn drop(&mut self) {
        // SAFETY: the pointer came from zmq_ctx_new, and every socket holds an
        // Arc to this context, so all of them are closed by now.
        unsafe { zmq_ctx_term(self.0.as_ptr()) };
    }
}

/// A libzmq socket with linger disabled. Like any non-thread-safe libzmq
/// socket it may move between threads but not be shared.
#[derive(Debug)]
pub struct Socket {
    raw: NonNull<c_void>,
    _context: Context,
}

// SAFETY: moving a socket to another thread is allowed; `Socket` is not Sync,
// so it is never used from two threads at once.
unsafe impl Send for Socket {}

impl Socket {
    /// A socket in its own context.
    pub fn new(kind: Kind) -> Self {
        Self::in_context(&Context::new(), kind)
    }

    /// A socket in `context`.
    pub fn in_context(context: &Context, kind: Kind) -> Self {
        Self::try_in_context(context, kind).unwrap_or_else(|err| panic!("zmq_socket failed: {err}"))
    }

    /// A socket of type `kind` in `context`, or why libzmq would not make
    /// one.
    pub fn try_in_context(context: &Context, kind: Kind) -> io::Result<Self> {
        // SAFETY: the context pointer is live; the result is checked for null.
        let raw = NonNull::new(unsafe { zmq_socket(context.0.0.as_ptr(), kind as c_int) })
            .ok_or_else(last_error)?;
        let socket = Self {
            raw,
            _context: context.clone(),
        };
        socket.set_int(ZMQ_LINGER, 0);
        socket.set_receive_timeout(Duration::from_secs(5));
        Ok(socket)
    }

    fn set_bytes(&self, option: c_int, value: &[u8]) {
        // SAFETY: `value` is valid for `value.len()` octets for the call.
        let rc = unsafe {
            zmq_setsockopt(
                self.raw.as_ptr(),
                option,
                value.as_ptr().cast(),
                value.len(),
            )
        };
        check(rc).unwrap_or_else(|err| panic!("zmq_setsockopt({option}): {err}"));
    }

    fn set_int(&self, option: c_int, value: c_int) {
        self.set_bytes(option, &value.to_ne_bytes());
    }

    /// Sets `option`, one of [`option`]'s, to `value`.
    pub fn set(&self, option: i32, value: i32) {
        self.set_int(option, value);
    }

    /// Sets `option`, one of [`option`]'s, to `value`.
    pub fn set_bytes_option(&self, option: i32, value: &[u8]) {
        self.set_bytes(option, value);
    }

    /// Sets a string option to nothing, which libzmq takes only as no
    /// value at all: an empty one with a pointer is `EINVAL`.
    pub fn clear_option(&self, option: i32) {
        // SAFETY: libzmq reads nothing of a value of no length.
        let rc = unsafe { zmq_setsockopt(self.raw.as_ptr(), option, std::ptr::null(), 0) };
        check(rc).unwrap_or_else(|err| panic!("zmq_setsockopt({option}): {err}"));
    }

    /// Sets `option` to `value`, or says why libzmq would not.
    pub fn try_set(&self, option: i32, value: i32) -> io::Result<()> {
        let value = value.to_ne_bytes();
        // SAFETY: `value` is valid for its length for the call.
        check(unsafe {
            zmq_setsockopt(
                self.raw.as_ptr(),
                option,
                value.as_ptr().cast(),
                value.len(),
            )
        })
        .map(drop)
    }

    /// `zmq_getsockopt` of `option`, one of [`option`]'s that is an int.
    pub fn get(&self, option: i32) -> i32 {
        let mut value: c_int = -1;
        let mut len = size_of::<c_int>();
        // SAFETY: `value` and `len` are valid for the call, and `len` is
        // the size of `value`.
        check(unsafe {
            zmq_getsockopt(
                self.raw.as_ptr(),
                option,
                (&raw mut value).cast(),
                &raw mut len,
            )
        })
        .unwrap_or_else(|err| panic!("zmq_getsockopt({option}): {err}"));
        value
    }

    /// `ZMQ_LAST_ENDPOINT`: where the last bind or connect went, as
    /// libzmq resolved it.
    pub fn last_endpoint(&self) -> String {
        let mut value = [0u8; 256];
        let mut len = value.len();
        // SAFETY: `value` is valid for `len` octets for the call.
        check(unsafe {
            zmq_getsockopt(
                self.raw.as_ptr(),
                ZMQ_LAST_ENDPOINT,
                value.as_mut_ptr().cast(),
                &raw mut len,
            )
        })
        .unwrap_or_else(|err| panic!("zmq_getsockopt(ZMQ_LAST_ENDPOINT): {err}"));
        // The length counts the zero that ends the string.
        String::from_utf8_lossy(&value[..len.saturating_sub(1)]).into_owned()
    }

    /// How long `recv` waits before failing.
    pub fn set_receive_timeout(&self, timeout: Duration) {
        let millis = c_int::try_from(timeout.as_millis()).unwrap_or(c_int::MAX);
        self.set_int(ZMQ_RCVTIMEO, millis);
    }

    /// The send and receive high-water marks; 0 is unlimited.
    pub fn set_hwm(&self, send: i32, recv: i32) {
        self.set_int(ZMQ_SNDHWM, send);
        self.set_int(ZMQ_RCVHWM, recv);
    }

    /// The identity announced to peers.
    pub fn set_routing_id(&self, id: &[u8]) {
        self.set_bytes(ZMQ_ROUTING_ID, id);
    }

    /// Announces the application property `name` (which must start with
    /// `X-`) with `value` in the handshake (`ZMQ_METADATA`).
    pub fn set_metadata(&self, name: &str, value: &str) {
        self.set_bytes(ZMQ_METADATA, format!("{name}:{value}").as_bytes());
    }

    /// Sends each new peer `welcome` first (`ZMQ_XPUB_WELCOME_MSG`).
    pub fn set_xpub_welcome(&self, welcome: &[u8]) {
        self.set_bytes(ZMQ_XPUB_WELCOME_MSG, welcome);
    }

    /// Sends each new peer an empty message first (`ZMQ_PROBE_ROUTER`).
    pub fn set_probe_router(&self) {
        self.set_int(ZMQ_PROBE_ROUTER, 1);
    }

    /// Lets a ROUTER peer reusing a routing id take it over
    /// (`ZMQ_ROUTER_HANDOVER`).
    pub fn set_router_handover(&self) {
        self.set_int(ZMQ_ROUTER_HANDOVER, 1);
    }

    /// Makes this socket a PLAIN server.
    pub fn set_plain_server(&self) {
        self.set_int(ZMQ_PLAIN_SERVER, 1);
    }

    /// Makes this socket a PLAIN client with these credentials.
    pub fn set_plain_client(&self, username: &[u8], password: &[u8]) {
        self.set_bytes(ZMQ_PLAIN_USERNAME, username);
        self.set_bytes(ZMQ_PLAIN_PASSWORD, password);
    }

    /// Makes this socket a CURVE server with this long-term secret key.
    pub fn set_curve_server(&self, secret: &[u8; 32]) {
        self.set_int(ZMQ_CURVE_SERVER, 1);
        self.set_bytes(ZMQ_CURVE_SECRETKEY, secret);
    }

    /// Makes this socket a CURVE client with its long-term key pair, for
    /// the server whose public key is `server`.
    pub fn set_curve_client(&self, public: &[u8; 32], secret: &[u8; 32], server: &[u8; 32]) {
        self.set_bytes(ZMQ_CURVE_PUBLICKEY, public);
        self.set_bytes(ZMQ_CURVE_SECRETKEY, secret);
        self.set_bytes(ZMQ_CURVE_SERVERKEY, server);
    }

    /// Sends a PING every `interval`, gives up after `timeout` without
    /// traffic, and asks peers to give up after `ttl`.
    pub fn set_heartbeat(&self, interval: Duration, timeout: Duration, ttl: Duration) {
        let millis = |d: Duration| c_int::try_from(d.as_millis()).unwrap_or(c_int::MAX);
        self.set_int(ZMQ_HEARTBEAT_IVL, millis(interval));
        self.set_int(ZMQ_HEARTBEAT_TIMEOUT, millis(timeout));
        self.set_int(ZMQ_HEARTBEAT_TTL, millis(ttl));
    }

    /// `ZMQ_MAXMSGSIZE`, in octets.
    pub fn set_max_message_size(&self, octets: i64) {
        self.set_bytes(ZMQ_MAXMSGSIZE, &octets.to_ne_bytes());
    }

    /// `ZMQ_RECONNECT_IVL` and `ZMQ_RECONNECT_IVL_MAX`, in milliseconds as
    /// libzmq takes them, so that 0 and -1 can be given.
    pub fn set_reconnect(&self, interval: i32, max: i32) {
        self.set_int(ZMQ_RECONNECT_IVL, interval);
        self.set_int(ZMQ_RECONNECT_IVL_MAX, max);
    }

    /// The draft `ZMQ_ONLY_FIRST_SUBSCRIBE`. Needs a libzmq with drafts.
    pub fn set_only_first_subscribe(&self) {
        self.set_int(ZMQ_ONLY_FIRST_SUBSCRIBE, 1);
    }

    /// The draft `ZMQ_RECONNECT_STOP`, as its `ZMQ_RECONNECT_STOP_*` bits.
    /// Needs a libzmq with drafts.
    pub fn set_reconnect_stop(&self, bits: i32) {
        self.set_int(ZMQ_RECONNECT_STOP, bits);
    }

    /// Every event libzmq reports about this socket from now on
    /// (`zmq_socket_monitor`).
    pub fn monitor(&self) -> Monitor {
        self.monitor_events(0xFFFF)
    }

    /// The events in `mask`, of `ZMQ_EVENT_*` bits, that libzmq reports
    /// about this socket from now on (`zmq_socket_monitor`).
    pub fn monitor_events(&self, mask: u16) -> Monitor {
        let (endpoint, c_endpoint) = Self::monitor_endpoint();
        // SAFETY: the socket is live and `c_endpoint` a valid C string.
        let rc = unsafe {
            zmq_socket_monitor(self.raw.as_ptr(), c_endpoint.as_ptr(), c_int::from(mask))
        };
        check(rc).unwrap_or_else(|err| panic!("zmq_socket_monitor: {err}"));
        Monitor(self.monitor_reader(&endpoint, &c_endpoint))
    }

    /// `zmq_socket_monitor_pipes_stats`: asks for a `ZMQ_EVENT_PIPES_STATS`
    /// event about each of the socket's pipes. Needs a libzmq with drafts.
    pub fn monitor_pipes_stats(&self) -> io::Result<()> {
        // SAFETY: zmq_socket_monitor_pipes_stats has this signature in
        // zmq.h's draft API.
        let pipes_stats: unsafe extern "C" fn(*mut c_void) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_socket_monitor_pipes_stats")) };
        // SAFETY: the socket is live.
        check(unsafe { pipes_stats(self.raw.as_ptr()) }).map(drop)
    }

    /// Every event libzmq reports about this socket from now on, as
    /// its version 2 events, which name both ends
    /// (`zmq_socket_monitor_versioned`). Needs a libzmq with drafts.
    pub fn monitor_v2(&self) -> MonitorV2 {
        self.monitor_v2_of(0xFFFF)
    }

    /// The version 2 events in `mask`, of `ZMQ_EVENT_*` bits, among them
    /// [`EVENT_PIPES_STATS`], that libzmq reports about this socket from
    /// now on. Needs a libzmq with drafts.
    pub fn monitor_v2_of(&self, mask: u64) -> MonitorV2 {
        let (endpoint, c_endpoint) = Self::monitor_endpoint();
        // SAFETY: zmq_socket_monitor_versioned has this signature in
        // zmq.h's draft API.
        let monitor_versioned: unsafe extern "C" fn(
            *mut c_void,
            *const c_char,
            u64,
            c_int,
            c_int,
        ) -> c_int = unsafe { std::mem::transmute(draft_function("zmq_socket_monitor_versioned")) };
        // SAFETY: the socket is live and `c_endpoint` a valid C string.
        let rc = unsafe {
            monitor_versioned(
                self.raw.as_ptr(),
                c_endpoint.as_ptr(),
                mask,
                2,
                Kind::Pair as c_int,
            )
        };
        check(rc).unwrap_or_else(|err| panic!("zmq_socket_monitor_versioned: {err}"));
        MonitorV2(self.monitor_reader(&endpoint, &c_endpoint))
    }

    /// A new `inproc` endpoint for a monitor to publish at.
    fn monitor_endpoint() -> (String, CString) {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let endpoint = format!("inproc://monitor-{}", NEXT.fetch_add(1, Ordering::Relaxed));
        let c_endpoint = CString::new(endpoint.as_str()).unwrap();
        (endpoint, c_endpoint)
    }

    /// The PAIR that reads the monitor publishing at `endpoint`.
    fn monitor_reader(&self, endpoint: &str, c_endpoint: &CString) -> Self {
        let pair = Self::in_context(&self._context, Kind::Pair);
        // SAFETY: the pair is live and `c_endpoint` a valid C string.
        check(unsafe { zmq_connect(pair.raw.as_ptr(), c_endpoint.as_ptr()) })
            .unwrap_or_else(|err| panic!("zmq_connect({endpoint}): {err}"));
        pair
    }

    /// Sets `ZMQ_HEARTBEAT_TTL` to `millis`, or says why libzmq would not.
    pub fn try_set_heartbeat_ttl(&self, millis: i32) -> io::Result<()> {
        let value = millis.to_ne_bytes();
        // SAFETY: `value` is valid for its four octets for the call.
        check(unsafe {
            zmq_setsockopt(
                self.raw.as_ptr(),
                ZMQ_HEARTBEAT_TTL,
                value.as_ptr().cast(),
                value.len(),
            )
        })
        .map(drop)
    }

    /// The ZAP domain this server authenticates in.
    pub fn set_zap_domain(&self, domain: &[u8]) {
        self.set_bytes(ZMQ_ZAP_DOMAIN, domain);
    }

    /// Binds to `endpoint`, e.g. `inproc://name`.
    pub fn bind(&self, endpoint: &str) {
        let c_endpoint = CString::new(endpoint).unwrap();
        // SAFETY: `c_endpoint` is a valid C string for the call.
        check(unsafe { zmq_bind(self.raw.as_ptr(), c_endpoint.as_ptr()) })
            .unwrap_or_else(|err| panic!("zmq_bind({endpoint}): {err}"));
    }

    /// Connects to `endpoint`, such as a TCP address.
    pub fn connect(&self, endpoint: impl Into<zmq::Endpoint>) {
        let endpoint = endpoint.into();
        let c_endpoint = CString::new(endpoint.to_string()).unwrap();
        // SAFETY: `c_endpoint` is a valid C string for the call.
        check(unsafe { zmq_connect(self.raw.as_ptr(), c_endpoint.as_ptr()) })
            .unwrap_or_else(|err| panic!("zmq_connect({endpoint}): {err}"));
    }

    /// Unbinds from `endpoint`, as bound.
    pub fn unbind(&self, endpoint: &str) {
        let c_endpoint = CString::new(endpoint).unwrap();
        // SAFETY: `c_endpoint` is a valid C string for the call.
        check(unsafe { zmq_unbind(self.raw.as_ptr(), c_endpoint.as_ptr()) })
            .unwrap_or_else(|err| panic!("zmq_unbind({endpoint}): {err}"));
    }

    /// `ZMQ_FD`: the descriptor that turns readable when the socket's
    /// events may have changed, for as long as the socket is open.
    pub fn fd(&self) -> BorrowedFd<'_> {
        let mut value: c_int = -1;
        let mut len = size_of::<c_int>();
        // SAFETY: `value` and `len` are valid for the call, and `len` is
        // the size of `value`.
        check(unsafe {
            zmq_getsockopt(
                self.raw.as_ptr(),
                ZMQ_FD,
                (&raw mut value).cast(),
                &raw mut len,
            )
        })
        .unwrap_or_else(|err| panic!("zmq_getsockopt(ZMQ_FD): {err}"));
        // SAFETY: libzmq keeps the descriptor open until the socket is
        // closed, which the borrow of `self` outlasts.
        unsafe { BorrowedFd::borrow_raw(value) }
    }

    /// `ZMQ_EVENTS`, reading which has the socket process what its I/O
    /// thread has sent it, as every call on it does.
    pub fn events(&self) -> i32 {
        let mut value: c_int = 0;
        let mut len = size_of::<c_int>();
        // SAFETY: `value` and `len` are valid for the call, and `len` is
        // the size of `value`.
        check(unsafe {
            zmq_getsockopt(
                self.raw.as_ptr(),
                ZMQ_EVENTS,
                (&raw mut value).cast(),
                &raw mut len,
            )
        })
        .unwrap_or_else(|err| panic!("zmq_getsockopt(ZMQ_EVENTS): {err}"));
        value
    }

    /// Disconnects from `endpoint`, as connected to.
    pub fn disconnect(&self, endpoint: &str) {
        let c_endpoint = CString::new(endpoint).unwrap();
        // SAFETY: `c_endpoint` is a valid C string for the call.
        check(unsafe { zmq_disconnect(self.raw.as_ptr(), c_endpoint.as_ptr()) })
            .unwrap_or_else(|err| panic!("zmq_disconnect({endpoint}): {err}"));
    }

    /// Binds to `endpoint`, or says why libzmq would not.
    pub fn try_bind(&self, endpoint: &str) -> io::Result<()> {
        let c_endpoint = CString::new(endpoint).unwrap();
        // SAFETY: `c_endpoint` is a valid C string for the call.
        check(unsafe { zmq_bind(self.raw.as_ptr(), c_endpoint.as_ptr()) }).map(drop)
    }

    /// Connects to `endpoint`, or says why libzmq would not.
    pub fn try_connect(&self, endpoint: &str) -> io::Result<()> {
        let c_endpoint = CString::new(endpoint).unwrap();
        // SAFETY: `c_endpoint` is a valid C string for the call.
        check(unsafe { zmq_connect(self.raw.as_ptr(), c_endpoint.as_ptr()) }).map(drop)
    }

    /// Connects to `endpoint` as written, such as `ipc:///path`.
    pub fn connect_str(&self, endpoint: &str) {
        let c_endpoint = CString::new(endpoint).unwrap();
        // SAFETY: `c_endpoint` is a valid C string for the call.
        check(unsafe { zmq_connect(self.raw.as_ptr(), c_endpoint.as_ptr()) })
            .unwrap_or_else(|err| panic!("zmq_connect({endpoint}): {err}"));
    }

    /// `ZMQ_IPV6`: bind and connect over IPv6 too.
    pub fn set_ipv6(&self) {
        self.set_int(ZMQ_IPV6, 1);
    }

    /// `ZMQ_IMMEDIATE`: queue only for completed connections.
    pub fn set_immediate(&self) {
        self.set_int(ZMQ_IMMEDIATE, 1);
    }

    /// `zmq_connect_peer`, or why libzmq would not. Needs a libzmq with
    /// drafts.
    pub fn try_connect_peer(&self, endpoint: &str) -> io::Result<u32> {
        let endpoint = CString::new(endpoint).unwrap();
        // SAFETY: zmq_connect_peer has this signature in zmq.h's draft API.
        let connect_peer: unsafe extern "C" fn(*mut c_void, *const c_char) -> u32 =
            unsafe { std::mem::transmute(draft_function("zmq_connect_peer")) };
        // SAFETY: the socket is open and `endpoint` is a valid C string.
        match unsafe { connect_peer(self.raw.as_ptr(), endpoint.as_ptr()) } {
            0 => Err(last_error()),
            id => Ok(id),
        }
    }

    /// Joins a DISH socket to `group`. Needs a libzmq with drafts.
    pub fn join(&self, group: &str) {
        let group = CString::new(group).unwrap();
        // SAFETY: zmq_join has this signature in zmq.h's draft API.
        let join: unsafe extern "C" fn(*mut c_void, *const c_char) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_join")) };
        // SAFETY: the socket is open and `group` is a valid C string.
        check(unsafe { join(self.raw.as_ptr(), group.as_ptr()) }).expect("zmq_join");
    }

    /// Sends `body` to `group` from a RADIO socket. Needs a libzmq with
    /// drafts.
    pub fn send_to_group(&self, group: &str, body: &[u8]) -> io::Result<()> {
        let group = CString::new(group).unwrap();
        // SAFETY: zmq_msg_set_group has this signature in zmq.h's draft API.
        let set_group: unsafe extern "C" fn(*mut RawMsg, *const c_char) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_msg_set_group")) };
        let mut msg = RawMsg([0; 64]);
        // SAFETY: `msg` is sized for `body`, filled, given its group and
        // sent, which takes it; it is closed if anything fails first.
        unsafe {
            check(zmq_msg_init_size(&mut msg, body.len()))?;
            let data = zmq_msg_data(&mut msg).cast::<u8>();
            std::ptr::copy_nonoverlapping(body.as_ptr(), data, body.len());
            let sent = check(set_group(&mut msg, group.as_ptr()))
                .and_then(|_| check(zmq_msg_send(&mut msg, self.raw.as_ptr(), 0)));
            if sent.is_err() {
                zmq_msg_close(&mut msg);
            }
            sent.map(drop)
        }
    }

    /// Connects a PEER socket to `endpoint`, returning the routing id of
    /// the new peer. Needs a libzmq with drafts.
    pub fn connect_peer(&self, endpoint: impl Into<zmq::Endpoint>) -> u32 {
        let endpoint = CString::new(endpoint.into().to_string()).unwrap();
        // SAFETY: zmq_connect_peer has this signature in zmq.h's draft API.
        let connect_peer: unsafe extern "C" fn(*mut c_void, *const c_char) -> u32 =
            unsafe { std::mem::transmute(draft_function("zmq_connect_peer")) };
        // SAFETY: the socket is open and `endpoint` is a valid C string.
        let id = unsafe { connect_peer(self.raw.as_ptr(), endpoint.as_ptr()) };
        assert_ne!(id, 0, "zmq_connect_peer: {}", last_error());
        id
    }

    /// Sends `body` to the peer with routing id `id`, from a SERVER or
    /// PEER socket. Needs a libzmq with drafts.
    pub fn send_routed(&self, id: u32, body: &[u8]) -> io::Result<()> {
        // SAFETY: zmq_msg_set_routing_id has this signature in zmq.h's draft
        // API.
        let set_routing_id: unsafe extern "C" fn(*mut RawMsg, u32) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_msg_set_routing_id")) };
        let mut msg = RawMsg([0; 64]);
        // SAFETY: `msg` is sized for `body`, filled, addressed and sent,
        // which takes it; it is closed if anything fails first.
        unsafe {
            check(zmq_msg_init_size(&mut msg, body.len()))?;
            let data = zmq_msg_data(&mut msg).cast::<u8>();
            std::ptr::copy_nonoverlapping(body.as_ptr(), data, body.len());
            let sent = check(set_routing_id(&mut msg, id))
                .and_then(|_| check(zmq_msg_send(&mut msg, self.raw.as_ptr(), 0)));
            if sent.is_err() {
                zmq_msg_close(&mut msg);
            }
            sent.map(drop)
        }
    }

    /// Receives a message and the routing id of its sender, on a SERVER or
    /// PEER socket. Needs a libzmq with drafts.
    pub fn recv_routed(&self) -> io::Result<(u32, Vec<u8>)> {
        // SAFETY: zmq_msg_routing_id has this signature in zmq.h's draft API.
        let routing_id: unsafe extern "C" fn(*mut RawMsg) -> u32 =
            unsafe { std::mem::transmute(draft_function("zmq_msg_routing_id")) };
        let mut msg = RawMsg([0; 64]);
        // SAFETY: `msg` is initialized before use and closed afterwards;
        // its id and data are copied out while it is still open.
        unsafe {
            check(zmq_msg_init(&mut msg))?;
            if let Err(err) = check(zmq_msg_recv(&mut msg, self.raw.as_ptr(), 0)) {
                zmq_msg_close(&mut msg);
                return Err(err);
            }
            let id = routing_id(&mut msg);
            let size = zmq_msg_size(&msg);
            let body = if size == 0 {
                Vec::new()
            } else {
                std::slice::from_raw_parts(zmq_msg_data(&mut msg).cast::<u8>(), size).to_vec()
            };
            zmq_msg_close(&mut msg);
            Ok((id, body))
        }
    }

    /// Receives a message and its group on a DISH socket. Needs a libzmq
    /// with drafts.
    pub fn recv_from_group(&self) -> io::Result<(String, Vec<u8>)> {
        // SAFETY: zmq_msg_group has this signature in zmq.h's draft API.
        let group_of: unsafe extern "C" fn(*mut RawMsg) -> *const c_char =
            unsafe { std::mem::transmute(draft_function("zmq_msg_group")) };
        let mut msg = RawMsg([0; 64]);
        // SAFETY: `msg` is initialized before use and closed afterwards;
        // its group and data are copied out while it is still open.
        unsafe {
            check(zmq_msg_init(&mut msg))?;
            if let Err(err) = check(zmq_msg_recv(&mut msg, self.raw.as_ptr(), 0)) {
                zmq_msg_close(&mut msg);
                return Err(err);
            }
            let group = CStr::from_ptr(group_of(&mut msg))
                .to_string_lossy()
                .into_owned();
            let size = zmq_msg_size(&msg);
            let body = if size == 0 {
                Vec::new()
            } else {
                std::slice::from_raw_parts(zmq_msg_data(&mut msg).cast::<u8>(), size).to_vec()
            };
            zmq_msg_close(&mut msg);
            Ok((group, body))
        }
    }

    /// Subscribes a SUB socket to `topic`.
    pub fn subscribe(&self, topic: &[u8]) {
        self.set_bytes(ZMQ_SUBSCRIBE, topic);
    }

    /// Removes a SUB socket's subscription to `topic`.
    pub fn unsubscribe(&self, topic: &[u8]) {
        self.set_bytes(ZMQ_UNSUBSCRIBE, topic);
    }

    /// Binds to a free TCP port on loopback and returns its address.
    pub fn bind_loopback(&self) -> SocketAddr {
        let addr = zmq_test_ports::free_port();
        self.bind(&format!("tcp://{addr}"));
        addr
    }

    /// Sends a multipart message.
    pub fn send(&self, parts: &[&[u8]]) -> io::Result<()> {
        for (i, part) in parts.iter().enumerate() {
            let flags = if i + 1 < parts.len() { ZMQ_SNDMORE } else { 0 };
            // SAFETY: `part` is valid for `part.len()` octets for the call.
            check(unsafe { zmq_send(self.raw.as_ptr(), part.as_ptr().cast(), part.len(), flags) })?;
        }
        Ok(())
    }

    /// `zmq_socket_get_peer_state` for the peer with routing id `id`:
    /// the `ZMQ_POLL*` flags of its pipe. Needs a libzmq with drafts.
    pub fn peer_state(&self, id: &[u8]) -> io::Result<i32> {
        // SAFETY: zmq_socket_get_peer_state has this signature in zmq.h's
        // draft API.
        let peer_state: unsafe extern "C" fn(*mut c_void, *const c_void, usize) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_socket_get_peer_state")) };
        // SAFETY: the socket is open and `id` is valid for its length.
        check(unsafe { peer_state(self.raw.as_ptr(), id.as_ptr().cast(), id.len()) })
    }

    /// Sends `parts` as one message if that can be done at once, as with
    /// `ZMQ_DONTWAIT`.
    pub fn send_now(&self, parts: &[&[u8]]) -> io::Result<()> {
        for (i, part) in parts.iter().enumerate() {
            let more = if i + 1 < parts.len() { ZMQ_SNDMORE } else { 0 };
            // SAFETY: `part` is valid for `part.len()` octets for the call.
            check(unsafe {
                zmq_send(
                    self.raw.as_ptr(),
                    part.as_ptr().cast(),
                    part.len(),
                    more | ZMQ_DONTWAIT,
                )
            })?;
        }
        Ok(())
    }

    /// Receives a multipart message, failing after the receive timeout.
    pub fn recv(&self) -> io::Result<Vec<Vec<u8>>> {
        let mut parts = Vec::new();
        loop {
            let mut msg = RawMsg([0; 64]);
            // SAFETY: `msg` is initialized before use and closed afterwards;
            // its data is copied out while it is still open.
            unsafe {
                check(zmq_msg_init(&mut msg))?;
                if let Err(err) = check(zmq_msg_recv(&mut msg, self.raw.as_ptr(), 0)) {
                    zmq_msg_close(&mut msg);
                    return Err(err);
                }
                let data = zmq_msg_data(&mut msg).cast::<u8>();
                let size = zmq_msg_size(&msg);
                parts.push(if size == 0 {
                    Vec::new()
                } else {
                    std::slice::from_raw_parts(data, size).to_vec()
                });
                let more = zmq_msg_more(&msg) != 0;
                zmq_msg_close(&mut msg);
                if !more {
                    return Ok(parts);
                }
            }
        }
    }

    /// Sends a single frame of `size` zero octets. libzmq's `remote_thr`
    /// leaves the payload unwritten; this writes it, as a Rust sender must
    /// and a real application would, so both libraries pay the same.
    pub fn send_sized(&self, size: usize) -> io::Result<()> {
        let mut msg = Msg::with_size(size)?;
        // SAFETY: the message owns `size` writable octets.
        unsafe { std::ptr::write_bytes(zmq_msg_data(&mut msg.0).cast::<u8>(), 0, size) };
        self.send_msg(&mut msg)
    }

    /// Sends `msg`, leaving it empty, as `zmq_msg_send` does.
    pub fn send_msg(&self, msg: &mut Msg) -> io::Result<()> {
        // SAFETY: `msg` is an initialized message and the socket is open.
        check(unsafe { zmq_msg_send(&mut msg.0, self.raw.as_ptr(), 0) }).map(drop)
    }

    /// Sends one frame of `size` zero octets, with more to follow if `more`.
    pub fn send_sized_part(&self, size: usize, more: bool) -> io::Result<()> {
        let mut msg = Msg::with_size(size)?;
        // SAFETY: the message owns `size` writable octets.
        unsafe { std::ptr::write_bytes(zmq_msg_data(&mut msg.0).cast::<u8>(), 0, size) };
        let flags = if more { ZMQ_SNDMORE } else { 0 };
        // SAFETY: `msg` is an initialized message and the socket is open.
        check(unsafe { zmq_msg_send(&mut msg.0, self.raw.as_ptr(), flags) }).map(drop)
    }

    /// Receives one frame into `msg`, replacing what it held, and returns
    /// its size. No copy is made, as in libzmq's `local_thr`.
    pub fn recv_msg(&self, msg: &mut Msg) -> io::Result<usize> {
        // SAFETY: `msg` is an initialized message and the socket is open.
        check(unsafe { zmq_msg_recv(&mut msg.0, self.raw.as_ptr(), 0) })?;
        Ok(msg.size())
    }
}

/// libzmq's `ZMQ_EVENT_CONNECTED`.
pub const EVENT_CONNECTED: u16 = 0x0001;
/// libzmq's `ZMQ_EVENT_LISTENING`.
pub const EVENT_LISTENING: u16 = 0x0008;
/// libzmq's `ZMQ_EVENT_ACCEPTED`.
pub const EVENT_ACCEPTED: u16 = 0x0020;
/// libzmq's `ZMQ_EVENT_CLOSE_FAILED`, whose value is the `errno`.
pub const EVENT_CLOSE_FAILED: u16 = 0x0100;
/// libzmq's `ZMQ_EVENT_HANDSHAKE_SUCCEEDED`.
pub const EVENT_HANDSHAKE_SUCCEEDED: u16 = 0x1000;
/// libzmq's `ZMQ_EVENT_CONNECT_DELAYED`.
pub const EVENT_CONNECT_DELAYED: u16 = 0x0002;
/// libzmq's `ZMQ_EVENT_CONNECT_RETRIED`, whose value is the interval in
/// milliseconds.
pub const EVENT_CONNECT_RETRIED: u16 = 0x0004;
/// libzmq's `ZMQ_EVENT_CLOSED`.
pub const EVENT_CLOSED: u16 = 0x0080;
/// libzmq's `ZMQ_RECONNECT_STOP_AFTER_DISCONNECT`.
pub const RECONNECT_STOP_AFTER_DISCONNECT: i32 = 0x4;
/// libzmq's `ZMQ_EVENT_DISCONNECTED`.
pub const EVENT_DISCONNECTED: u16 = 0x0200;

/// The events of a libzmq socket, from [`Socket::monitor`].
#[derive(Debug)]
pub struct Monitor(Socket);

impl Monitor {
    /// The next event, as its `ZMQ_EVENT_*` number and its value, or
    /// `None` if none comes within `timeout`.
    pub fn recv_timeout(&self, timeout: Duration) -> Option<(u16, u32)> {
        self.0.set_receive_timeout(timeout);
        let frames = self.0.recv().ok()?;
        let event = frames.first()?;
        Some((
            u16::from_ne_bytes(event.get(..2)?.try_into().ok()?),
            u32::from_ne_bytes(event.get(2..6)?.try_into().ok()?),
        ))
    }

    /// The values of the first `count` events numbered `event`, failing if
    /// they do not come within five seconds.
    pub fn values_of(&self, event: u16, count: usize) -> Vec<u32> {
        let mut values = Vec::new();
        while values.len() < count {
            let (seen, value) = self
                .recv_timeout(Duration::from_secs(5))
                .unwrap_or_else(|| panic!("event {event:#06x} after {values:?}"));
            if seen == event {
                values.push(value);
            }
        }
        values
    }

    /// Every event that comes within `window`.
    pub fn during(&self, window: Duration) -> Vec<(u16, u32)> {
        let until = Instant::now() + window;
        std::iter::from_fn(|| {
            let left = until.checked_duration_since(Instant::now())?;
            self.recv_timeout(left.max(Duration::from_millis(1)))
        })
        .collect()
    }

    /// The endpoint of every event numbered `event` that comes within
    /// `window`.
    pub fn endpoints_of(&self, event: u16, window: Duration) -> Vec<String> {
        let until = Instant::now() + window;
        self.0.set_receive_timeout(Duration::from_millis(10));
        let mut endpoints = Vec::new();
        while Instant::now() < until {
            let Ok(frames) = self.0.recv() else { continue };
            if frames[0][..2] == event.to_ne_bytes() {
                endpoints.push(String::from_utf8_lossy(&frames[1]).into_owned());
            }
        }
        endpoints
    }

    /// Every event that comes until `quiet` passes without one, with the
    /// endpoint it names.
    pub fn named_until_quiet(&self, quiet: Duration) -> Vec<(u16, String)> {
        self.0.set_receive_timeout(quiet);
        std::iter::from_fn(|| {
            let frames = self.0.recv().ok()?;
            let event = u16::from_ne_bytes(frames.first()?.get(..2)?.try_into().ok()?);
            Some((event, String::from_utf8_lossy(frames.get(1)?).into_owned()))
        })
        .collect()
    }

    /// Every event that comes until `quiet` passes without one.
    pub fn until_quiet(&self, quiet: Duration) -> Vec<(u16, u32)> {
        std::iter::from_fn(|| self.recv_timeout(quiet)).collect()
    }
}

/// `ZMQ_EVENT_PIPES_STATS`, a draft event of version 2 monitors only.
pub const EVENT_PIPES_STATS: u64 = 0x10000;

/// What a `ZMQ_EVENT_PIPES_STATS` says of one pipe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipeStats {
    pub local: String,
    pub remote: String,
    /// Messages queued towards the peer.
    pub outbound: u64,
    /// Messages queued from the peer.
    pub inbound: u64,
}

/// The version 2 events of a libzmq socket, from [`Socket::monitor_v2`].
#[derive(Debug)]
pub struct MonitorV2(Socket);

impl MonitorV2 {
    /// The outbound and inbound counts of every `ZMQ_EVENT_PIPES_STATS`
    /// that comes until `quiet` passes without an event, with the local
    /// and the remote address it names.
    pub fn pipes_stats_until_quiet(&self, quiet: Duration) -> Vec<PipeStats> {
        self.0.set_receive_timeout(quiet);
        std::iter::from_fn(|| self.0.recv().ok())
            .filter_map(|frames| {
                let number =
                    |frame: &Vec<u8>| Some(u64::from_ne_bytes(frame.get(..8)?.try_into().ok()?));
                // The event, how many values, the values, then both ends.
                let [event, _count, outbound, inbound, local, remote] = &frames[..] else {
                    return None;
                };
                (number(event)? == EVENT_PIPES_STATS).then_some(())?;
                Some(PipeStats {
                    local: String::from_utf8_lossy(local).into_owned(),
                    remote: String::from_utf8_lossy(remote).into_owned(),
                    outbound: number(outbound)?,
                    inbound: number(inbound)?,
                })
            })
            .collect()
    }

    /// Every event that comes until `quiet` passes without one: its
    /// `ZMQ_EVENT_*` number, and the local and the remote address it
    /// names, either of which may be empty.
    pub fn until_quiet(&self, quiet: Duration) -> Vec<(u16, String, String)> {
        self.0.set_receive_timeout(quiet);
        std::iter::from_fn(|| {
            // The event, how many values, the values, then both ends.
            let frames = self.0.recv().ok()?;
            let event = u64::from_ne_bytes(frames.first()?.get(..8)?.try_into().ok()?);
            let [.., local, remote] = &frames[..] else {
                return None;
            };
            let text = |frame: &[u8]| String::from_utf8_lossy(frame).into_owned();
            Some((u16::try_from(event).ok()?, text(local), text(remote)))
        })
        .collect()
    }
}

/// An owned `zmq_msg_t`, closed on drop. Reused across sends and receives,
/// it lets a benchmark cost what libzmq's own perf tools cost.
pub struct Msg(RawMsg);

// SAFETY: a message is plain data owned by one thread at a time.
unsafe impl Send for Msg {}

impl Msg {
    /// An empty message.
    pub fn new() -> Self {
        let mut msg = RawMsg([0; 64]);
        // SAFETY: `msg` is writable storage for a zmq_msg_t.
        check(unsafe { zmq_msg_init(&mut msg) }).expect("zmq_msg_init");
        Self(msg)
    }

    /// A message of `size` octets, contents unset.
    pub fn with_size(size: usize) -> io::Result<Self> {
        let mut msg = RawMsg([0; 64]);
        // SAFETY: `msg` is writable storage for a zmq_msg_t.
        check(unsafe { zmq_msg_init_size(&mut msg, size) })?;
        Ok(Self(msg))
    }

    /// The size of its single frame.
    pub fn size(&self) -> usize {
        // SAFETY: `self.0` is an initialized message.
        unsafe { zmq_msg_size(&self.0) }
    }

    /// The property `name` of the connection the message arrived on
    /// (`zmq_msg_gets`), or `None` if it has none.
    pub fn gets(&self, name: &str) -> Option<String> {
        let name = CString::new(name).expect("no NUL in a property name");
        // SAFETY: `self.0` is an initialized message and `name` a C string;
        // the value, if any, lives as long as the message's metadata.
        let value = unsafe { zmq_msg_gets(&self.0, name.as_ptr()) };
        if value.is_null() {
            return None;
        }
        // SAFETY: a non-null result is a NUL-terminated string.
        let value = unsafe { CStr::from_ptr(value) };
        Some(value.to_string_lossy().into_owned())
    }

    /// The descriptor of the connection the message arrived on
    /// (`zmq_msg_get` of the deprecated `ZMQ_SRCFD`), or -1.
    pub fn source_fd(&self) -> i32 {
        const ZMQ_SRCFD: c_int = 2;
        // SAFETY: `self.0` is an initialized message.
        unsafe { zmq_msg_get(&self.0, ZMQ_SRCFD) }
    }

    /// Whether more frames of the message follow this one.
    pub fn more(&self) -> bool {
        // SAFETY: `self.0` is an initialized message.
        unsafe { zmq_msg_more(&self.0) != 0 }
    }
}

impl Default for Msg {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Msg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Msg").field("size", &self.size()).finish()
    }
}

impl Drop for Msg {
    fn drop(&mut self) {
        // SAFETY: `self.0` is initialized and closed exactly once.
        unsafe { zmq_msg_close(&mut self.0) };
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        // SAFETY: the pointer came from zmq_socket and is closed exactly once.
        unsafe { zmq_close(self.raw.as_ptr()) };
    }
}

/// Whether this libzmq was built with `capability`, such as `"draft"` or
/// `"curve"`.
pub fn has(capability: &str) -> bool {
    let capability = CString::new(capability).unwrap();
    // SAFETY: `capability` is a valid C string for the call.
    unsafe { zmq_has(capability.as_ptr()) != 0 }
}

/// libzmq's version: major, minor and patch (`zmq_version`).
pub fn version() -> (i32, i32, i32) {
    let (mut major, mut minor, mut patch) = (0, 0, 0);
    // SAFETY: each is a valid `int` to write to.
    unsafe { zmq_version(&mut major, &mut minor, &mut patch) };
    (major, minor, patch)
}

/// `data` as Z85 (`zmq_z85_encode`), or `None` where libzmq refuses it.
pub fn z85_encode(data: &[u8]) -> Option<String> {
    let mut text = vec![0u8; data.len() * 5 / 4 + 8];
    // SAFETY: `text` has room for five characters to every four octets
    // of `data`, and the NUL after them.
    let encoded = unsafe { zmq_z85_encode(text.as_mut_ptr().cast(), data.as_ptr(), data.len()) };
    if encoded.is_null() {
        return None;
    }
    let len = text.iter().position(|&octet| octet == 0)?;
    text.truncate(len);
    String::from_utf8(text).ok()
}

/// What the Z85 `text` decodes to (`zmq_z85_decode`), or `None` where
/// libzmq refuses it. `text` has no NUL in it.
pub fn z85_decode(text: &[u8]) -> Option<Vec<u8>> {
    let c_text = CString::new(text).unwrap();
    let mut data = vec![0u8; text.len() * 4 / 5 + 8];
    // SAFETY: `data` has room for four octets to every five characters
    // of `c_text`, a valid C string.
    let decoded = unsafe { zmq_z85_decode(data.as_mut_ptr(), c_text.as_ptr()) };
    if decoded.is_null() {
        return None;
    }
    data.truncate(text.len() / 5 * 4);
    Some(data)
}

/// A new CURVE key pair, public then secret, each as Z85
/// (`zmq_curve_keypair`). Needs a libzmq with CURVE.
pub fn curve_keypair() -> (String, String) {
    let (mut public, mut secret) = ([0u8; 41], [0u8; 41]);
    // SAFETY: each has room for 40 characters and the NUL after them.
    check(unsafe { zmq_curve_keypair(public.as_mut_ptr().cast(), secret.as_mut_ptr().cast()) })
        .expect("zmq_curve_keypair");
    let text = |key: [u8; 41]| String::from_utf8(key[..40].to_vec()).unwrap();
    (text(public), text(secret))
}

/// The public key, as Z85, of the Z85 `secret` (`zmq_curve_public`), or
/// why libzmq would not derive it.
pub fn curve_public(secret: &str) -> io::Result<String> {
    let secret = CString::new(secret).unwrap();
    let mut public = [0u8; 41];
    // SAFETY: `public` has room for 40 characters and the NUL after
    // them, and `secret` is a valid C string.
    check(unsafe { zmq_curve_public(public.as_mut_ptr().cast(), secret.as_ptr()) })?;
    Ok(String::from_utf8(public[..40].to_vec()).unwrap())
}

/// Whether libzmq's draft sockets can be tested; skips otherwise.
pub fn has_drafts() -> bool {
    let has = has("draft");
    if !has {
        crate::skip("this libzmq was built without draft sockets");
    }
    has
}

/// A ZAP handler (RFC 27) for `context` that answers one request with
/// `status` and `user_id`, then returns the request frames it saw.
pub fn zap_handler(
    context: &Context,
    status: &'static str,
    user_id: &'static str,
) -> JoinHandle<Vec<Vec<u8>>> {
    let handler = Socket::in_context(context, Kind::Rep);
    // Bound before returning, so the server finds it.
    handler.bind("inproc://zeromq.zap.01");
    thread::spawn(move || {
        let request = handler.recv().expect("ZAP request");
        let request_id = request[1].clone();
        handler
            .send(&[
                b"1.0",
                &request_id,
                status.as_bytes(),
                b"",
                user_id.as_bytes(),
                b"",
            ])
            .expect("ZAP reply");
        request
    })
}

/// `zmq_poller_event_t` on Unix.
#[repr(C)]
struct RawPollerEvent {
    socket: *mut c_void,
    fd: c_int,
    user_data: *mut c_void,
    events: i16,
}

/// A `zmq_poller_t` over sockets that outlive it. Needs a libzmq with
/// drafts.
#[derive(Debug)]
pub struct Poller<'a> {
    raw: NonNull<c_void>,
    sockets: std::marker::PhantomData<&'a Socket>,
}

impl<'a> Poller<'a> {
    /// `zmq_poller_new`.
    pub fn new() -> Self {
        // SAFETY: zmq_poller_new has this signature in zmq.h's draft API.
        let new: unsafe extern "C" fn() -> *mut c_void =
            unsafe { std::mem::transmute(draft_function("zmq_poller_new")) };
        // SAFETY: the call takes nothing.
        let raw = NonNull::new(unsafe { new() }).expect("zmq_poller_new");
        Self {
            raw,
            sockets: std::marker::PhantomData,
        }
    }

    /// `zmq_poller_add` of `socket`, for `events`.
    pub fn add(&mut self, socket: &'a Socket, events: i16) {
        // SAFETY: zmq_poller_add has this signature in zmq.h's draft API.
        let add: unsafe extern "C" fn(*mut c_void, *mut c_void, *mut c_void, i16) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_poller_add")) };
        // SAFETY: the poller is live, and the socket is open for as long
        // as the poller is, by its lifetime.
        check(unsafe {
            add(
                self.raw.as_ptr(),
                socket.raw.as_ptr(),
                std::ptr::null_mut(),
                events,
            )
        })
        .expect("zmq_poller_add");
    }

    /// `zmq_poller_fd`: the descriptor that turns readable when a socket
    /// in the poller may have events, or why libzmq has none to give.
    pub fn fd(&self) -> io::Result<BorrowedFd<'_>> {
        // SAFETY: zmq_poller_fd has this signature in zmq.h's draft API,
        // `zmq_fd_t` being an `int` on Unix.
        let poller_fd: unsafe extern "C" fn(*mut c_void, *mut c_int) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_poller_fd")) };
        let mut fd: c_int = -1;
        // SAFETY: the poller is live and `fd` is valid for the call.
        check(unsafe { poller_fd(self.raw.as_ptr(), &raw mut fd) })?;
        // SAFETY: libzmq keeps the descriptor open until the poller is
        // destroyed, which the borrow of `self` outlasts.
        Ok(unsafe { BorrowedFd::borrow_raw(fd) })
    }

    /// `zmq_poller_wait` for at most `timeout`: the events of a socket
    /// that has some, or `None` if none had any in time.
    pub fn wait(&self, timeout: Duration) -> Option<i16> {
        // SAFETY: zmq_poller_wait has this signature in zmq.h's draft API.
        let wait: unsafe extern "C" fn(
            *mut c_void,
            *mut RawPollerEvent,
            std::ffi::c_long,
        ) -> c_int = unsafe { std::mem::transmute(draft_function("zmq_poller_wait")) };
        let mut event = RawPollerEvent {
            socket: std::ptr::null_mut(),
            fd: -1,
            user_data: std::ptr::null_mut(),
            events: 0,
        };
        let millis = timeout.as_millis().try_into().expect("a short wait");
        // SAFETY: the poller is live and `event` is valid for the call.
        match check(unsafe { wait(self.raw.as_ptr(), &raw mut event, millis) }) {
            Ok(_) => Some(event.events),
            Err(err) if errno(&err) == Some(EAGAIN) => None,
            Err(err) => panic!("zmq_poller_wait: {err}"),
        }
    }
}

impl Default for Poller<'_> {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Poller<'_> {
    fn drop(&mut self) {
        // SAFETY: zmq_poller_destroy has this signature in zmq.h's draft
        // API.
        let destroy: unsafe extern "C" fn(*mut *mut c_void) -> c_int =
            unsafe { std::mem::transmute(draft_function("zmq_poller_destroy")) };
        let mut raw = self.raw.as_ptr();
        // SAFETY: the poller is live and is not used again.
        unsafe { destroy(&raw mut raw) };
    }
}

/// `zmq_pollitem_t` on Unix.
#[repr(C)]
struct RawPollItem {
    socket: *mut c_void,
    fd: c_int,
    events: i16,
    revents: i16,
}

/// `ZMQ_POLLIN`.
pub const POLLIN: i16 = 1;
/// `ZMQ_POLLPRI`.
pub const POLLPRI: i16 = 8;

/// What `zmq_poll` reports of `fd` when asked for `events`, waiting at
/// most `timeout`.
pub fn poll_fd(fd: BorrowedFd<'_>, events: i16, timeout: Duration) -> i16 {
    use std::os::fd::AsRawFd;
    let mut item = RawPollItem {
        socket: std::ptr::null_mut(),
        fd: fd.as_raw_fd(),
        events,
        revents: 0,
    };
    let millis = timeout.as_millis().try_into().expect("a short wait");
    // SAFETY: `item` is one valid item, and its descriptor is open for
    // the call.
    check(unsafe { zmq_poll(&mut item, 1, millis) }).expect("zmq_poll");
    item.revents
}

/// Sends `octet` on `stream` as urgent data (`MSG_OOB`).
pub fn send_urgent(stream: &std::net::TcpStream, octet: u8) {
    use std::os::fd::AsRawFd;
    const MSG_OOB: c_int = 1;
    // SAFETY: the descriptor is open and `octet` is one readable octet.
    let sent = unsafe {
        send(
            stream.as_raw_fd(),
            std::ptr::from_ref(&octet).cast(),
            1,
            MSG_OOB,
        )
    };
    assert_eq!(sent, 1, "send: {}", io::Error::last_os_error());
}

/// Runs `zmq_proxy` from `frontend` to `backend`, or with `frontend` as
/// both ends, until their context is shut down.
pub fn proxy(frontend: &Socket, backend: Option<&Socket>) {
    let backend = backend.unwrap_or(frontend);
    // SAFETY: both sockets are open and used by this thread alone for the
    // call; no capture socket is given.
    let ended = unsafe {
        zmq_proxy(
            frontend.raw.as_ptr(),
            backend.raw.as_ptr(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(ended, -1, "zmq_proxy returns only on an error");
}
