//! A context's options, as libzmq's `zmq_ctx_set`: how many sockets it
//! may have open, and what the sockets made in it start with.

use std::num::NonZeroUsize;
use std::time::Duration;

use zmq::{Context, ContextOptions, Error, Linger, Pull, Push, SocketOptions, Sub};
use zmq_test_ports::free_endpoint;

fn at_most(sockets: usize) -> NonZeroUsize {
    NonZeroUsize::new(sockets).unwrap()
}

/// Whether a socket made in `context` with `options` lingers: what it
/// could not deliver holds up a shutdown.
fn lingers(context: &Context, options: SocketOptions) -> bool {
    let mut push = context.socket_with::<Push>(options).unwrap();
    push.connect(free_endpoint()).unwrap();
    push.send("for nobody").unwrap();
    drop(push);
    context.shutdown(Duration::from_millis(200)).is_err()
}

#[test]
fn a_socket_s_own_linger_stands_whatever_its_context_says() {
    let blocking = Context::new().unwrap();
    let zero = SocketOptions::new().linger(Linger::For(Duration::ZERO));
    assert!(!lingers(&blocking, zero));

    let not_blocking = Context::with_options(ContextOptions::new().blocky(false)).unwrap();
    let forever = SocketOptions::new().linger(Linger::Forever);
    assert!(lingers(&not_blocking, forever));
}

/// As libzmq's: the context's default is read when a socket is made.
#[test]
fn a_socket_keeps_the_linger_it_was_made_with() {
    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    context.set_blocky(false);
    push.connect(free_endpoint()).unwrap();
    push.send("for nobody").unwrap();
    drop(push);
    assert!(context.shutdown(Duration::from_millis(200)).is_err());
}

#[test]
fn one_socket_more_than_may_be_open_is_refused_until_one_is_dropped() {
    let context = Context::with_options(ContextOptions::new().max_sockets(at_most(2))).unwrap();
    let first = context.socket::<Push>().unwrap();
    // Of any type, and from any clone.
    let _second = context.clone().socket::<Sub>().unwrap();
    let refused = context.socket::<Pull>().unwrap_err();
    assert!(matches!(refused, Error::TooManySockets), "{refused:?}");
    assert_eq!(
        refused.to_string(),
        "the context has as many sockets open as it may"
    );
    drop(first);
    context.socket::<Pull>().unwrap();
}

/// A socket that could not be made took no place.
#[test]
fn a_socket_refused_for_another_reason_takes_no_place() {
    let context = Context::with_options(ContextOptions::new().max_sockets(at_most(1))).unwrap();
    let other = Context::new().unwrap();
    other.shutdown(Duration::ZERO).unwrap();
    assert!(matches!(other.socket::<Push>(), Err(Error::Terminated)));
    context.socket::<Push>().unwrap();
}

#[test]
fn options_given_together_are_those_set_one_by_one() {
    let context = Context::with_options(
        ContextOptions::new()
            .io_threads(0)
            .max_sockets(at_most(3))
            .blocky(false)
            .ipv6(true),
    )
    .unwrap();
    assert_eq!(context.max_sockets(), 3);
    assert!(!context.blocky());
    assert!(context.ipv6());
    let mut pull = context.socket::<Pull>().unwrap();
    assert!(matches!(pull.bind(free_endpoint()), Err(Error::NoIoThread)));

    let defaults = Context::with_options(ContextOptions::new()).unwrap();
    assert_eq!(defaults.max_sockets(), 1023);
    assert!(defaults.blocky());
    assert!(!defaults.ipv6());
    let mut pull = defaults.socket::<Pull>().unwrap();
    pull.bind(free_endpoint()).unwrap();
}

#[test]
fn a_thread_name_prefix_libzmq_refuses_makes_no_context() {
    for prefix in ["", "0123456789abcdefg"] {
        let err =
            Context::with_options(ContextOptions::new().thread_name_prefix(prefix)).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{prefix:?}");
    }
    Context::with_options(ContextOptions::new().thread_name_prefix("0123456789abcdef")).unwrap();
}

/// As libzmq's `EMTHREAD` for a socket kept to threads its context does
/// not have.
#[test]
fn an_affinity_to_no_thread_of_the_context_serves_inproc_alone() {
    let context = Context::with_io_threads(2).unwrap();
    for (affinity, served) in [(0, true), (0b01, true), (0b10, true), (0b100, false)] {
        let mut pull = context
            .socket_with::<Pull>(SocketOptions::new().affinity(affinity))
            .unwrap();
        let mut push = context
            .socket_with::<Push>(SocketOptions::new().affinity(affinity))
            .unwrap();
        pull.bind(format!("inproc://affinity-{affinity}")).unwrap();
        push.connect(format!("inproc://affinity-{affinity}"))
            .unwrap();
        let bound = pull.bind(free_endpoint());
        let connected = push.connect(free_endpoint());
        assert_eq!(bound.is_ok(), served, "{affinity:#b}: {bound:?}");
        assert_eq!(connected.is_ok(), served, "{affinity:#b}: {connected:?}");
        if !served {
            assert!(matches!(bound, Err(Error::NoIoThread)), "{bound:?}");
            assert!(matches!(connected, Err(Error::NoIoThread)), "{connected:?}");
        }
    }
    // A thread past the 64th has no bit to be asked for by.
    let none = Context::with_io_threads(0).unwrap();
    let mut pull = none
        .socket_with::<Pull>(SocketOptions::new().affinity(u64::MAX))
        .unwrap();
    assert!(matches!(pull.bind(free_endpoint()), Err(Error::NoIoThread)));
}

#[test]
fn an_affinity_set_on_a_socket_is_for_binds_made_after() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    pull.bind(free_endpoint()).unwrap();
    pull.set_affinity(0b10);
    assert!(matches!(pull.bind(free_endpoint()), Err(Error::NoIoThread)));
    pull.set_affinity(0);
    pull.bind(free_endpoint()).unwrap();
}
