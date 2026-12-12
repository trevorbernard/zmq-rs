//! libzmq's `tests/test_ctx_options.cpp`: a context's options, of which
//! zmq-rs has `ZMQ_IPV6` and `ZMQ_BLOCKY`, the defaults of the sockets
//! made once they are set; `ZMQ_MAX_SOCKETS` and `ZMQ_SOCKET_LIMIT`; and
//! the I/O threads' name prefix and CPUs.
//!
//! zmq-rs reads no option back from a socket, so where libzmq's
//! `test_ctx_option_blocky` reads `ZMQ_IPV6` from one, this binds every
//! interface and looks at the family of the address; and where it reads
//! the linger, this looks at whether an undelivered message holds up a
//! shutdown. Nor does it read back what a context was made with, as
//! `test_ctx_thread_opts` reads the prefix.
//!
//! Not ported: that test's scheduling policy and priority, which zmq-rs
//! has yet to have; `test_ctx_zero_copy` and `test_ctx_option_msg_t_size`,
//! whose options are of libzmq's own making;
//! `test_ctx_option_io_threads`, which reads a count that
//! `Context::with_io_threads` only sets; and `test_ctx_option_invalid`,
//! whose option numbers have no counterpart.

use std::net::TcpListener;
use std::time::{Duration, Instant};

use zmq::{Context, ContextOptions, Push, Router};
use zmq_test_ports::free_endpoint;

/// The affinity is to CPU 0, left after 1 is removed again; the prefix is
/// the longest libzmq's test has, without the NUL it counts.
#[test]
fn ctx_thread_opts() {
    let context = Context::with_options(
        ContextOptions::new()
            .thread_affinity([0])
            .thread_name_prefix("MyPrefix9012345"),
    )
    .unwrap();
    #[cfg(target_os = "linux")]
    {
        // The 15 octets Linux keeps of a name are the prefix. The thread
        // names itself once it runs.
        let named = || {
            std::fs::read_dir("/proc/self/task")
                .unwrap()
                .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok())
                .filter(|name| name.trim() == "MyPrefix9012345")
                .count()
        };
        let started = Instant::now();
        while named() != 1 {
            assert!(started.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    drop(context);
}

#[test]
fn ctx_option_max_sockets() {
    assert_eq!(Context::new().unwrap().max_sockets(), 1023);
}

#[test]
fn ctx_option_socket_limit() {
    assert_eq!(Context::SOCKET_LIMIT, 65535);
}

#[test]
fn ctx_option_ipv6() {
    assert!(!Context::new().unwrap().ipv6());
}

#[test]
fn ctx_option_ipv6_set() {
    let context = Context::new().unwrap();
    context.set_ipv6(true);
    assert!(context.ipv6());
}

/// Whether a socket made in `context` now lingers: what it could not
/// deliver holds up a shutdown.
fn lingers(context: &Context) -> bool {
    let mut push = context.socket::<Push>().unwrap();
    push.connect(free_endpoint()).unwrap();
    push.send("for nobody").unwrap();
    drop(push);
    context.shutdown(Duration::from_millis(200)).is_err()
}

#[test]
fn ctx_option_blocky() {
    if TcpListener::bind("[::1]:0").is_ok() {
        let context = Context::new().unwrap();
        context.set_ipv6(true);
        let mut router = context.socket::<Router>().unwrap();
        let bound = router.bind("tcp://*:*").unwrap().to_string();
        assert!(bound.starts_with("tcp://[::]:"), "{bound}");
    } else {
        eprintln!("ipv6 is not available");
    }

    let context = Context::new().unwrap();
    assert!(context.blocky());
    assert!(lingers(&context));

    let context = Context::new().unwrap();
    context.set_blocky(false);
    assert!(!context.blocky());
    assert!(!lingers(&context));
}
