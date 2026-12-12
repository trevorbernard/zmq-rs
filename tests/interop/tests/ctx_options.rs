//! A context's options, compared with libzmq's: how many sockets it may
//! have open (`ZMQ_MAX_SOCKETS`), whether its sockets linger
//! (`ZMQ_BLOCKY`), and what its I/O threads are named and where they run
//! (`ZMQ_THREAD_NAME_PREFIX`, `ZMQ_THREAD_AFFINITY_CPU_ADD`); and which of
//! them serve a socket (`ZMQ_AFFINITY`).

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use zmq::{Context, ContextOptions, Error, Push};
use zmq_interop::libzmq::{self, Kind, Socket, option};
use zmq_test_ports::free_endpoint;

fn at_most(sockets: usize) -> NonZeroUsize {
    NonZeroUsize::new(sockets).unwrap()
}

fn too_many(made: std::io::Result<Socket>) -> bool {
    made.is_err_and(|err| libzmq::errno(&err) == Some(libc::EMFILE))
}

#[test]
fn both_start_with_room_for_1023_sockets() {
    let theirs = libzmq::Context::new();
    assert_eq!(theirs.get(option::MAX_SOCKETS), 1023);
    assert_eq!(Context::new().unwrap().max_sockets(), 1023);
    assert_eq!(
        usize::try_from(theirs.get(option::SOCKET_LIMIT)).unwrap(),
        Context::SOCKET_LIMIT
    );
}

#[test]
fn both_refuse_one_socket_more_than_may_be_open() {
    let theirs = libzmq::Context::new();
    theirs.set(option::MAX_SOCKETS, 2);
    let their_first = Socket::in_context(&theirs, Kind::Push);
    let _their_second = Socket::in_context(&theirs, Kind::Push);
    assert!(too_many(Socket::try_in_context(&theirs, Kind::Push)));

    let ours = Context::new().unwrap();
    ours.set_max_sockets(at_most(2));
    let our_first = ours.socket::<Push>().unwrap();
    let _our_second = ours.socket::<Push>().unwrap();
    assert!(matches!(ours.socket::<Push>(), Err(Error::TooManySockets)));

    // A socket that is closed makes room: ours at once, libzmq's once it
    // has been reaped.
    drop(our_first);
    ours.socket::<Push>().unwrap();
    drop(their_first);
    let started = Instant::now();
    while Socket::try_in_context(&theirs, Kind::Push).is_err() {
        assert!(started.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// libzmq makes room for its sockets when the first is made.
#[test]
fn the_limit_is_what_it_was_when_the_first_socket_was_made_for_both() {
    let theirs = libzmq::Context::new();
    theirs.set(option::MAX_SOCKETS, 1);
    let _their_only = Socket::in_context(&theirs, Kind::Push);
    theirs.set(option::MAX_SOCKETS, 5);
    assert_eq!(theirs.get(option::MAX_SOCKETS), 5);
    assert!(too_many(Socket::try_in_context(&theirs, Kind::Push)));

    let ours = Context::with_options(ContextOptions::new().max_sockets(at_most(1))).unwrap();
    let _our_only = ours.socket::<Push>().unwrap();
    ours.set_max_sockets(at_most(5));
    assert_eq!(ours.max_sockets(), 5);
    assert!(matches!(ours.socket::<Push>(), Err(Error::TooManySockets)));
}

/// Zero is no limit to libzmq: it refuses it, and ours cannot be given
/// it. More than the limit it reports is taken by both.
#[test]
fn both_take_any_limit_but_none() {
    let theirs = libzmq::Context::new();
    for refused in [0, -1] {
        let err = theirs.try_set(option::MAX_SOCKETS, refused).unwrap_err();
        assert_eq!(libzmq::errno(&err), Some(libc::EINVAL), "{refused}");
    }
    assert!(NonZeroUsize::new(0).is_none());
    theirs.set(option::MAX_SOCKETS, 70_000);
    assert_eq!(theirs.get(option::MAX_SOCKETS), 70_000);
    let ours = Context::new().unwrap();
    ours.set_max_sockets(at_most(70_000));
    assert_eq!(ours.max_sockets(), 70_000);
}

#[test]
fn sockets_made_once_a_context_does_not_block_do_not_linger_for_both() {
    let theirs = libzmq::Context::new();
    assert_eq!(theirs.get(option::BLOCKY), 1);
    assert_eq!(theirs.initial_linger(), -1);
    theirs.set(option::BLOCKY, 0);
    assert_eq!(theirs.get(option::BLOCKY), 0);
    assert_eq!(theirs.initial_linger(), 0);

    // Ours has no linger to read: what a socket still holds when it is
    // dropped is delivered within the shutdown's time only if it lingers.
    let undelivered = |context: &Context| {
        let mut push = context.socket::<Push>().unwrap();
        push.connect(free_endpoint()).unwrap();
        push.send("for nobody").unwrap();
        drop(push);
        context.shutdown(Duration::from_millis(200)).is_err()
    };
    let ours = Context::new().unwrap();
    assert!(ours.blocky());
    assert!(undelivered(&ours));
    for ours in [
        Context::with_options(ContextOptions::new().blocky(false)).unwrap(),
        {
            let ours = Context::new().unwrap();
            ours.set_blocky(false);
            ours
        },
    ] {
        assert!(!ours.blocky());
        assert!(!undelivered(&ours));
    }
}

#[cfg(target_os = "linux")]
mod threads {
    use super::*;

    /// The name of each of this process's threads, and the CPUs it may
    /// run on as the kernel lists them.
    fn threads() -> Vec<(String, String)> {
        let mut threads = Vec::new();
        for task in std::fs::read_dir("/proc/self/task").unwrap() {
            let task = task.unwrap().path();
            // A thread may end while it is read.
            let (Ok(name), Ok(status)) = (
                std::fs::read_to_string(task.join("comm")),
                std::fs::read_to_string(task.join("status")),
            ) else {
                continue;
            };
            let cpus = status
                .lines()
                .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
                .unwrap_or_default();
            threads.push((name.trim().to_owned(), cpus.trim().to_owned()));
        }
        threads.sort();
        threads
    }

    /// The I/O threads whose name starts with `prefix`, without it.
    fn io_threads(prefix: &str) -> Vec<(String, String)> {
        threads()
            .into_iter()
            .filter_map(|(name, cpus)| Some((name.strip_prefix(prefix)?.to_owned(), cpus)))
            .filter(|(name, _)| !name.contains("Reaper") && !name.contains("Reape"))
            .collect()
    }

    fn names(threads: Vec<(String, String)>) -> Vec<String> {
        threads.into_iter().map(|(name, _)| name).collect()
    }

    /// A libzmq context with two I/O threads, started.
    fn their_context(prepare: impl Fn(&libzmq::Context)) -> (libzmq::Context, Socket) {
        let context = libzmq::Context::with_io_threads(2);
        prepare(&context);
        // libzmq starts its threads with the first socket.
        let socket = Socket::in_context(&context, Kind::Push);
        (context, socket)
    }

    #[test]
    fn both_name_their_io_threads_alike_after_the_prefix() {
        if !libzmq::has_drafts() {
            return;
        }
        let _theirs = their_context(|context| context.set_thread_name_prefix(b"T").unwrap());
        let _ours =
            Context::with_options(ContextOptions::new().io_threads(2).thread_name_prefix("U"))
                .unwrap();
        let named = vec!["ZMQbg/IO/0".to_owned(), "ZMQbg/IO/1".to_owned()];
        settles(|| names(io_threads("T/")), &named);
        settles(|| names(io_threads("U/")), &named);
    }

    /// Waits until `seen` gives `wanted`: a thread names itself once it
    /// runs, in both libraries.
    fn settles<T: PartialEq + std::fmt::Debug>(seen: impl Fn() -> T, wanted: &T) {
        let started = Instant::now();
        loop {
            let now = seen();
            if now == *wanted {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "{now:?}, not {wanted:?}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn both_name_their_io_threads_alike_without_a_prefix() {
        let named = || {
            let count = |name: &str| {
                threads()
                    .iter()
                    .filter(|(thread, _)| thread == name)
                    .count()
            };
            (count("ZMQbg/IO/0"), count("ZMQbg/IO/1"))
        };
        let ours = Context::with_io_threads(2).unwrap();
        settles(named, &(1, 1));
        // Dropped, its threads have ended.
        drop(ours);
        assert_eq!(named(), (0, 0));
        let _theirs = their_context(|_| {});
        settles(named, &(1, 1));
    }

    /// Linux keeps 15 octets of a thread's name.
    #[test]
    fn a_long_prefix_leaves_little_of_the_name_for_both() {
        if !libzmq::has_drafts() {
            return;
        }
        let _theirs =
            their_context(|context| context.set_thread_name_prefix(b"theirprefix1").unwrap());
        let _ours = Context::with_options(
            ContextOptions::new()
                .io_threads(2)
                .thread_name_prefix("ourownprefix"),
        )
        .unwrap();
        let cut = |count: usize| vec!["/ZM".to_owned(); count];
        // The reaper's is among libzmq's.
        settles(|| names(io_threads("theirprefix1")), &cut(3));
        settles(|| names(io_threads("ourownprefix")), &cut(2));
    }

    #[test]
    fn both_take_a_prefix_of_1_to_16_octets_only() {
        if !libzmq::has_drafts() {
            return;
        }
        for (prefix, taken) in [
            ("", false),
            ("p", true),
            ("0123456789abcdef", true),
            ("0123456789abcdefg", false),
        ] {
            let theirs = libzmq::Context::new().set_thread_name_prefix(prefix.as_bytes());
            assert_eq!(theirs.is_ok(), taken, "{prefix:?}");
            let ours = Context::with_options(ContextOptions::new().thread_name_prefix(prefix));
            assert_eq!(ours.is_ok(), taken, "{prefix:?}");
            if let Err(err) = ours {
                assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
            }
        }
    }

    #[test]
    fn both_keep_their_io_threads_to_the_cpus_asked_for() {
        if !libzmq::has_drafts() {
            return;
        }
        // One this process may run on, whatever the machine.
        let (_, allowed) = threads().swap_remove(0);
        let cpu: usize = allowed
            .split([',', '-'])
            .next()
            .and_then(|first| first.parse().ok())
            .expect("a CPU to run on");

        let _theirs = their_context(|context| {
            context.set_thread_name_prefix(b"T").unwrap();
            context.set(option::THREAD_AFFINITY_CPU_ADD, i32::try_from(cpu).unwrap());
        });
        let _ours = Context::with_options(
            ContextOptions::new()
                .io_threads(2)
                .thread_name_prefix("U")
                .thread_affinity([cpu]),
        )
        .unwrap();
        let pinned = vec![
            ("ZMQbg/IO/0".to_owned(), cpu.to_string()),
            ("ZMQbg/IO/1".to_owned(), cpu.to_string()),
        ];
        // A thread pins itself as it starts.
        let started = Instant::now();
        while io_threads("U/") != pinned || io_threads("T/") != pinned {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "{:?} {:?}",
                io_threads("T/"),
                io_threads("U/")
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// How often each I/O thread named after `prefix` has stopped to
    /// wait, by its number: a thread with nothing to serve does not.
    fn waits(prefix: &str) -> Vec<u64> {
        let mut waits = Vec::new();
        for task in std::fs::read_dir("/proc/self/task").unwrap() {
            let task = task.unwrap().path();
            let (Ok(name), Ok(status)) = (
                std::fs::read_to_string(task.join("comm")),
                std::fs::read_to_string(task.join("status")),
            ) else {
                continue;
            };
            let Some(number) = name.trim().strip_prefix(&format!("{prefix}/ZMQbg/IO/")) else {
                continue;
            };
            let count = status
                .lines()
                .find_map(|line| line.strip_prefix("voluntary_ctxt_switches:"))
                .and_then(|count| count.trim().parse().ok())
                .expect("a count of waits");
            waits.push((number.parse::<usize>().unwrap(), count));
        }
        waits.sort_unstable();
        waits.into_iter().map(|(_, count)| count).collect()
    }

    /// How much more each thread waited while `traffic` ran, once the
    /// threads have settled.
    fn waited_during(prefix: &str, traffic: impl FnOnce()) -> Vec<u64> {
        std::thread::sleep(Duration::from_millis(100));
        let before = waits(prefix);
        traffic();
        let after = waits(prefix);
        after
            .iter()
            .zip(before)
            .map(|(after, before)| after - before)
            .collect()
    }

    const ROUNDS: u64 = 100;

    /// The one thread of two that served the traffic, if only one did.
    fn only_busy(waited: &[u64]) -> Option<usize> {
        match *waited {
            [busy, idle] if busy >= ROUNDS / 2 && idle <= 3 => Some(0),
            [idle, busy] if busy >= ROUNDS / 2 && idle <= 3 => Some(1),
            _ => None,
        }
    }

    fn their_busy_thread(prefix: &str, affinity: u64, binds: bool) -> Option<usize> {
        let context = libzmq::Context::with_io_threads(2);
        context.set_thread_name_prefix(prefix.as_bytes()).unwrap();
        let measured = Socket::in_context(&context, Kind::Pair);
        measured.set_bytes_option(option::AFFINITY, &affinity.to_ne_bytes());
        let other = Socket::new(Kind::Pair);
        if binds {
            other.connect(measured.bind_loopback());
        } else {
            measured.connect(other.bind_loopback());
        }
        measured.send(&[b"hello"]).unwrap();
        other.recv().unwrap();
        only_busy(&waited_during(prefix, || {
            for _ in 0..ROUNDS {
                measured.send(&[b"ping"]).unwrap();
                other.recv().unwrap();
                other.send(&[b"pong"]).unwrap();
                measured.recv().unwrap();
            }
        }))
    }

    fn our_busy_thread(prefix: &str, affinity: u64, binds: bool) -> Option<usize> {
        use zmq::{Pair, SocketOptions};

        let context = Context::with_options(
            ContextOptions::new()
                .io_threads(2)
                .thread_name_prefix(prefix),
        )
        .unwrap();
        let mut measured = context
            .socket_with::<Pair>(SocketOptions::new().affinity(affinity))
            .unwrap();
        let mut other = Context::new().unwrap().socket::<Pair>().unwrap();
        if binds {
            other
                .connect(measured.bind("tcp://127.0.0.1:*").unwrap())
                .unwrap();
        } else {
            measured
                .connect(other.bind("tcp://127.0.0.1:*").unwrap())
                .unwrap();
        }
        measured.send("hello").unwrap();
        other.recv().unwrap();
        only_busy(&waited_during(prefix, || {
            for _ in 0..ROUNDS {
                measured.send("ping").unwrap();
                other.recv().unwrap();
                other.send("pong").unwrap();
                measured.recv().unwrap();
            }
        }))
    }

    #[test]
    fn a_socket_s_connections_are_served_by_the_thread_of_its_affinity_for_both() {
        if !libzmq::has_drafts() {
            return;
        }
        for (affinity, thread) in [(0b01, 0), (0b10, 1), (0b110, 1)] {
            for binds in [false, true] {
                assert_eq!(
                    their_busy_thread("T", affinity, binds),
                    Some(thread),
                    "{affinity:#b}, bound {binds}"
                );
                assert_eq!(
                    our_busy_thread("U", affinity, binds),
                    Some(thread),
                    "{affinity:#b}, bound {binds}"
                );
            }
        }
    }
}

/// A socket kept to threads its context does not have is one of a context
/// without threads.
#[test]
fn an_affinity_to_no_thread_the_context_has_serves_inproc_alone_for_both() {
    let no_thread = |made: std::io::Result<()>| {
        made.is_err_and(|err| libzmq::errno(&err) == Some(libzmq::EMTHREAD))
    };
    let their_context = libzmq::Context::with_io_threads(2);
    let theirs = Socket::in_context(&their_context, Kind::Pair);
    theirs.set_bytes_option(option::AFFINITY, &0b100u64.to_ne_bytes());
    assert!(no_thread(theirs.try_bind(&free_endpoint())));
    assert!(no_thread(theirs.try_connect(&free_endpoint())));
    theirs.try_bind("inproc://theirs").unwrap();

    let our_context = Context::with_io_threads(2).unwrap();
    let mut ours = our_context
        .socket_with::<zmq::Pair>(zmq::SocketOptions::new().affinity(0b100))
        .unwrap();
    assert!(matches!(ours.bind(free_endpoint()), Err(Error::NoIoThread)));
    assert!(matches!(
        ours.connect(free_endpoint()),
        Err(Error::NoIoThread)
    ));
    ours.bind("inproc://ours").unwrap();

    // Changed, it is for what is bound from then on.
    ours.set_affinity(0b10);
    ours.bind(free_endpoint()).unwrap();
    theirs.set_bytes_option(option::AFFINITY, &0b10u64.to_ne_bytes());
    theirs.try_bind(&free_endpoint()).unwrap();
}
