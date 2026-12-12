//! libzmq's `tests/test_monitor.cpp`: the events a connecting and a
//! listening socket report, from listening to closing.
//!
//! zmq-rs's monitor is a handle from `Socket::monitor`, not an inproc
//! endpoint read by another socket, and it ends, as libzmq's
//! `ZMQ_EVENT_MONITOR_STOPPED` does, when the channel closes. So these are
//! not ported: `test_monitor_invalid_protocol_fails` and
//! `test_monitor_versioned_invalid_socket_type`, which check the endpoint
//! and the reading socket's type; the `_tipc` case, as zmq-rs has no TIPC;
//! and `test_monitor_versioned_basic_tcp_ipv4`,
//! which here would be `monitor_basic_tcp` again, as zmq-rs has one version
//! of events, which carry both the one endpoint of libzmq's version 1
//! events and the local and remote addresses of its version 2 events.
use std::net::TcpListener;
use std::time::Duration;

use zmq::{Context, Dealer, Event, EventKind, Linger, Monitor, MonitorStopped, SocketOptions};
use zmq_test_ports::{free_endpoint, free_port};

use crate::support::{FIVE, bounce_dealer, within};

/// The next event, or `None` once the monitor has stopped.
fn next_event(monitor: &mut Monitor) -> Option<Event> {
    match monitor.recv_timeout(FIVE) {
        Ok(Some(event)) => Some(event),
        Err(MonitorStopped) => None,
        Ok(None) => panic!("no event within {FIVE:?}"),
    }
}

/// As libzmq's `expect_monitor_event_v2`: the next event, of `kind`,
/// about `local` and `remote`.
fn expect_event(monitor: &mut Monitor, kind: EventKind, local: Option<&str>, remote: Option<&str>) {
    let event = next_event(monitor).expect("the monitor is still running");
    assert_eq!(event.kind, kind);
    assert_eq!(event.local.as_deref(), local, "{event:?}");
    assert_eq!(event.remote.as_deref(), remote, "{event:?}");
}

/// As libzmq's `test_monitor_versioned_basic`: a client and a server,
/// each monitored and with `ZMQ_IPV6` as `ipv6`, bounce a message and
/// close. A client's own address starts with `prefix`.
fn monitor_basic(bind: &str, prefix: &'static str, ipv6: bool) {
    let bind = bind.to_owned();
    within(FIVE * 2, move || {
        let context = Context::new().unwrap();
        // libzmq closes them with zero linger.
        let options = SocketOptions::new()
            .linger(Linger::For(Duration::ZERO))
            .ipv6(ipv6);
        let mut client = context.socket_with::<Dealer>(options.clone()).unwrap();
        let mut server = context.socket_with::<Dealer>(options).unwrap();
        let mut client_monitor = client.monitor();
        let mut server_monitor = server.monitor();

        let endpoint = server.bind(&bind).unwrap().to_string();
        client.connect(&endpoint).unwrap();
        bounce_dealer(&mut server, &mut client);
        drop(client);
        drop(server);

        let mut event = next_event(&mut client_monitor).expect("an event");
        if event.kind == EventKind::ConnectDelayed {
            assert_eq!(
                (event.local.as_deref(), event.remote.as_deref()),
                (None, Some(&*endpoint))
            );
            event = next_event(&mut client_monitor).expect("an event");
        }
        assert_eq!(event.kind, EventKind::Connected);
        assert_eq!(event.endpoint, endpoint);
        assert_eq!(event.remote.as_deref(), Some(&*endpoint));
        let client = event.local.expect("the client's own address");
        assert!(client.starts_with(prefix), "{client}");
        assert_ne!(client, endpoint);
        expect_event(
            &mut client_monitor,
            EventKind::HandshakeSucceeded,
            Some(&client),
            Some(&endpoint),
        );
        // The server may close first; the client then sees the connection
        // break before its own close ends its retries.
        if let Some(event) = next_event(&mut client_monitor) {
            assert_eq!(event.kind, EventKind::Disconnected);
            assert_eq!(event.endpoint, endpoint);
            while let Some(event) = next_event(&mut client_monitor) {
                assert!(
                    matches!(event.kind, EventKind::ConnectRetried { .. }),
                    "unexpected {event:?}"
                );
            }
        }

        expect_event(
            &mut server_monitor,
            EventKind::Listening,
            Some(&endpoint),
            None,
        );
        expect_event(
            &mut server_monitor,
            EventKind::Accepted,
            Some(&endpoint),
            Some(&client),
        );
        expect_event(
            &mut server_monitor,
            EventKind::HandshakeSucceeded,
            Some(&endpoint),
            Some(&client),
        );
        // Then the listener closing and the connection ending, in either
        // order, as the server may see the client close first.
        while let Some(event) = next_event(&mut server_monitor) {
            assert!(
                matches!(event.kind, EventKind::Closed | EventKind::Disconnected),
                "unexpected {event:?}"
            );
            assert_eq!(event.endpoint, endpoint);
        }
    });
}

#[test]
fn monitor_basic_tcp() {
    monitor_basic(&free_endpoint(), "tcp://127.0.0.1:", false);
}

#[test]
fn monitor_versioned_basic_tcp_ipv6() {
    if TcpListener::bind("[::1]:0").is_err() {
        eprintln!("ipv6 is not available");
        return;
    }
    monitor_basic(
        &format!("tcp://[::1]:{}", free_port().port()),
        "tcp://[::1]:",
        true,
    );
}

#[cfg(unix)]
#[test]
fn monitor_versioned_basic_ipc() {
    // An `ipc` client's end has no name of its own.
    monitor_basic("ipc://*", "ipc://", false);
}

/// As libzmq's `test_monitor_versioned_stats`: a PUSH that has filled
/// four PULLs, one of which is then drained, reports each connection's
/// queue. The C test also asks of a null socket and of an unmonitored
/// one (`test_monitor_invalid_protocol_fails`); the latter is here.
#[cfg(feature = "draft")]
fn monitor_versioned_stats(bind: &str, prefix: &'static str, ipv6: bool) {
    use zmq::{EventMask, Hwm, PipesStatsError, Pull, Push};

    const PULLS: usize = 4;
    const SEND_HWM: usize = 500;
    // Small, so that messages cannot wait in flight.
    const TCP_BUFFER_SIZE: usize = 4096;

    let bind = bind.to_owned();
    within(FIVE * 6, move || {
        let context = Context::new().unwrap();
        let zero_linger = SocketOptions::new()
            .linger(Linger::For(Duration::ZERO))
            .ipv6(ipv6);

        let mut unmonitored = context.socket::<Push>().unwrap();
        assert_eq!(
            unmonitored.monitor_pipes_stats(),
            Err(PipesStatsError::NotMonitored)
        );

        let options = zero_linger
            .clone()
            .send_hwm(Hwm::from(SEND_HWM))
            .send_buffer(TCP_BUFFER_SIZE);
        let mut push = context.socket_with::<Push>(options).unwrap();
        let mut push_mon = push.monitor_of(EventMask::PIPES_STATS);
        // Fails while there are no pipes to monitor.
        assert_eq!(push.monitor_pipes_stats(), Err(PipesStatsError::NoPipes));
        let server_endpoint = push.bind(&bind).unwrap().to_string();

        let mut pulls: Vec<_> = (0..PULLS)
            .map(|_| {
                let options = zero_linger
                    .clone()
                    .recv_hwm(Hwm::from(SEND_HWM))
                    .recv_buffer(TCP_BUFFER_SIZE);
                let mut pull = context.socket_with::<Pull>(options).unwrap();
                pull.connect(&server_endpoint).unwrap();
                pull
            })
            .collect();

        // Saturate every pipe, the PUSH's and the PULL's, of every
        // connection, and the TCP buffers too.
        let data = zmq::Frame::from(vec![0u8; TCP_BUFFER_SIZE * 2]);
        let send_count = SEND_HWM * 2 * PULLS;
        for _ in 0..send_count {
            push.send_timeout(data.clone(), FIVE).expect("sent");
        }

        // Drain one of the PULLs.
        for _ in 0..send_count / 4 {
            let _ = pulls[0].recv_timeout(Duration::from_millis(10));
        }
        std::thread::sleep(crate::support::SETTLE);

        push.monitor_pipes_stats().unwrap();
        let mut queued = Vec::new();
        for _ in 0..PULLS {
            let event = next_event(&mut push_mon).expect("the monitor is still running");
            assert_eq!(event.local.as_deref(), Some(server_endpoint.as_str()));
            let remote = event.remote.expect("a peer's address");
            assert!(remote.starts_with(prefix), "{remote}");
            let EventKind::PipesStats { outbound, inbound } = event.kind else {
                panic!("not pipes statistics: {:?}", event.kind);
            };
            assert_eq!(inbound, 0);
            queued.push(outbound);
        }
        // The drained PULL's connection came first, as it connected first.
        let full = SEND_HWM as u64;
        assert_eq!(queued, [0, full, full, full]);
    });
}

#[cfg(feature = "draft")]
#[test]
fn monitor_versioned_stats_tcp_ipv4() {
    monitor_versioned_stats(&free_endpoint(), "tcp://127.0.0.1:", false);
}

#[cfg(feature = "draft")]
#[test]
fn monitor_versioned_stats_tcp_ipv6() {
    if TcpListener::bind("[::1]:0").is_err() {
        eprintln!("ipv6 is not available");
        return;
    }
    monitor_versioned_stats(
        &format!("tcp://[::1]:{}", free_port().port()),
        "tcp://[::1]:",
        true,
    );
}

#[cfg(all(unix, feature = "draft"))]
#[test]
fn monitor_versioned_stats_ipc() {
    monitor_versioned_stats("ipc://*", "ipc://", false);
}
