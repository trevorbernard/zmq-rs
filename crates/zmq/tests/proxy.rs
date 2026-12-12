//! The built-in proxy, as libzmq's `zmq_proxy_steerable`: shared queues,
//! forwarders and streamers, with capture and steering.

use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use zmq::{
    Capture, Context, Dealer, Message, Pair, Proxy, ProxyControl, ProxyStatistics, Pub, Pull, Push,
    Rep, Req, Router, Sub, XPub, XSub,
};

const FIVE: Duration = Duration::from_secs(5);

/// Terminates the proxy when dropped, so a failing test stops it instead
/// of waiting on it forever.
struct StopOnDrop(zmq::ProxyControl);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.terminate();
    }
}

/// Runs `f` on another thread and fails the test if it takes longer than
/// `limit`, so a lost wakeup fails instead of hanging the suite.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, result) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(f());
    });
    result
        .recv_timeout(limit)
        .unwrap_or_else(|_| panic!("timed out after {limit:?}"))
}

#[test]
fn a_router_dealer_proxy_is_a_shared_queue() {
    let context = Context::new().unwrap();
    let mut frontend = context.socket::<Router>().unwrap();
    frontend.bind("inproc://clients").unwrap();
    let mut backend = context.socket::<Dealer>().unwrap();
    backend.bind("inproc://workers").unwrap();
    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();

    let workers: Vec<_> = (0..2)
        .map(|n| {
            let mut rep = context.socket::<Rep>().unwrap();
            rep.connect("inproc://workers").unwrap();
            thread::spawn(move || {
                for _ in 0..2 {
                    let request = rep.recv().unwrap();
                    let text = String::from_utf8_lossy(request.body().get(0).unwrap());
                    let answer = format!("worker {n}: {text}");
                    request.reply(answer).unwrap();
                }
            })
        })
        .collect();
    let clients: Vec<_> = (0..4)
        .map(|n| {
            let mut req = context.socket::<Req>().unwrap();
            req.connect("inproc://clients").unwrap();
            thread::spawn(move || req.request(format!("request {n}")).unwrap())
        })
        .collect();

    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        let answers: Vec<Message> = clients
            .into_iter()
            .map(|client| within(FIVE, move || client.join().unwrap()))
            .collect();
        for (n, answer) in answers.iter().enumerate() {
            let text = String::from_utf8_lossy(answer.get(0).unwrap()).into_owned();
            assert!(text.ends_with(&format!("request {n}")), "{text}");
        }
        control.terminate();
        let statistics = running.join().unwrap();
        // Each request is three parts at the ROUTER (id, delimiter, body)
        // and two at the DEALER (delimiter, body), and so is each reply.
        assert_eq!(statistics.frontend.received.messages, 12);
        assert_eq!(statistics.backend.sent.messages, 12);
        assert_eq!(statistics.backend.received.messages, 12);
        assert_eq!(statistics.frontend.sent.messages, 12);
    });
    for worker in workers {
        worker.join().unwrap();
    }
}

#[test]
fn an_xsub_xpub_proxy_forwards_subscriptions_up_and_messages_down() {
    let context = Context::new().unwrap();
    let mut publisher = context.socket::<Pub>().unwrap();
    publisher.bind("inproc://upstream").unwrap();
    let mut frontend = context.socket::<XSub>().unwrap();
    frontend.connect("inproc://upstream").unwrap();
    let mut backend = context.socket::<XPub>().unwrap();
    backend.bind("inproc://downstream").unwrap();
    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();

    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        let mut subscriber = context.socket::<Sub>().unwrap();
        subscriber.connect("inproc://downstream").unwrap();
        subscriber.subscribe("news");
        let started = Instant::now();
        while publisher.send("news: forwarded").unwrap() == 0 {
            assert!(
                started.elapsed() < FIVE,
                "the subscription never got upstream"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            publisher.send("sports").unwrap(),
            0,
            "only wanted topics go upstream"
        );
        assert_eq!(
            within(FIVE, move || subscriber.recv().unwrap()),
            Message::from("news: forwarded")
        );
        control.terminate();
        running.join().unwrap();
    });
}

/// The proxy polls its frontend, then sends the subscription into it in
/// the same turn. That send must not take the frontend's listener from
/// the proxy, or a publisher connecting afterwards is never taken in, and
/// never hears the subscription.
#[test]
fn a_publisher_connecting_after_a_subscription_still_hears_it() {
    let context = Context::new().unwrap();
    let mut frontend = context.socket::<XSub>().unwrap();
    frontend.bind("inproc://late-upstream").unwrap();
    let mut backend = context.socket::<XPub>().unwrap();
    backend.bind("inproc://late-downstream").unwrap();
    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();

    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        let mut subscriber = context.socket::<Sub>().unwrap();
        subscriber.subscribe("news");
        subscriber.connect("inproc://late-downstream").unwrap();
        // Let the proxy forward the subscription to a frontend with no
        // publisher yet.
        let started = Instant::now();
        while control.statistics().frontend.sent.messages == 0 {
            assert!(started.elapsed() < FIVE, "never forwarded");
            thread::sleep(Duration::from_millis(1));
        }
        let mut publisher = context.socket::<XPub>().unwrap();
        publisher.connect("inproc://late-upstream").unwrap();
        assert_eq!(
            within(FIVE, move || publisher.recv().unwrap()),
            zmq::XPubEvent::Subscribe(zmq::Frame::from("news"))
        );
        control.terminate();
        running.join().unwrap();
    });
}

#[test]
fn a_pull_push_proxy_is_a_streamer() {
    let context = Context::new().unwrap();
    let mut frontend = context.socket::<Pull>().unwrap();
    frontend.bind("inproc://in").unwrap();
    let mut backend = context.socket::<Push>().unwrap();
    backend.bind("inproc://out").unwrap();
    let mut source = context.socket::<Push>().unwrap();
    source.connect("inproc://in").unwrap();
    let mut sink = context.socket::<Pull>().unwrap();
    sink.connect("inproc://out").unwrap();
    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        for i in 0..1000 {
            source.send(format!("{i}")).unwrap();
        }
        let received = within(FIVE, move || {
            (0..1000).map(|_| sink.recv().unwrap()).collect::<Vec<_>>()
        });
        let expected: Vec<Message> = (0..1000).map(|i| Message::from(format!("{i}"))).collect();
        assert_eq!(received, expected, "in order, none lost");
        control.terminate();
        let statistics = running.join().unwrap();
        assert_eq!(statistics.frontend.received.messages, 1000);
        assert_eq!(statistics.backend.sent.messages, 1000);
        assert_eq!(statistics.frontend.sent.messages, 0);
    });
}

#[test]
fn capture_sees_both_directions() {
    let context = Context::new().unwrap();
    let mut frontend = context.socket::<Pair>().unwrap();
    frontend.bind("inproc://left").unwrap();
    let mut backend = context.socket::<Pair>().unwrap();
    backend.bind("inproc://right").unwrap();
    let mut capture = context.socket::<Pub>().unwrap();
    capture.bind("inproc://tap").unwrap();
    let mut tap = context.socket::<Sub>().unwrap();
    tap.subscribe("");
    tap.connect("inproc://tap").unwrap();
    let mut left = context.socket::<Pair>().unwrap();
    left.connect("inproc://left").unwrap();
    let mut right = context.socket::<Pair>().unwrap();
    right.connect("inproc://right").unwrap();

    let mut proxy = Proxy::new(&mut frontend, &mut backend).capture(&mut capture);
    let control = proxy.control();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        left.send("to the right").unwrap();
        assert_eq!(
            within(FIVE, move || {
                let message = right.recv().unwrap();
                right.send("to the left").unwrap();
                message
            }),
            Message::from("to the right")
        );
        assert_eq!(
            within(FIVE, move || left.recv().unwrap()),
            Message::from("to the left")
        );
        let copies = within(FIVE, move || [tap.recv().unwrap(), tap.recv().unwrap()]);
        assert_eq!(
            copies,
            [Message::from("to the right"), Message::from("to the left")]
        );
        control.terminate();
        running.join().unwrap();
    });
}

/// Runs a streamer named `name` with `capture`, and returns what `tap`
/// reads of the message sent through it.
fn captured_by(
    context: &Context,
    name: &str,
    capture: &mut impl Capture,
    tap: impl FnOnce() -> Message + Send + 'static,
) -> Message {
    let mut frontend = context.socket::<Pull>().unwrap();
    frontend.bind(format!("inproc://{name}-in")).unwrap();
    let mut backend = context.socket::<Push>().unwrap();
    backend.bind(format!("inproc://{name}-out")).unwrap();
    let mut source = context.socket::<Push>().unwrap();
    source.connect(format!("inproc://{name}-in")).unwrap();
    let mut sink = context.socket::<Pull>().unwrap();
    sink.connect(format!("inproc://{name}-out")).unwrap();

    let mut proxy = Proxy::new(&mut frontend, &mut backend).capture(capture);
    let control = proxy.control();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        source.send("streamed").unwrap();
        assert_eq!(
            within(FIVE, move || sink.recv().unwrap()),
            Message::from("streamed")
        );
        let copy = within(FIVE, tap);
        control.terminate();
        running.join().unwrap();
        copy
    })
}

#[test]
fn a_push_captures() {
    let context = Context::new().unwrap();
    let mut capture = context.socket::<Push>().unwrap();
    capture.bind("inproc://push-tap").unwrap();
    let mut tap = context.socket::<Pull>().unwrap();
    tap.connect("inproc://push-tap").unwrap();
    assert_eq!(
        captured_by(&context, "push-tapped", &mut capture, move || tap
            .recv()
            .unwrap()),
        Message::from("streamed")
    );
}

#[test]
fn a_dealer_captures() {
    let context = Context::new().unwrap();
    let mut capture = context.socket::<Dealer>().unwrap();
    capture.bind("inproc://dealer-tap").unwrap();
    let mut tap = context.socket::<Dealer>().unwrap();
    tap.connect("inproc://dealer-tap").unwrap();
    assert_eq!(
        captured_by(&context, "dealer-tapped", &mut capture, move || tap
            .recv()
            .unwrap()),
        Message::from("streamed")
    );
}

#[test]
fn a_pair_captures() {
    let context = Context::new().unwrap();
    let mut capture = context.socket::<Pair>().unwrap();
    capture.bind("inproc://pair-tap").unwrap();
    let mut tap = context.socket::<Pair>().unwrap();
    tap.connect("inproc://pair-tap").unwrap();
    assert_eq!(
        captured_by(&context, "pair-tapped", &mut capture, move || tap
            .recv()
            .unwrap()),
        Message::from("streamed")
    );
}

#[test]
fn a_capture_with_no_room_does_not_hold_up_the_proxy() {
    let context = Context::new().unwrap();
    // No peer, so nowhere to send a copy.
    let mut capture = context.socket::<Push>().unwrap();
    // That the stream gets through is `captured_by`'s own check.
    captured_by(&context, "untapped", &mut capture, || {
        Message::from("nothing")
    });
}

/// A SUB and a PUB as a proxy's ends, with a publisher upstream and a
/// subscriber downstream, forwarding five messages.
fn forwards_from_a_sub_to_a_pub(name: &str, no_drop: bool) {
    let context = Context::new().unwrap();
    let mut publisher = context.socket::<Pub>().unwrap();
    publisher.bind(format!("inproc://{name}-upstream")).unwrap();
    let mut frontend = context.socket::<Sub>().unwrap();
    frontend.subscribe("");
    frontend
        .connect(format!("inproc://{name}-upstream"))
        .unwrap();
    let mut backend = context.socket::<Pub>().unwrap();
    backend.bind(format!("inproc://{name}-downstream")).unwrap();
    let mut subscriber = context.socket::<Sub>().unwrap();
    subscriber.subscribe("");
    subscriber
        .connect(format!("inproc://{name}-downstream"))
        .unwrap();

    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    if no_drop {
        proxy = proxy.no_drop();
    }
    let control = proxy.control();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        for i in 0..5 {
            assert_eq!(publisher.send(format!("{i}")).unwrap(), 1);
        }
        let received = within(FIVE, move || {
            (0..5)
                .map(|_| subscriber.recv().unwrap())
                .collect::<Vec<_>>()
        });
        let expected: Vec<Message> = (0..5).map(|i| Message::from(format!("{i}"))).collect();
        assert_eq!(received, expected);
        control.terminate();
        let statistics = running.join().unwrap();
        assert_eq!(statistics.frontend.received.messages, 5);
        assert_eq!(statistics.backend.sent.messages, 5);
        assert_eq!(
            statistics.backend.received.messages, 0,
            "a PUB hears nothing"
        );
    });
}

#[test]
fn a_sub_pub_proxy_is_a_forwarder() {
    forwards_from_a_sub_to_a_pub("forwarder", false);
}

#[test]
fn a_sub_pub_proxy_forwards_without_dropping() {
    forwards_from_a_sub_to_a_pub("no-drop", true);
}

/// Waits until the proxy has received `count` messages on its backend.
fn backend_received(control: &ProxyControl, count: u64) {
    let started = Instant::now();
    while control.statistics().backend.received.messages < count {
        assert!(started.elapsed() < FIVE, "never received");
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn what_comes_back_to_a_pull_is_dropped() {
    let context = Context::new().unwrap();
    let mut frontend = context.socket::<Pull>().unwrap();
    frontend.bind("inproc://one-way-in").unwrap();
    let mut backend = context.socket::<Dealer>().unwrap();
    backend.bind("inproc://one-way-out").unwrap();
    let mut source = context.socket::<Push>().unwrap();
    source.connect("inproc://one-way-in").unwrap();
    let mut worker = context.socket::<Dealer>().unwrap();
    worker.connect("inproc://one-way-out").unwrap();

    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        worker.send("the wrong way").unwrap();
        backend_received(&control, 1);
        source.send("the right way").unwrap();
        assert_eq!(
            within(FIVE, move || worker.recv().unwrap()),
            Message::from("the right way")
        );
        control.terminate();
        running.join().unwrap();
    });
}

#[test]
fn what_comes_back_to_a_sub_is_dropped() {
    let context = Context::new().unwrap();
    let mut publisher = context.socket::<Pub>().unwrap();
    publisher.bind("inproc://sub-one-way-in").unwrap();
    let mut frontend = context.socket::<Sub>().unwrap();
    frontend.subscribe("");
    frontend.connect("inproc://sub-one-way-in").unwrap();
    let mut backend = context.socket::<Pair>().unwrap();
    backend.bind("inproc://sub-one-way-out").unwrap();
    let mut listener = context.socket::<Pair>().unwrap();
    listener.connect("inproc://sub-one-way-out").unwrap();

    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        listener.send("the wrong way").unwrap();
        backend_received(&control, 1);
        assert_eq!(publisher.send("the right way").unwrap(), 1);
        assert_eq!(
            within(FIVE, move || listener.recv().unwrap()),
            Message::from("the right way")
        );
        control.terminate();
        running.join().unwrap();
    });
}

#[test]
fn pausing_holds_messages_until_resumed() {
    let context = Context::new().unwrap();
    let mut frontend = context.socket::<Pull>().unwrap();
    frontend.bind("inproc://paused-in").unwrap();
    let mut backend = context.socket::<Push>().unwrap();
    backend.bind("inproc://paused-out").unwrap();
    let mut source = context.socket::<Push>().unwrap();
    source.connect("inproc://paused-in").unwrap();
    let mut sink = context.socket::<Pull>().unwrap();
    sink.connect("inproc://paused-out").unwrap();
    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();
    control.pause();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        source.send("held").unwrap();
        thread::sleep(Duration::from_millis(100));
        assert_eq!(sink.try_recv().unwrap(), None, "nothing moves while paused");
        assert_eq!(control.statistics(), ProxyStatistics::default());
        control.resume();
        assert_eq!(
            within(FIVE, move || sink.recv().unwrap()),
            Message::from("held")
        );
        // The proxy counts a send once it returns, which may be after the
        // sink has the message: only the final statistics are settled.
        control.terminate();
        let statistics = running.join().unwrap();
        assert_eq!(statistics.frontend.received.messages, 1);
        assert_eq!(statistics.frontend.received.bytes, 4);
        assert_eq!(statistics.backend.sent.messages, 1);
        assert_eq!(statistics.backend.sent.bytes, 4);
    });
}

#[test]
fn terminating_an_idle_proxy_returns_at_once() {
    let context = Context::new().unwrap();
    let mut frontend = context.socket::<Router>().unwrap();
    let mut backend = context.socket::<Dealer>().unwrap();
    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();
    let started = Instant::now();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        thread::sleep(Duration::from_millis(50));
        control.terminate();
        running.join().unwrap();
    });
    assert!(started.elapsed() < FIVE);
}

#[test]
fn a_slow_backend_holds_up_only_its_own_direction() {
    // Replies keep flowing frontwards while the backend cannot take more.
    let context = Context::new().unwrap();
    let one = zmq::Hwm::from(1);
    let mut frontend = context.socket::<Pair>().unwrap();
    frontend.bind("inproc://busy-left").unwrap();
    let mut backend = context
        .socket_with::<Pair>(zmq::SocketOptions::new().send_hwm(one))
        .unwrap();
    backend.bind("inproc://busy-right").unwrap();
    let mut left = context.socket::<Pair>().unwrap();
    left.connect("inproc://busy-left").unwrap();
    let mut right = context
        .socket_with::<Pair>(zmq::SocketOptions::new().recv_hwm(one))
        .unwrap();
    right.connect("inproc://busy-right").unwrap();
    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        for i in 0..10 {
            left.send(format!("{i}")).unwrap();
        }
        // Nobody reads `right`: its queue fills and the proxy holds the rest.
        thread::sleep(Duration::from_millis(50));
        right.send("meanwhile").unwrap();
        let (heard, _left) = within(FIVE, move || (left.recv().unwrap(), left));
        assert_eq!(heard, Message::from("meanwhile"));
        let received = within(FIVE, move || {
            (0..10).map(|_| right.recv().unwrap()).collect::<Vec<_>>()
        });
        let sent: Vec<_> = (0..10).map(|i| Message::from(format!("{i}"))).collect();
        assert_eq!(received, sent, "nothing lost while held");
        control.terminate();
        running.join().unwrap();
    });
}

#[test]
fn a_proxy_of_one_rep_answers_each_requester_with_its_own_request() {
    let context = Context::new().unwrap();
    let mut rep = context.socket::<Rep>().unwrap();
    rep.bind("inproc://echo").unwrap();
    let mut proxy = Proxy::single(&mut rep);
    let control = proxy.control();
    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        // Several at once: a reply that went to the wrong requester, or a
        // request taken before the one before it was answered, would show.
        let asking: Vec<_> = (0..4)
            .map(|n| {
                let mut req = context.socket::<Req>().unwrap();
                req.connect("inproc://echo").unwrap();
                thread::spawn(move || {
                    for round in 0..25 {
                        let request = format!("{n}-{round}");
                        let reply = req.request(request.clone()).unwrap();
                        assert_eq!(reply, Message::from(request));
                    }
                })
            })
            .collect();
        for asker in asking {
            within(FIVE, move || asker.join().unwrap());
        }
        control.terminate();
        let statistics = running.join().unwrap();
        assert_eq!(statistics.frontend.received.messages, 100);
        assert_eq!(statistics.backend.sent.messages, 100);
        assert_eq!(statistics.frontend.sent.messages, 0, "one way only");
        assert_eq!(statistics.backend.received.messages, 0, "one way only");
    });
}

#[test]
fn a_proxy_of_one_router_returns_each_message_to_its_sender() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.bind("inproc://reflect").unwrap();
    let mut proxy = Proxy::single(&mut router);
    let control = proxy.control();
    thread::scope(|scope| {
        scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control);
        let mut first = context.socket::<Dealer>().unwrap();
        first.connect("inproc://reflect").unwrap();
        let mut second = context.socket::<Dealer>().unwrap();
        second.connect("inproc://reflect").unwrap();
        first.send("from the first").unwrap();
        second.send("from the second").unwrap();
        assert_eq!(
            within(FIVE, move || first.recv().unwrap()),
            Message::from("from the first")
        );
        assert_eq!(
            within(FIVE, move || second.recv().unwrap()),
            Message::from("from the second")
        );
    });
}

#[test]
fn a_proxy_of_one_socket_is_captured_too() {
    let context = Context::new().unwrap();
    let mut rep = context.socket::<Rep>().unwrap();
    rep.bind("inproc://echo-captured").unwrap();
    let mut capture = context.socket::<Push>().unwrap();
    capture.bind("inproc://echo-capture").unwrap();
    let mut captured = context.socket::<Pull>().unwrap();
    captured.connect("inproc://echo-capture").unwrap();
    let mut proxy = Proxy::single(&mut rep).capture(&mut capture);
    let control = proxy.control();
    thread::scope(|scope| {
        scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control);
        let mut req = context.socket::<Req>().unwrap();
        req.connect("inproc://echo-captured").unwrap();
        let reply = within(FIVE, move || req.request("seen").unwrap());
        assert_eq!(reply, Message::from("seen"));
        assert_eq!(
            within(FIVE, move || captured.recv().unwrap()),
            Message::from("seen")
        );
    });
}
