//! RADIO and DISH (RFC 48): single-part messages to groups, matched
//! exactly. Draft sockets.
#![cfg(feature = "draft")]

use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use zmq::{Context, Dish, Frame, Group, Hwm, Radio, Socket, SocketOptions, TrySendError};
use zmq_test_ports::free_endpoint;

const FIVE: Duration = Duration::from_secs(5);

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

fn group(name: &'static str) -> Group {
    Group::new(name).unwrap()
}

/// A RADIO bound to `name` and a DISH in group `g` connected to it, each
/// queueing at most one message.
fn radio_and_slow_dish(context: &Context, name: &'static str) -> (Socket<Radio>, Socket<Dish>) {
    let one = Hwm::from(1);
    let mut radio = context
        .socket_with::<Radio>(SocketOptions::new().send_hwm(one))
        .unwrap();
    radio.bind(name).unwrap();
    let mut dish = context
        .socket_with::<Dish>(SocketOptions::new().recv_hwm(one))
        .unwrap();
    dish.join(&group("g"));
    dish.connect(name).unwrap();
    (radio, dish)
}

#[test]
fn a_dish_receives_only_the_groups_it_joined() {
    let context = Context::new().unwrap();
    let mut radio = context.socket::<Radio>().unwrap();
    radio.bind("inproc://radio").unwrap();
    let mut dish = context.socket::<Dish>().unwrap();
    dish.connect("inproc://radio").unwrap();
    assert!(dish.join(&group("news")));
    assert_eq!(
        radio
            .send(&group("newsflash"), "groups match exactly")
            .unwrap(),
        0
    );
    assert_eq!(radio.send(&group("sports"), "not joined").unwrap(), 0);
    assert_eq!(radio.send(&group("news"), "rain").unwrap(), 1);
    assert_eq!(
        dish.try_recv().unwrap(),
        Some((group("news"), Frame::from("rain")))
    );
    assert_eq!(dish.try_recv().unwrap(), None);
}

#[test]
fn joining_twice_or_leaving_unjoined_is_refused() {
    let context = Context::new().unwrap();
    let mut dish = context.socket::<Dish>().unwrap();
    assert!(dish.join(&group("a")));
    assert!(!dish.join(&group("a")), "already joined");
    assert!(dish.leave(&group("a")));
    assert!(!dish.leave(&group("a")), "not joined");
}

#[test]
fn leaving_stops_delivery_even_of_queued_messages() {
    let context = Context::new().unwrap();
    let mut radio = context.socket::<Radio>().unwrap();
    radio.bind("inproc://leaving").unwrap();
    let mut dish = context.socket::<Dish>().unwrap();
    dish.connect("inproc://leaving").unwrap();
    dish.join(&group("a"));
    assert_eq!(radio.send(&group("a"), "queued").unwrap(), 1);
    dish.leave(&group("a"));
    assert_eq!(dish.try_recv().unwrap(), None, "filtered on arrival");
    assert_eq!(radio.send(&group("a"), "after").unwrap(), 0);
}

#[test]
fn a_radio_reaches_every_dish_in_the_group_over_tcp() {
    let context = Context::new().unwrap();
    let mut radio = context.socket::<Radio>().unwrap();
    let bound = radio.bind(free_endpoint()).unwrap();
    let dishes: Vec<_> = (0..3)
        .map(|_| {
            let mut dish = context.socket::<Dish>().unwrap();
            dish.join(&group("all"));
            dish.connect(&bound).unwrap();
            dish
        })
        .collect();
    let started = Instant::now();
    while radio.send(&group("all"), "warm up").unwrap() < 3 {
        assert!(started.elapsed() < FIVE, "the joins never arrived");
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(radio.send(&group("all"), "to everyone").unwrap(), 3);
    for mut dish in dishes {
        let received = within(FIVE, move || {
            loop {
                let (group, body) = dish.recv().unwrap();
                if body == "to everyone" {
                    return group;
                }
            }
        });
        assert_eq!(received, Group::new("all").unwrap());
    }
}

#[test]
fn a_radio_drops_for_a_slow_dish_instead_of_blocking() {
    let context = Context::new().unwrap();
    let one = Hwm::from(1);
    let mut radio = context
        .socket_with::<Radio>(SocketOptions::new().send_hwm(one))
        .unwrap();
    radio.bind("inproc://slow-dish").unwrap();
    let mut dish = context
        .socket_with::<Dish>(SocketOptions::new().recv_hwm(one))
        .unwrap();
    dish.join(&group("g"));
    dish.connect("inproc://slow-dish").unwrap();
    let sent: Vec<usize> = (0..4)
        .map(|i| radio.send(&group("g"), format!("{i}")).unwrap())
        .collect();
    assert_eq!(sent, [1, 1, 0, 0]);
}

#[test]
fn a_radio_that_may_not_drop_hands_back_what_a_dish_has_no_room_for() {
    let context = Context::new().unwrap();
    let (mut radio, mut dish) = radio_and_slow_dish(&context, "inproc://no-drop");
    let g = group("g");
    assert_eq!(radio.try_send_all(&g, "0"), Ok(1));
    assert_eq!(radio.try_send_all(&g, "1"), Ok(1));
    let kept = || Frame::from("2");
    assert_eq!(
        radio.try_send_all(&g, kept()),
        Err(TrySendError::Full(kept()))
    );
    assert_eq!(
        radio.send_all_timeout(&g, kept(), Duration::from_millis(50)),
        Err(TrySendError::Full(kept()))
    );
    // Only the group's dishes are waited for.
    assert_eq!(radio.try_send_all(&group("nobody"), "x"), Ok(0));

    // Nothing was dropped to make room, and nothing is sent twice.
    assert_eq!(
        dish.try_recv().unwrap(),
        Some((g.clone(), Frame::from("0")))
    );
    let sent = {
        let g = g.clone();
        within(FIVE, move || {
            radio.send_all(&g, kept()).map(|sent| (sent, radio))
        })
    };
    let (sent, _radio) = sent.unwrap();
    assert_eq!(sent, 1);
    let rest = within(FIVE, move || [dish.recv().unwrap(), dish.recv().unwrap()]);
    assert_eq!(rest, [(g.clone(), Frame::from("1")), (g, Frame::from("2"))]);
}

#[test]
fn a_radio_that_may_not_drop_waits_for_its_dish_to_have_room() {
    let context = Context::new().unwrap();
    let (mut radio, mut dish) = radio_and_slow_dish(&context, "inproc://no-drop-waits");
    let g = group("g");
    while radio.try_send_all(&g, "fill").is_ok() {}
    let sender = {
        let g = g.clone();
        thread::spawn(move || radio.send_all(&g, "last"))
    };
    thread::sleep(Duration::from_millis(100));
    assert!(!sender.is_finished(), "sent with no room");
    assert_eq!(dish.recv().unwrap(), (g, Frame::from("fill")));
    assert_eq!(within(FIVE, move || sender.join().unwrap()), Ok(1));
}

#[test]
fn joins_are_never_dropped_however_many() {
    let context = Context::new().unwrap();
    let mut radio = context.socket::<Radio>().unwrap();
    radio.bind("inproc://many-groups").unwrap();
    let mut dish = context.socket::<Dish>().unwrap();
    for i in 0..3000 {
        dish.join(&Group::new(format!("group {i}")).unwrap());
    }
    dish.connect("inproc://many-groups").unwrap();
    for i in 0..3000 {
        let name = Group::new(format!("group {i}")).unwrap();
        assert_eq!(radio.send(&name, "x").unwrap(), 1, "group {i}");
        assert!(dish.try_recv().unwrap().is_some());
    }
}

#[test]
fn leaving_drops_a_message_a_poll_already_took() {
    let context = Context::new().unwrap();
    let mut radio = context.socket::<Radio>().unwrap();
    radio.bind("inproc://radio-held").unwrap();
    let mut dish = context.socket::<Dish>().unwrap();
    dish.connect("inproc://radio-held").unwrap();
    assert!(dish.join(&group("news")));
    assert_eq!(radio.send(&group("news"), "rain").unwrap(), 1);
    assert_eq!(
        zmq::poll_timeout([dish.readable()], FIVE).unwrap(),
        Some([true])
    );
    assert!(dish.leave(&group("news")));
    assert_eq!(dish.try_recv().unwrap(), None);
}
