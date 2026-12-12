//! libzmq's `tests/test_capabilities.cpp`: `zmq_has` names what the
//! library was built with, and nothing it was not.

#[test]
fn capabilities() {
    assert_eq!(zmq::has("ipc"), cfg!(unix));
    assert!(!zmq::has("pgm"));
    assert!(!zmq::has("tipc"));
    assert!(!zmq::has("norm"));
    assert!(zmq::has("curve"));
    assert!(!zmq::has("gssapi"));
    assert!(!zmq::has("vmci"));
    assert_eq!(zmq::has("draft"), cfg!(feature = "draft"));
}
