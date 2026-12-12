//! libzmq's `tests/test_ancillaries.cpp`: the library says which version
//! it is, the one it was built as.
//!
//! `test_strerrror` is not ported: zmq-rs's errors are types that
//! describe themselves, and it has no `zmq_strerror` over error numbers.

#[test]
fn version() {
    let part = |text: &str| text.parse::<u32>().unwrap();
    assert_eq!(
        zmq::version(),
        (
            part(env!("CARGO_PKG_VERSION_MAJOR")),
            part(env!("CARGO_PKG_VERSION_MINOR")),
            part(env!("CARGO_PKG_VERSION_PATCH")),
        )
    );
}
