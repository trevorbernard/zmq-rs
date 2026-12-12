//! The calls that need no socket, compared with libzmq's: Z85
//! (`zmq_z85_encode`, `zmq_z85_decode`), CURVE keys as text
//! (`zmq_curve_keypair`, `zmq_curve_public`), what the library was built with
//! (`zmq_has`) and its version (`zmq_version`).

use zmq::z85;
use zmq_interop::libzmq;

/// Octets that differ from run to run of the loop, and not between runs
/// of the test.
fn octets(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

#[test]
fn both_encode_the_same_octets_to_the_same_text() {
    for seed in 0..200 {
        for len in [0, 1, 3, 4, 5, 8, 32, 33, 64] {
            let data = octets(seed, len);
            assert_eq!(
                z85::encode(&data).ok(),
                libzmq::z85_encode(&data),
                "{data:?}"
            );
        }
    }
    // The largest and the smallest groups.
    for data in [[0u8; 4], [0xFF; 4]] {
        assert_eq!(z85::encode(&data).ok(), libzmq::z85_encode(&data));
    }
}

#[test]
fn both_decode_the_same_text_to_the_same_octets() {
    let alphabet =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    for seed in 0..500 {
        for len in [0, 1, 4, 5, 6, 10, 40, 41] {
            // Mostly Z85's characters, and sometimes any other octet.
            let text: Vec<u8> = octets(seed, len * 2)
                .chunks(2)
                .map(|pair| match pair[0] % 16 {
                    0 => pair[1].max(1),
                    _ => alphabet[usize::from(pair[1]) % alphabet.len()],
                })
                .collect();
            let ours = std::str::from_utf8(&text)
                .ok()
                .and_then(|text| z85::decode(text).ok());
            assert_eq!(
                ours,
                libzmq::z85_decode(&text),
                "{:?}",
                String::from_utf8_lossy(&text)
            );
        }
    }
}

/// Five characters can say more than four octets hold.
#[test]
fn both_refuse_a_group_too_large_for_four_octets() {
    // The largest group, and the least that is too large.
    for (text, decoded) in [
        ("%nSc0", Some(vec![0xFF; 4])),
        ("%nSc1", None),
        ("#####", None),
        ("00000", Some(vec![0; 4])),
    ] {
        assert_eq!(libzmq::z85_decode(text.as_bytes()), decoded, "{text}");
        assert_eq!(z85::decode(text).ok(), decoded, "{text}");
    }
}

#[test]
fn both_have_what_the_other_has() {
    for capability in [
        "ipc", "curve", "draft", "pgm", "tipc", "norm", "gssapi", "vmci", "WS", "WSS", "ws", "IPC",
        "", "tcp", "inproc",
    ] {
        let theirs = libzmq::has(capability);
        let ours = zmq::has(capability);
        match capability {
            // A libzmq may be built without what this one always has, or
            // with what is left out here.
            "curve" => assert!(ours),
            "draft" => assert_eq!(ours, cfg!(feature = "draft")),
            "pgm" | "tipc" | "norm" | "gssapi" | "vmci" | "WS" | "WSS" => assert!(!ours),
            _ => assert_eq!(ours, theirs, "{capability:?}"),
        }
    }
}

/// Each says which release it is, and not which the other is.
#[test]
fn each_reports_its_own_version() {
    assert_eq!(libzmq::version(), (4, 3, 5));
    let (major, minor, patch) = zmq::version();
    assert_eq!(
        format!("{major}.{minor}.{patch}"),
        env!("CARGO_PKG_VERSION").split('-').next().unwrap()
    );
}

fn has_curve() -> bool {
    let has = libzmq::has("curve");
    if !has {
        zmq_interop::skip("this libzmq was built without CURVE");
    }
    has
}

/// As `zmq_curve_keypair` writes both keys and `zmq_curve_public` reads
/// one.
#[test]
fn a_key_pair_of_either_is_the_other_s_as_text() {
    if !has_curve() {
        return;
    }
    let ours = zmq::Keypair::generate();
    assert_eq!(
        libzmq::curve_public(&ours.secret().expose_z85()).unwrap(),
        ours.public().to_z85()
    );

    let (their_public, their_secret) = libzmq::curve_keypair();
    let secret = zmq::SecretKey::from_z85(&their_secret).unwrap();
    assert_eq!(*secret.expose_z85(), their_secret);
    assert_eq!(
        zmq::Keypair::from_secret(secret).public().to_z85(),
        their_public
    );
}

/// libzmq checks only that a secret key is Z85: from a shorter text it
/// derives a key with whatever follows it in memory, and a longer one
/// it writes past its buffer, so only the first is tried.
#[test]
fn both_refuse_a_secret_key_that_is_not_z85_and_only_we_one_too_short() {
    if !has_curve() {
        return;
    }
    for text in ["", &"~".repeat(40)] {
        assert!(zmq::SecretKey::from_z85(text).is_err(), "{text:?}");
        assert!(libzmq::curve_public(text).is_err(), "{text:?}");
    }
    assert!(libzmq::curve_public("00000").is_ok());
    for text in ["00000", &"0".repeat(45)] {
        assert_eq!(
            zmq::SecretKey::from_z85(text).err(),
            Some(zmq::KeyError::Length),
            "{text:?}"
        );
    }
}
