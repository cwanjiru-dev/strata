//! Property tests: every request and response survives encode → parse, and
//! the parsers never panic on arbitrary input.

#![allow(clippy::unwrap_used)]

use bytes::Bytes;
use proptest::prelude::*;
use strata_proto::{ErrorCode, Request, Response};

fn bytes() -> impl Strategy<Value = Bytes> {
    prop::collection::vec(any::<u8>(), 0..24).prop_map(Bytes::from)
}

fn request() -> impl Strategy<Value = Request> {
    prop_oneof![
        Just(Request::Ping),
        bytes().prop_map(|key| Request::Get { key }),
        (bytes(), bytes()).prop_map(|(key, value)| Request::Set { key, value }),
        bytes().prop_map(|key| Request::Del { key }),
        (
            bytes(),
            prop::option::of(bytes()),
            prop::option::of(bytes())
        )
            .prop_map(|(key, expected, new)| Request::Cas { key, expected, new }),
        (bytes(), 0usize..10_000).prop_map(|(prefix, limit)| Request::Scan { prefix, limit }),
        Just(Request::Sync),
        Just(Request::Checkpoint),
        Just(Request::Stats),
        Just(Request::Quit),
    ]
}

fn response() -> impl Strategy<Value = Response> {
    let code = prop_oneof![
        Just(ErrorCode::Proto),
        Just(ErrorCode::Invalid),
        Just(ErrorCode::Unavailable),
        Just(ErrorCode::Storage),
    ];
    prop_oneof![
        Just(Response::Pong),
        Just(Response::Nil),
        Just(Response::Bye),
        any::<u64>().prop_map(Response::Ok),
        any::<u64>().prop_map(Response::Durable),
        bytes().prop_map(Response::Value),
        (any::<u64>(), prop::option::of(bytes()))
            .prop_map(|(lsn, current)| Response::CasFailed { lsn, current }),
        prop::collection::vec((bytes(), bytes()), 0..6).prop_map(Response::Entries),
        (any::<u64>(), any::<u64>(), any::<u64>()).prop_map(|(lsn, entries, bytes)| {
            Response::Checkpoint {
                lsn,
                entries,
                bytes,
            }
        }),
        prop::collection::vec(("[a-z_]{1,12}", any::<u64>()), 0..6).prop_map(Response::Stats),
        (code, ".{0,40}").prop_map(|(code, message)| Response::Error { code, message }),
    ]
}

proptest! {
    #[test]
    fn request_roundtrip(req in request()) {
        let line = req.encode();
        prop_assert!(!line.contains(&b'\n'));
        prop_assert_eq!(Request::parse(&line), Ok(req));
    }

    #[test]
    fn response_roundtrip(resp in response()) {
        let line = resp.encode();
        prop_assert!(line.iter().all(|b| (0x20..=0x7e).contains(b)));
        prop_assert_eq!(Response::parse(&line), Ok(resp));
    }

    #[test]
    fn parsers_never_panic(line in prop::collection::vec(any::<u8>(), 0..128)) {
        let _ = Request::parse(&line);
        let _ = Response::parse(&line);
    }
}
