//! The deterministic in-memory state machine.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use strata_wal::Lsn;

use crate::command::{Command, Mutation};

/// The result of applying one command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Applied {
    /// The command took effect.
    Ok,
    /// A compare-and-swap found a different current value and did nothing.
    CasMismatch { current: Option<Bytes> },
}

/// An ordered key-value map plus the LSN of the last command applied to it.
///
/// `apply` is a pure function of `(self, lsn, command)`: no clocks, no
/// randomness, no I/O. That is what makes replaying the log reproduce exactly
/// the state that existed before a crash.
#[derive(Debug, Default, Clone)]
pub(crate) struct StateMachine {
    map: BTreeMap<Bytes, Bytes>,
    applied_lsn: Lsn,
    /// Sum of key and value lengths; a cheap memory-usage estimate.
    data_bytes: usize,
}

impl StateMachine {
    pub(crate) fn from_snapshot(applied_lsn: Lsn, map: BTreeMap<Bytes, Bytes>) -> Self {
        let data_bytes = map.iter().map(|(k, v)| k.len() + v.len()).sum();
        StateMachine {
            map,
            applied_lsn,
            data_bytes,
        }
    }

    /// Applies `cmd`, which must carry the LSN immediately following
    /// [`applied_lsn`](Self::applied_lsn).
    pub(crate) fn apply(&mut self, lsn: Lsn, cmd: &Command) -> Applied {
        assert_eq!(
            lsn,
            self.applied_lsn.next(),
            "commands must be applied in LSN order without gaps"
        );
        self.applied_lsn = lsn;
        match cmd {
            Command::Write(mutations) => {
                for m in mutations {
                    self.mutate(m);
                }
                Applied::Ok
            }
            Command::CompareAndSwap { key, expected, new } => {
                let current = self.map.get(key);
                if current != expected.as_ref() {
                    return Applied::CasMismatch {
                        current: current.cloned(),
                    };
                }
                match new {
                    Some(value) => self.insert(key.clone(), value.clone()),
                    None => self.remove(key),
                }
                Applied::Ok
            }
        }
    }

    fn mutate(&mut self, m: &Mutation) {
        match m {
            Mutation::Put { key, value } => self.insert(key.clone(), value.clone()),
            Mutation::Delete { key } => self.remove(key),
        }
    }

    fn insert(&mut self, key: Bytes, value: Bytes) {
        let added = key.len() + value.len();
        if let Some(old) = self.map.insert(key.clone(), value) {
            self.data_bytes -= key.len() + old.len();
        }
        self.data_bytes += added;
    }

    fn remove(&mut self, key: &[u8]) {
        if let Some((k, v)) = self.map.remove_entry(key) {
            self.data_bytes -= k.len() + v.len();
        }
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.map.get(key).cloned()
    }

    /// Returns up to `limit` entries whose keys start with `prefix`, in key
    /// order.
    pub(crate) fn scan_prefix(&self, prefix: &[u8], limit: usize) -> Vec<(Bytes, Bytes)> {
        self.map
            .range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(k, _)| k.starts_with(prefix))
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub(crate) fn applied_lsn(&self) -> Lsn {
        self.applied_lsn
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    pub(crate) fn data_bytes(&self) -> usize {
        self.data_bytes
    }

    /// A point-in-time copy for checkpointing. `Bytes` clones are reference
    /// counted, so this copies the tree structure but not the data.
    pub(crate) fn map_snapshot(&self) -> BTreeMap<Bytes, Bytes> {
        self.map.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn put(k: &str, v: &str) -> Command {
        Command::Write(vec![Mutation::Put {
            key: b(k),
            value: b(v),
        }])
    }

    #[test]
    fn applies_in_order_and_tracks_size() {
        let mut sm = StateMachine::default();
        assert_eq!(sm.apply(Lsn::new(1), &put("a", "111")), Applied::Ok);
        assert_eq!(sm.apply(Lsn::new(2), &put("a", "1")), Applied::Ok);
        assert_eq!(sm.data_bytes(), 2);
        sm.apply(
            Lsn::new(3),
            &Command::Write(vec![Mutation::Delete { key: b("a") }]),
        );
        assert_eq!(sm.data_bytes(), 0);
        assert_eq!(sm.applied_lsn(), Lsn::new(3));
    }

    #[test]
    #[should_panic(expected = "without gaps")]
    fn rejects_gaps() {
        let mut sm = StateMachine::default();
        sm.apply(Lsn::new(2), &put("a", "b"));
    }

    #[test]
    fn cas_semantics() {
        let mut sm = StateMachine::default();
        let cas = |expected: Option<&str>, new: Option<&str>| Command::CompareAndSwap {
            key: b("k"),
            expected: expected.map(b),
            new: new.map(b),
        };
        // Create-if-absent succeeds once.
        assert_eq!(sm.apply(Lsn::new(1), &cas(None, Some("v1"))), Applied::Ok);
        assert_eq!(
            sm.apply(Lsn::new(2), &cas(None, Some("v2"))),
            Applied::CasMismatch {
                current: Some(b("v1"))
            }
        );
        // Swap with the right expectation.
        assert_eq!(
            sm.apply(Lsn::new(3), &cas(Some("v1"), Some("v2"))),
            Applied::Ok
        );
        // Conditional delete.
        assert_eq!(sm.apply(Lsn::new(4), &cas(Some("v2"), None)), Applied::Ok);
        assert_eq!(sm.get(b"k"), None);
        // A failed CAS still consumes its LSN.
        assert_eq!(sm.applied_lsn(), Lsn::new(4));
    }

    #[test]
    fn scan_prefix_respects_bounds_and_limit() {
        let mut sm = StateMachine::default();
        for (i, k) in ["a", "ab", "abc", "abd", "b"].iter().enumerate() {
            sm.apply(Lsn::new(i as u64 + 1), &put(k, "x"));
        }
        let keys = |v: Vec<(Bytes, Bytes)>| v.into_iter().map(|(k, _)| k).collect::<Vec<_>>();
        assert_eq!(
            keys(sm.scan_prefix(b"ab", 10)),
            vec![b("ab"), b("abc"), b("abd")]
        );
        assert_eq!(keys(sm.scan_prefix(b"ab", 2)), vec![b("ab"), b("abc")]);
        assert_eq!(keys(sm.scan_prefix(b"", 10)).len(), 5);
        assert!(sm.scan_prefix(b"z", 10).is_empty());
    }
}
