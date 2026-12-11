//! Log sequence numbers.

use std::fmt;

/// A log sequence number: the position of a record in the log.
///
/// LSNs are dense and strictly increasing. The first record ever written to a
/// fresh log receives [`Lsn::FIRST`] (unless
/// [`WalOptions::initial_lsn`](crate::WalOptions::initial_lsn) says
/// otherwise), and every subsequent record receives the previous LSN plus
/// one. [`Lsn::ZERO`] is reserved to mean "no record" and is never assigned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Lsn(u64);

impl Lsn {
    /// The sentinel "no record" LSN. Never assigned to a record.
    pub const ZERO: Lsn = Lsn(0);
    /// The LSN assigned to the first record of a fresh log.
    pub const FIRST: Lsn = Lsn(1);

    /// Wraps a raw LSN value.
    #[must_use]
    pub const fn new(raw: u64) -> Self {
        Lsn(raw)
    }

    /// Returns the raw integer value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the LSN immediately after this one.
    ///
    /// # Panics
    ///
    /// Panics if the LSN space is exhausted (after `u64::MAX` records), which
    /// is unreachable in practice.
    #[must_use]
    pub fn next(self) -> Self {
        Lsn(self.0.checked_add(1).expect("LSN space exhausted"))
    }

    /// Returns the LSN immediately before this one, or `None` for
    /// [`Lsn::ZERO`].
    #[must_use]
    pub fn prev(self) -> Option<Self> {
        self.0.checked_sub(1).map(Lsn)
    }

    /// Returns `true` if this is the [`Lsn::ZERO`] sentinel.
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<u64> for Lsn {
    fn from(raw: u64) -> Self {
        Lsn(raw)
    }
}

impl From<Lsn> for u64 {
    fn from(lsn: Lsn) -> Self {
        lsn.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_and_prev_are_inverse() {
        let l = Lsn::new(41);
        assert_eq!(l.next().prev(), Some(l));
        assert_eq!(Lsn::ZERO.prev(), None);
        assert!(Lsn::ZERO.is_zero());
        assert!(!Lsn::FIRST.is_zero());
    }

    #[test]
    fn ordering_follows_raw_value() {
        assert!(Lsn::new(3) < Lsn::new(4));
        assert_eq!(u64::from(Lsn::from(9)), 9);
        assert_eq!(Lsn::new(7).to_string(), "7");
    }
}
