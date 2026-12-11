//! Atomic multi-key write batches.

use bytes::Bytes;

use crate::command::Mutation;

/// A set of mutations applied atomically by [`Engine::write`](crate::Engine::write).
///
/// Mutations are applied in insertion order, so a later `put` or `delete` of
/// the same key wins. The whole batch is logged as one WAL record: after a
/// crash, either every mutation is present or none is.
///
/// ```
/// use strata_engine::WriteBatch;
///
/// let batch = WriteBatch::new()
///     .put("account/alice", "90")
///     .put("account/bob", "110")
///     .delete("pending/tx-17");
/// assert_eq!(batch.len(), 3);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteBatch {
    mutations: Vec<Mutation>,
}

impl WriteBatch {
    /// Creates an empty batch.
    #[must_use]
    pub fn new() -> Self {
        WriteBatch::default()
    }

    /// Adds a put. Builder-style.
    #[must_use]
    pub fn put(mut self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Self {
        self.push_put(key, value);
        self
    }

    /// Adds a delete. Builder-style.
    #[must_use]
    pub fn delete(mut self, key: impl Into<Bytes>) -> Self {
        self.push_delete(key);
        self
    }

    /// Adds a put to an existing batch.
    pub fn push_put(&mut self, key: impl Into<Bytes>, value: impl Into<Bytes>) {
        self.mutations.push(Mutation::Put {
            key: key.into(),
            value: value.into(),
        });
    }

    /// Adds a delete to an existing batch.
    pub fn push_delete(&mut self, key: impl Into<Bytes>) {
        self.mutations.push(Mutation::Delete { key: key.into() });
    }

    /// Number of mutations in the batch.
    #[must_use]
    pub fn len(&self) -> usize {
        self.mutations.len()
    }

    /// Returns `true` if the batch has no mutations.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.mutations.is_empty()
    }

    /// The mutations, in application order.
    #[must_use]
    pub fn mutations(&self) -> &[Mutation] {
        &self.mutations
    }

    pub(crate) fn into_mutations(self) -> Vec<Mutation> {
        self.mutations
    }
}

impl FromIterator<Mutation> for WriteBatch {
    fn from_iter<I: IntoIterator<Item = Mutation>>(iter: I) -> Self {
        WriteBatch {
            mutations: iter.into_iter().collect(),
        }
    }
}

impl Extend<Mutation> for WriteBatch {
    fn extend<I: IntoIterator<Item = Mutation>>(&mut self, iter: I) {
        self.mutations.extend(iter);
    }
}
