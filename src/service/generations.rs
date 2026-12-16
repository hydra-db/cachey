use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;

use crate::types::{ObjectKey, ReplicaName};

/// Rows the table keeps before it starts over, about 200 MB.
const MAX_OBJECTS: usize = 1_000_000;

/// Each write through Cachey gives its object a generation that no earlier write used, and reads
/// cache pages under the generation current when they start. Pages cached before a write,
/// including ones a fill that started earlier adds afterwards, are never read again.
///
/// Objects with no row read at the floor. When the table is full, the floor rises past every
/// generation handed out so far and the rows it covers are dropped, so each of those objects
/// misses the cache once. That costs reads, never correctness.
///
/// Generations are not persisted, so the cache must start empty after a restart.
#[derive(Debug)]
pub(crate) struct Generations {
    last: AtomicU64,
    floor: AtomicU64,
    max_objects: usize,
    objects: DashMap<(ReplicaName, ObjectKey), u64>,
}

impl Default for Generations {
    fn default() -> Self {
        Self::with_max_objects(MAX_OBJECTS)
    }
}

impl Generations {
    fn with_max_objects(max_objects: usize) -> Self {
        Self {
            last: AtomicU64::new(0),
            floor: AtomicU64::new(0),
            max_objects,
            objects: DashMap::new(),
        }
    }

    pub(crate) fn get(&self, bucket: &ReplicaName, object: &ObjectKey) -> u64 {
        self.objects
            .get(&(bucket.clone(), object.clone()))
            .map_or_else(
                || self.floor.load(Ordering::SeqCst),
                |generation| *generation,
            )
    }

    pub(crate) fn advance(&self, bucket: ReplicaName, object: ObjectKey) {
        if self.objects.len() >= self.max_objects {
            self.start_over();
        }
        // Drawing the next number under the entry's lock keeps each object's generation rising.
        let mut generation = self.objects.entry((bucket, object)).or_default();
        *generation = self.last.fetch_add(1, Ordering::SeqCst) + 1;
    }

    /// Raises the floor first, so an object whose row is dropped reads at a generation no page was
    /// cached under. Rows written after that keep generations above the floor and stay.
    fn start_over(&self) {
        let floor = self.last.fetch_add(1, Ordering::SeqCst) + 1;
        self.floor.fetch_max(floor, Ordering::SeqCst);
        self.objects.retain(|_, generation| *generation > floor);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str) -> (ReplicaName, ObjectKey) {
        (
            ReplicaName::new("bucket").unwrap(),
            ObjectKey::new(name).unwrap(),
        )
    }

    #[test]
    fn a_write_moves_only_its_object() {
        let generations = Generations::default();
        let (bucket, a) = key("a");
        let (_, b) = key("b");
        assert_eq!(generations.get(&bucket, &a), 0);
        generations.advance(bucket.clone(), a.clone());
        assert_eq!(generations.get(&bucket, &a), 1);
        assert_eq!(generations.get(&bucket, &b), 0);
    }

    #[test]
    fn a_full_table_starts_over_without_reusing_a_generation() {
        let generations = Generations::with_max_objects(2);
        let (bucket, a) = key("a");
        let (_, b) = key("b");
        let (_, c) = key("c");
        let (_, untouched) = key("untouched");
        generations.advance(bucket.clone(), a.clone());
        generations.advance(bucket.clone(), b.clone());
        let seen = [
            generations.get(&bucket, &a),
            generations.get(&bucket, &b),
            generations.get(&bucket, &untouched),
        ];

        generations.advance(bucket.clone(), c.clone());

        assert_eq!(generations.objects.len(), 1, "only the new row is kept");
        for object in [&a, &b, &untouched] {
            let now = generations.get(&bucket, object);
            assert!(
                !seen.contains(&now),
                "{object} reads at {now}, a generation pages may be cached under"
            );
        }
        assert!(generations.get(&bucket, &c) > generations.get(&bucket, &a));
    }
}
