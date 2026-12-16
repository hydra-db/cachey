//! Objects whose last write through Cachey ended without a clear answer from S3, such as a
//! timeout or a dropped connection. S3 may still apply such a write after Cachey has answered,
//! so reads of these objects skip the cache for a while: they go to S3 and cache nothing.
//!
//! Every object counts as uncertain for the same time after a start, because the last run may
//! have stopped with writes still in flight.

use std::time::Duration;

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::time::Instant;

use crate::types::{ObjectKey, ReplicaName};

type Object = (ReplicaName, ObjectKey);

#[derive(Debug)]
pub(super) struct Uncertain {
    /// Until when every object is uncertain.
    starting_until: Instant,
    window: Duration,
    objects: DashMap<Object, Instant>,
    /// When `mark` last dropped the expired objects.
    pruned_at: Mutex<Instant>,
}

impl Uncertain {
    /// `window` is how long S3 is given to finish a write Cachey stopped waiting for.
    pub(super) fn new(window: Duration) -> Self {
        Self {
            starting_until: Instant::now() + window,
            window,
            objects: DashMap::new(),
            pruned_at: Mutex::new(Instant::now()),
        }
    }

    pub(super) fn mark(&self, object: Object) {
        let now = Instant::now();
        self.objects.insert(object, now + self.window);
        // `contains` forgets an expired object only when it is read again. Dropping every expired
        // one here, at most once a window, keeps only the marks of the last two windows.
        let mut pruned_at = self.pruned_at.lock();
        if now >= *pruned_at + self.window {
            *pruned_at = now;
            drop(pruned_at);
            self.objects.retain(|_, until| *until > now);
        }
    }

    pub(super) fn contains(&self, object: &Object) -> bool {
        let now = Instant::now();
        if now < self.starting_until {
            return true;
        }
        self.objects.remove_if(object, |_, until| *until <= now);
        self.objects.contains_key(object)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(key: &str) -> Object {
        (
            ReplicaName::new("bucket").unwrap(),
            ObjectKey::new(key).unwrap(),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn every_object_is_uncertain_while_starting() {
        let uncertain = Uncertain::new(Duration::from_mins(1));
        assert!(uncertain.contains(&object("a")));
        tokio::time::advance(Duration::from_mins(1)).await;
        assert!(!uncertain.contains(&object("a")));
    }

    #[tokio::test(start_paused = true)]
    async fn a_marked_object_is_uncertain_for_the_window() {
        let uncertain = Uncertain::new(Duration::from_mins(1));
        tokio::time::advance(Duration::from_mins(1)).await;
        uncertain.mark(object("a"));
        assert!(uncertain.contains(&object("a")));
        assert!(!uncertain.contains(&object("b")));
        tokio::time::advance(Duration::from_secs(59)).await;
        assert!(uncertain.contains(&object("a")));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!uncertain.contains(&object("a")));
        assert!(uncertain.objects.is_empty(), "expired marks are forgotten");
    }

    #[tokio::test(start_paused = true)]
    async fn expired_marks_are_dropped_without_a_read() {
        let uncertain = Uncertain::new(Duration::from_mins(1));
        tokio::time::advance(Duration::from_mins(1)).await;
        for i in 0..1000 {
            uncertain.mark(object(&format!("never-read-{i}")));
        }
        tokio::time::advance(Duration::from_secs(30)).await;
        uncertain.mark(object("recent"));
        assert_eq!(uncertain.objects.len(), 1001, "nothing has expired yet");

        tokio::time::advance(Duration::from_secs(30)).await;
        uncertain.mark(object("new"));
        assert_eq!(
            uncertain.objects.len(),
            2,
            "the never-read marks are gone without a read"
        );
        assert!(uncertain.contains(&object("recent")), "a live mark is kept");
        assert!(uncertain.contains(&object("new")));
        assert!(!uncertain.contains(&object("never-read-0")));
    }

    #[tokio::test(start_paused = true)]
    async fn no_window_means_nothing_is_uncertain() {
        let uncertain = Uncertain::new(Duration::ZERO);
        uncertain.mark(object("a"));
        assert!(!uncertain.contains(&object("a")));
    }
}
