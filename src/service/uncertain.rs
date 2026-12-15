//! Objects whose last write through Cachey ended without a clear answer from S3, such as a
//! timeout or a dropped connection. S3 may still apply such a write after Cachey has answered,
//! so reads of these objects skip the cache for a while: they go to S3 and cache nothing.
//!
//! Every object counts as uncertain for the same time after a start, because the last run may
//! have stopped with writes still in flight.

use std::time::Duration;

use dashmap::DashMap;
use tokio::time::Instant;

use crate::types::{ObjectKey, ReplicaName};

type Object = (ReplicaName, ObjectKey);

#[derive(Debug)]
pub(super) struct Uncertain {
    /// Until when every object is uncertain.
    starting_until: Instant,
    window: Duration,
    objects: DashMap<Object, Instant>,
}

impl Uncertain {
    /// `window` is how long S3 is given to finish a write Cachey stopped waiting for.
    pub(super) fn new(window: Duration) -> Self {
        Self {
            starting_until: Instant::now() + window,
            window,
            objects: DashMap::new(),
        }
    }

    pub(super) fn mark(&self, object: Object) {
        self.objects.insert(object, Instant::now() + self.window);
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
    async fn no_window_means_nothing_is_uncertain() {
        let uncertain = Uncertain::new(Duration::ZERO);
        uncertain.mark(object("a"));
        assert!(!uncertain.contains(&object("a")));
    }
}
