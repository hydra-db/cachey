//! One read/write lock per object, so a read served from the cache never spans a write of the
//! same object. Reads share it; a write holds it alone. Waiting writes go first, so a stream
//! of reads cannot hold a write back forever.

use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

use crate::types::{ObjectKey, ReplicaName};

type Object = (ReplicaName, ObjectKey);

#[derive(Debug, Default)]
pub(super) struct ObjectLocks(DashMap<Object, Arc<RwLock<()>>>);

/// Holds an object's lock until dropped. The lock is forgotten once nothing holds or waits for it.
pub(super) struct ObjectGuard<G> {
    held: Option<G>,
    locks: Arc<ObjectLocks>,
    object: Object,
}

impl ObjectLocks {
    pub(super) async fn read(
        self: &Arc<Self>,
        bucket: ReplicaName,
        key: ObjectKey,
    ) -> ObjectGuard<OwnedRwLockReadGuard<()>> {
        self.lock((bucket, key), RwLock::read_owned).await
    }

    pub(super) async fn write(
        self: &Arc<Self>,
        bucket: ReplicaName,
        key: ObjectKey,
    ) -> ObjectGuard<OwnedRwLockWriteGuard<()>> {
        self.lock((bucket, key), RwLock::write_owned).await
    }

    async fn lock<G, F>(
        self: &Arc<Self>,
        object: Object,
        acquire: impl FnOnce(Arc<RwLock<()>>) -> F,
    ) -> ObjectGuard<G>
    where
        F: Future<Output = G>,
    {
        // Created before the wait, so a caller that gives up waiting still forgets an unused lock.
        let mut guard = ObjectGuard {
            held: None,
            locks: Arc::clone(self),
            object,
        };
        let lock = Arc::clone(&self.0.entry(guard.object.clone()).or_default());
        guard.held = Some(acquire(lock).await);
        guard
    }
}

impl<G> Drop for ObjectGuard<G> {
    fn drop(&mut self) {
        self.held = None;
        self.locks
            .0
            .remove_if(&self.object, |_, lock| Arc::strong_count(lock) == 1);
    }
}

#[cfg(test)]
mod tests {
    use std::{pin::pin, sync::Arc};

    use futures::FutureExt;

    use super::ObjectLocks;
    use crate::types::{ObjectKey, ReplicaName};

    fn object(key: &str) -> (ReplicaName, ObjectKey) {
        (
            ReplicaName::new("bucket").unwrap(),
            ObjectKey::new(key).unwrap(),
        )
    }

    #[tokio::test]
    async fn reads_share_and_a_write_waits_for_them() {
        let locks = Arc::new(ObjectLocks::default());
        let (bucket, key) = object("a");
        let first = locks.read(bucket.clone(), key.clone()).await;
        let second = locks.read(bucket.clone(), key.clone()).await;
        let mut write = pin!(locks.write(bucket, key));
        assert!(write.as_mut().now_or_never().is_none());
        drop(first);
        assert!(write.as_mut().now_or_never().is_none());
        drop(second);
        assert!(write.now_or_never().is_some());
    }

    #[tokio::test]
    async fn a_read_waits_for_a_write() {
        let locks = Arc::new(ObjectLocks::default());
        let (bucket, key) = object("a");
        let write = locks.write(bucket.clone(), key.clone()).await;
        let mut read = pin!(locks.read(bucket, key));
        assert!(read.as_mut().now_or_never().is_none());
        drop(write);
        assert!(read.now_or_never().is_some());
    }

    #[tokio::test]
    async fn a_waiting_write_goes_before_later_reads() {
        let locks = Arc::new(ObjectLocks::default());
        let (bucket, key) = object("a");
        let first = locks.read(bucket.clone(), key.clone()).await;
        let mut write = pin!(locks.write(bucket.clone(), key.clone()));
        assert!(write.as_mut().now_or_never().is_none());
        let mut later = pin!(locks.read(bucket, key));
        assert!(later.as_mut().now_or_never().is_none());
        drop(first);
        let write = write.now_or_never().expect("write goes first");
        assert!(later.as_mut().now_or_never().is_none());
        drop(write);
        assert!(later.now_or_never().is_some());
    }

    #[tokio::test]
    async fn objects_lock_independently() {
        let locks = Arc::new(ObjectLocks::default());
        let (bucket, a) = object("a");
        let (_, b) = object("b");
        let _write_a = locks.write(bucket.clone(), a).await;
        assert!(locks.write(bucket, b).now_or_never().is_some());
    }

    #[tokio::test]
    async fn unused_locks_are_forgotten() {
        let locks = Arc::new(ObjectLocks::default());
        let (bucket, key) = object("a");
        let read = locks.read(bucket.clone(), key.clone()).await;
        let mut write = Box::pin(locks.write(bucket.clone(), key.clone()));
        assert!(write.as_mut().now_or_never().is_none());
        // A writer that gives up waiting.
        drop(write);
        assert_eq!(locks.0.len(), 1);
        drop(read);
        assert!(locks.0.is_empty());

        let read = locks.read(bucket.clone(), key.clone()).await;
        let mut write = Box::pin(locks.write(bucket, key));
        assert!(write.as_mut().now_or_never().is_none());
        drop(read);
        // The lock is free but still promised to the waiting writer, which then gives up.
        drop(write);
        assert!(locks.0.is_empty());
    }
}
