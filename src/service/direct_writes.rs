//! The table of objects that services wrote straight to S3 because they could not reach Cachey.
//! Such a write passes Cachey by, so Cachey would go on serving its copy from before it. Before
//! the write, the service saves a row naming the object, waits three seconds, then writes to S3
//! with a 30-second limit (`platform/s3compat` in hydradb-application).
//!
//! Cachey reads the whole table every [`CHECK_EVERY`] and handles each row like a write S3 gave no
//! clear answer to: reads of the object skip the cache for the settle window (a minute) and its
//! cached copy is dropped. Then it deletes the row. Reads use the cache only until [`FRESH_FOR`]
//! after the start of the last complete check. So three seconds after saving its row, the service
//! knows Cachey has either seen the row or stopped using its cache, and its write lands within the
//! minute the object is skipped.

use std::time::Duration;

use aws_sdk_dynamodb::{
    config::timeout::TimeoutConfig,
    error::DisplayErrorContext,
    types::{AttributeValue, DeleteRequest, WriteRequest},
};
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{info, warn};

use super::{metrics, s3_api::S3Api};
use crate::types::{ObjectKey, ReplicaName};

/// How often Cachey reads the table.
const CHECK_EVERY: Duration = Duration::from_secs(1);

/// How long after the start of a complete check reads may use the cache. Less than the three
/// seconds a service waits between saving its row and writing to S3.
const FRESH_FOR: Duration = Duration::from_secs(2);

/// The longest one call to the table may take, retries included. A call that hangs fails its
/// check instead of stopping every later one.
const CALL_TIMEOUT: Duration = Duration::from_secs(5);

/// The table's key: the bucket, a slash, then the object's key.
const OBJECT: &str = "object";

/// The most rows one `BatchWriteItem` deletes.
const DELETE_BATCH: usize = 25;

type Object = (ReplicaName, ObjectKey);

/// The table of direct writes, which Cachey watches when it is set.
#[derive(Debug, Clone)]
pub struct DirectWrites {
    client: aws_sdk_dynamodb::Client,
    table: String,
}

impl DirectWrites {
    /// Watches `table` with a client built from `config`, whose calls time out after
    /// [`CALL_TIMEOUT`].
    pub fn new(config: &aws_config::SdkConfig, table: impl Into<String>) -> Self {
        let timeouts = config
            .timeout_config()
            .map_or_else(TimeoutConfig::builder, TimeoutConfig::to_builder)
            .operation_timeout(CALL_TIMEOUT)
            .build();
        let config = aws_sdk_dynamodb::config::Builder::from(config)
            .timeout_config(timeouts)
            .build();
        Self {
            client: aws_sdk_dynamodb::Client::from_conf(config),
            table: table.into(),
        }
    }

    /// Checks the table every [`CHECK_EVERY`] for as long as Cachey runs.
    pub(super) async fn watch(self, api: S3Api) {
        info!(table = %self.table, "watching the table of direct writes");
        let mut ticks = tokio::time::interval(CHECK_EVERY);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            let started = Instant::now();
            match self.check(&api).await {
                Ok(()) => api.uncertain().checked(started + FRESH_FOR),
                Err(err) => {
                    metrics::s3_event("direct_writes_unread");
                    let err = DisplayErrorContext(&err);
                    warn!(table = %self.table, %err, "could not read the table of direct writes");
                }
            }
        }
    }

    /// Handles every row in the table, then deletes it.
    async fn check(&self, api: &S3Api) -> Result<(), aws_sdk_dynamodb::Error> {
        let mut pages = self
            .client
            .scan()
            .table_name(&self.table)
            .consistent_read(true)
            .into_paginator()
            .send();
        while let Some(page) = pages.next().await {
            let page = page?;
            let mut handled = Vec::new();
            for row in page.items() {
                let Some(AttributeValue::S(name)) = row.get(OBJECT) else {
                    continue;
                };
                let object = parse(name);
                if let Some((bucket, key)) = &object {
                    metrics::s3_event("direct_write");
                    api.forget(bucket.clone(), key.clone()).await;
                } else {
                    // Cachey refuses to read such an object, so it has no copy of it.
                    warn!(object = %name, "a direct write names an object Cachey cannot read");
                }
                handled.push((name.clone(), object));
            }
            self.delete(&handled).await;
            // The delete also removes a row saved again for the same object after this check read
            // it. That row's write may land up to half a minute after it was saved, so the window
            // `forget` started is restarted now, once the row is gone.
            for object in handled.into_iter().filter_map(|(_, object)| object) {
                api.uncertain().mark(object);
            }
        }
        Ok(())
    }

    /// Deletes the rows of `handled`. A row left behind is handled again on the next check, which
    /// is harmless, so a failed delete is only logged.
    async fn delete(&self, handled: &[(String, Option<Object>)]) {
        for batch in handled.chunks(DELETE_BATCH) {
            let requests = batch.iter().map(|(name, _)| delete_request(name)).collect();
            let result = self
                .client
                .batch_write_item()
                .request_items(&self.table, requests)
                .send()
                .await;
            if let Err(err) = result {
                let err = DisplayErrorContext(&err);
                warn!(table = %self.table, %err, "could not delete handled direct writes");
            }
        }
    }
}

/// The bucket and key of `name`, written as the bucket, a slash, then the key.
fn parse(name: &str) -> Option<Object> {
    let (bucket, key) = name.split_once('/')?;
    Some((ReplicaName::new(bucket).ok()?, ObjectKey::new(key).ok()?))
}

fn delete_request(name: &str) -> WriteRequest {
    let delete = DeleteRequest::builder()
        .key(OBJECT, AttributeValue::S(name.to_owned()))
        .build()
        .expect("the key is set");
    WriteRequest::builder().delete_request(delete).build()
}

#[cfg(test)]
mod tests {
    use aws_sdk_dynamodb::config::{
        BehaviorVersion, Credentials, Region, SharedCredentialsProvider,
    };

    use super::*;

    #[tokio::test]
    async fn a_call_the_table_never_answers_fails_in_time() {
        // Takes connections and never answers them.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = aws_config::SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
            .endpoint_url(format!("http://{}", silent.local_addr().unwrap()))
            .region(Region::new("us-east-1"))
            .build();
        let direct_writes = DirectWrites::new(&config, "t");
        let scan = direct_writes.client.scan().table_name("t").send();
        let answer = tokio::time::timeout(CALL_TIMEOUT + Duration::from_secs(2), scan).await;
        assert!(answer.expect("the call outlived its timeout").is_err());
    }

    #[test]
    fn a_row_names_its_bucket_then_its_key() {
        let (bucket, key) = parse("hydradb-ingestion-free/acme/t1/report.pdf").unwrap();
        assert_eq!(&*bucket, "hydradb-ingestion-free");
        assert_eq!(&*key, "acme/t1/report.pdf");
        assert!(parse("no-key").is_none());
        assert!(parse("bucket/").is_none(), "an empty key names no object");
    }
}
