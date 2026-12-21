//! Cachey's S3 API. `GetObject` is served from the cache. Reads that only list or describe
//! buckets and objects, and the multipart steps that change no object yet, go to S3 as they are.
//! Every call that changes an object (`PutObject`, `DeleteObject`, `DeleteObjects`, `CopyObject`
//! and `CompleteMultipartUpload`) is forwarded to S3 and then advances the generation of each
//! object it names, unless S3 refused it with a client error, which changes nothing. A lock per
//! object keeps a read from the cache and a write of the same object apart. Every other S3
//! operation is refused, so no other change reaches S3 through Cachey.

use std::{
    num::NonZeroUsize,
    ops::Range,
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, SystemTime},
};

use axum::{
    error_handling::HandleError,
    http::{HeaderMap, StatusCode, header::USER_AGENT},
};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use s3s::{
    S3, S3Error, S3Request, S3Response, S3Result,
    auth::SimpleAuth,
    dto::{
        AbortMultipartUploadInput, AbortMultipartUploadOutput, CompleteMultipartUploadInput,
        CompleteMultipartUploadOutput, CopyObjectInput, CopyObjectOutput,
        CreateMultipartUploadInput, CreateMultipartUploadOutput, DeleteObjectInput,
        DeleteObjectOutput, DeleteObjectsInput, DeleteObjectsOutput, ETag, GetObjectInput,
        GetObjectOutput, HeadBucketInput, HeadBucketOutput, HeadObjectInput, HeadObjectOutput,
        ListBucketsInput, ListBucketsOutput, ListMultipartUploadsInput, ListMultipartUploadsOutput,
        ListObjectsInput, ListObjectsOutput, ListObjectsV2Input, ListObjectsV2Output,
        ListPartsInput, ListPartsOutput, PutObjectInput, PutObjectOutput, Range as ByteRange,
        ServerSideEncryption, StreamingBlob, Timestamp, UploadPartCopyInput, UploadPartCopyOutput,
        UploadPartInput, UploadPartOutput,
    },
    s3_error,
    service::S3ServiceBuilder,
};
use tokio::time::Instant;
use tracing::{debug, warn};

use super::{
    CacheyService, Chunk, FetchRequest, MAX_RANGE_END, PAGE_SIZE, ServiceError, locks::ObjectLocks,
    metrics, uncertain::Uncertain,
};
use crate::{
    object_store::DownloadError,
    types::{ObjectKey, ObjectKind, ReplicaList, ReplicaName},
};

/// Pages fetched ahead of the one being sent, as `/fetch` does.
const READ_AHEAD: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// How long a write waits for reads of its objects before it goes ahead without their locks. A
/// read still running then gets its later pages from the new version, and the `ETag` check ends
/// it, so it never returns a mix of two versions.
const WRITE_WAIT: Duration = Duration::from_secs(10);

/// The app IDs counted by name. Any other counts as `other`, so the caller label keeps a few
/// values whatever clients send.
const CALLERS: [&str; 2] = ["api", "ingestion"];

/// Serves `api` on every path `router` does not route.
pub(super) fn add_to(router: axum::Router, api: S3Api, auth: SimpleAuth) -> axum::Router {
    let mut builder = S3ServiceBuilder::new(api);
    builder.set_auth(auth);
    router.fallback_service(HandleError::new(builder.build(), internal_error))
}

async fn internal_error(err: s3s::HttpError) -> StatusCode {
    warn!(%err, "S3 request failed");
    StatusCode::INTERNAL_SERVER_ERROR
}

#[derive(Clone)]
pub(super) struct S3Api {
    service: CacheyService,
    proxy: Arc<s3s_aws::Proxy>,
    locks: Arc<ObjectLocks>,
    uncertain: Arc<Uncertain>,
}

impl S3Api {
    /// `settle` is how long reads of an object skip the cache after a write S3 gave no clear
    /// answer to, and how long every read skips it after a start.
    pub(super) fn new(service: CacheyService, s3: aws_sdk_s3::Client, settle: Duration) -> Self {
        Self {
            service,
            proxy: Arc::new(s3s_aws::Proxy::builder(s3).build()),
            locks: Arc::default(),
            uncertain: Arc::new(Uncertain::new(settle)),
        }
    }

    /// The same API with another `settle`, counted from now.
    #[cfg(test)]
    pub(super) fn with_settle(api: Self, settle: Duration) -> Self {
        Self {
            uncertain: Arc::new(Uncertain::new(settle)),
            ..api
        }
    }

    pub(super) fn uncertain(&self) -> &Uncertain {
        &self.uncertain
    }

    /// Handles `object` like a write S3 gave no clear answer to, for a client that wrote it
    /// straight to S3 (see `direct_writes`): waits for its reads as a write does, then reads of it
    /// skip the cache for the settle window and its cached copy is dropped.
    pub(super) async fn forget(&self, bucket: ReplicaName, key: ObjectKey) {
        let lock = self.locks.write(bucket.clone(), key.clone());
        let _lock = tokio::time::timeout(WRITE_WAIT, lock)
            .await
            .inspect_err(|_| metrics::s3_event("write_stopped_waiting"))
            .ok();
        self.uncertain.mark((bucket.clone(), key.clone()));
        self.service.generations.advance(bucket, key);
    }

    /// Runs a write of `objects` under their locks, in its own task, so a client hanging up
    /// cannot stop the generations from advancing once S3 answers. Locks are taken in a fixed
    /// order, so two writes of overlapping objects cannot wait for each other.
    pub(super) async fn forward<'a, T: Send + 'static>(
        &self,
        operation: &'static str,
        caller: &'static str,
        objects: impl IntoIterator<Item = (&'a str, &'a str)>,
        write: impl Future<Output = S3Result<T>> + Send + 'static,
    ) -> S3Result<T> {
        let mut objects = objects
            .into_iter()
            .map(|(bucket, key)| Ok((ReplicaName::new(bucket)?, ObjectKey::new(key)?)))
            .collect::<Result<Vec<_>, &str>>()
            .map_err(|_| s3_error!(InvalidArgument, "Cachey cannot read this bucket or key"))?;
        objects.sort();
        objects.dedup();
        // The objects of one write are all in its one bucket.
        let bucket = objects.first().map(|(bucket, _)| bucket.clone());

        let started = Instant::now();
        let mut locks = Vec::with_capacity(objects.len());
        for (bucket, key) in &objects {
            let lock = self.locks.write(bucket.clone(), key.clone());
            if let Ok(lock) = tokio::time::timeout_at(started + WRITE_WAIT, lock).await {
                locks.push(lock);
            } else {
                metrics::s3_event("write_stopped_waiting");
                break;
            }
        }
        metrics::s3_lock_wait("write", started.elapsed());

        let (generations, uncertain) = (self.service.generations.clone(), self.uncertain.clone());
        tokio::spawn(async move {
            let result = write.await;
            let outcome = write_outcome(&result);
            if outcome != "refused" {
                for object in objects {
                    if outcome == "uncertain" {
                        uncertain.mark(object.clone());
                    }
                    generations.advance(object.0, object.1);
                }
            }
            drop(locks);
            metrics::s3_request(
                operation,
                bucket.as_deref().unwrap_or_default(),
                caller,
                outcome,
            );
            result
        })
        .await
        .unwrap_or_else(|err| Err(s3_error!(err, InternalError)))
    }

    /// Reads `range` of the object through the cache. Returns the first chunk, which carries the
    /// object's size and headers, and a stream of the requested bytes that holds the object's
    /// read lock until it has fetched every page or is dropped. Returns `None` when the object's
    /// last write may still change it in S3, so the read must go to S3.
    pub(super) async fn read(
        &self,
        kind: ObjectKind,
        bucket: ReplicaName,
        key: ObjectKey,
        range: Range<u64>,
        caller: &'static str,
    ) -> Result<
        Option<(
            Chunk,
            impl Stream<Item = Result<Bytes, ReadError>> + Send + 'static,
        )>,
        ServiceError,
    > {
        let started = Instant::now();
        let lock = self.locks.read(bucket.clone(), key.clone()).await;
        metrics::s3_lock_wait("read", started.elapsed());
        // Checked under the lock, so a write that just ended has already marked its objects.
        if self.uncertain.contains(&(bucket.clone(), key.clone())) {
            return Ok(None);
        }
        let request = |byterange, object_size| FetchRequest {
            kind: kind.clone(),
            backend: None,
            object: key.clone(),
            replicas: ReplicaList::from(bucket.clone()),
            byterange,
            object_size,
            exact: false,
            config: None,
            caller,
        };
        // The first page alone, to learn the object's size before asking for pages past its end.
        let first_page_end = (range.start / PAGE_SIZE + 1) * PAGE_SIZE;
        let first = pin!(self.service.clone().get(
            request(range.start..range.end.min(first_page_end), None),
            NonZeroUsize::MIN,
        ))
        .next()
        .await
        .expect("a read within one page yields one chunk")?;
        let end = range.end.min(first.object_size);
        let rest = (first.range.end < end).then(|| {
            self.service.clone().get(
                request(first.range.end..end, Some(first.object_size)),
                READ_AHEAD,
            )
        });

        let (data, e_tag) = (first.data.clone(), first.headers.e_tag.clone());
        let body = async_stream::stream! {
            let _lock = lock;
            yield Ok(data);
            let Some(rest) = rest else { return };
            let mut rest = pin!(rest);
            while let Some(chunk) = rest.next().await {
                match chunk {
                    Ok(chunk) if chunk.headers.e_tag == e_tag => yield Ok(chunk.data),
                    Ok(_) => {
                        metrics::s3_event("read_changed");
                        yield Err(ReadError::Changed);
                        return;
                    }
                    Err(err) => {
                        yield Err(ReadError::Service(err));
                        return;
                    }
                }
            }
        };
        Ok(Some((first, body)))
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ReadError {
    #[error(transparent)]
    Service(ServiceError),
    /// Only a write that skipped Cachey can change an object under its read lock.
    #[error("Object changed in S3 during the read")]
    Changed,
}

#[async_trait::async_trait]
impl S3 for S3Api {
    async fn get_object(
        &self,
        req: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        let caller = caller(&req.headers);
        let Some((kind, bucket, key, range)) = cacheable(&req.input) else {
            metrics::s3_request("GetObject", &req.input.bucket, caller, "s3");
            return self.proxy.get_object(req).await;
        };
        match self.read(kind, bucket, key, range.clone(), caller).await {
            Ok(Some((first, body))) => {
                metrics::s3_request("GetObject", &req.input.bucket, caller, "cache");
                Ok(S3Response::new(output(&req.input, &range, &first, body)?))
            }
            Ok(None) => {
                metrics::s3_request("GetObject", &req.input.bucket, caller, "s3");
                self.proxy.get_object(req).await
            }
            Err(ServiceError::Download(DownloadError::NoSuchKey)) => {
                metrics::s3_request("GetObject", &req.input.bucket, caller, "cache");
                Err(s3_error!(NoSuchKey))
            }
            // S3 answers what the cache cannot, such as an empty object or a range past the end.
            Err(err) => {
                debug!(%err, "GetObject goes to S3");
                metrics::s3_request("GetObject", &req.input.bucket, caller, "s3");
                self.proxy.get_object(req).await
            }
        }
    }

    async fn head_object(
        &self,
        req: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        metrics::s3_request("HeadObject", &req.input.bucket, caller(&req.headers), "s3");
        self.proxy.head_object(req).await
    }

    async fn list_buckets(
        &self,
        req: S3Request<ListBucketsInput>,
    ) -> S3Result<S3Response<ListBucketsOutput>> {
        metrics::s3_request("ListBuckets", "", caller(&req.headers), "s3");
        self.proxy.list_buckets(req).await
    }

    async fn head_bucket(
        &self,
        req: S3Request<HeadBucketInput>,
    ) -> S3Result<S3Response<HeadBucketOutput>> {
        metrics::s3_request("HeadBucket", &req.input.bucket, caller(&req.headers), "s3");
        self.proxy.head_bucket(req).await
    }

    async fn list_objects_v2(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        metrics::s3_request(
            "ListObjectsV2",
            &req.input.bucket,
            caller(&req.headers),
            "s3",
        );
        self.proxy.list_objects_v2(req).await
    }

    async fn list_objects(
        &self,
        req: S3Request<ListObjectsInput>,
    ) -> S3Result<S3Response<ListObjectsOutput>> {
        metrics::s3_request("ListObjects", &req.input.bucket, caller(&req.headers), "s3");
        self.proxy.list_objects(req).await
    }

    async fn put_object(
        &self,
        mut req: S3Request<PutObjectInput>,
    ) -> S3Result<S3Response<PutObjectOutput>> {
        // s3s has decoded an aws-chunked body, and S3 never stores aws-chunked as the object's
        // encoding. Forwarded, it would repeat the header the SDK adds when it streams the body.
        req.input.content_encoding = req.input.content_encoding.and_then(|encoding| {
            let rest = encoding
                .split(',')
                .map(str::trim)
                .filter(|coding| !coding.eq_ignore_ascii_case("aws-chunked"))
                .collect::<Vec<_>>()
                .join(",");
            (!rest.is_empty()).then_some(rest)
        });
        let (bucket, key) = (req.input.bucket.clone(), req.input.key.clone());
        let proxy = self.proxy.clone();
        self.forward(
            "PutObject",
            caller(&req.headers),
            [(&*bucket, &*key)],
            async move { proxy.put_object(req).await },
        )
        .await
    }

    async fn delete_object(
        &self,
        req: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        let (bucket, key) = (req.input.bucket.clone(), req.input.key.clone());
        let proxy = self.proxy.clone();
        self.forward(
            "DeleteObject",
            caller(&req.headers),
            [(&*bucket, &*key)],
            async move { proxy.delete_object(req).await },
        )
        .await
    }

    /// Advances every key named, including any S3 reports it could not delete.
    async fn delete_objects(
        &self,
        req: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        let bucket = req.input.bucket.clone();
        let keys = (req.input.delete.objects.iter())
            .map(|object| object.key.clone())
            .collect::<Vec<_>>();
        let proxy = self.proxy.clone();
        self.forward(
            "DeleteObjects",
            caller(&req.headers),
            keys.iter().map(|key| (&*bucket, &**key)),
            async move { proxy.delete_objects(req).await },
        )
        .await
    }

    /// Advances the destination. S3 copies from its own copy of the source, so the source needs
    /// no lock.
    async fn copy_object(
        &self,
        req: S3Request<CopyObjectInput>,
    ) -> S3Result<S3Response<CopyObjectOutput>> {
        let (bucket, key) = (req.input.bucket.clone(), req.input.key.clone());
        let proxy = self.proxy.clone();
        self.forward(
            "CopyObject",
            caller(&req.headers),
            [(&*bucket, &*key)],
            async move { proxy.copy_object(req).await },
        )
        .await
    }

    /// Parts stay invisible until the upload completes, so only completing it changes the object.
    async fn create_multipart_upload(
        &self,
        req: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        metrics::s3_request(
            "CreateMultipartUpload",
            &req.input.bucket,
            caller(&req.headers),
            "s3",
        );
        self.proxy.create_multipart_upload(req).await
    }

    async fn upload_part(
        &self,
        req: S3Request<UploadPartInput>,
    ) -> S3Result<S3Response<UploadPartOutput>> {
        metrics::s3_request("UploadPart", &req.input.bucket, caller(&req.headers), "s3");
        self.proxy.upload_part(req).await
    }

    async fn upload_part_copy(
        &self,
        req: S3Request<UploadPartCopyInput>,
    ) -> S3Result<S3Response<UploadPartCopyOutput>> {
        metrics::s3_request(
            "UploadPartCopy",
            &req.input.bucket,
            caller(&req.headers),
            "s3",
        );
        self.proxy.upload_part_copy(req).await
    }

    async fn list_parts(
        &self,
        req: S3Request<ListPartsInput>,
    ) -> S3Result<S3Response<ListPartsOutput>> {
        metrics::s3_request("ListParts", &req.input.bucket, caller(&req.headers), "s3");
        self.proxy.list_parts(req).await
    }

    async fn list_multipart_uploads(
        &self,
        req: S3Request<ListMultipartUploadsInput>,
    ) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        metrics::s3_request(
            "ListMultipartUploads",
            &req.input.bucket,
            caller(&req.headers),
            "s3",
        );
        self.proxy.list_multipart_uploads(req).await
    }

    async fn abort_multipart_upload(
        &self,
        req: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        metrics::s3_request(
            "AbortMultipartUpload",
            &req.input.bucket,
            caller(&req.headers),
            "s3",
        );
        self.proxy.abort_multipart_upload(req).await
    }

    async fn complete_multipart_upload(
        &self,
        req: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        let (bucket, key) = (req.input.bucket.clone(), req.input.key.clone());
        let proxy = self.proxy.clone();
        self.forward(
            "CompleteMultipartUpload",
            caller(&req.headers),
            [(&*bucket, &*key)],
            async move { proxy.complete_multipart_upload(req).await },
        )
        .await
    }
}

/// `refused` when S3 answered with a client error, such as a failed condition: S3 changes nothing
/// then, so the cache stays. `uncertain` when S3 gave no clear answer, such as a timeout or a 5xx:
/// the write may still land.
fn write_outcome<T>(result: &S3Result<T>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(err)
            if err
                .status_code()
                .is_some_and(|status| status.is_client_error()) =>
        {
            "refused"
        }
        Err(_) => "uncertain",
    }
}

/// The caller a request names with `app/<id>` in its User-Agent, as AWS SDKs send an app ID: one
/// of [`CALLERS`], `other` for any other ID, and empty without one.
fn caller(headers: &HeaderMap) -> &'static str {
    let Some(app_id) = headers
        .get(USER_AGENT)
        .and_then(|agent| agent.to_str().ok())
        .and_then(|agent| agent.split(' ').find_map(|part| part.strip_prefix("app/")))
    else {
        return "";
    };
    CALLERS
        .into_iter()
        .find(|&caller| caller == app_id)
        .unwrap_or("other")
}

/// What the cache needs to serve the read. A read with a condition, version, part, customer key
/// or suffix range goes to S3 instead.
fn cacheable(input: &GetObjectInput) -> Option<(ObjectKind, ReplicaName, ObjectKey, Range<u64>)> {
    let plain = input.version_id.is_none()
        && input.part_number.is_none()
        && input.if_match.is_none()
        && input.if_none_match.is_none()
        && input.if_modified_since.is_none()
        && input.if_unmodified_since.is_none()
        && input.sse_customer_key.is_none()
        && input.request_payer.is_none()
        && input.expected_bucket_owner.is_none();
    let range = match input.range {
        None => 0..MAX_RANGE_END,
        Some(ByteRange::Int { first, last }) => {
            first..last.map_or(MAX_RANGE_END, |last| {
                last.saturating_add(1).min(MAX_RANGE_END)
            })
        }
        Some(ByteRange::Suffix { .. }) => return None,
    };
    if !plain || range.start >= range.end {
        return None;
    }
    Some((
        ObjectKind::new(input.bucket.as_str()).ok()?,
        ReplicaName::new(input.bucket.as_str()).ok()?,
        ObjectKey::new(input.key.as_str()).ok()?,
        range,
    ))
}

fn output(
    input: &GetObjectInput,
    range: &Range<u64>,
    first: &Chunk,
    body: impl Stream<Item = Result<Bytes, ReadError>> + Send + 'static,
) -> S3Result<GetObjectOutput> {
    let end = range.end.min(first.object_size);
    let headers = &first.headers;
    Ok(GetObjectOutput {
        body: Some(StreamingBlob::wrap(SyncBody(parking_lot::Mutex::new(
            Box::pin(body),
        )))),
        content_length: Some((end - range.start) as i64),
        // S3 answers any Range with 206 and the bytes it covers.
        content_range: input
            .range
            .map(|_| format!("bytes {}-{}/{}", range.start, end - 1, first.object_size)),
        accept_ranges: Some("bytes".to_owned()),
        last_modified: (first.mtime != 0).then(|| {
            Timestamp::from(SystemTime::UNIX_EPOCH + Duration::from_secs(first.mtime.into()))
        }),
        e_tag: headers
            .e_tag
            .as_deref()
            .map(|tag| ETag::parse_http_header(tag.as_bytes()))
            .transpose()
            .map_err(S3Error::internal_error)?,
        content_type: headers.content_type.clone(),
        content_encoding: headers.content_encoding.clone(),
        content_disposition: headers.content_disposition.clone(),
        content_language: headers.content_language.clone(),
        cache_control: headers.cache_control.clone(),
        expires: headers.expires.clone(),
        version_id: headers.version_id.clone(),
        server_side_encryption: headers
            .server_side_encryption
            .clone()
            .map(ServerSideEncryption::from),
        metadata: (!headers.metadata.is_empty()).then(|| headers.metadata.clone()),
        ..GetObjectOutput::default()
    })
}

/// s3s requires a `Sync` body. The stream is only polled through `&mut`, so the mutex is never
/// locked.
struct SyncBody<S>(parking_lot::Mutex<S>);

impl<S: Stream + Unpin> Stream for SyncBody<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        self.get_mut().0.get_mut().poll_next_unpin(cx)
    }
}
