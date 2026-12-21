mod common;

use bytes::{Bytes, BytesMut};
use bytesize::ByteSize;
use cachey::{
    cache::CacheConfig,
    service::{CacheyService, DirectWrites, PAGE_SIZE, RegisteredBackend, ServiceConfig},
};
use common::{RustfsTestContext, s3_client, upload_test_object};
use http_body_util::BodyExt;
use s3s::auth::SimpleAuth;
use tokio::net::TcpListener;

/// The access key and secret Cachey accepts S3 requests signed with.
const WRITE_KEY: &str = "cachey-writer";

struct TestContext {
    rustfs: RustfsTestContext,
    server_url: String,
    /// Reads and writes through Cachey's S3 API.
    writer: aws_sdk_s3::Client,
}

/// A server that serves the S3 API, and with it no `/fetch`.
async fn setup_test_server() -> TestContext {
    start_server(true, None).await
}

/// A server without the S3 API, which serves `/fetch`.
async fn setup_fetch_test_server() -> TestContext {
    start_server(false, None).await
}

async fn start_server(s3_api: bool, direct_writes: Option<DirectWrites>) -> TestContext {
    let rustfs = common::setup_rustfs().await;
    let service_config = ServiceConfig {
        backends: vec![RegisteredBackend::new("s3", rustfs.client.clone())],
        cache: CacheConfig {
            memory_size: ByteSize::mib(256),
            disk_cache: None,
            metrics_registry: Some(prometheus::Registry::new()),
        },
        download_limits: cachey::object_store::DownloadLimits::default(),
    };

    let server_handle = axum_server::Handle::new();
    let cachey = CacheyService::new(service_config, server_handle)
        .await
        .expect("Failed to create cache service");

    let app = if s3_api {
        cachey.into_router_with_s3(
            rustfs.client.clone(),
            SimpleAuth::from_single(WRITE_KEY, WRITE_KEY),
            std::time::Duration::ZERO,
            direct_writes,
        )
    } else {
        cachey.into_router()
    };

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind to port");
    let addr = listener.local_addr().expect("Failed to get local addr");
    let server_url = format!("http://{addr}");

    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("Failed to start server");
    });

    let writer = s3_client(&server_url, WRITE_KEY);
    TestContext {
        rustfs,
        server_url,
        writer,
    }
}

/// Beside the S3 API, `/fetch` is not served: an unsigned request for an object's bytes is
/// refused, and cannot fill the cache `GetObject` reads, even naming another bucket as replica.
#[tokio::test]
async fn fetch_is_not_served_beside_the_s3_api() {
    let ctx = setup_test_server().await;
    let data = Bytes::from_static(b"bytes only a signed read may put in the cache");
    let key = "fetch-closed";
    upload_test_object(
        &ctx.rustfs.client,
        &ctx.rustfs.bucket_name,
        key,
        data.clone(),
    )
    .await;

    let client = reqwest::Client::new();
    let url = format!("{}/fetch/{}/{key}", ctx.server_url, ctx.rustfs.bucket_name);
    for replica in [None, Some("another-bucket")] {
        let mut get = client.get(&url).header("Range", "bytes=0-9");
        if let Some(replica) = replica {
            get = get.header("C0-Replica", replica);
        }
        let response = get.send().await.unwrap();
        assert_eq!(response.status(), 403, "replica: {replica:?}");
        let body = response.bytes().await.unwrap();
        assert!(!body.starts_with(&data[..10]), "replica: {replica:?}");

        let head = client
            .head(&url)
            .header("Range", "bytes=0-9")
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), 403);
    }

    let got = ctx
        .writer
        .get_object()
        .bucket(&ctx.rustfs.bucket_name)
        .key(key)
        .send()
        .await
        .unwrap();
    assert_eq!(got.body.collect().await.unwrap().into_bytes(), data);
}

#[tokio::test]
async fn test_fetch_endpoint_head_request() {
    let ctx = setup_fetch_test_server().await;

    let mut test_data = BytesMut::zeroed(PAGE_SIZE as usize + 500);
    test_data.fill(42u8);
    let test_data = test_data.freeze();
    let object_key = "head-test.txt";
    upload_test_object(
        &ctx.rustfs.client,
        &ctx.rustfs.bucket_name,
        object_key,
        test_data.clone(),
    )
    .await;

    let client = reqwest::Client::new();
    let response = client
        .head(format!(
            "{}/fetch/{}/{}",
            ctx.server_url, ctx.rustfs.bucket_name, object_key
        ))
        .header("Range", "bytes=0-499")
        .send()
        .await
        .expect("Failed to send HEAD request");

    assert_eq!(response.status(), 206);

    assert_eq!(response.headers()["content-length"], "500");

    let body = response
        .bytes()
        .await
        .expect("Failed to read response body");
    assert!(body.is_empty());
}

#[tokio::test]
async fn test_fetch_endpoint_missing_range_header() {
    let ctx = setup_fetch_test_server().await;

    let client = reqwest::Client::new();
    let response = client
        .get(format!("{}/fetch/test-bucket/some-object", ctx.server_url))
        .send()
        .await
        .expect("Failed to send request");

    assert_eq!(response.status(), 400);
    let body = response.text().await.expect("Failed to read response body");
    assert_eq!(body, "Range header is required");
}

#[tokio::test]
async fn test_fetch_endpoint_invalid_range() {
    let ctx = setup_fetch_test_server().await;

    let client = reqwest::Client::new();
    let response = client
        .get(format!("{}/fetch/test-bucket/some-object", ctx.server_url))
        .header("Range", "bytes=invalid")
        .send()
        .await
        .expect("Failed to send request");

    assert_eq!(response.status(), 416);
}

#[tokio::test]
async fn test_fetch_endpoint_not_found() {
    let ctx = setup_fetch_test_server().await;

    let client = reqwest::Client::new();
    let response = client
        .get(format!(
            "{}/fetch/{}/non-existent-object",
            ctx.server_url, ctx.rustfs.bucket_name
        ))
        .header("Range", "bytes=0-100")
        .send()
        .await
        .expect("Failed to send request");

    assert_eq!(response.status(), 404);
}

/// An exact read caches its range apart from the page holding it.
#[tokio::test]
async fn exact_reads_are_cached_apart_from_pages() {
    let ctx = setup_fetch_test_server().await;
    let data = Bytes::from_static(b"0123456789abcdefghijklmnopqrstuvwxyz");
    let key = "exact-object";
    upload_test_object(
        &ctx.rustfs.client,
        &ctx.rustfs.bucket_name,
        key,
        data.clone(),
    )
    .await;
    let client = reqwest::Client::new();
    let url = format!("{}/fetch/{}/{key}", ctx.server_url, ctx.rustfs.bucket_name);

    for exact in [true, false] {
        let response = client
            .get(&url)
            .header("Range", "bytes=4-9")
            .header("C0-Exact", exact.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 206);
        let status = response.headers()["c0-status"].to_str().unwrap().to_owned();
        assert!(status.ends_with("; 0"), "exact: {exact}, status: {status}");
        assert_eq!(response.bytes().await.unwrap(), data.slice(4..10));
    }
}

#[tokio::test]
async fn cached_object_serves_ranges_after_backend_deletion() {
    let ctx = setup_fetch_test_server().await;
    let data = Bytes::from_static(b"0123456789abcdefghijklmnopqrstuvwxyz");
    let key = "cached-object";
    upload_test_object(
        &ctx.rustfs.client,
        &ctx.rustfs.bucket_name,
        key,
        data.clone(),
    )
    .await;
    let client = reqwest::Client::new();
    let url = format!("{}/fetch/{}/{key}", ctx.server_url, ctx.rustfs.bucket_name);

    for (index, range) in [10..20, 0..data.len(), 10..PAGE_SIZE as usize]
        .into_iter()
        .enumerate()
    {
        let response = client
            .get(&url)
            .header("Range", format!("bytes={}-{}", range.start, range.end - 1))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 206);
        assert_eq!(
            response.headers()["content-type"],
            "application/octet-stream"
        );
        assert_eq!(
            response.headers()["content-range"],
            format!(
                "bytes {}-{}/{}",
                range.start,
                range.end.min(data.len()) - 1,
                data.len()
            )
        );
        assert_eq!(
            response.bytes().await.unwrap(),
            data.slice(range.start..range.end.min(data.len()))
        );

        if index == 0 {
            ctx.rustfs
                .client
                .delete_object()
                .bucket(&ctx.rustfs.bucket_name)
                .key(key)
                .send()
                .await
                .unwrap();
        }
    }

    let response = client
        .get(&url)
        .header("Range", format!("bytes={0}-{0}", data.len()))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 416);
    assert_eq!(
        response.headers()["content-range"],
        format!("bytes */{}", data.len())
    );
}

#[tokio::test]
async fn test_fetch_endpoint_range_ending_at_page_boundary() {
    let ctx = setup_fetch_test_server().await;

    let mut test_data = BytesMut::zeroed(PAGE_SIZE as usize);
    for (i, byte) in test_data.iter_mut().enumerate() {
        *byte = (i % 256) as u8;
    }
    let test_data = test_data.freeze();
    let object_key = "exact-page-size.bin";
    upload_test_object(
        &ctx.rustfs.client,
        &ctx.rustfs.bucket_name,
        object_key,
        test_data.clone(),
    )
    .await;

    let client = reqwest::Client::new();
    let response = client
        .get(format!(
            "{}/fetch/{}/{}",
            ctx.server_url, ctx.rustfs.bucket_name, object_key
        ))
        .header("Range", format!("bytes=0-{}", PAGE_SIZE - 1))
        .send()
        .await
        .expect("Failed to send request");

    assert_eq!(response.status(), 206);

    let body = response
        .bytes()
        .await
        .expect("Failed to read response body");
    assert_eq!(body, test_data);
}

#[tokio::test]
async fn test_small_object_range_start_beyond_end_returns_416() {
    let ctx = setup_fetch_test_server().await;

    let test_data = Bytes::from(vec![42u8; 100 * 1024]);
    let object_key = "small-object-range-beyond-end.bin";
    upload_test_object(
        &ctx.rustfs.client,
        &ctx.rustfs.bucket_name,
        object_key,
        test_data,
    )
    .await;

    let start = PAGE_SIZE;
    let end = PAGE_SIZE + 1000;
    let client = reqwest::Client::new();
    let response = client
        .get(format!(
            "{}/fetch/{}/{}",
            ctx.server_url, ctx.rustfs.bucket_name, object_key
        ))
        .header("Range", format!("bytes={start}-{end}"))
        .send()
        .await
        .expect("Failed to send request");

    assert_eq!(response.status(), 416);
}

#[tokio::test]
async fn test_fetch_endpoint_multi_page_range() {
    let ctx = setup_fetch_test_server().await;
    let data = Bytes::from(
        (0..3 * PAGE_SIZE)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let key = "multi-page-object.bin";
    upload_test_object(
        &ctx.rustfs.client,
        &ctx.rustfs.bucket_name,
        key,
        data.clone(),
    )
    .await;

    let start = PAGE_SIZE / 2;
    let client = reqwest::Client::new();
    let url = format!("{}/fetch/{}/{key}", ctx.server_url, ctx.rustfs.bucket_name);
    for end in [PAGE_SIZE + PAGE_SIZE / 2, 2 * PAGE_SIZE + PAGE_SIZE / 2] {
        let response = client
            .get(&url)
            .header("Range", format!("bytes={start}-{}", end - 1))
            .send()
            .await
            .unwrap();

        assert_eq!(response.status(), 206);
        assert_eq!(
            response.bytes().await.unwrap(),
            data.slice(start as usize..end as usize)
        );
    }
}

#[tokio::test]
async fn test_fetch_endpoint_multi_page_trailers_past_eof() {
    let ctx = setup_fetch_test_server().await;

    let object_size = 2 * PAGE_SIZE as usize + 123;
    let mut test_data = BytesMut::zeroed(object_size);
    for (i, byte) in test_data.iter_mut().enumerate() {
        *byte = (i % 256) as u8;
    }
    let test_data = test_data.freeze();
    let object_key = "multi-page-trailers.bin";
    upload_test_object(
        &ctx.rustfs.client,
        &ctx.rustfs.bucket_name,
        object_key,
        test_data.clone(),
    )
    .await;

    let uri = format!(
        "{}/fetch/{}/{}",
        ctx.server_url, ctx.rustfs.bucket_name, object_key
    )
    .parse::<hyper::Uri>()
    .expect("Failed to parse URI");

    let req = hyper::Request::builder()
        .uri(uri)
        .version(hyper::Version::HTTP_2)
        .header(
            "Range",
            format!("bytes=0-{}", object_size + PAGE_SIZE as usize - 1),
        )
        .body(http_body_util::Empty::<Bytes>::new())
        .expect("Failed to build request");

    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .http2_only(true)
        .build_http();

    let response = client.request(req).await.expect("Failed to send request");

    assert_eq!(response.status(), 206);
    assert_eq!(response.version(), hyper::Version::HTTP_2);

    assert_eq!(
        response.headers()["content-range"],
        format!("bytes 0-{}/{object_size}", object_size - 1)
    );
    assert_eq!(
        response.headers()["c0-status"],
        format!("0-{}; {}; 0", PAGE_SIZE - 1, ctx.rustfs.bucket_name)
    );

    let (_parts, body) = response.into_parts();
    let collected = body.collect().await.expect("Failed to collect body");

    let trailers = collected
        .trailers()
        .cloned()
        .expect("Expected trailers to be present in HTTP/2 response");

    let body_bytes = collected.to_bytes();
    assert_eq!(body_bytes, test_data);

    let statuses: Vec<_> = trailers
        .get_all("c0-status")
        .iter()
        .map(|value| value.to_str().expect("valid status"))
        .collect();
    let expected: Vec<_> = (1..3)
        .map(|page| {
            format!(
                "{}-{}; {}; 0",
                page * PAGE_SIZE,
                ((page + 1) * PAGE_SIZE).min(object_size as u64) - 1,
                ctx.rustfs.bucket_name
            )
        })
        .collect();
    assert_eq!(statuses, expected);
}

/// Mutations go through Cachey's S3 API. The origin checks keep a failed
/// mutation from masquerading as stale cache data.
mod coherence {
    use aws_sdk_s3::primitives::ByteStream;
    use bytes::Bytes;

    use super::{PAGE_SIZE, TestContext, s3_client, setup_test_server, upload_test_object};

    const KEY: &str = "mutable";

    impl TestContext {
        async fn replace(&self, byte: u8, len: usize) {
            upload_test_object(
                &self.writer,
                &self.rustfs.bucket_name,
                KEY,
                Bytes::from(vec![byte; len]),
            )
            .await;
        }

        async fn delete(&self) {
            let origin = &self.rustfs;
            self.writer
                .delete_object()
                .bucket(&origin.bucket_name)
                .key(KEY)
                .send()
                .await
                .expect("delete object");
            let err = origin
                .client
                .head_object()
                .bucket(&origin.bucket_name)
                .key(KEY)
                .send()
                .await
                .expect_err("object still exists");
            assert_eq!(err.raw_response().unwrap().status().as_u16(), 404);
        }

        /// Reads bytes `start..=end` with a signed `GetObject`, or returns S3's status code.
        async fn read_range(&self, start: u64, end: u64) -> Result<Bytes, u16> {
            match self
                .writer
                .get_object()
                .bucket(&self.rustfs.bucket_name)
                .key(KEY)
                .range(format!("bytes={start}-{end}"))
                .send()
                .await
            {
                Ok(output) => Ok(output
                    .body
                    .collect()
                    .await
                    .expect("complete range")
                    .into_bytes()),
                Err(err) => Err(err.raw_response().expect("an S3 answer").status().as_u16()),
            }
        }

        async fn bytes_at(&self, start: u64, end: u64) -> Bytes {
            self.read_range(start, end).await.expect("range read")
        }

        async fn warm_first_page(&self, len: usize) {
            self.replace(b'A', len).await;
            assert_eq!(&self.bytes_at(0, 0).await[..], b"A");
        }
    }

    #[tokio::test]
    async fn same_size_overwrite_replaces_warm_bytes() {
        let ctx = setup_test_server().await;
        ctx.warm_first_page(2).await;
        ctx.replace(b'B', 2).await;
        assert_eq!(&ctx.bytes_at(0, 1).await[..], b"BB");
    }

    #[tokio::test]
    async fn deleted_object_is_missing_even_on_a_warm_hit() {
        let ctx = setup_test_server().await;
        ctx.warm_first_page(2).await;
        assert_eq!(&ctx.bytes_at(0, 1).await[..], b"AA");
        ctx.delete().await;
        assert_eq!(ctx.read_range(0, 1).await, Err(404));
    }

    #[tokio::test]
    async fn recreated_key_cannot_reuse_old_pages() {
        let ctx = setup_test_server().await;
        ctx.warm_first_page(2).await;
        ctx.delete().await;
        ctx.replace(b'C', 2).await;
        assert_eq!(&ctx.bytes_at(0, 1).await[..], b"CC");
    }

    #[tokio::test]
    async fn boundary_read_uses_one_version_after_overwrite() {
        let ctx = setup_test_server().await;
        let len = PAGE_SIZE as usize + 1;
        ctx.warm_first_page(len).await;
        ctx.replace(b'B', len).await;
        assert_eq!(&ctx.bytes_at(PAGE_SIZE - 1, PAGE_SIZE).await[..], b"BB");
    }

    #[tokio::test]
    async fn chunked_upload_is_stored_without_its_transfer_encoding() {
        let ctx = setup_test_server().await;
        ctx.warm_first_page(2).await;
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"CC").unwrap();
        // The SDK streams a file body as aws-chunked.
        ctx.writer
            .put_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .body(ByteStream::from_path(file.path()).await.unwrap())
            .send()
            .await
            .expect("chunked upload");
        let head = ctx
            .rustfs
            .client
            .head_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .send()
            .await
            .expect("origin head");
        assert_eq!(head.content_encoding(), None);
        assert_eq!(&ctx.bytes_at(0, 1).await[..], b"CC");
    }

    #[tokio::test]
    async fn write_signed_with_another_key_is_refused() {
        let ctx = setup_test_server().await;
        ctx.warm_first_page(2).await;
        let err = s3_client(&ctx.server_url, "stranger")
            .put_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .body(Bytes::from_static(b"BB").into())
            .send()
            .await
            .expect_err("unknown key");
        assert_eq!(err.raw_response().unwrap().status().as_u16(), 403);
        let origin = ctx
            .rustfs
            .client
            .get_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .send()
            .await
            .expect("origin read");
        assert_eq!(
            &origin.body.collect().await.unwrap().into_bytes()[..],
            b"AA"
        );
    }
}

/// Reads through Cachey's S3 API, as the app's SDK clients would.
mod s3_reads {
    use aws_sdk_s3::{
        config::AppName,
        operation::get_object::{GetObjectError, GetObjectOutput},
        primitives::ByteStream,
    };
    use bytes::Bytes;

    use super::{PAGE_SIZE, TestContext, s3_client, setup_test_server, upload_test_object};

    const KEY: &str = "doc";

    impl TestContext {
        async fn put(&self, data: Vec<u8>) {
            upload_test_object(&self.writer, &self.rustfs.bucket_name, KEY, data.into()).await;
        }

        async fn get(&self, range: Option<&str>) -> GetObjectOutput {
            self.writer
                .get_object()
                .bucket(&self.rustfs.bucket_name)
                .key(KEY)
                .set_range(range.map(str::to_owned))
                .send()
                .await
                .expect("get through Cachey")
        }

        async fn origin_get(&self, range: Option<&str>) -> GetObjectOutput {
            self.rustfs
                .client
                .get_object()
                .bucket(&self.rustfs.bucket_name)
                .key(KEY)
                .set_range(range.map(str::to_owned))
                .send()
                .await
                .expect("get from the origin")
        }

        async fn get_status(&self, range: Option<&str>) -> u16 {
            let err = self
                .writer
                .get_object()
                .bucket(&self.rustfs.bucket_name)
                .key(KEY)
                .set_range(range.map(str::to_owned))
                .send()
                .await
                .expect_err("get fails");
            err.raw_response().unwrap().status().as_u16()
        }
    }

    async fn body(output: GetObjectOutput) -> Bytes {
        output
            .body
            .collect()
            .await
            .expect("whole body")
            .into_bytes()
    }

    /// Everything the SDK reads from a `GetObject` answer, but the body.
    fn answer(output: &GetObjectOutput) -> impl PartialEq + std::fmt::Debug + use<> {
        (
            output.content_length(),
            output.content_range().map(str::to_owned),
            output.e_tag().map(str::to_owned),
            output.last_modified().copied(),
            output.content_type().map(str::to_owned),
            output.content_encoding().map(str::to_owned),
            output.content_disposition().map(str::to_owned),
            output.content_language().map(str::to_owned),
            output.cache_control().map(str::to_owned),
            output.metadata().cloned(),
        )
    }

    #[tokio::test]
    async fn get_answers_as_s3_does_on_a_miss_and_a_hit() {
        let ctx = setup_test_server().await;
        let data = (0..PAGE_SIZE + 5)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>();
        ctx.writer
            .put_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .body(ByteStream::from(data.clone()))
            .content_type("application/pdf")
            .content_disposition("attachment; filename=\"a.pdf\"")
            .content_language("en")
            .cache_control("no-cache")
            .metadata("source", "jira")
            .send()
            .await
            .expect("put through Cachey");

        for range in [
            None,
            Some("bytes=10-20"),
            Some("bytes=10-"),
            Some(&*format!("bytes={}-{}", PAGE_SIZE - 2, PAGE_SIZE + 1)),
        ] {
            let origin = ctx.origin_get(range).await;
            for attempt in ["miss", "hit"] {
                let cachey = ctx.get(range).await;
                assert_eq!(answer(&cachey), answer(&origin), "{range:?} on a {attempt}");
                let bytes = body(cachey).await;
                assert_eq!(bytes.len() as i64, origin.content_length().unwrap());
            }
            assert_eq!(
                body(ctx.get(range).await).await,
                body(origin).await,
                "{range:?}"
            );
        }
        assert_eq!(&body(ctx.get(None).await).await[..], &data[..]);
    }

    #[tokio::test]
    async fn reads_are_served_from_the_cache() {
        let ctx = setup_test_server().await;
        ctx.put(b"AA".to_vec()).await;
        assert_eq!(&body(ctx.get(None).await).await[..], b"AA");
        // Only a delete that skips Cachey leaves its copy behind.
        ctx.rustfs
            .client
            .delete_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .send()
            .await
            .expect("delete at the origin");
        assert_eq!(&body(ctx.get(None).await).await[..], b"AA");
    }

    #[tokio::test]
    async fn same_size_overwrite_replaces_warm_bytes() {
        let ctx = setup_test_server().await;
        ctx.put(b"AA".to_vec()).await;
        assert_eq!(&body(ctx.get(None).await).await[..], b"AA");
        ctx.put(b"BB".to_vec()).await;
        let output = ctx.get(None).await;
        assert_eq!(answer(&output), answer(&ctx.origin_get(None).await));
        assert_eq!(&body(output).await[..], b"BB");
    }

    #[tokio::test]
    async fn boundary_read_uses_one_version_after_overwrite() {
        let ctx = setup_test_server().await;
        let len = PAGE_SIZE as usize + 1;
        ctx.put(vec![b'A'; len]).await;
        assert_eq!(&body(ctx.get(Some("bytes=0-0")).await).await[..], b"A");
        ctx.put(vec![b'B'; len]).await;
        let range = format!("bytes={}-{}", PAGE_SIZE - 1, PAGE_SIZE);
        assert_eq!(&body(ctx.get(Some(&range)).await).await[..], b"BB");
    }

    #[tokio::test]
    async fn delete_through_cachey_is_missing_on_a_warm_hit() {
        let ctx = setup_test_server().await;
        ctx.put(b"AA".to_vec()).await;
        assert_eq!(&body(ctx.get(None).await).await[..], b"AA");
        ctx.writer
            .delete_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .send()
            .await
            .expect("delete through Cachey");
        let err = ctx
            .writer
            .get_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .send()
            .await
            .expect_err("deleted");
        assert!(matches!(
            err.into_service_error(),
            GetObjectError::NoSuchKey(_)
        ));
    }

    #[tokio::test]
    async fn reads_cachey_cannot_serve_get_s3s_answer() {
        let ctx = setup_test_server().await;
        // A missing key.
        assert_eq!(ctx.get_status(None).await, 404);

        // An empty object.
        ctx.put(Vec::new()).await;
        let output = ctx.get(None).await;
        assert_eq!(output.content_length(), Some(0));
        assert!(body(output).await.is_empty());

        ctx.put(b"ABCDE".to_vec()).await;
        // A range past the end.
        assert_eq!(ctx.get_status(Some("bytes=9-10")).await, 416);
        // A suffix range.
        let origin = ctx.origin_get(Some("bytes=-2")).await;
        let output = ctx.get(Some("bytes=-2")).await;
        assert_eq!(answer(&output), answer(&origin));
        assert_eq!(&body(output).await[..], b"DE");
        // A condition.
        let e_tag = origin.e_tag().unwrap().to_owned();
        let err = ctx
            .writer
            .get_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .if_none_match(e_tag)
            .send()
            .await
            .expect_err("not modified");
        assert_eq!(err.raw_response().unwrap().status().as_u16(), 304);
    }

    #[tokio::test]
    async fn head_answers_as_s3_does() {
        let ctx = setup_test_server().await;
        ctx.put(b"ABCDE".to_vec()).await;
        let head = |client: &aws_sdk_s3::Client| {
            client
                .head_object()
                .bucket(&ctx.rustfs.bucket_name)
                .key(KEY)
                .send()
        };
        let (cachey, origin) = (
            head(&ctx.writer).await.expect("head through Cachey"),
            head(&ctx.rustfs.client).await.expect("origin head"),
        );
        assert_eq!(cachey.content_length(), origin.content_length());
        assert_eq!(cachey.e_tag(), origin.e_tag());
        assert_eq!(cachey.last_modified(), origin.last_modified());
    }

    #[tokio::test]
    async fn read_signed_with_another_key_is_refused_on_a_warm_hit() {
        let ctx = setup_test_server().await;
        ctx.put(b"AA".to_vec()).await;
        assert_eq!(&body(ctx.get(None).await).await[..], b"AA");
        let err = s3_client(&ctx.server_url, "stranger")
            .get_object()
            .bucket(&ctx.rustfs.bucket_name)
            .key(KEY)
            .send()
            .await
            .expect_err("unknown key");
        assert_eq!(err.raw_response().unwrap().status().as_u16(), 403);
    }

    /// Calls count by bucket and by the app ID in their User-Agent: `api` and `ingestion` by
    /// name, any other ID as `other`, none as empty. A page download counts for the caller whose
    /// read started it.
    #[tokio::test]
    async fn calls_are_counted_by_bucket_and_caller() {
        let ctx = setup_test_server().await;
        ctx.put(b"AA".to_vec()).await;
        for app in ["api", "ingestion", "another-app"] {
            let config = ctx.writer.config().to_builder();
            let reader =
                aws_sdk_s3::Client::from_conf(config.app_name(AppName::new(app).unwrap()).build());
            let output = reader
                .get_object()
                .bucket(&ctx.rustfs.bucket_name)
                .key(KEY)
                .send()
                .await
                .expect("get through Cachey");
            assert_eq!(&body(output).await[..], b"AA");
        }

        let metrics = reqwest::get(format!("{}/metrics", ctx.server_url))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        for series in [
            r#"cachey_s3_requests_total{bucket="test-bucket",caller="api",operation="GetObject",outcome="cache"} 1"#,
            r#"cachey_s3_requests_total{bucket="test-bucket",caller="ingestion",operation="GetObject",outcome="cache"} 1"#,
            r#"cachey_s3_requests_total{bucket="test-bucket",caller="other",operation="GetObject",outcome="cache"} 1"#,
            r#"cachey_downloads_total{caller="api",kind="test-bucket"} 1"#,
        ] {
            assert!(metrics.lines().any(|line| line == series), "{series}");
        }
        assert!(metrics.contains(
            r#"cachey_s3_requests_total{bucket="test-bucket",caller="",operation="PutObject",outcome="ok"}"#
        ));
        assert!(!metrics.contains(r#"cachey_downloads_total{caller="ingestion""#));
    }
}

mod s3_writes {
    use aws_sdk_s3::{
        primitives::ByteStream,
        types::{CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier},
    };
    use bytes::Bytes;

    use super::{TestContext, setup_test_server};

    impl TestContext {
        fn bucket(&self) -> &str {
            &self.rustfs.bucket_name
        }

        async fn put_key(&self, key: &str, data: &[u8]) {
            self.writer
                .put_object()
                .bucket(self.bucket())
                .key(key)
                .body(ByteStream::from(data.to_vec()))
                .send()
                .await
                .expect("put through Cachey");
        }

        /// The object's bytes through Cachey, or the HTTP status of the error.
        async fn read_key(&self, key: &str) -> Result<Bytes, u16> {
            match self
                .writer
                .get_object()
                .bucket(self.bucket())
                .key(key)
                .send()
                .await
            {
                Ok(output) => Ok(output.body.collect().await.expect("body").into_bytes()),
                Err(err) => Err(err.raw_response().expect("an S3 answer").status().as_u16()),
            }
        }

        async fn origin_bytes(&self, key: &str) -> Bytes {
            let output = self
                .rustfs
                .client
                .get_object()
                .bucket(self.bucket())
                .key(key)
                .send()
                .await
                .expect("get from the origin");
            output.body.collect().await.expect("body").into_bytes()
        }

        /// Every key and common prefix under `prefix`, a page of `page` at a time.
        async fn list_all(
            &self,
            client: &aws_sdk_s3::Client,
            prefix: &str,
            delimiter: Option<&str>,
            page: i32,
        ) -> (Vec<String>, Vec<String>) {
            let (mut keys, mut prefixes, mut token) = (vec![], vec![], None);
            loop {
                let output = client
                    .list_objects_v2()
                    .bucket(self.bucket())
                    .prefix(prefix)
                    .set_delimiter(delimiter.map(str::to_owned))
                    .max_keys(page)
                    .set_continuation_token(token)
                    .send()
                    .await
                    .expect("list");
                keys.extend(
                    output
                        .contents()
                        .iter()
                        .filter_map(|o| o.key().map(str::to_owned)),
                );
                prefixes.extend(
                    (output.common_prefixes().iter()).filter_map(|p| p.prefix().map(str::to_owned)),
                );
                token = output.next_continuation_token().map(str::to_owned);
                if token.is_none() {
                    return (keys, prefixes);
                }
            }
        }
    }

    #[tokio::test]
    async fn list_answers_as_s3_does() {
        let ctx = setup_test_server().await;
        for key in ["dir/a", "dir/b", "dir/sub/c", "dir/sub/d", "other"] {
            ctx.put_key(key, b"x").await;
        }
        for (delimiter, page) in [(None, 1000), (Some("/"), 1000), (None, 1), (Some("/"), 1)] {
            assert_eq!(
                ctx.list_all(&ctx.writer, "dir/", delimiter, page).await,
                ctx.list_all(&ctx.rustfs.client, "dir/", delimiter, page)
                    .await,
                "delimiter {delimiter:?}, page {page}"
            );
        }

        ctx.writer
            .delete_object()
            .bucket(ctx.bucket())
            .key("dir/a")
            .send()
            .await
            .expect("delete");
        let (keys, _) = ctx.list_all(&ctx.writer, "dir/", None, 1000).await;
        assert_eq!(keys, ["dir/b", "dir/sub/c", "dir/sub/d"]);
    }

    #[tokio::test]
    async fn bulk_delete_removes_warm_objects() {
        let ctx = setup_test_server().await;
        let keys = ["a", "b", "c"];
        for key in keys {
            ctx.put_key(key, key.as_bytes()).await;
            assert_eq!(&ctx.read_key(key).await.unwrap()[..], key.as_bytes());
        }

        let output = ctx
            .writer
            .delete_objects()
            .bucket(ctx.bucket())
            .delete(
                Delete::builder()
                    .set_objects(Some(
                        keys.iter()
                            .map(|key| ObjectIdentifier::builder().key(*key).build().unwrap())
                            .collect(),
                    ))
                    .quiet(true)
                    .build()
                    .unwrap(),
            )
            .send()
            .await
            .expect("bulk delete");
        // RustFS lists the deleted keys even in quiet mode; Cachey passes on what S3 answers.
        assert!(output.errors().is_empty());

        for key in keys {
            assert_eq!(ctx.read_key(key).await, Err(404), "{key}");
        }
    }

    #[tokio::test]
    async fn copy_replaces_a_warm_destination() {
        let ctx = setup_test_server().await;
        ctx.put_key("source", b"SOURCE").await;
        ctx.put_key("destination", b"OLD").await;
        assert_eq!(&ctx.read_key("destination").await.unwrap()[..], b"OLD");

        let refused = ctx
            .writer
            .copy_object()
            .bucket(ctx.bucket())
            .key("destination")
            .copy_source(format!("{}/source", ctx.bucket()))
            .copy_source_if_match("\"not-the-etag\"")
            .send()
            .await
            .expect_err("a failed condition");
        assert_eq!(refused.raw_response().unwrap().status().as_u16(), 412);
        assert_eq!(&ctx.read_key("destination").await.unwrap()[..], b"OLD");

        ctx.writer
            .copy_object()
            .bucket(ctx.bucket())
            .key("destination")
            .copy_source(format!("{}/source", ctx.bucket()))
            .send()
            .await
            .expect("copy");
        assert_eq!(&ctx.read_key("destination").await.unwrap()[..], b"SOURCE");
        assert_eq!(&ctx.read_key("source").await.unwrap()[..], b"SOURCE");
    }

    #[tokio::test]
    async fn multipart_upload_replaces_a_warm_object_only_when_completed() {
        let ctx = setup_test_server().await;
        ctx.put_key("big", b"OLD").await;
        assert_eq!(&ctx.read_key("big").await.unwrap()[..], b"OLD");

        let start = |ctx: &TestContext| {
            ctx.writer
                .create_multipart_upload()
                .bucket(ctx.bucket())
                .key("big")
                .send()
        };
        let upload = |ctx: &TestContext, id: String, number: i32, data: Vec<u8>| {
            ctx.writer
                .upload_part()
                .bucket(ctx.bucket())
                .key("big")
                .upload_id(id)
                .part_number(number)
                .body(ByteStream::from(data))
                .send()
        };

        let aborted = start(&ctx).await.expect("create").upload_id.unwrap();
        upload(&ctx, aborted.clone(), 1, vec![b'X'; 1024])
            .await
            .expect("part");
        ctx.writer
            .abort_multipart_upload()
            .bucket(ctx.bucket())
            .key("big")
            .upload_id(aborted)
            .send()
            .await
            .expect("abort");
        assert_eq!(&ctx.read_key("big").await.unwrap()[..], b"OLD");

        let id = start(&ctx).await.expect("create").upload_id.unwrap();
        let parts = [vec![b'1'; 5 << 20], vec![b'2'; 5 << 20], vec![b'3'; 1]];
        let mut completed = vec![];
        for (number, data) in (1..).zip(parts.clone()) {
            let part = upload(&ctx, id.clone(), number, data).await.expect("part");
            completed.push(
                CompletedPart::builder()
                    .part_number(number)
                    .set_e_tag(part.e_tag)
                    .build(),
            );
        }
        let listed = ctx
            .writer
            .list_parts()
            .bucket(ctx.bucket())
            .key("big")
            .upload_id(id.clone())
            .send()
            .await
            .expect("list parts");
        assert_eq!(listed.parts().len(), 3);
        assert_eq!(
            &ctx.read_key("big").await.unwrap()[..],
            b"OLD",
            "parts stay invisible"
        );

        ctx.writer
            .complete_multipart_upload()
            .bucket(ctx.bucket())
            .key("big")
            .upload_id(id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(completed))
                    .build(),
            )
            .send()
            .await
            .expect("complete");
        assert_eq!(ctx.read_key("big").await.unwrap(), parts.concat());
    }

    #[tokio::test]
    async fn failed_conditions_change_nothing() {
        let ctx = setup_test_server().await;
        ctx.put_key("doc", b"AA").await;
        assert_eq!(&ctx.read_key("doc").await.unwrap()[..], b"AA");

        let exists = ctx
            .writer
            .put_object()
            .bucket(ctx.bucket())
            .key("doc")
            .if_none_match("*")
            .body(ByteStream::from_static(b"BB"))
            .send()
            .await
            .expect_err("the object exists");
        assert_eq!(exists.raw_response().unwrap().status().as_u16(), 412);

        let stale = ctx
            .writer
            .put_object()
            .bucket(ctx.bucket())
            .key("doc")
            .if_match("\"stale\"")
            .body(ByteStream::from_static(b"BB"))
            .send()
            .await
            .expect_err("a stale ETag");
        assert_eq!(stale.raw_response().unwrap().status().as_u16(), 412);

        assert_eq!(&ctx.read_key("doc").await.unwrap()[..], b"AA");
        assert_eq!(&ctx.origin_bytes("doc").await[..], b"AA");

        ctx.writer
            .put_object()
            .bucket(ctx.bucket())
            .key("new")
            .if_none_match("*")
            .body(ByteStream::from_static(b"NEW"))
            .send()
            .await
            .expect("create when missing");
        assert_eq!(&ctx.read_key("new").await.unwrap()[..], b"NEW");
    }

    #[tokio::test]
    async fn bucket_reads_answer_as_s3_does_and_bucket_setup_is_refused() {
        let ctx = setup_test_server().await;
        let buckets = |client: &aws_sdk_s3::Client| {
            let client = client.clone();
            async move {
                let output = client.list_buckets().send().await.expect("list buckets");
                let mut names = (output.buckets().iter())
                    .filter_map(|b| b.name().map(str::to_owned))
                    .collect::<Vec<_>>();
                names.sort();
                names
            }
        };
        assert_eq!(
            buckets(&ctx.writer).await,
            buckets(&ctx.rustfs.client).await
        );
        ctx.writer
            .head_bucket()
            .bucket(ctx.bucket())
            .send()
            .await
            .expect("head bucket");

        let err = ctx
            .writer
            .create_bucket()
            .bucket("another")
            .send()
            .await
            .expect_err("refused");
        assert_eq!(err.raw_response().unwrap().status().as_u16(), 501);
    }

    #[tokio::test]
    async fn unusual_key_names_work() {
        let ctx = setup_test_server().await;
        // RustFS refuses an empty path segment such as `a//b`, with or without Cachey.
        let keys = ["a b", "ünïcödé", "a+b", "100%", "dir/", "q?x=1&y"];
        for key in keys {
            ctx.put_key(key, key.as_bytes()).await;
            assert_eq!(
                &ctx.read_key(key).await.unwrap()[..],
                key.as_bytes(),
                "{key}"
            );
            assert_eq!(&ctx.origin_bytes(key).await[..], key.as_bytes(), "{key}");
        }
        let (mut listed, _) = ctx.list_all(&ctx.writer, "", None, 1000).await;
        let mut expected = keys.map(str::to_owned).to_vec();
        listed.sort();
        expected.sort();
        assert_eq!(listed, expected);
        for key in keys {
            ctx.writer
                .delete_object()
                .bucket(ctx.bucket())
                .key(key)
                .send()
                .await
                .expect("delete");
            assert_eq!(ctx.read_key(key).await, Err(404), "{key}");
        }
    }

    #[tokio::test]
    async fn racing_writes_leave_what_s3_holds() {
        let ctx = setup_test_server().await;
        ctx.put_key("doc", b"first").await;
        assert_eq!(&ctx.read_key("doc").await.unwrap()[..], b"first");

        let writes = (0..8).map(|i| {
            let (writer, bucket) = (ctx.writer.clone(), ctx.bucket().to_owned());
            tokio::spawn(async move {
                writer
                    .put_object()
                    .bucket(bucket)
                    .key("doc")
                    .body(ByteStream::from(format!("write {i}").into_bytes()))
                    .send()
                    .await
                    .expect("put")
            })
        });
        for write in writes.collect::<Vec<_>>() {
            write.await.unwrap();
        }
        assert_eq!(
            ctx.read_key("doc").await.unwrap(),
            ctx.origin_bytes("doc").await
        );
    }
}

/// Objects that clients wrote straight to S3, listed in the table of direct writes Cachey watches.
mod direct_writes {
    use std::time::Duration;

    use aws_config::BehaviorVersion;
    use aws_sdk_dynamodb::{
        config::{Credentials, Region, SharedCredentialsProvider},
        types::{
            AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
            ScalarAttributeType,
        },
    };
    use bytes::Bytes;
    use testcontainers::{
        ContainerAsync, GenericImage,
        core::{WaitFor, wait::HttpWaitStrategy},
        runners::AsyncRunner,
    };

    use super::{DirectWrites, TestContext, start_server, upload_test_object};

    const TABLE: &str = "cachey-direct-writes-test";

    struct DirectWritesContext {
        cachey: TestContext,
        dynamodb: aws_sdk_dynamodb::Client,
        _dynamodb_container: ContainerAsync<GenericImage>,
    }

    async fn setup() -> DirectWritesContext {
        // `amazon/dynamodb-local`, the image the hydradb-application local stack runs. It answers
        // 400 to a bare GET once it serves requests; its log line comes earlier.
        let container = GenericImage::new("amazon/dynamodb-local", "2.5.3")
            .with_wait_for(WaitFor::http(
                HttpWaitStrategy::new("/")
                    .with_port(8000u16.into())
                    .with_expected_status_code(400u16),
            ))
            .start()
            .await
            .expect("Failed to start DynamoDB Local container");
        let port = container.get_host_port_ipv4(8000).await.unwrap();
        let config = aws_config::SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
            .endpoint_url(format!("http://127.0.0.1:{port}"))
            .region(Region::new("us-east-1"))
            .build();
        let dynamodb = aws_sdk_dynamodb::Client::new(&config);
        create_table(&dynamodb).await;
        let direct_writes = DirectWrites::new(&config, TABLE);
        let cachey = start_server(true, Some(direct_writes)).await;
        let ctx = DirectWritesContext {
            cachey,
            dynamodb,
            _dynamodb_container: container,
        };
        // Reads skip the cache until Cachey has checked the table. A handled row shows a check
        // ran; the pause covers the moment between its delete and the end of the check.
        ctx.save_row(format!("{}/probe", ctx.cachey.rustfs.bucket_name))
            .await;
        ctx.wait_until_handled().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        ctx
    }

    async fn create_table(client: &aws_sdk_dynamodb::Client) {
        client
            .create_table()
            .table_name(TABLE)
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name("object")
                    .key_type(KeyType::Hash)
                    .build()
                    .unwrap(),
            )
            .attribute_definitions(
                AttributeDefinition::builder()
                    .attribute_name("object")
                    .attribute_type(ScalarAttributeType::S)
                    .build()
                    .unwrap(),
            )
            .billing_mode(BillingMode::PayPerRequest)
            .send()
            .await
            .expect("create table");
    }

    impl DirectWritesContext {
        /// Writes `key` through Cachey, then reads it so its copy is cached.
        async fn cache(&self, key: &str, data: &'static [u8]) {
            let origin = &self.cachey.rustfs;
            upload_test_object(&self.cachey.writer, &origin.bucket_name, key, data.into()).await;
            assert_eq!(self.read(key).await, data);
        }

        /// Writes `key` straight to S3, as a client that cannot reach Cachey does.
        async fn write_direct(&self, key: &str, data: &'static [u8]) {
            let origin = &self.cachey.rustfs;
            upload_test_object(&origin.client, &origin.bucket_name, key, data.into()).await;
        }

        async fn read(&self, key: &str) -> Bytes {
            self.cachey
                .writer
                .get_object()
                .bucket(&self.cachey.rustfs.bucket_name)
                .key(key)
                .send()
                .await
                .expect("read through Cachey")
                .body
                .collect()
                .await
                .unwrap()
                .into_bytes()
        }

        async fn save_row(&self, object: String) {
            self.dynamodb
                .put_item()
                .table_name(TABLE)
                .item("object", AttributeValue::S(object))
                .send()
                .await
                .expect("save row");
        }

        async fn rows(&self) -> usize {
            self.dynamodb
                .scan()
                .table_name(TABLE)
                .consistent_read(true)
                .send()
                .await
                .expect("scan")
                .items()
                .len()
        }

        /// Waits for Cachey to handle and delete every row.
        async fn wait_until_handled(&self) {
            for _ in 0..100 {
                if self.rows().await == 0 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            panic!("Cachey left rows in the table");
        }
    }

    #[tokio::test]
    async fn a_row_drops_the_copy_of_its_object_only() {
        let ctx = setup().await;
        ctx.cache("a", b"a v1").await;
        ctx.cache("b", b"b v1").await;
        ctx.write_direct("a", b"a v2").await;
        ctx.write_direct("b", b"b v2").await;
        assert_eq!(ctx.read("a").await, &b"a v1"[..], "Cachey serves its copy");

        let bucket = &ctx.cachey.rustfs.bucket_name;
        ctx.save_row(format!("{bucket}/a")).await;
        ctx.save_row("a row naming no object".to_owned()).await;
        ctx.wait_until_handled().await;

        assert_eq!(ctx.read("a").await, &b"a v2"[..], "a's copy was dropped");
        assert_eq!(
            ctx.read("b").await,
            &b"b v1"[..],
            "b had no row, so its copy is kept"
        );
    }

    #[tokio::test]
    async fn reads_skip_the_cache_while_the_table_cannot_be_read() {
        let ctx = setup().await;
        ctx.cache("a", b"a v1").await;
        ctx.write_direct("a", b"a v2").await;
        assert_eq!(ctx.read("a").await, &b"a v1"[..], "Cachey serves its copy");

        ctx.dynamodb
            .delete_table()
            .table_name(TABLE)
            .send()
            .await
            .expect("delete table");
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(ctx.read("a").await, &b"a v2"[..], "the read went to S3");

        create_table(&ctx.dynamodb).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(
            ctx.read("a").await,
            &b"a v1"[..],
            "checks work again, so reads use the cache again"
        );
    }
}
