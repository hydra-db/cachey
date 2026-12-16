use aws_config::BehaviorVersion;
use aws_sdk_s3::config::Credentials;
use bytes::Bytes;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{WaitFor, wait::HttpWaitStrategy},
    runners::AsyncRunner,
};

pub struct RustfsTestContext {
    pub _container: ContainerAsync<GenericImage>,
    pub client: aws_sdk_s3::Client,
    pub bucket_name: String,
}

pub async fn setup_rustfs() -> RustfsTestContext {
    let container = GenericImage::new("rustfs/rustfs", "1.0.0-alpha.98")
        .with_wait_for(WaitFor::http(
            HttpWaitStrategy::new("/health/ready")
                .with_port(9000u16.into())
                .with_expected_status_code(200u16),
        ))
        .with_env_var("RUSTFS_ADDRESS", ":9000")
        .with_env_var("RUSTFS_ACCESS_KEY", "rustfsadmin")
        .with_env_var("RUSTFS_SECRET_KEY", "rustfsadmin")
        .with_cmd(["/data"])
        .start()
        .await
        .expect("Failed to start RustFS container");

    let host_port = container
        .get_host_port_ipv4(9000)
        .await
        .expect("Failed to get host port");

    let client = s3_client(&format!("http://127.0.0.1:{host_port}"), "rustfsadmin");

    let bucket_name = "test-bucket";
    client
        .create_bucket()
        .bucket(bucket_name)
        .send()
        .await
        .expect("Failed to create bucket");

    RustfsTestContext {
        _container: container,
        client,
        bucket_name: bucket_name.to_string(),
    }
}

/// A client for `endpoint` that signs with `key` as both its access key and secret.
pub fn s3_client(endpoint: &str, key: &str) -> aws_sdk_s3::Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .credentials_provider(Credentials::new(key, key, None, None, "test"))
        .endpoint_url(endpoint)
        .force_path_style(true)
        .region(aws_sdk_s3::config::Region::new("us-east-1"))
        .build();
    aws_sdk_s3::Client::from_conf(config)
}

pub async fn upload_test_object(client: &aws_sdk_s3::Client, bucket: &str, key: &str, data: Bytes) {
    client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(data.into())
        .send()
        .await
        .expect("Failed to upload object");
}
