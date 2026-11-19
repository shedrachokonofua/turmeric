//! S3-compatible object storage for replay chunks, content-addressed assets
//! and sourcemaps (spec §8.2). Ceph RGW in production, MinIO in CI and dev.
//!
//! The client is [`rusty-s3`] (Sans-IO request signing and XML parsing) on
//! [`reqwest`]: the smallest maintained combination that covers path-style
//! endpoints, conditional writes and presigned reads. `rusty-s3` itself has
//! three runtime dependencies (`jiff`, `url`, `percent-encoding`) plus the
//! RustCrypto MAC crates, where `aws-sdk-s3` pulls in the Smithy stack and
//! `object_store` pulls in Hyper/`quick-xml`/`md-5` and `aws-lc-rs` on top of
//! the same HTTP client.
//!
//! Requests are sent as presigned URLs: the signature lives in the query
//! string, so headers such as `If-None-Match` are signed through the action's
//! header map without a separate signing path. Every request is signed
//! immediately before it is sent, with [`REQUEST_EXPIRY`] to spare.
//! Conditional PUTs request connection closure: MinIO can reject them before
//! consuming the upload and close without advertising it in the response.
//! Other operations retain normal connection pooling.
//!
//! `reqwest` is built with `rustls-no-provider`, so Rustls needs a process
//! crypto provider. [`ensure_crypto_provider`] installs the one already in the
//! dependency tree through `async-nats` (ring); every constructor calls it and
//! role binaries call it before telemetry, so an HTTPS OTLP endpoint is not the
//! first TLS user.

use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use rusty_s3::actions::{
    DeleteObject, GetObject, HeadBucket, HeadObject, ListObjectsV2, PutObject, S3Action,
};
use rusty_s3::{Bucket, Credentials, UrlStyle};
use url::Url;

pub mod keys;
pub mod replay;

pub use keys::{KeyError, KeyKind, asset_key, replay_key, sourcemap_key};

/// Presigned lifetime of the client's own requests. Long enough for a replay
/// chunk upload over a slow link, short enough that a leaked URL is useless.
const REQUEST_EXPIRY: Duration = Duration::from_secs(300);
/// Connect timeout, so a wrong endpoint fails startup instead of hanging it.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Whole-request timeout. Replay chunks are small; a stuck body read should
/// fail the batch and let the SDK retry.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// S3's maximum presigned-URL lifetime (seven days).
const MAX_PRESIGN_SECS: u64 = 604_800;

/// Connection settings for an S3-compatible endpoint.
///
/// Credentials come from the environment (`TURMERIC_S3_ACCESS_KEY_ID`,
/// `TURMERIC_S3_SECRET_ACCESS_KEY` in `turmeric.toml` deployments) and are
/// redacted from [`Debug`].
#[derive(Clone, PartialEq, Eq)]
pub struct StorageConfig {
    /// Endpoint base URL, such as `http://127.0.0.1:9000` or
    /// `https://rgw.example.test:7480`.
    pub endpoint: String,
    /// Bucket that holds every Turmeric object.
    pub bucket: String,
    /// SigV4 region; RGW and MinIO ignore it beyond validating the scope.
    pub region: String,
    /// Path-style URLs (`endpoint/bucket/key`) instead of virtual-hosted
    /// style. RGW deployments behind an endpoint almost always want this.
    pub path_style: bool,
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl fmt::Debug for StorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("path_style", &self.path_style)
            .field("access_key_id", &"<redacted>")
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
}

/// An S3 client for one bucket.
#[derive(Clone)]
pub struct Storage {
    bucket: Bucket,
    credentials: Credentials,
    client: reqwest::Client,
}

impl fmt::Debug for Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Storage")
            .field("bucket", &self.bucket.name())
            .finish_non_exhaustive()
    }
}

/// One page of a prefix listing. `next_continuation` is `None` on the last page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectPage {
    pub entries: Vec<ObjectEntry>,
    pub next_continuation: Option<String>,
}

/// A listed object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectEntry {
    pub key: String,
    pub size: u64,
}

/// A `HEAD` result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub size: u64,
    pub etag: Option<String>,
    /// Durable attribution for replay asset accounting.
    pub accounting_owner: Option<String>,
}

/// Whether a conditional put created the object or found it already there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOutcome {
    Created,
    AlreadyExists,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid object storage endpoint {endpoint:?}: {source}")]
    Endpoint {
        endpoint: String,
        #[source]
        source: url::ParseError,
    },
    #[error("invalid object storage bucket {bucket:?}: {source}")]
    Bucket {
        bucket: String,
        #[source]
        source: rusty_s3::BucketError,
    },
    #[error("cannot build the object storage HTTP client: {0}")]
    Client(#[source] reqwest::Error),
    #[error("object storage request for {target:?} failed: {source}")]
    Transport {
        target: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("object storage returned {status} for {target:?}: {message}")]
    Status {
        status: u16,
        target: String,
        message: String,
    },
    #[error("object storage has no {target:?}")]
    NotFound { target: String },
    #[error("object {target:?} exceeds the {limit} byte read limit")]
    Oversized { target: String, limit: usize },
    #[error("presigned URL expiry must be between 1 and {MAX_PRESIGN_SECS} seconds")]
    Expiry,
    #[error("a list page must request between 1 and 1000 keys")]
    PageSize,
    #[error("cannot parse the list of {prefix:?}: {message}")]
    List { prefix: String, message: String },
}

impl Error {
    /// Whether the endpoint reported the target as absent.
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        matches!(
            self,
            Self::NotFound { .. } | Self::Status { status: 404, .. }
        )
    }
}

/// Installs ring as the process-wide Rustls crypto provider, if no component
/// has installed one yet.
///
/// `reqwest` is built with `rustls-no-provider` (the alternative is compiling
/// aws-lc-rs); Rustls panics when a TLS client is built without a provider.
/// Installing an existing provider is not an error: whichever component runs
/// first wins, and ring is already compiled for `async-nats`.
pub fn ensure_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

impl Storage {
    /// Connects to `config.endpoint`; no request is sent until the first
    /// operation.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Endpoint`] or [`Error::Bucket`] when the endpoint URL
    /// or bucket cannot form S3 URLs, and [`Error::Client`] when the HTTP
    /// client cannot be built.
    pub fn new(config: &StorageConfig) -> Result<Self, Error> {
        ensure_crypto_provider();
        let endpoint = Url::parse(&config.endpoint).map_err(|source| Error::Endpoint {
            endpoint: config.endpoint.clone(),
            source,
        })?;
        let style = if config.path_style {
            UrlStyle::Path
        } else {
            UrlStyle::VirtualHost
        };
        let bucket = Bucket::new(
            endpoint,
            style,
            config.bucket.clone(),
            config.region.clone(),
        )
        .map_err(|source| Error::Bucket {
            bucket: config.bucket.clone(),
            source,
        })?;
        let client = reqwest::Client::builder()
            .user_agent(concat!("turmeric-objects/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(Error::Client)?;
        Ok(Self {
            bucket,
            credentials: Credentials::new(
                config.access_key_id.clone(),
                config.secret_access_key.clone(),
            ),
            client,
        })
    }

    /// The bucket this client writes to.
    #[must_use]
    pub fn bucket(&self) -> &str {
        self.bucket.name()
    }

    /// Writes `body` at `key`, replacing any existing object.
    ///
    /// # Errors
    ///
    /// Any transport or non-2xx response.
    pub async fn put(
        &self,
        key: &str,
        body: Bytes,
        content_type: Option<&str>,
    ) -> Result<(), Error> {
        let mut action = PutObject::new(&self.bucket, Some(&self.credentials), key);
        if let Some(content_type) = content_type {
            action.headers_mut().insert("content-type", content_type);
        }
        let mut request = self.client.put(action.sign(REQUEST_EXPIRY));
        if let Some(content_type) = content_type {
            request = request.header(reqwest::header::CONTENT_TYPE, content_type);
        }
        let response = self.send(request.body(body), key).await?;
        self.check(response, key).await?;
        Ok(())
    }

    /// Writes `body` at `key` only when the key does not exist yet, which is
    /// the content-addressed write: the same bytes for the same hash are a
    /// no-op success rather than a replacement.
    ///
    /// # Errors
    ///
    /// Any transport or unexpected status. A failed `If-None-Match` is
    /// [`PutOutcome::AlreadyExists`], not an error.
    pub async fn put_if_absent(
        &self,
        key: &str,
        body: Bytes,
        content_type: Option<&str>,
    ) -> Result<PutOutcome, Error> {
        self.put_if_absent_owned(key, body, content_type, None)
            .await
    }

    /// Conditional put with durable replay accounting attribution.
    pub async fn put_if_absent_owned(
        &self,
        key: &str,
        body: Bytes,
        content_type: Option<&str>,
        owner: Option<&str>,
    ) -> Result<PutOutcome, Error> {
        let mut action = PutObject::new(&self.bucket, Some(&self.credentials), key);
        action.headers_mut().insert("if-none-match", "*");
        if let Some(owner) = owner {
            action
                .headers_mut()
                .insert("x-amz-meta-accounting-owner", owner);
        }
        if let Some(content_type) = content_type {
            action.headers_mut().insert("content-type", content_type);
        }
        let mut request = self
            .client
            .put(action.sign(REQUEST_EXPIRY))
            .header("if-none-match", "*")
            // MinIO can reject before consuming the upload, then close without
            // a response Connection header. Do not pool that closing socket.
            .header(reqwest::header::CONNECTION, "close");
        if let Some(owner) = owner {
            request = request.header("x-amz-meta-accounting-owner", owner);
        }
        if let Some(content_type) = content_type {
            request = request.header(reqwest::header::CONTENT_TYPE, content_type);
        }
        let response = self.send(request.body(body), key).await?;
        if response.status().as_u16() == 412 {
            tracing::debug!(key, "content-addressed object already exists");
            return Ok(PutOutcome::AlreadyExists);
        }
        self.check(response, key).await?;
        Ok(PutOutcome::Created)
    }

    /// Reads an object.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for a missing key, otherwise any transport or
    /// non-2xx response.
    pub async fn get(&self, key: &str) -> Result<Bytes, Error> {
        let action = GetObject::new(&self.bucket, Some(&self.credentials), key);
        let response = self
            .send(self.client.get(action.sign(REQUEST_EXPIRY)), key)
            .await?;
        let response = self.check(response, key).await?;
        response.bytes().await.map_err(|source| Error::Transport {
            target: key.to_owned(),
            source,
        })
    }
    /// Reads at most `limit` bytes. An object larger than `limit` is
    /// [`Error::Oversized`], even when the server ignores the Range header.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for a missing key, [`Error::Oversized`] past
    /// `limit`, otherwise any transport or non-2xx response.
    pub async fn get_limited(&self, key: &str, limit: usize) -> Result<Bytes, Error> {
        let action = GetObject::new(&self.bucket, Some(&self.credentials), key);
        let end = u64::try_from(limit).unwrap_or(u64::MAX);
        let request = self
            .client
            .get(action.sign(REQUEST_EXPIRY))
            .header(reqwest::header::RANGE, format!("bytes=0-{end}"));
        let response = self.send(request, key).await?;
        if response.status().as_u16() == 416 {
            return Ok(Bytes::new());
        }
        let mut response = self.check(response, key).await?;
        let known = response
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.rsplit('/').next())
            .and_then(|value| value.parse::<u64>().ok());
        if known.is_some_and(|size| size > end) {
            return Err(Error::Oversized {
                target: key.to_owned(),
                limit,
            });
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|source| Error::Transport {
            target: key.to_owned(),
            source,
        })? {
            if chunk.len() > limit.saturating_sub(bytes.len()) {
                return Err(Error::Oversized {
                    target: key.to_owned(),
                    limit,
                });
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(Bytes::from(bytes))
    }

    /// Reads an object's metadata without its body.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for a missing key, otherwise any transport or
    /// non-2xx response.
    pub async fn head(&self, key: &str) -> Result<ObjectMeta, Error> {
        let action = HeadObject::new(&self.bucket, Some(&self.credentials), key);
        let response = self
            .send(self.client.head(action.sign(REQUEST_EXPIRY)), key)
            .await?;
        let response = self.check(response, key).await?;
        let headers = response.headers();
        let size = headers
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        let etag = headers
            .get(reqwest::header::ETAG)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let accounting_owner = response
            .headers()
            .get("x-amz-meta-accounting-owner")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        Ok(ObjectMeta {
            size,
            etag,
            accounting_owner,
        })
    }

    /// Deletes an object. Deleting a key that is already gone succeeds, which
    /// makes retention cleanup safe to repeat.
    ///
    /// # Errors
    ///
    /// Any transport or unexpected non-2xx response.
    pub async fn delete(&self, key: &str) -> Result<(), Error> {
        let action = DeleteObject::new(&self.bucket, Some(&self.credentials), key);
        let response = self
            .send(self.client.delete(action.sign(REQUEST_EXPIRY)), key)
            .await?;
        if response.status().as_u16() == 404 {
            return Ok(());
        }
        self.check(response, key).await?;
        Ok(())
    }

    /// Lists every object whose key starts with `prefix`, following
    /// continuation tokens.
    ///
    /// # Errors
    ///
    /// Any transport or non-2xx response, or a response that is not a
    /// `ListBucketResult`.
    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectEntry>, Error> {
        let mut entries = Vec::new();
        let mut continuation = None::<String>;
        loop {
            let page = self
                .list_page(prefix, 1000, continuation.as_deref())
                .await?;
            entries.extend(page.entries);
            match page.next_continuation {
                Some(token) => continuation = Some(token),
                None => break,
            }
        }
        Ok(entries)
    }

    /// Lists at most `max_keys` objects under `prefix`, starting after
    /// `continuation` when it is `Some`.
    ///
    /// One request, never a second page. S3's page ceiling is 1000 keys, and
    /// `max_keys` outside `1..=1000` is [`Error::PageSize`]. A continuation
    /// token is an opaque value returned by an earlier page of the same
    /// prefix; it does not change the prefix this call sends.
    ///
    /// # Errors
    ///
    /// [`Error::PageSize`] for an out-of-range page size, plus any transport
    /// or non-2xx response, or a response that is not a `ListBucketResult`.
    pub async fn list_page(
        &self,
        prefix: &str,
        max_keys: usize,
        continuation: Option<&str>,
    ) -> Result<ObjectPage, Error> {
        if !(1..=1000).contains(&max_keys) {
            return Err(Error::PageSize);
        }
        let mut action = ListObjectsV2::new(&self.bucket, Some(&self.credentials));
        action.with_prefix(prefix);
        action.with_max_keys(max_keys);
        if let Some(token) = continuation {
            action.with_continuation_token(token);
        }
        let target = format!("list {prefix:?}");
        let response = self
            .send(self.client.get(action.sign(REQUEST_EXPIRY)), &target)
            .await?;
        let response = self.check(response, &target).await?;
        let body = response.text().await.map_err(|source| Error::Transport {
            target: target.clone(),
            source,
        })?;
        let parsed = ListObjectsV2::parse_response(&body).map_err(|error| Error::List {
            prefix: prefix.to_owned(),
            message: error.to_string(),
        })?;
        Ok(Self::page_from_list(parsed))
    }

    /// Keeps the continuation token exactly when the response carries one.
    ///
    /// Page length does not decide this. Ceph RGW returns a truncated page with
    /// fewer keys than requested, and a final page can be exactly `max-keys` long
    /// with no token.
    fn page_from_list(page: rusty_s3::actions::ListObjectsV2Response) -> ObjectPage {
        ObjectPage {
            entries: page
                .contents
                .into_iter()
                .map(|object| ObjectEntry {
                    key: object.key,
                    size: object.size,
                })
                .collect(),
            next_continuation: page.next_continuation_token,
        }
    }

    /// A browser-fetchable `GET` URL for `key` that stops working after
    /// `expiry`. The maximum is seven days, S3's presigned-URL limit.
    ///
    /// # Errors
    ///
    /// [`Error::Expiry`] when `expiry` is zero or longer than seven days.
    pub fn presigned_get(&self, key: &str, expiry: Duration) -> Result<Url, Error> {
        let secs = expiry.as_secs();
        if !(1..=MAX_PRESIGN_SECS).contains(&secs) {
            return Err(Error::Expiry);
        }
        let action = GetObject::new(&self.bucket, Some(&self.credentials), key);
        Ok(action.sign(Duration::from_secs(secs)))
    }

    /// `HEAD` on the bucket itself, so a role can fail fast on a wrong
    /// endpoint, credential or bucket name.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] when the bucket does not exist, otherwise any
    /// transport or non-2xx response.
    pub async fn verify_bucket(&self) -> Result<(), Error> {
        let target = format!("bucket {:?}", self.bucket.name());
        let action = HeadBucket::new(&self.bucket, Some(&self.credentials));
        let response = self
            .send(self.client.head(action.sign(REQUEST_EXPIRY)), &target)
            .await?;
        self.check(response, &target).await?;
        Ok(())
    }

    async fn send(
        &self,
        request: reqwest::RequestBuilder,
        target: &str,
    ) -> Result<reqwest::Response, Error> {
        request.send().await.map_err(|source| Error::Transport {
            target: target.to_owned(),
            source,
        })
    }

    /// Maps a non-2xx response to [`Error::NotFound`] or [`Error::Status`],
    /// carrying the endpoint's XML message when it sent one.
    async fn check(
        &self,
        response: reqwest::Response,
        target: &str,
    ) -> Result<reqwest::Response, Error> {
        let status = response.status();
        if status.is_success() {
            tracing::debug!(target, %status, "object storage request");
            return Ok(response);
        }
        if status.as_u16() == 404 {
            return Err(Error::NotFound {
                target: target.to_owned(),
            });
        }
        let message = response.text().await.unwrap_or_default();
        Err(Error::Status {
            status: status.as_u16(),
            target: target.to_owned(),
            message: message.trim().to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> StorageConfig {
        StorageConfig {
            endpoint: "http://127.0.0.1:9000".to_owned(),
            bucket: "turmeric".to_owned(),
            region: "us-east-1".to_owned(),
            path_style: true,
            access_key_id: "access-key".to_owned(),
            secret_access_key: "secret-key".to_owned(),
        }
    }

    #[test]
    fn debug_redacts_credentials() {
        let printed = format!("{:?}", config());
        assert!(printed.contains("http://127.0.0.1:9000"), "{printed}");
        assert!(!printed.contains("access-key"), "{printed}");
        assert!(!printed.contains("secret-key"), "{printed}");
    }

    #[test]
    fn rejects_an_endpoint_that_cannot_carry_s3_urls() {
        let error = Storage::new(&StorageConfig {
            endpoint: "not a url".to_owned(),
            ..config()
        })
        .unwrap_err();
        assert!(matches!(error, Error::Endpoint { .. }), "{error:?}");

        let error = Storage::new(&StorageConfig {
            endpoint: "ftp://rgw.example.test".to_owned(),
            ..config()
        })
        .unwrap_err();
        assert!(matches!(error, Error::Bucket { .. }), "{error:?}");
    }

    #[test]
    fn presigned_urls_carry_the_requested_expiry_and_bucket_path() {
        let storage = Storage::new(&config()).unwrap();
        assert_eq!(storage.bucket(), "turmeric");
        let url = storage
            .presigned_get("assets/dev/0123456789abcdef", Duration::from_secs(60))
            .unwrap();
        let text = url.as_str();
        assert!(
            text.starts_with("http://127.0.0.1:9000/turmeric/assets/dev/0123456789abcdef?"),
            "{text}"
        );
        assert!(text.contains("X-Amz-Expires=60"), "{text}");
        assert!(text.contains("X-Amz-Signature="), "{text}");
    }

    #[test]
    fn rejects_presigned_expiry_outside_s3s_limit() {
        let storage = Storage::new(&config()).unwrap();
        for expiry in [Duration::ZERO, Duration::from_secs(MAX_PRESIGN_SECS + 1)] {
            assert!(matches!(
                storage.presigned_get("assets/dev/hash", expiry),
                Err(Error::Expiry)
            ));
        }
        assert!(
            storage
                .presigned_get("assets/dev/hash", Duration::from_secs(MAX_PRESIGN_SECS))
                .is_ok()
        );
    }
    #[test]
    fn a_short_truncated_page_keeps_its_continuation_token() {
        let page = ListObjectsV2::parse_response(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <KeyCount>1</KeyCount>
                <MaxKeys>1000</MaxKeys>
                <IsTruncated>true</IsTruncated>
                <Contents>
                    <Key>sourcemaps/p/r/a.js.map</Key>
                    <LastModified>2020-12-01T20:43:11.794Z</LastModified>
                    <ETag>"bfd537a51d15208163231b0711e0b1f3"</ETag>
                    <Size>4</Size>
                    <StorageClass>STANDARD</StorageClass>
                </Contents>
                <NextContinuationToken>opaque-more</NextContinuationToken>
                <EncodingType>url</EncodingType>
            </ListBucketResult>"#,
        )
        .expect("parses");
        let page = Storage::page_from_list(page);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].key, "sourcemaps/p/r/a.js.map");
        assert_eq!(page.next_continuation.as_deref(), Some("opaque-more"));
    }

    #[test]
    fn a_full_page_without_a_token_is_the_end() {
        let page = ListObjectsV2::parse_response(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <KeyCount>1</KeyCount>
                <MaxKeys>1</MaxKeys>
                <IsTruncated>false</IsTruncated>
                <Contents>
                    <Key>sourcemaps/p/r/a.js.map</Key>
                    <LastModified>2020-12-01T20:43:11.794Z</LastModified>
                    <ETag>"bfd537a51d15208163231b0711e0b1f3"</ETag>
                    <Size>4</Size>
                    <StorageClass>STANDARD</StorageClass>
                </Contents>
                <EncodingType>url</EncodingType>
            </ListBucketResult>"#,
        )
        .expect("parses");
        let page = Storage::page_from_list(page);
        assert_eq!(page.entries.len(), 1);
        assert!(page.next_continuation.is_none());
    }
}
