use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use azure_core::http::headers::Headers;
use azure_core::http::policies::Policy;
use azure_core::http::{ClientOptions, Context, NoFormat, Request, RequestContent, Url};
use azure_storage_blob::models::BlockLookupList;
use azure_storage_blob::{BlobClient, BlobClientOptions, BlobServiceClient, BlobServiceClientOptions};
use base64::prelude::{BASE64_STANDARD, Engine};
use bytes::{Bytes, BytesMut};
use hmac::{Hmac, KeyInit, Mac};
use percent_encoding::percent_decode_str;
use sha2::Sha256;

use crate::config::services::Azure;

const BLOCK_SIZE: usize = 256 * 1024;

/// A flat, collision free blob path: `{contract}/{uuid}-{file name}`, with anything outside
/// `[A-Za-z0-9._-]` collapsed to `-` so client names can't shape the path or need escaping.
pub fn blob_path(contract_id: &str, file_name: &str) -> String {
    let safe = |value: &str| {
        let sanitized: String = value
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
            .collect();
        let trimmed = sanitized.trim_matches('.').trim_matches('-');

        trimmed.to_owned()
    };

    let contract_id = safe(contract_id);
    let name = safe(file_name);

    if name.is_empty() {
        format!("{contract_id}/{}", uuid::Uuid::new_v4())
    } else {
        format!("{contract_id}/{}-{name}", uuid::Uuid::new_v4())
    }
}

pub struct Blobs {
    client: BlobServiceClient,
    container: String,
    policy: Arc<dyn Policy>,
}

impl Blobs {
    pub fn from_config(azure: &Azure) -> laravel::Result<Self> {
        let endpoint = Url::parse(&azure.endpoint)
            .map_err(|error| laravel::abort_with(500, format!("invalid AZURE_BLOB_ENDPOINT: {error}")))?;

        let key = BASE64_STANDARD
            .decode(&azure.key)
            .map_err(|error| laravel::abort_with(500, format!("invalid AZURE_STORAGE_KEY: {error}")))?;

        let policy = Arc::new(SharedKeyPolicy {
            account: azure.account.clone(),
            key,
        });

        let client = BlobServiceClient::new(
            endpoint,
            None,
            Some(BlobServiceClientOptions {
                client_options: ClientOptions {
                    per_try_policies: vec![policy.clone() as Arc<dyn Policy>],
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .map_err(upstream)?;

        Ok(Self {
            client,
            container: azure.container.clone(),
            policy,
        })
    }

    pub async fn ensure_container(&self) -> laravel::Result<()> {
        let container = self.client.blob_container_client(&self.container);

        match container.exists().await {
            Ok(true) => Ok(()),
            Ok(false) => container.create(None).await.map_err(upstream).map(|_| ()),
            Err(error) => Err(upstream(error)),
        }
    }

    pub async fn begin(&self, path: &str, content_type: Option<&str>) -> laravel::Result<BlockStager> {
        self.ensure_container().await?;

        Ok(BlockStager {
            path: format!("{}/{}", self.container, path),
            blob: path.to_owned(),
            content_type: content_type.map(str::to_owned),
            blocks: Arc::new(self.client_for(path)?.block_blob_client()),
            buffer: BytesMut::with_capacity(BLOCK_SIZE),
            block_id: 0,
            staged: Vec::new(),
            in_flight: VecDeque::new(),
            total: 0,
            completed: false,
        })
    }

    /// A blob client for `path`, carrying the shared-key policy.
    pub fn client_for(&self, path: &str) -> laravel::Result<BlobClient> {
        let container_url = self.client.blob_container_client(&self.container).url().clone();
        let mut blob_url = container_url;
        blob_url.set_path(&format!("{}/{}", blob_url.path().trim_end_matches('/'), path));

        BlobClient::new(
            blob_url,
            None,
            Some(BlobClientOptions {
                client_options: ClientOptions {
                    per_try_policies: vec![self.policy.clone() as Arc<dyn Policy>],
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .map_err(upstream)
    }

    /// Whether a committed blob exists at `path`.
    pub async fn blob_exists(&self, path: &str) -> laravel::Result<bool> {
        let client = self.client_for(path)?;

        client.exists().await.map_err(upstream)
    }
}

pub struct Upload {
    pub path: String,
    pub bytes: u64,
    pub blocks: u32,
}

/// How many block uploads may be in flight at once. When Azure slows one down, the next chunks
/// keep arriving and filling the remaining slot, so a slow reply doesn't stall the read side.
const CONCURRENCY: usize = 2;

type Pending = Pin<Box<dyn Future<Output = laravel::Result<()>> + Send>>;

/// Streams chunks into staged block blob blocks, committing them as one blob on
/// [`finish`](Self::finish). Memory stays bounded by `BLOCK_SIZE` per staged block plus
/// `CONCURRENCY` in-flight uploads, whatever the upload's size.
pub struct BlockStager {
    /// `{container}/{path}`, for logs.
    path: String,
    /// The path inside the container, what readers use.
    blob: String,
    content_type: Option<String>,
    blocks: Arc<azure_storage_blob::clients::BlockBlobClient>,
    buffer: BytesMut,
    block_id: u32,
    staged: Vec<Vec<u8>>,
    in_flight: VecDeque<Pending>,
    total: u64,
    completed: bool,
}

/// Abandoned uploads leave uncommitted blocks behind, which the service garbage-collects after
/// seven days; blob names are unique, so nothing conflicts with a later upload. There's no API
/// to delete uncommitted blocks, so the drop only records what happened.
impl Drop for BlockStager {
    fn drop(&mut self) {
        if self.completed {
            return;
        }

        tracing::warn!(
            path = %self.path,
            received = self.total,
            staged_blocks = self.block_id,
            in_flight = self.in_flight.len(),
            "upload abandoned before the blob was committed"
        );
    }
}

impl BlockStager {
    pub async fn push(&mut self, chunk: Bytes) -> laravel::Result<()> {
        self.total += chunk.len() as u64;
        self.buffer.extend_from_slice(&chunk);

        while self.buffer.len() >= BLOCK_SIZE {
            let block = self.buffer.split_to(BLOCK_SIZE).freeze();
            self.stage(block).await?;
        }

        Ok(())
    }

    pub async fn finish(mut self) -> laravel::Result<Upload> {
        if !self.buffer.is_empty() {
            let block = std::mem::take(&mut self.buffer).freeze();
            self.stage(block).await?;
        }

        while let Some(pending) = self.in_flight.pop_front() {
            pending.await?;
        }

        let list = BlockLookupList {
            committed: None,
            uncommitted: None,
            latest: Some(self.staged.clone()),
        };

        let content: RequestContent<BlockLookupList, _> = list.try_into().map_err(upstream)?;

        let options = self.content_type.as_ref().map(|content_type| {
            azure_storage_blob::models::BlockBlobClientCommitBlockListOptions {
                blob_content_type: Some(content_type.clone()),
                ..Default::default()
            }
        });

        self.blocks
            .commit_block_list(content, options)
            .await
            .map_err(upstream)?;

        self.completed = true;

        Ok(Upload {
            path: self.blob.clone(),
            bytes: self.total,
            blocks: self.block_id,
        })
    }

    async fn stage(&mut self, block: Bytes) -> laravel::Result<()> {
        let id = self.next_block_id();
        self.staged.push(id.clone());

        let length = block.len() as u64;
        let content: RequestContent<Bytes, NoFormat> = block.into();
        let client = self.blocks.clone();

        let pending = async move {
            client.stage_block(&id, length, content, None).await.map_err(upstream)?;

            Ok(())
        };

        self.in_flight.push_back(Box::pin(pending));

        if self.in_flight.len() > CONCURRENCY {
            self.in_flight.pop_front().unwrap().await?;
        }

        Ok(())
    }

    fn next_block_id(&mut self) -> Vec<u8> {
        let id = format!("{:08}", self.block_id);
        self.block_id += 1;
        id.into_bytes()
    }
}

fn upstream(error: impl std::fmt::Display) -> laravel::Error {
    laravel::abort_with(502, format!("blob storage error: {error}"))
}

/// Signs every request with the account's shared key, the one auth the new Azure SDK doesn't
/// ship (https://github.com/Azure/azure-sdk-for-rust/issues/2975) but Azurite needs over HTTP.
#[derive(Debug)]
struct SharedKeyPolicy {
    account: String,
    key: Vec<u8>,
}

#[async_trait]
impl Policy for SharedKeyPolicy {
    async fn send(
        &self,
        ctx: &Context,
        request: &mut Request,
        next: &[Arc<dyn Policy>],
    ) -> azure_core::Result<azure_core::http::AsyncRawResponse> {
        let date = http_date();
        request.insert_header("x-ms-date", date);

        let signature = sign(&self.account, &self.key, request);
        let authorization = format!("SharedKey {}:{}", self.account, signature);
        request.insert_header("authorization", authorization);

        next[0].send(ctx, request, &next[1..]).await
    }
}

fn sign(account: &str, key: &[u8], request: &Request) -> String {
    let string_to_sign = string_to_sign(account, request);
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(string_to_sign.as_bytes());

    BASE64_STANDARD.encode(mac.finalize().into_bytes())
}

fn string_to_sign(account: &str, request: &Request) -> String {
    let headers = request.headers();
    let header = |name: &'static str| headers.get_optional_str(&name.into()).unwrap_or_default().to_owned();

    // The transport adds the body's length when it knows it, so sign what the wire will carry,
    // not what the request headers hold so far.
    let content_length = headers
        .get_optional_str(&"content-length".into())
        .map(str::to_owned)
        .or_else(|| request.body().len().map(|length| length.to_string()))
        .filter(|length| length != "0")
        .unwrap_or_default();

    format!(
        "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}{}",
        request.method().as_str(),
        header("content-encoding"),
        header("content-language"),
        content_length,
        header("content-md5"),
        header("content-type"),
        header("date"),
        header("if-modified-since"),
        header("if-match"),
        header("if-none-match"),
        header("if-unmodified-since"),
        header("range"),
        canonicalized_headers(headers),
        canonicalized_resource(account, request.url()),
    )
}

fn canonicalized_headers(headers: &Headers) -> String {
    let mut values: Vec<(String, String)> = headers
        .iter()
        .filter(|(name, _)| name.as_str().starts_with("x-ms-"))
        .map(|(name, value)| (name.as_str().to_ascii_lowercase(), value.as_str().to_owned()))
        .filter(|(_, value)| !value.is_empty())
        .collect();

    values.sort();

    values
        .into_iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect()
}

fn canonicalized_resource(account: &str, url: &Url) -> String {
    let segments: Vec<String> = url
        .path_segments()
        .map(|segments| {
            segments
                .map(|segment| percent_decode_str(segment).decode_utf8_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();

    // Azurite's IP style URL keeps the account in the path, and its shared key check expects
    // the account prefixed there a second time; the service's own URLs don't carry it at all.
    let mut resource = format!("/{account}");
    for segment in segments {
        resource.push('/');
        resource.push_str(&segment);
    }

    let mut params: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for (key, value) in url.query_pairs() {
        params
            .entry(key.to_ascii_lowercase())
            .or_default()
            .push(value.into_owned());
    }
    for (key, mut values) in params {
        values.sort();
        resource.push('\n');
        resource.push_str(&key);
        resource.push(':');
        resource.push_str(&values.join(","));
    }

    resource
}

fn http_date() -> String {
    jiff::Timestamp::now().strftime("%a, %d %b %Y %H:%M:%S GMT").to_string()
}
