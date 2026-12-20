use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use reqwest::{
    Certificate, Client, Method, RequestBuilder, Response, StatusCode, Url, header,
    redirect::Policy,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use zeroize::Zeroizing;

const SERVICE_ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const RESPONSE_LIMIT: usize = 64 << 20;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Resource {
    pub group: &'static str,
    pub version: &'static str,
    pub plural: &'static str,
}

impl Resource {
    pub const fn new(group: &'static str, version: &'static str, plural: &'static str) -> Self {
        Self {
            group,
            version,
            plural,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Configuration(&'static str),
    #[error("Kubernetes client configuration: {0}")]
    Io(#[from] io::Error),
    #[error("Kubernetes request failed")]
    Transport,
    #[error("Kubernetes API returned HTTP {status}")]
    Api { status: StatusCode, reason: String },
    #[error("Kubernetes API response exceeds its size bound")]
    TooLarge,
    #[error("Kubernetes API returned invalid JSON")]
    Decode,
    #[error("Kubernetes list returned a repeated continuation token")]
    InvalidContinuation,
}

impl Error {
    pub fn not_found(&self) -> bool {
        matches!(
            self,
            Self::Api {
                status: StatusCode::NOT_FOUND,
                ..
            }
        )
    }
    pub fn already_exists(&self) -> bool {
        matches!(self, Self::Api {status: StatusCode::CONFLICT, reason} if reason == "AlreadyExists")
    }
    pub(crate) fn retryable(&self) -> bool {
        matches!(self, Self::Transport | Self::Io(_))
            || matches!(self, Self::Api { status, .. }
                if status.is_server_error() || matches!(*status, StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT))
    }

    pub fn conflict(&self) -> bool {
        matches!(
            self,
            Self::Api {
                status: StatusCode::CONFLICT,
                ..
            }
        )
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone)]
pub struct Kubernetes {
    fence: Option<(String, String)>,
    endpoint: Url,
    token_file: Option<PathBuf>,
    client: Client,
}

impl Kubernetes {
    pub fn in_cluster(timeout: Duration) -> Result<Self> {
        let host = std::env::var("KUBERNETES_SERVICE_HOST").unwrap_or_default();
        let port = std::env::var("KUBERNETES_SERVICE_PORT").unwrap_or_default();
        if host.is_empty() || port.is_empty() {
            return Err(Error::Configuration(
                "KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are required",
            ));
        }
        let host = if host.contains(':') {
            format!("[{host}]")
        } else {
            host
        };
        let root = Path::new(SERVICE_ACCOUNT);
        Self::new(
            &format!("https://{host}:{port}"),
            Some(root.join("token")),
            Some(&root.join("ca.crt")),
            timeout,
        )
    }

    pub fn new(
        endpoint: &str,
        token_file: Option<PathBuf>,
        ca_file: Option<&Path>,
        timeout: Duration,
    ) -> Result<Self> {
        let endpoint = Url::parse(endpoint)
            .map_err(|_| Error::Configuration("invalid Kubernetes API endpoint"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || !endpoint.has_host()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(Error::Configuration("invalid Kubernetes API endpoint"));
        }
        let mut client = Client::builder().timeout(timeout).redirect(Policy::none());
        if let Some(ca_file) = ca_file {
            let certificates = Certificate::from_pem_bundle(&std::fs::read(ca_file)?)
                .map_err(|_| Error::Configuration("invalid Kubernetes CA bundle"))?;
            if certificates.is_empty() {
                return Err(Error::Configuration("invalid Kubernetes CA bundle"));
            }
            client = client.tls_certs_only(certificates);
        }
        Ok(Self {
            fence: None,
            endpoint,
            token_file,
            client: client.build().map_err(|_| Error::Transport)?,
        })
    }

    pub fn fenced(&self, namespace: String, identity: String) -> Self {
        Self {
            fence: Some((namespace, identity)),
            ..self.clone()
        }
    }

    async fn verify_writer(&self) -> Result<()> {
        let Some((namespace, identity)) = &self.fence else {
            return Ok(());
        };
        let url = self.url(
            Resource::new("coordination.k8s.io", "v1", "leases"),
            Some(namespace),
            &["gantry"],
        )?;
        let response = self
            .authenticated_request(Method::GET, url)?
            .send()
            .await
            .map_err(|_| Error::Transport)?;
        if !response.status().is_success() {
            return Err(Error::Transport);
        }
        let lease: Value = serde_json::from_slice(&response_bytes(response, 65536).await?)
            .map_err(|_| Error::Decode)?;
        let fresh = lease["spec"]["renewTime"]
            .as_str()
            .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
            .is_some_and(|time| time + chrono::Duration::seconds(20) > chrono::Utc::now());
        if !fresh || lease["spec"]["holderIdentity"].as_str() != Some(identity.as_str()) {
            return Err(Error::Configuration("delivery lease is stale or lost"));
        }
        Ok(())
    }

    pub async fn get(
        &self,
        resource: Resource,
        namespace: Option<&str>,
        name: &str,
    ) -> Result<Value> {
        let url = self.url(resource, namespace, &[name])?;
        self.json(Method::GET, url, None, "application/json").await
    }

    pub async fn list(
        &self,
        resource: Resource,
        namespace: Option<&str>,
        options: &[(&str, &str)],
    ) -> Result<Vec<Value>> {
        #[derive(Deserialize)]
        struct Page {
            #[serde(default)]
            items: Vec<Value>,
            #[serde(default)]
            metadata: ListMetadata,
        }
        #[derive(Default, Deserialize)]
        struct ListMetadata {
            #[serde(default, rename = "continue")]
            next: String,
        }
        let mut base = self.url(resource, namespace, &[])?;
        if !options.is_empty() {
            base.query_pairs_mut().extend_pairs(options.iter().copied());
        }
        let mut continuation = String::new();
        let mut seen = std::collections::HashSet::new();
        let mut items = Vec::new();
        loop {
            let mut url = base.clone();
            if !continuation.is_empty() {
                url.query_pairs_mut().append_pair("continue", &continuation);
            }
            let page: Page = self
                .json(Method::GET, url, None, "application/json")
                .await?;
            items.extend(page.items);
            continuation = page.metadata.next;
            if continuation.is_empty() {
                return Ok(items);
            }
            if !seen.insert(continuation.clone()) {
                return Err(Error::InvalidContinuation);
            }
        }
    }

    pub async fn create(
        &self,
        resource: Resource,
        namespace: &str,
        object: &Value,
    ) -> Result<Value> {
        let url = self.url(resource, Some(namespace), &[])?;
        self.json(Method::POST, url, Some(object), "application/json")
            .await
    }

    pub async fn update(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        object: &Value,
    ) -> Result<Value> {
        let url = self.url(resource, Some(namespace), &[name])?;
        self.json(Method::PUT, url, Some(object), "application/json")
            .await
    }

    pub async fn update_status(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        object: &Value,
    ) -> Result<Value> {
        let url = self.url(resource, Some(namespace), &[name, "status"])?;
        self.json(Method::PUT, url, Some(object), "application/json")
            .await
    }

    pub async fn merge_patch(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        patch: &Value,
    ) -> Result<Value> {
        let url = self.url(resource, Some(namespace), &[name])?;
        self.json(
            Method::PATCH,
            url,
            Some(patch),
            "application/merge-patch+json",
        )
        .await
    }

    pub async fn json_patch(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        patch: &Value,
    ) -> Result<Value> {
        let url = self.url(resource, Some(namespace), &[name])?;
        self.json(
            Method::PATCH,
            url,
            Some(patch),
            "application/json-patch+json",
        )
        .await
    }

    pub async fn delete(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        options: &Value,
    ) -> Result<()> {
        let url = self.url(resource, Some(namespace), &[name])?;
        self.request(Method::DELETE, url, Some(options), "application/json")
            .await?;
        Ok(())
    }

    fn url(&self, resource: Resource, namespace: Option<&str>, suffix: &[&str]) -> Result<Url> {
        let bad = |part: &str| part.is_empty() || matches!(part, "." | "..");
        if namespace.is_some_and(bad) || suffix.iter().any(|part| bad(part)) {
            return Err(Error::Configuration("invalid Kubernetes resource path"));
        }
        let mut url = self.endpoint.clone();
        {
            let mut path = url.path_segments_mut().expect("validated HTTP endpoint");
            path.pop_if_empty();
            if resource.group.is_empty() {
                path.extend(["api", resource.version]);
            } else {
                path.extend(["apis", resource.group, resource.version]);
            }
            if let Some(namespace) = namespace {
                path.extend(["namespaces", namespace]);
            }
            path.push(resource.plural);
            path.extend(suffix.iter().copied());
        }
        Ok(url)
    }

    async fn json<T: DeserializeOwned>(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
        content_type: &'static str,
    ) -> Result<T> {
        let body = response_bytes(
            self.request(method, url, body, content_type).await?,
            RESPONSE_LIMIT,
        )
        .await?;
        serde_json::from_slice(&body).map_err(|_| Error::Decode)
    }

    async fn request(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
        content_type: &'static str,
    ) -> Result<Response> {
        if method != Method::GET {
            self.verify_writer().await?;
        }
        let mut request = self
            .authenticated_request(method, url)?
            .header(header::ACCEPT, "application/json");
        if let Some(body) = body {
            request = request
                .header(header::CONTENT_TYPE, content_type)
                .json(body);
        }
        let response = request.send().await.map_err(|_| Error::Transport)?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let body = response_bytes(response, 64 << 10).await.unwrap_or_default();
        let reason = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|object| object.get("reason")?.as_str().map(str::to_owned))
            .unwrap_or_default();
        Err(Error::Api { status, reason })
    }

    fn authenticated_request(&self, method: Method, url: Url) -> Result<RequestBuilder> {
        let mut request = self.client.request(method, url);
        if let Some(path) = &self.token_file {
            let token = Zeroizing::new(std::fs::read_to_string(path)?);
            request = request.bearer_auth(token.trim());
        }
        Ok(request)
    }
}

async fn response_bytes(mut response: Response, max: usize) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > max as u64)
    {
        return Err(Error::TooLarge);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Error::Transport)? {
        if chunk.len() > max - body.len() {
            return Err(Error::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}
