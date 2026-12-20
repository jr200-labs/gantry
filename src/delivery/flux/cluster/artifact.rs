use std::{io::Read, time::Duration};

use flate2::read::MultiGzDecoder;
use reqwest::{Client, ClientBuilder, StatusCode, Url, redirect::Policy};
use serde_json::Value;

use super::{Config, Error, KUSTOMIZATION_VERSION, SYSTEM, bootstrap_names};
use crate::delivery::{flux::sha256, string};

const MAX_ARCHIVE: usize = 64 << 20;
const MAX_DECOMPRESSED: u64 = 128 << 20;
const MAX_MANIFEST: u64 = 1 << 20;
const ARTIFACT_PREFIX: &str = "/gitrepository/flux-system/flux-system/";

pub(super) fn client_builder() -> ClientBuilder {
    Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(Policy::none())
        .no_proxy()
}

pub(super) async fn fetch(
    client: &Client,
    source: &Value,
    config: &Config,
) -> Result<Vec<Value>, Error> {
    let url = artifact_url(
        string(source, "/status/artifact/url"),
        &config.artifact_host,
    )?;
    let expected = string(source, "/status/artifact/digest");
    let mut response = client
        .get(url)
        .send()
        .await
        .map_err(|source| Error::ArtifactRequest(source.without_url()))?;
    if response.status() != StatusCode::OK {
        return Err(Error::ArtifactStatus(response.status().as_u16()));
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_ARCHIVE as u64)
    {
        return Err(Error::Invalid(
            "Flux artifact exceeds cluster rollout limit",
        ));
    }
    let mut encoded = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|source| Error::ArtifactRequest(source.without_url()))?
    {
        if chunk.len() > MAX_ARCHIVE - encoded.len() {
            return Err(Error::Invalid(
                "Flux artifact exceeds cluster rollout limit",
            ));
        }
        encoded.extend_from_slice(&chunk);
    }
    let expected = expected.to_owned();
    let environment = config.environment.clone();
    tokio::task::spawn_blocking(move || manifests(&encoded, &expected, &environment))
        .await
        .map_err(|_| Error::Invalid("Flux artifact decoder task did not complete"))?
}

fn artifact_url(raw: &str, host: &str) -> Result<Url, Error> {
    let invalid =
        Error::Invalid("cluster artifact must come from the configured Flux source controller");
    let Some(authority) = raw
        .strip_prefix("http://")
        .and_then(|rest| rest.split_once('/').map(|(authority, _)| authority))
    else {
        return Err(invalid);
    };
    let url = Url::parse(raw).map_err(|_| {
        Error::Invalid("cluster artifact must come from the configured Flux source controller")
    })?;
    if authority.strip_suffix('.').unwrap_or(authority) != host
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || !url.path().starts_with(ARTIFACT_PREFIX)
    {
        return Err(invalid);
    }
    Ok(url)
}

fn manifests(encoded: &[u8], expected: &str, environment: &str) -> Result<Vec<Value>, Error> {
    if sha256(encoded) != expected {
        return Err(Error::Invalid(
            "Flux artifact digest does not match the synced source",
        ));
    }
    let mut archive = tar::Archive::new(MultiGzDecoder::new(encoded).take(MAX_DECOMPRESSED));
    let mut contents = [None, None];
    let paths = bootstrap_names().map(|name| format!("clusters/{environment}/{name}.yaml"));
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path_bytes();
        let path = path.strip_prefix(b"./").unwrap_or(&path);
        let Some(index) = paths
            .iter()
            .position(|expected| expected.as_bytes() == path)
        else {
            continue;
        };
        if !entry.header().entry_type().is_file() || entry.size() > MAX_MANIFEST {
            return Err(Error::Invalid(
                "invalid cluster bootstrap file in Flux artifact",
            ));
        }
        if contents[index].is_some() {
            return Err(Error::Invalid(
                "duplicate cluster bootstrap file in Flux artifact",
            ));
        }
        let mut value = Vec::with_capacity(entry.size() as usize);
        entry.read_to_end(&mut value)?;
        contents[index] = Some(value);
    }

    bootstrap_names()
        .into_iter()
        .zip(contents)
        .map(|(name, yaml)| {
            let yaml = yaml
                .filter(|yaml| !yaml.is_empty())
                .ok_or_else(|| Error::MissingBootstrap(name))?;
            bootstrap_manifest(name, &yaml)
        })
        .collect()
}

fn bootstrap_manifest(name: &'static str, yaml: &[u8]) -> Result<Value, Error> {
    let decode_error = |source| Error::BootstrapYaml { name, source };
    let mut decoded: serde_yaml_ng::Value =
        serde_yaml_ng::from_slice(yaml).map_err(decode_error)?;
    decoded.apply_merge().map_err(decode_error)?;
    let object = serde_json::to_value(decoded).map_err(|_| Error::InvalidBootstrap(name))?;
    if string(&object, "/apiVersion") != KUSTOMIZATION_VERSION
        || string(&object, "/kind") != "Kustomization"
        || string(&object, "/metadata/namespace") != SYSTEM
        || string(&object, "/metadata/name") != name
    {
        return Err(Error::InvalidBootstrap(name));
    }
    if !object["spec"].is_object() {
        return Err(Error::MissingSpec(name));
    }
    Ok(object)
}

#[cfg(test)]
mod tests {
    use flate2::{Compression, write::GzEncoder};

    use super::*;

    fn archive(entries: &[(&str, &[u8], tar::EntryType)]) -> Vec<u8> {
        let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
        for (path, contents, kind) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(*kind);
            header.set_size(contents.len() as u64);
            header.set_mode(0o600);
            header.set_cksum();
            tar.append_data(&mut header, path, *contents).unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap()
    }

    fn yaml(name: &str) -> String {
        format!(
            "apiVersion: {KUSTOMIZATION_VERSION}\nkind: Kustomization\nmetadata: {{namespace: {SYSTEM}, name: {name}}}\nspec: {{path: ./new/{name}}}\n"
        )
    }

    #[test]
    fn artifact_url_requires_the_pinned_flux_host_and_repository_path() {
        let host = "source-controller.flux-system.svc";
        let prefix = ARTIFACT_PREFIX;
        assert!(artifact_url(&format!("http://{host}.{prefix}commit.tar.gz"), host).is_ok());
        for rejected in [
            format!("http://different.example{prefix}commit.tar.gz"),
            format!("https://{host}{prefix}commit.tar.gz"),
            format!("http://{host}:80{prefix}commit.tar.gz"),
            format!("http://user@{host}{prefix}commit.tar.gz"),
            format!("http://{host}/other/commit.tar.gz"),
            format!("http://{host}{prefix}commit.tar.gz#fragment"),
            format!("http://{host}{prefix}../outside.tar.gz"),
        ] {
            assert!(artifact_url(&rejected, host).is_err(), "{rejected}");
        }
    }

    #[tokio::test]
    async fn artifact_fetch_refuses_redirects_and_accepts_verified_bytes() {
        use serde_json::json;
        use std::{
            io::{BufRead, BufReader, Write},
            net::TcpListener,
            thread,
        };

        let secrets = yaml("secrets");
        let services = yaml("services");
        let regular = tar::EntryType::Regular;
        let encoded = archive(&[
            ("clusters/prod/secrets.yaml", secrets.as_bytes(), regular),
            ("clusters/prod/services.yaml", services.as_bytes(), regular),
        ]);
        let digest = sha256(&encoded);
        let host = "source-controller.flux-system.svc";
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            for (file, response) in [
                ("verified.tar.gz", "200 OK"),
                ("redirect.tar.gz", "302 Found"),
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut reader = BufReader::new(&stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                assert_eq!(request, format!("GET {ARTIFACT_PREFIX}{file} HTTP/1.1\r\n"));
                let mut line = String::new();
                loop {
                    line.clear();
                    assert!(reader.read_line(&mut line).unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                }
                if response == "200 OK" {
                    write!(
                        stream,
                        "HTTP/1.1 {response}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        encoded.len()
                    )
                    .unwrap();
                    stream.write_all(&encoded).unwrap();
                } else {
                    write!(stream, "HTTP/1.1 {response}\r\nLocation: http://example.invalid/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                }
            }
        });
        let client = client_builder()
            .resolve(host, address)
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let config = Config {
            environment: "prod".into(),
            artifact_host: host.into(),
            excluded: vec![],
        };
        let mut source = json!({"status":{"artifact":{
            "url":format!("http://{host}{ARTIFACT_PREFIX}verified.tar.gz"), "digest":digest,
        }}});
        let values = fetch(&client, &source, &config).await.unwrap();
        assert_eq!(values.len(), 2);
        source["status"]["artifact"]["url"] =
            json!(format!("http://{host}{ARTIFACT_PREFIX}redirect.tar.gz"));
        assert!(matches!(
            fetch(&client, &source, &config).await,
            Err(Error::ArtifactStatus(302))
        ));
        server.join().unwrap();
    }

    #[test]
    fn validates_digest_and_reads_only_the_two_bootstrap_objects() {
        let secrets = yaml("secrets");
        let services = yaml("services");
        let regular = tar::EntryType::Regular;
        let entries = [
            ("clusters/prod/secrets.yaml", secrets.as_bytes(), regular),
            (
                "clusters/staging/services.yaml",
                b"ignored".as_slice(),
                regular,
            ),
            ("clusters/prod/services.yaml", services.as_bytes(), regular),
        ];
        let encoded = archive(&entries);
        assert!(manifests(&encoded, "sha256:wrong", "prod").is_err());
        let values = manifests(&encoded, &sha256(&encoded), "prod").unwrap();
        assert_eq!(values[0]["spec"]["path"], "./new/secrets");
        assert_eq!(values[1]["spec"]["path"], "./new/services");
        assert!(manifests(&encoded, &sha256(&encoded), "staging").is_err());

        let duplicate = archive(&[entries[0], entries[0], entries[2]]);
        assert!(matches!(
            manifests(&duplicate, &sha256(&duplicate), "prod"),
            Err(Error::Invalid(
                "duplicate cluster bootstrap file in Flux artifact"
            ))
        ));
        let linked = archive(&[
            entries[0],
            ("clusters/prod/services.yaml", b"", tar::EntryType::Symlink),
        ]);
        assert!(matches!(
            manifests(&linked, &sha256(&linked), "prod"),
            Err(Error::Invalid(
                "invalid cluster bootstrap file in Flux artifact"
            ))
        ));
        let wrong_kind = services.replace("Kustomization", "Secret");
        assert!(matches!(
            bootstrap_manifest("services", wrong_kind.as_bytes()),
            Err(Error::InvalidBootstrap("services"))
        ));
    }
}
