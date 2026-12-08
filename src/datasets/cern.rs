#![allow(clippy::upper_case_acronyms)]

use async_trait::async_trait;
use exn::{Exn, ResultExt};
use reqwest::StatusCode;
use reqwest_middleware::ClientWithMiddleware;
use serde_json::Value as JsonValue;
use std::collections::HashSet;
use std::{any::Any, str::FromStr};
use url::Url;

use crate::helper::json_extract_opt;
use crate::{
    repo::{Endpoint, FileMeta, RepoError},
    Checksum, DatasetBackend, DirMeta, Entry,
};

// CERN Open Data Portal, https://opendata.cern.ch/
// Record API: https://opendata.cern.ch/api/records/<recid>
// Record schema: http://opendata.cern.ch/schema/records/record-v1.0.0.json
const CERN_API_RECORDS: &str = "https://opendata.cern.ch/api/records";
// File `uri`s are xrootd urls, the same path is served over https by the portal:
// root://eospublic.cern.ch//eos/opendata/... -> https://opendata.cern.ch/eos/opendata/...
const CERN_EOS_PREFIX: &str = "root://eospublic.cern.ch//";
const CERN_HTTP_BASE: &str = "https://opendata.cern.ch/";

/// Map a CERN file `uri` to an url, the boolean tells whether it is reachable over http(s).
fn uri_to_url(uri: &str) -> Option<(Url, bool)> {
    if let Some(rest) = uri.strip_prefix(CERN_EOS_PREFIX) {
        let url = Url::from_str(&format!("{CERN_HTTP_BASE}{rest}")).ok()?;
        return Some((url, true));
    }
    let url = Url::from_str(uri).ok()?;
    let http = matches!(url.scheme(), "http" | "https");
    Some((url, http))
}

/// Parse CERN's `<algorithm>:<hex>` checksum, e.g. `adler32:a4254061`.
///
/// The value is normalised to lowercase hex (adler32 zero-padded to 8 digits) since it is
/// compared as a string against `hex::encode` of the computed hash.
fn parse_checksum(raw: &str) -> Option<Checksum> {
    let (algo, value) = raw.split_once(':')?;
    let value = value.trim().to_ascii_lowercase();
    if value.is_empty() || !value.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    match algo.trim().to_ascii_lowercase().as_str() {
        "adler32" => Some(Checksum::Adler32(format!("{value:0>8}"))),
        "md5" => Some(Checksum::Md5(value)),
        "sha1" => Some(Checksum::Sha1(value)),
        "sha256" => Some(Checksum::Sha256(value)),
        _ => None,
    }
}

/// Parse one file object. It is used for both `_files[*]` and `_file_indices[*].files[*]`.
///
/// Every field is optional on the CERN side, so absent values never fail the crawl:
/// - a file without a usable name (`filename`, else `key`) or without a parsable `uri` is skipped,
/// - `size`, `version_id`, `file_id` are optional,
/// - only a field with the *wrong type* is an error.
///
/// `checksum` is `<algorithm>:<hex>` (`adler32:...` in practice). Unknown or malformed values are
/// ignored, in which case the file is simply not validated after download.
fn parse_file(
    filej: &JsonValue,
    dir: &DirMeta,
    json_path: String,
) -> Result<Option<FileMeta>, Exn<RepoError>> {
    let opt_str = |field: &str| -> Result<Option<String>, Exn<RepoError>> {
        json_extract_opt::<String>(filej, field).or_raise(|| RepoError {
            message: format!("fail to extract '{field}' as String from json at '{json_path}'"),
        })
    };

    // `filename` is the real name in `_file_indices`, whose `key` is a synthetic
    // '<index>.json_<n>'. `_files` entries only have `key`, which is the real name.
    let Some(name) = opt_str("filename")?.or(opt_str("key")?) else {
        return Ok(None);
    };
    let Some((download_url, over_http)) = opt_str("uri")?.and_then(|uri| uri_to_url(&uri)) else {
        return Ok(None);
    };

    let size = json_extract_opt::<u64>(filej, "size").or_raise(|| RepoError {
        message: format!("fail to extract 'size' as u64 from json at '{json_path}'"),
    })?;
    let checksum: Vec<Checksum> = opt_str("checksum")?
        .and_then(|c| parse_checksum(&c))
        .into_iter()
        .collect();
    let file_id = opt_str("file_id")?;
    let version = opt_str("version_id")?;

    // 'online' files are served over http, 'on demand' ones live on tape and need a staging
    // request on the portal first. Absent availability is treated as online.
    let online = !matches!(opt_str("availability")?, Some(a) if a != "online");
    let downloadable = over_http && online;

    let endpoint = Endpoint {
        parent_url: dir.api_url(),
        key: Some(json_path),
    };
    let guess = mime_guess::from_path(&name);

    Ok(Some(FileMeta::new(
        Some(name.clone()),
        file_id,
        dir.join(&name),
        endpoint,
        download_url,
        size,
        checksum,
        guess.first(),
        version,
        None,
        None,
        downloadable,
    )))
}

/// `json` is the `metadata` property of a CERN record. Files are collected from
/// `_files` and from `_file_indices[*].files`, both may be present at the same time.
fn analyse_json(json: &JsonValue, dir: &DirMeta) -> Result<Vec<Entry>, Exn<RepoError>> {
    let mut entries = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut push = |file: Option<FileMeta>, entries: &mut Vec<Entry>| {
        if let Some(file) = file {
            // same file can be listed by more than one source
            if let Some(id) = file.file_identifier() {
                if !seen_ids.insert(id.to_string()) {
                    return;
                }
            }
            entries.push(Entry::File(file));
        }
    };

    // `_files` is well defined by the schema: absent or null is fine, anything else than an
    // array is an error.
    match json.get("_files") {
        None | Some(JsonValue::Null) => {}
        Some(JsonValue::Array(files)) => {
            for (idx, filej) in files.iter().enumerate() {
                let file = parse_file(filej, dir, format!("_files.{idx}"))?;
                push(file, &mut entries);
            }
        }
        Some(_) => exn::bail!(RepoError {
            message: "field '_files' does not resolve to a json array".to_string()
        }),
    }

    // `_file_indices` is only loosely defined (array of free-form objects). In practice each
    // object carries a `files` array shaped like `_files`. Anything else is ignored.
    if let Some(indices) = json.get("_file_indices").and_then(JsonValue::as_array) {
        for (i, index) in indices.iter().enumerate() {
            let Some(files) = index.get("files").and_then(JsonValue::as_array) else {
                continue;
            };
            for (j, filej) in files.iter().enumerate() {
                let file = parse_file(filej, dir, format!("_file_indices.{i}.files.{j}"))?;
                push(file, &mut entries);
            }
        }
    }

    Ok(entries)
}

fn record_root_dir(id: &str) -> DirMeta {
    // Safe to unwrap:
    // - the base URL is a hard-coded, valid absolute URL
    // - `path_segments_mut` cannot fail for this URL scheme
    let mut url = Url::from_str(CERN_API_RECORDS).unwrap();
    url.path_segments_mut().unwrap().push(id);
    DirMeta::new_root(&url)
}

// https://opendata.cern.ch/record/<id>
//
// The record's files are flattened, all of them are listed by one API call.
#[derive(Debug)]
pub struct Cern {
    pub id: String,
}

impl Cern {
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Cern { id: id.into() }
    }
}

#[async_trait]
impl DatasetBackend for Cern {
    fn root_dir(&self) -> DirMeta {
        record_root_dir(&self.id)
    }

    async fn list(
        &self,
        client: &ClientWithMiddleware,
        dir: DirMeta,
    ) -> Result<Vec<Entry>, Exn<RepoError>> {
        let resp = client
            .get(dir.api_url())
            .send()
            .await
            .or_raise(|| RepoError {
                message: format!("fail at client sent GET {}", dir.api_url()),
            })?;
        let resp = resp.error_for_status().map_err(|err| match err.status() {
            Some(StatusCode::NOT_FOUND) => RepoError {
                message: format!("resource not found when GET {}", dir.api_url()),
            },
            Some(status_code) => RepoError {
                message: format!(
                    "fail GET {}, with state code: {}",
                    dir.api_url(),
                    status_code.as_str()
                ),
            },
            None => RepoError {
                message: format!("fail GET {}, network / protocol error", dir.api_url()),
            },
        })?;
        let resp: JsonValue = resp.json().await.or_raise(|| RepoError {
            message: format!("fail GET {}, unable to convert to json", dir.api_url()),
        })?;

        let metadata = resp.get("metadata").ok_or_else(|| RepoError {
            message: format!(
                "no 'metadata' property in response of GET {}",
                dir.api_url()
            ),
        })?;

        analyse_json(metadata, &dir)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// CERN dataset built from already fetched metadata, for local analysis.
///
/// `content` is the json of the record's `metadata` property. For convenience, the whole API
/// response (`{"metadata": {...}, ...}`) is accepted too.
#[derive(Debug)]
pub struct CernJsonSrcDataset {
    pub id: String,
    pub content: String,
}

impl CernJsonSrcDataset {
    #[must_use]
    pub fn new(id: impl Into<String>, content: String) -> Self {
        CernJsonSrcDataset {
            id: id.into(),
            content,
        }
    }
}

#[async_trait]
impl DatasetBackend for CernJsonSrcDataset {
    fn root_dir(&self) -> DirMeta {
        record_root_dir(&self.id)
    }

    async fn list(
        &self,
        _client: &ClientWithMiddleware,
        dir: DirMeta,
    ) -> Result<Vec<Entry>, Exn<RepoError>> {
        let json_value: JsonValue = serde_json::from_str(&self.content).or_raise(|| RepoError {
            message: "Failed to parse JSON".to_string(),
        })?;
        let metadata = json_value.get("metadata").unwrap_or(&json_value);

        analyse_json(metadata, &dir)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// TODO(jason): add the vcr test for the cern case.
