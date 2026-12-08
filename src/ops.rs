use async_trait::async_trait;
use exn::{Exn, OptionExt, ResultExt};
use futures_core::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt};
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use reqwest_middleware::ClientWithMiddleware;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::{
    crawl,
    crawler::{CrawlerError, ProgressManager},
    error::ErrorStatus,
    filter::FileFilter,
    Dataset, Entry,
};

use std::collections::BTreeMap;

/// Serializable representation of the metadata of all crawled entries.
#[derive(serde::Serialize)]
pub struct InspectDump {
    /// URL of the dataset record the metadata belongs to.
    pub record_url: String,
    /// Metadata of the crawled directories, files and zip archives.
    pub entries: Vec<EntryDump>,
}

/// Serializable representation of a crawled entry.
#[derive(serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EntryDump {
    Dir {
        path: String,
        root_url: String,
        api_url: String,
    },
    File {
        #[serde(skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        file_identifier: Option<String>,
        path: String,
        download_url: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        mimetype: Option<String>,
        #[serde(skip_serializing_if = "BTreeMap::is_empty")]
        checksums: BTreeMap<String, String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        version: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        creation_date: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        last_modification_date: Option<String>,
        downloadable: bool,
    },
    Zip {
        download_url: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
        #[serde(skip_serializing_if = "BTreeMap::is_empty")]
        checksums: BTreeMap<String, String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        version: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        creation_date: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        last_modification_date: Option<String>,
        downloadable: bool,
        files: Vec<FileInZipDump>,
    },
}

impl EntryDump {
    fn sort_key(&self) -> &str {
        match self {
            EntryDump::Dir { path, .. } | EntryDump::File { path, .. } => path,
            EntryDump::Zip { download_url, .. } => download_url,
        }
    }
}

impl From<Entry> for EntryDump {
    fn from(entry: Entry) -> Self {
        match entry {
            Entry::Dir(dir_meta) => EntryDump::Dir {
                path: dir_meta.relative().as_str().to_string(),
                root_url: dir_meta.root_url().to_string(),
                api_url: dir_meta.api_url().to_string(),
            },
            Entry::File(file_meta) => EntryDump::File {
                filename: file_meta.filename().map(str::to_string),
                file_identifier: file_meta.file_identifier().map(str::to_string),
                path: file_meta.relative().as_str().to_string(),
                download_url: file_meta.download_url().to_string(),
                size: file_meta.size(),
                mimetype: file_meta.mimetype().map(|m| m.to_string()),
                checksums: checksums_to_map(file_meta.checksum()),
                version: file_meta.version().map(str::to_string),
                creation_date: file_meta.creation_date().map(str::to_string),
                last_modification_date: file_meta.last_modification_date().map(str::to_string),
                downloadable: file_meta.is_downloadable(),
            },
            Entry::Zip(zip_meta) => EntryDump::Zip {
                download_url: zip_meta.download_url().to_string(),
                size: zip_meta.size(),
                checksums: checksums_to_map(zip_meta.checksum()),
                version: zip_meta.version().map(str::to_string),
                creation_date: zip_meta.creation_date().map(str::to_string),
                last_modification_date: zip_meta
                    .last_modification_date()
                    .map(str::to_string),
                downloadable: zip_meta.is_downloadable(),
                files: zip_meta
                    .files()
                    .into_iter()
                    .map(FileInZipDump::from_zip_entry)
                    .collect(),
            },
        }
    }
}

fn checksums_to_map(checksums: &[crate::Checksum]) -> BTreeMap<String, String> {
    checksums
        .iter()
        .map(|checksum| match checksum {
            crate::Checksum::Md5(value) => ("md5".to_string(), value.clone()),
            crate::Checksum::Sha256(value) => ("sha256".to_string(), value.clone()),
            crate::Checksum::Sha1(value) => ("sha1".to_string(), value.clone()),
        })
        .collect()
}

/// Serializable representation of a file contained in a zip archive.
#[derive(serde::Serialize)]
pub struct FileInZipDump {
    #[serde(skip_serializing_if = "Option::is_none")]
    filename: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file_identifier: Option<String>,
    path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    mimetype: Option<String>,
}

impl FileInZipDump {
    fn from_zip_entry(file_meta: crate::FileInZipMeta) -> Self {
        FileInZipDump {
            filename: file_meta.filename().map(str::to_string),
            file_identifier: file_meta.file_identifier().map(str::to_string),
            path: file_meta.relative().as_str().to_string(),
            mimetype: file_meta.mimetype().map(|m| m.to_string()),
        }
    }
}

use bytes::Buf;
use digest::Digest;
use std::{fs, path::Path};
use tokio::{fs::OpenOptions, io::AsyncWriteExt};
use tracing::{debug, instrument, warn};

use crate::{Adler32, Checksum, Hasher};

impl Dataset {
    /// crawling and print the metadata of dirs and files
    /// # Errors
    /// when crawl fails
    pub async fn print_meta(
        &self,
        client: &ClientWithMiddleware,
        mp: MultiProgress,
        limit: usize,
        filter: Option<&FileFilter>,
    ) -> Result<usize, Exn<CrawlerError>> {
        let root_dir = self.root_dir();
        let file_count = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&file_count);
        crawl(client.clone(), Arc::clone(&self.backend), root_dir, mp)
            .try_filter(move |entry| {
                let pass = match entry {
                    Entry::Dir(_) => true,
                    Entry::File(file_meta) => match filter {
                        Some(filter) => filter.matches(file_meta.relative().as_str()),
                        None => true,
                    },
                    Entry::Zip(_) => true,
                };
                futures_util::future::ready(pass)
            })
            .try_for_each_concurrent(limit, |entry| {
                let counter = Arc::clone(&counter);
                async move {
                    match entry {
                        Entry::Dir(dir_meta) => {
                            println!("{dir_meta}");
                        }
                        Entry::File(file_meta) => {
                            counter.fetch_add(1, Ordering::Relaxed);
                            println!("{file_meta}");
                        }
                        Entry::Zip(zip_meta) => {
                            println!("{zip_meta}");
                        }
                    }
                    Ok(())
                }
            })
            .await
            .or_raise(|| CrawlerError {
                message: "crawl, download and validation failed".to_string(),
                status: ErrorStatus::Permanent,
            })?;
        Ok(file_count.load(Ordering::Relaxed))
    }

    /// Crawls the dataset and collects the metadata of all entries into
    /// a serializable structure.
    ///
    /// # Errors
    /// when crawl fails
    pub async fn dump_meta(
        &self,
        client: &ClientWithMiddleware,
        limit: usize,
        filter: Option<&FileFilter>,
    ) -> Result<InspectDump, Exn<CrawlerError>> {
        let root_dir = self.root_dir();
        let record_url = root_dir.root_url().to_string();
        let mp = MultiProgress::with_draw_target(indicatif::ProgressDrawTarget::hidden());
        let entries: Arc<tokio::sync::Mutex<Vec<EntryDump>>> = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        crawl(client.clone(), Arc::clone(&self.backend), root_dir, mp)
            .try_filter(move |entry| {
                let pass = match entry {
                    Entry::Dir(_) => true,
                    Entry::File(file_meta) => match filter {
                        Some(filter) => filter.matches(file_meta.relative().as_str()),
                        None => true,
                    },
                    Entry::Zip(_) => true,
                };
                futures_util::future::ready(pass)
            })
            .try_for_each_concurrent(limit, |entry| {
                let entries = Arc::clone(&entries);
                async move {
                    entries.lock().await.push(EntryDump::from(entry));
                    Ok(())
                }
            })
            .await
            .or_raise(|| CrawlerError {
                message: "crawl and collect metadata failed".to_string(),
                status: ErrorStatus::Permanent,
            })?;
        let mut entries = Arc::try_unwrap(entries)
            .unwrap_or_else(|_| panic!("no other reference to the entries"))
            .into_inner();
        entries.sort_by(|a, b| a.sort_key().cmp(b.sort_key()));
        Ok(InspectDump {
            record_url,
            entries,
        })
    }
}

#[allow(clippy::too_many_lines)]
#[instrument(skip(client, mp))]
async fn download_crawled_file_with_validation<P>(
    client: &ClientWithMiddleware,
    src: Entry,
    dst: P,
    mp: impl ProgressManager,
) -> Result<(), Exn<CrawlerError>>
where
    P: AsRef<Path> + std::fmt::Debug,
{
    debug!("downloading with validating");
    // dbg!(&src);
    match src {
        Entry::Dir(dir_meta) => {
            let path = dst.as_ref().join(dir_meta.relative());
            // TODO: create_dir to be more strict on stream order
            fs::create_dir_all(path.as_path()).or_raise(|| CrawlerError {
                message: format!("cannot create dir {}", path.display()),
                status: ErrorStatus::Permanent,
            })?;
            Ok(())
        }
        Entry::File(file_meta) => {
            // prepare stream src
            let pb = mp.insert(0, ProgressBar::new_spinner());
            pb.set_style(
                ProgressStyle::with_template("{spinner:.green} {msg}")
                    .expect("indicatif template error"),
            );
            pb.enable_steady_tick(std::time::Duration::from_millis(100));
            pb.set_message(format!(
                "Connecting... {}",
                file_meta.download_url().as_str()
            ));

            if !file_meta.is_downloadable() {
                pb.set_message(format!(
                    "{} is not downloadable",
                    file_meta.download_url().as_str()
                ));
                return Ok(());
            }

            let resp = client
                .get(file_meta.download_url())
                .send()
                .await
                .or_raise(|| CrawlerError {
                    message: format!(
                        "fail to send http GET to {}, to get file '{}'",
                        file_meta.download_url(),
                        file_meta.path()
                    ),
                    status: ErrorStatus::Temporary,
                })?
                .error_for_status()
                .or_raise(|| CrawlerError {
                    message: format!(
                        "fail to send http GET to {} to get file '{}'",
                        file_meta.download_url(),
                        file_meta.path()
                    ),
                    // Temporary??
                    status: ErrorStatus::Temporary,
                })?;
            pb.finish_and_clear();
            let mut stream = resp.bytes_stream();
            // prepare file dst
            // NOTE: like in zenodo, the file path can exist without its parent dir as Dir entity
            // being created first. To cover that case, the folder of the path will be created no
            // matter it existed or not using `create_dir_all`.
            // See issue #54.
            let path = dst.as_ref().join(file_meta.relative());
            let parent_dir = path.parent().ok_or_raise(|| CrawlerError {
                message: format!("connot get parent dir for '{}'", path.display()),
                status: ErrorStatus::Permanent,
            })?;
            fs::create_dir_all(parent_dir).or_raise(|| CrawlerError {
                message: format!("connot create folder dir of '{}'", parent_dir.display()),
                status: ErrorStatus::Permanent,
            })?;
            let mut fh = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(path.as_path())
                .await
                .or_raise(|| CrawlerError {
                    message: format!("fail on create file at {}", path.display()),
                    status: ErrorStatus::Permanent,
                })?;

            let checksum = file_meta
                .checksum()
                .iter()
                .find(|c| matches!(c, Checksum::Sha256(_)))
                .or_else(|| file_meta.checksum().first());
            let expected_size = file_meta.size();
            let (mut hasher, expected_checksum) = if let Some(checksum) = checksum {
                match checksum {
                    Checksum::Sha256(value) => {
                        (Some(Hasher::Sha256(sha2::Sha256::new())), Some(value))
                    }
                    Checksum::Md5(value) => (Some(Hasher::Md5(md5::Md5::new())), Some(value)),
                    Checksum::Sha1(value) => (Some(Hasher::Sha1(sha1::Sha1::new())), Some(value)),
                    Checksum::Adler32(value) => {
                        (Some(Hasher::Adler32(Adler32::new())), Some(value))
                    }
                }
            } else {
                warn!("unable to find expected checksum to verify");
                (None, None)
            };

            let style = ProgressStyle::with_template(
                "{msg:<60} [{bar:40.cyan/blue}] \
                 {decimal_bytes:>8}/{decimal_total_bytes:>8} \
                 ({decimal_bytes_per_sec:>12}, {eta:>3})",
            )
            .unwrap()
            .progress_chars("=>-");
            let pb = if let Some(expected_size) = expected_size {
                mp.insert_from_back(0, ProgressBar::new(expected_size))
            } else {
                mp.insert_from_back(0, ProgressBar::no_length())
            };
            pb.set_style(style);
            pb.enable_steady_tick(std::time::Duration::from_millis(100));
            pb.set_message(compact_path(file_meta.relative().as_str()));

            let mut got_size = 0;
            while let Some(item) = stream.next().await {
                let mut bytes = item.or_raise(|| CrawlerError {
                    message: "reqwest error stream".to_string(),
                    status: ErrorStatus::Permanent,
                })?;
                let chunk = bytes.chunk();
                if let Some(ref mut hasher) = hasher {
                    hasher.update(chunk);
                }
                let bytes_len = bytes.len() as u64;
                got_size += bytes_len;
                fh.write_all_buf(&mut bytes)
                    .await
                    .or_raise(|| CrawlerError {
                        message: "fail at writing to fs".to_string(),
                        status: ErrorStatus::Permanent,
                    })?;
                pb.inc(bytes_len);
            }

            pb.finish_and_clear();

            if let (Some(expected_size), Some(expected_checksum)) =
                (expected_size, expected_checksum)
            {
                if got_size != expected_size {
                    exn::bail!(CrawlerError {
                        message: format!("size wrong, expect {expected_size}, got {got_size}"),
                        status: ErrorStatus::Permanent
                    })
                }

                let checksum = hex::encode(hasher.expect("hasher is not none").finalize());

                if checksum != *expected_checksum {
                    exn::bail!(CrawlerError {
                        message: format!(
                            "checksum wrong, expect {expected_checksum}, got {checksum}"
                        ),
                        status: ErrorStatus::Permanent
                    })
                }
            }
            Ok(())
        }
        Entry::Zip(_) => unimplemented!(),
    }
}

fn compact_path(full_path: &str) -> String {
    let path = Path::new(full_path);

    // Get components
    let mut comps: Vec<String> = path
        .parent() // everything except the file name
        .map(|p| {
            p.components()
                .map(|c| {
                    let s = c.as_os_str().to_string_lossy();
                    if s.is_empty() {
                        String::new()
                    } else {
                        s.chars().next().unwrap().to_string()
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    // Add base file name
    if let Some(file_name) = path.file_name() {
        comps.push(file_name.to_string_lossy().to_string());
    }

    // Join with slashes
    comps.join("/")
}

#[async_trait]
pub trait DownloadExt {
    async fn download_with_validation<P>(
        self,
        client: &ClientWithMiddleware,
        dst_dir: P,
        mp: impl ProgressManager,
        limit: usize,
        filter: Option<&FileFilter>,
    ) -> Result<usize, Exn<CrawlerError>>
    where
        P: AsRef<Path> + Sync + Send;
}

#[async_trait]
impl DownloadExt for Dataset {
    /// Downloads all files reachable from a repository root URL into a local directory,
    /// validating both checksum and file size for each downloaded file.
    ///
    /// The repository is crawled recursively starting from its root, and all resolved
    /// files are downloaded concurrently (with a bounded level of parallelism).
    /// Each file is written into `dst_dir` at local fs, preserving its relative path, and is verified
    /// after download to ensure data integrity.
    ///
    /// # Validation
    ///
    /// For every file, this function verifies:
    /// - The downloaded file size matches the expected size.
    /// - The computed checksum matches the checksum provided by the repository metadata.
    ///
    /// A validation failure for any file causes the entire operation to fail.
    ///
    /// # Concurrency
    ///
    /// Downloads are performed concurrently with a fixed upper limit to avoid overwhelming
    /// the network or filesystem.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Dataset crawling fails (e.g. invalid URLs or metadata).
    /// - A file cannot be downloaded due to network or I/O errors.
    /// - The destination directory cannot be created or written to.
    /// - File size or checksum validation fails for any file.
    /// - Any underlying repository or HTTP client operation fails.
    ///
    ///
    /// * `P` is A path-like type specifying the destination directory.
    async fn download_with_validation<P>(
        self,
        client: &ClientWithMiddleware,
        dst_dir: P,
        mp: impl ProgressManager,
        limit: usize,
        filter: Option<&FileFilter>,
    ) -> Result<usize, Exn<CrawlerError>>
    where
        P: AsRef<Path> + Sync + Send,
    {
        // TODO: deal with zip differently according to input instruction

        let root_dir = self.root_dir();
        let path = dst_dir.as_ref().join(root_dir.relative());
        fs::create_dir_all(path.as_path()).or_raise(|| CrawlerError {
            message: format!("cannot create dir at '{}'", path.display()),
            status: ErrorStatus::Permanent,
        })?;
        let file_count = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&file_count);
        crawl(
            client.clone(),
            Arc::clone(&self.backend),
            root_dir,
            mp.clone(),
        )
        .try_filter(move |entry| {
            let pass = match entry {
                Entry::Dir(_) => true,
                Entry::File(file_meta) => match &filter {
                    Some(filter) => filter.matches(file_meta.relative().as_str()),
                    None => true,
                },
                Entry::Zip(_) => true,
            };
            futures_util::future::ready(pass)
        })
        // NOTE: limit set to 0 as default for cli download,
        // should set to 20 for polite crawling for every dataset, it limit the stream consumer rate.
        .try_for_each_concurrent(limit, |entry| {
            let dst_dir = dst_dir.as_ref().to_path_buf();
            let mp = mp.clone();
            let counter = Arc::clone(&counter);
            async move {
                if matches!(&entry, Entry::File(_)) {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                download_crawled_file_with_validation(client, entry, &dst_dir, mp).await?;
                Ok(())
            }
        })
        .await
        .or_raise(|| CrawlerError {
            message: "crawl, download and validation failed".to_string(),
            status: ErrorStatus::Permanent,
        })?;
        Ok(file_count.load(Ordering::Relaxed))
    }
}

pub trait CrawlExt {
    fn crawl(
        self,
        client: &ClientWithMiddleware,
        mp: impl ProgressManager,
    ) -> BoxStream<'static, Result<Entry, Exn<CrawlerError>>>;
}

impl CrawlExt for Dataset {
    fn crawl(
        self,
        client: &ClientWithMiddleware,
        mp: impl ProgressManager,
    ) -> BoxStream<'static, Result<Entry, Exn<CrawlerError>>> {
        let root_dir = self.root_dir();
        crawl(
            client.clone(),
            Arc::clone(&self.backend),
            root_dir,
            mp.clone(),
        )
    }
}
