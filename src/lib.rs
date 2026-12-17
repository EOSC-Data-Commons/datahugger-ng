pub mod error;

mod repo;
pub use crate::repo::Adler32;
pub use crate::repo::Checksum;
pub use crate::repo::CrawlPath;
pub use crate::repo::Dataset;
pub use crate::repo::DatasetBackend;
pub use crate::repo::DirMeta;
pub use crate::repo::Entry;
pub use crate::repo::FileMeta;
pub use crate::repo::Hasher;

mod filter;
pub use crate::filter::FileFilter;

mod helper;

mod resolver;
pub use crate::resolver::dabar_dataset_resolve;
pub use crate::resolver::resolve;
pub use crate::resolver::resolve_doi_to_url;
pub use crate::resolver::resolve_doi_to_url_with_client;
pub use crate::resolver::resolve_with_client;

pub mod crawler;
pub use crawler::crawl;

mod ops;
pub use crate::ops::{CrawlExt, DownloadExt};

pub mod datasets;
