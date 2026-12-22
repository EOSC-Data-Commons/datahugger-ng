mod common;

use datahugger::error::ErrorStatus;
use futures_util::TryStreamExt;
use reqwest::header::LOCATION;
use reqwest::redirect::Policy;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use url::Url;

use async_trait::async_trait;
use datahugger::crawler::{CrawlerError, ProgressManager};
use datahugger::datasets::{
    Arxiv, Cern, DabarXmlSrcDataset, DataverseDataset, DataverseFile, HalJsonSrcDataset, Mdposit,
    MdpositJsonSrcDataset, SwissUbase, Zenodo, OSF,
};
use datahugger::{
    crawl, dabar_dataset_resolve, resolve_doi_to_url_with_client, resolve_with_client, Dataset,
    Entry,
};
use exn::{Exn, ResultExt};
use indicatif::ProgressBar;
use reqwest::{retry, StatusCode};
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware};
use reqwest_vcr::{VCRMiddleware, VCRMode};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::common::vcr_client;

#[async_trait]
pub trait MetaTestExt {
    async fn meta_test(
        self,
        client: &ClientWithMiddleware,
    ) -> Result<(Vec<String>, usize), Exn<CrawlerError>>;
}

#[derive(Clone)]
struct NoProgress;

impl ProgressManager for NoProgress {
    fn insert(&self, _index: usize, _pb: ProgressBar) -> ProgressBar {
        ProgressBar::hidden()
    }

    fn insert_from_back(&self, _index: usize, _pb: ProgressBar) -> ProgressBar {
        ProgressBar::hidden()
    }
}

#[async_trait]
impl MetaTestExt for Dataset {
    async fn meta_test(
        self,
        client: &ClientWithMiddleware,
    ) -> Result<(Vec<String>, usize), Exn<CrawlerError>> {
        let root_dir = self.root_dir();
        let file_count = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&file_count);
        let mp = NoProgress;
        let filenames = Arc::new(Mutex::new(Vec::new()));
        crawl(client.clone(), Arc::clone(&self.backend), root_dir, mp)
            .try_for_each_concurrent(5, |entry| {
                let counter = Arc::clone(&counter);
                let filenames = Arc::clone(&filenames);
                async move {
                    match entry {
                        Entry::Dir(_dir_meta) => {
                            // println!("{dir_meta}");
                        }
                        Entry::File(file_meta) => {
                            counter.fetch_add(1, Ordering::Relaxed);
                            dbg!(&file_meta);
                            match file_meta.filename() {
                                Some(filename) => {
                                    filenames.lock().await.push(filename.to_string());
                                }
                                None => {
                                    let filename = file_meta.file_identifier().unwrap();
                                    filenames.lock().await.push(filename.to_string());
                                }
                            }
                        }
                        Entry::Zip(_) => {
                            counter.fetch_add(1, Ordering::Relaxed);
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
        let filenames: Vec<String> = Arc::try_unwrap(filenames)
            .expect("Arc still has multiple owners")
            .into_inner();
        Ok((filenames, file_count.load(Ordering::Relaxed)))
    }
}

#[tokio::test]
async fn arxiv() {
    // use https://arxiv.org/abs/2101.00001v1
    let client = vcr_client(reqwest::Client::new(), "arxiv_api");
    let dataset = Dataset::new(Arxiv::new("2101.00001v1"));
    let (files, n) = dataset.meta_test(&client).await.unwrap();

    assert!(files.contains(&"2101.00001v1".to_string()));
    assert_eq!(n, 1)
}

#[tokio::test]
async fn osf() {
    // use https://osf.io/5dujq/overview as test target
    let client = vcr_client(reqwest::Client::new(), "osf_api");
    let dataset = Dataset::new(OSF::new("5dujq"));
    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert_eq!(n, 4)
}

#[tokio::test]
async fn dataverse() {
    // use https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD
    let client = vcr_client(reqwest::Client::new(), "dataverse_api");
    let dataset = Dataset::new(DataverseDataset {
        id: "doi:10.7910/DVN/KBHLOD".to_string(),
        base_url: Url::from_str("https://dataverse.harvard.edu").unwrap(),
        version: ":latest-published".to_string(),
    });
    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert_eq!(n, 7)
}

#[tokio::test]
async fn zenodo() {
    let retry_policy = retry::for_host("zenodo.org")
        .max_retries_per_request(3)
        .classify_fn(|req_rep| match req_rep.status() {
            Some(StatusCode::TOO_MANY_REQUESTS) => req_rep.retryable(),
            Some(s) if s.is_server_error() => req_rep.retryable(),
            _ if req_rep.error().is_some() => req_rep.retryable(),
            _ => req_rep.success(),
        });

    // use https://zenodo.org/records/17867222
    let base_client = reqwest::Client::builder()
        .user_agent(format!("datahugger-py/{}", env!("CARGO_PKG_VERSION")))
        .timeout(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(60))
        .read_timeout(Duration::from_secs(60))
        .retry(retry_policy)
        .build()
        .unwrap();

    let client = vcr_client(base_client, "zenodo_api");

    let dataset = resolve_with_client(&client, "https://zenodo.org/records/17867222")
        .await
        .unwrap();
    let zenodo = dataset.backend.as_any().downcast_ref::<Zenodo>().unwrap();
    assert_eq!(zenodo.id, "17867222");

    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert_eq!(n, 2)
}

#[tokio::test]
async fn dabar_resolver() {
    // use https://urn.nsk.hr/urn:nbn:hr:193:206659
    let link = "https://urn.nsk.hr/urn:nbn:hr:193:206659";
    let client = reqwest::Client::builder()
        .redirect(Policy::none())
        .build()
        .unwrap();
    let client = vcr_client(client, "dabar_resolver");
    let dataset = dabar_dataset_resolve(&client, link).await.unwrap();

    let (_, n) = dataset.meta_test(&client).await.unwrap();
    assert_eq!(n, 1)
}

async fn get_text(client: &ClientWithMiddleware, url: &str) -> String {
    client
        .get(url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap()
}

async fn follow_redirects(client: &ClientWithMiddleware, url: &str) -> String {
    let mut current = Url::from_str(url).unwrap();

    for _ in 0..10 {
        let response = client.head(current.clone()).send().await.unwrap();
        if !response.status().is_redirection() {
            return current.to_string();
        }

        let location = response.headers().get(LOCATION).unwrap();
        let location = location.to_str().unwrap();
        current = current.join(location).unwrap();
    }

    panic!("too many redirects while resolving '{url}'");
}

async fn resolve_doi(client: &ClientWithMiddleware, doi: &str) -> String {
    let url = resolve_doi_to_url_with_client(client, doi, false)
        .await
        .unwrap();
    follow_redirects(client, &url).await
}

#[tokio::test]
async fn dataverse_file() {
    let client = vcr_client(reqwest::Client::new(), "dataverse_file_api");
    let dataset = Dataset::new(DataverseFile::new(
        "doi:10.7910/DVN/KBHLOD/DHJ45U",
        &Url::from_str("https://dataverse.harvard.edu").unwrap(),
        ":latest-published",
    ));
    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert_eq!(n, 1)
}

#[tokio::test]
async fn dabar_xml_irb() {
    let client = vcr_client(reqwest::Client::new(), "dabar_xml_irb");
    let xml = get_text(
        &client,
        "https://data.fulir.irb.hr/oai/?verb=GetRecord&metadataPrefix=mods&identifier=oai:data.fulir.irb.hr:irb_106",
    )
    .await;
    let dataset = Dataset::new(DabarXmlSrcDataset::new("irb:106", xml));
    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert_eq!(n, 1)
}

#[tokio::test]
async fn hal() {
    let client = vcr_client(reqwest::Client::new(), "hal_api");
    let content = get_text(
        &client,
        "https://api.archives-ouvertes.fr/search/?q=halId_s:hal-02661316&wt=json&fl=halId_s,fileMain_s,files_s,fileType_s,modifiedDate_tdate,producedDate_tdate,version_i",
    )
    .await;
    let dataset = Dataset::new(HalJsonSrcDataset::new("hal-02661316", content));
    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert!(n > 0)
}

#[tokio::test]
async fn mdposit() {
    let client = vcr_client(reqwest::Client::new(), "mdposit_api");
    let content = get_text(
        &client,
        "https://irb-dev.mddbr.eu/api/rest/v1/projects/A0001/filenotes",
    )
    .await;
    let from_json = Dataset::new(MdpositJsonSrcDataset::new("MD-A0001", content));
    let (_, n) = from_json.meta_test(&client).await.unwrap();
    assert!(n > 0);

    let dataset = Dataset::new(Mdposit::new("MD-A0000A"));
    let (_, n) = dataset.meta_test(&client).await.unwrap();
    assert!(n > 0)
}

#[tokio::test]
async fn swissubase() {
    let client = vcr_client(reqwest::Client::new(), "swissubase_api");
    let dataset = Dataset::new(SwissUbase::new("4300"));
    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert!(n > 0)
}

#[tokio::test]
async fn dasch() {
    let client = vcr_client(reqwest::Client::new(), "dasch_api");
    let dataset = resolve_with_client(
        &client,
        "https://ark.dasch.swiss/ark:/72163/1/0803/0KCLgPG6XM6qGje=0BC8tAC.20110414T075804Z",
    )
    .await
    .unwrap();
    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert!(n > 0)
}

const CERN_METADATA: &str = r#"{
  "_files": [
    {
      "availability": "online",
      "bucket": "test-bucket",
      "checksum": "adler32:a4254061",
      "file_id": "cern-test-file",
      "key": "example.txt",
      "size": 1,
      "tags": {},
      "uri": "root://eospublic.cern.ch//eos/opendata/example.txt",
      "version_id": "test-version"
    }
  ]
}"#;

/// The CERN API is not always reachable from CI. Build the cassette from a
/// local mock response instead, while keeping the recorded request URI pointing
/// at the real API endpoint so replay still exercises the real URL.
async fn record_cern_api() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!(r#"{{"metadata":{CERN_METADATA}}}"#),
            "application/json",
        ))
        .mount(&server)
        .await;

    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/cern_api.json");
    let recorded_uri = Url::from_str("https://opendata.cern.ch/api/records/82204").unwrap();
    let middleware = VCRMiddleware::try_from(fixture)
        .unwrap()
        .with_mode(VCRMode::Record)
        .with_modify_request(move |request| request.uri = recorded_uri.clone());
    let client = ClientBuilder::new(reqwest::Client::new())
        .with(middleware)
        .build();

    let response = client
        .get(format!("{}/api/records/82204", server.uri()))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
}

#[tokio::test]
async fn cern() {
    if std::env::var("VCR_RECORD").is_ok() {
        record_cern_api().await;
        return;
    }

    let client = vcr_client(reqwest::Client::new(), "cern_api");
    let dataset = Dataset::new(Cern::new("82204"));
    let (_, n) = dataset.meta_test(&client).await.unwrap();

    assert!(n > 0)
}

#[tokio::test]
async fn doi_resolver() {
    let client = reqwest::Client::builder()
        .user_agent(format!("datahugger-py/{}", env!("CARGO_PKG_VERSION")))
        .redirect(Policy::none())
        .build()
        .unwrap();
    let client = vcr_client(client, "doi_resolver");

    let citation = resolve_doi_to_url_with_client(&client, "10.34894/0B7ZLK", false)
        .await
        .unwrap();
    assert_eq!(
        citation,
        "https://dataverse.nl/citation?persistentId=doi:10.34894/0B7ZLK"
    );

    assert_eq!(
        resolve_doi(&client, "10.34894/0B7ZLK").await,
        "https://dataverse.nl/dataset.xhtml?persistentId=doi:10.34894/0B7ZLK"
    );

    for doi in [
        "10.34894/0B7ZLK",
        "10.17026/DANS-2AC-ETD6",
        "10.17026/DANS-2BA-UAVX",
    ] {
        resolve_doi_to_url_with_client(&client, doi, false)
            .await
            .unwrap();
    }

    for doi in [
        "10.34894/0B7ZLK",
        "10.17026/DANS-2AC-ETD6",
        "10.17026/DANS-2BA-UAVX",
    ] {
        resolve_doi(&client, doi).await;
    }
}
