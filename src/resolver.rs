use std::{collections::HashMap, str::FromStr};

use exn::{Exn, OptionExt, ResultExt};
use reqwest::{
    header::{HeaderMap, HeaderValue, AUTHORIZATION, USER_AGENT},
    redirect::Policy,
    ClientBuilder,
};
use reqwest_middleware::ClientWithMiddleware;
use serde_json::Value as JsonValue;
use url::Url;

use crate::{
    datasets::{
        Arxiv, Cern, DabarXmlSrcDataset, DaschJsonSrcDataset, DataDryad, Dataone, DataverseDataset,
        DataverseFile, GitHub, HalScience, HuggingFace, MaterialsCloud, Mdposit, OnedataDataset,
        SwissUbase, Zenodo, OSF,
    },
    repo::Dataset,
};

use crate::helper::json_extract;
use std::collections::HashSet;
use std::sync::LazyLock;

#[derive(Debug)]
pub struct DispatchError {
    pub message: String,
}

impl std::fmt::Display for DispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for DispatchError {}

#[derive(Debug)]
pub struct ResolveError {
    pub message: String,
}

impl std::fmt::Display for ResolveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ResolveError {}

static DATAONE_DOMAINS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    HashSet::from([
        "arcticdata.io",
        "knb.ecoinformatics.org",
        "data.pndb.fr",
        "opc.dataone.org",
        "portal.edirepository.org",
        "goa.nceas.ucsb.edu",
        "data.piscoweb.org",
        "adc.arm.gov",
        "scidb.cn",
        "data.ess-dive.lbl.gov",
        "hydroshare.org",
        "ecl.earthchem.org",
        "get.iedadata.org",
        "usap-dc.org",
        "iys.hakai.org",
        "doi.pangaea.de",
        "rvdata.us",
        "sead-published.ncsa.illinois.edu",
    ])
});

static HAL_DOMAINS: LazyLock<HashSet<&'static str>> =
    LazyLock::new(|| HashSet::from(["hal.science", "inrae.fr"]));

static DATAVERSE_DOMAINS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    HashSet::from([
        "www.march.es",
        "www.murray.harvard.edu",
        "abacus.library.ubc.ca",
        "ada.edu.au",
        "adattar.unideb.hu",
        "archive.data.jhu.edu",
        "borealisdata.ca",
        "dados.ipb.pt",
        "dadosdepesquisa.fiocruz.br",
        "darus.uni-stuttgart.de",
        "data.aussda.at",
        "data.cimmyt.org",
        "data.fz-juelich.de",
        "data.goettingen-research-online.de",
        "data.inrae.fr",
        "data.scielo.org",
        "data.sciencespo.fr",
        "data.tdl.org",
        "data.univ-gustave-eiffel.fr",
        "datarepositorium.uminho.pt",
        "datasets.iisg.amsterdam",
        "dataspace.ust.hk",
        "dataverse.asu.edu",
        "dataverse.cirad.fr",
        "dataverse.csuc.cat",
        "dataverse.harvard.edu",
        "dataverse.iit.it",
        "dataverse.uliege.be",
        "dataverse.ird.fr",
        "dataverse.lib.umanitoba.ca",
        "dataverse.lib.unb.ca",
        "dataverse.lib.virginia.edu",
        "dataverse.nl",
        "dataverse.no",
        "dataverse.openforestdata.pl",
        "dataverse.scholarsportal.info",
        "dataverse.theacss.org",
        "dataverse.ucla.edu",
        "dataverse.unc.edu",
        "dataverse.unimi.it",
        "dataverse.yale-nus.edu.sg",
        "dorel.univ-lorraine.fr",
        "dvn.fudan.edu.cn",
        "edatos.consorciomadrono.es",
        "edmond.mpdl.mpg.de",
        "heidata.uni-heidelberg.de",
        "lida.dataverse.lt",
        "mxrdr.icm.edu.pl",
        "osnadata.ub.uni-osnabrueck.de",
        "planetary-data-portal.org",
        "qdr.syr.edu",
        "rdm.aau.edu.et",
        "rdr.kuleuven.be",
        "rds.icm.edu.pl",
        "recherche.data.gouv.fr",
        "redu.unicamp.br",
        "repod.icm.edu.pl",
        "repositoriopesquisas.ibict.br",
        "research-data.urosario.edu.co",
        "researchdata.cuhk.edu.hk",
        "researchdata.ntu.edu.sg",
        "rin.lipi.go.id",
        "ssri.is",
        "www.seanoe.org",
        "trolling.uit.no",
        "www.sodha.be",
        "www.uni-hildesheim.de",
        "dataverse.acg.maine.edu",
        "dataverse.icrisat.org",
        "datos.pucp.edu.pe",
        "datos.uchile.cl",
        "opendata.pku.edu.cn",
        "archaeology.datastations.nl",
        "ssh.datastations.nl",
        "lifesciences.datastations.nl",
        "phys-techsciences.datastations.nl",
        "dataverse.nl",
    ])
});

struct ParsedLink {
    owner: String,
    repo: String,
    reference: Option<String>,
    path: Option<String>,
}

fn parse_github_link(link: &str) -> Result<(ParsedLink, Url), Box<dyn std::error::Error>> {
    let url = Url::parse(link)?;
    let host = url.host_str().ok_or("Invalid URL: missing host")?;
    if host != "github.com" {
        return Err("URL is not a github.com link".into());
    }

    let segments: Vec<_> = url
        .path_segments()
        .ok_or("Cannot parse URL path segments")?
        .collect();

    if segments.len() < 2 {
        return Err("URL must be at least https://github.com/owner/repo".into());
    }

    let owner = segments[0].to_string();
    let repo = segments[1].to_string();

    let mut reference = None;
    let mut path = None;

    if segments.len() > 2 && segments[2] == "tree" {
        if segments.len() < 4 {
            return Err("Missing branch/commit after /tree".into());
        }

        reference = Some(segments[3].to_string());

        if segments.len() > 4 {
            path = Some(segments[4..].join("/"));
        }
    }

    Ok((
        ParsedLink {
            owner,
            repo,
            reference,
            path,
        },
        url,
    ))
}

// get default branch's commit
// NOTE: this might reach rate limit as well, therefore need a client as parameter.
async fn github_get_default_branch_commit(
    owner: &str,
    repo: &str,
) -> Result<String, Exn<DispatchError>> {
    // TODO: don't panic, and wrap client.get as client.get_json() to be used everywhere.
    let user_agent = format!("datahugger-cli/{}", env!("CARGO_PKG_VERSION"));
    let mut headers = HeaderMap::new();
    if let Ok(token) = std::env::var("GITHUB_TOKEN") {
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("token {token}")).unwrap(),
        );
    }
    headers.insert(USER_AGENT, HeaderValue::from_str(&user_agent).unwrap());
    let client = ClientBuilder::new()
        .user_agent(&user_agent)
        .default_headers(headers)
        .use_native_tls()
        .build()
        .unwrap();
    let repo_url = format!("https://api.github.com/repos/{owner}/{repo}");
    let resp: JsonValue = client
        .get(&repo_url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let default_branch: String =
        json_extract(&resp, "default_branch").map_err(|_| DispatchError {
            message: "not able to get default branch".to_string(),
        })?;

    let commits_url =
        format!("https://api.github.com/repos/{owner}/{repo}/commits/{default_branch}");

    let resp: JsonValue = client
        .get(&commits_url)
        .header("User-Agent", user_agent.clone())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let commit_sha: String = json_extract(&resp, "sha").map_err(|_| DispatchError {
        message: "not able to get default branch".to_string(),
    })?;

    Ok(commit_sha)
}

async fn resolve_doi_to_url_with_base(
    client: &ClientWithMiddleware,
    doi: &str,
    base_url: Option<&str>,
    follow_redirects: bool,
) -> Result<String, Exn<ResolveError>> {
    // check if doi is valid
    if !(doi.starts_with("10.") && doi.contains('/')) {
        exn::bail!(ResolveError {
            message: format!("Invalid DOI: '{doi}'"),
        });
    }

    let base_url = base_url.unwrap_or("https://doi.org/api/handles");

    let res = match client
        .get(format!("{}/{}", base_url, doi))
        .query(&[("type", "URL")])
        .send()
        .await
    {
        Ok(res) => res,
        Err(err) => {
            exn::bail!(ResolveError {
                message: format!("failed to resolve '{doi}': {err:?}")
            })
        }
    };

    let status = res.status();

    if !status.is_success() {
        exn::bail!(ResolveError {
            message: format!("failed to resolve '{doi}': status {status}")
        });
    }

    let json: serde_json::Value = match res.json().await {
        Ok(json) => json,
        Err(err) => {
            exn::bail!(ResolveError {
                message: format!("failed to parse response for '{doi}': {err:?}")
            })
        }
    };

    let url = match json.get("responseCode").and_then(|v| v.as_i64()) {
        Some(1) => match json.get("values").and_then(|v| v.as_array()) {
            Some(values) if !values.is_empty() => {
                match values[0]
                    .get("data")
                    .and_then(|d| d.get("value"))
                    .and_then(|v| v.as_str())
                {
                    Some(url) => Ok::<String, Exn<ResolveError>>(url.to_string()),
                    None => exn::bail!(ResolveError {
                        message: format!("missing data.value for '{doi}'")
                    }),
                }
            }
            _ => exn::bail!(ResolveError {
                message: format!("empty or missing values for '{doi}'")
            }),
        },
        Some(code) => exn::bail!(ResolveError {
            message: format!("unexpected responseCode {code} for '{doi}'")
        }),
        None => exn::bail!(ResolveError {
            message: format!("missing responseCode for '{doi}'")
        }),
    }?;

    if follow_redirects {
        let res = match client.head(&url).send().await {
            Ok(res) => res,
            Err(err) => exn::bail!(ResolveError {
                message: format!("failed to follow redirect for '{url}': {err:?}")
            }),
        };
        Ok(res.url().to_string())
    } else {
        Ok(url)
    }
}

pub async fn resolve_doi_to_url(
    client: &reqwest::Client,
    doi: &str,
    follow_redirects: bool,
) -> Result<String, Exn<ResolveError>> {
    let client = reqwest_middleware::ClientBuilder::new(client.clone()).build();
    resolve_doi_to_url_with_client(&client, doi, follow_redirects).await
}

/// Resolve a DOI to its target URL using an existing middleware client.
///
/// Unlike [`resolve_doi_to_url`], this accepts a [`ClientWithMiddleware`] so
/// callers can attach middleware such as VCR record/replay.
pub async fn resolve_doi_to_url_with_client(
    client: &ClientWithMiddleware,
    doi: &str,
    follow_redirects: bool,
) -> Result<String, Exn<ResolveError>> {
    resolve_doi_to_url_with_base(client, doi, None, follow_redirects).await
}

pub async fn dabar_dataset_resolve(
    client: &ClientWithMiddleware,
    link: &str,
) -> Result<Dataset, Exn<DispatchError>> {
    let resp = client.get(link).send().await.unwrap();
    let new_link = if resp.status().is_redirection() {
        if let Some(location) = resp.headers().get(reqwest::header::LOCATION) {
            Url::from_str(location.to_str().expect("location is not a str"))
                .expect("redirection location is not a valid url")
        } else {
            exn::bail!(DispatchError {
                message: format!("{} cannot be redirect to resolve the dataset id", link)
            });
        }
    } else {
        exn::bail!(DispatchError {
            message: format!("{} cannot be redirect to resolve the dataset id", link)
        });
    };

    let segments: Vec<_> = new_link
        .path_segments()
        .map(|s| s.collect())
        .unwrap_or_default();

    let id = segments
        .last()
        .expect("the redirect link has no last segment");

    let xml_url = format!("https://dabar.srce.hr/oai/?verb=GetRecord&metadataPrefix=mods&identifier=oai:dabar.srce.hr:{id}");
    let xml_content = client
        .get(xml_url)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();

    let dataset = Dataset::new(DabarXmlSrcDataset::new(*id, xml_content));
    Ok(dataset)
}

pub async fn dasch_dataset_resolve(
    client: &ClientWithMiddleware,
    link: &Url,
) -> Result<Dataset, Exn<DispatchError>> {
    // https://ark.dasch.swiss/ark:/72163/1/0803/0KCLgPG6XM6qGje=0BC8tAC.20110414T075804Z
    let segments: Vec<_> = link
        .path_segments()
        .map(|s| s.collect())
        .unwrap_or_default();

    let len_segments = segments.len();
    if len_segments < 2 {
        exn::bail!(DispatchError {
            message: format!(
                "expected at least 2 path segments in url '{}'",
                link.as_str()
            ),
        });
    }

    let record_id_with_date = segments[len_segments - 1];
    let project_code = segments[len_segments - 2];

    // strip date segment, e.g., 0KCLgPG6XM6qGje=0BC8tAC.20110414T075804Z
    let record_id = record_id_with_date.split('.').next().unwrap();

    let metadata_url = format!(
        "https://repository.dasch.swiss/dpe/records/{}/{}/file",
        project_code, record_id
    );

    let record_metadata = client
        .get(&metadata_url)
        .send()
        .await
        .or_raise(|| DispatchError {
            message: format!("fail at client sent GET '{}'", metadata_url),
        })?
        .error_for_status()
        .or_raise(|| DispatchError {
            message: format!("GET '{}' returned non-success status", metadata_url),
        })?;

    let resp: String = record_metadata.text().await.or_raise(|| DispatchError {
        message: format!("fail GET {}, unable to read response body", metadata_url),
    })?;

    let dataset = Dataset::new(DaschJsonSrcDataset::new(record_id, resp));
    Ok(dataset)
}

/// Resolves a dataset URL into a [`Dataset`] by dispatching based on the
/// URL's domain and structure.
///
/// This function parses the given URL and maps it to a supported data source
/// (e.g., DataONE, Dataverse, arXiv, Hugging Face, Zenodo, GitHub, etc.).
/// The resolution strategy depends on the domain and expected URL format.
///
/// # Errors
///
/// Returns an [`Exn<DispatchError>`] if:
///
/// - The input string is not a valid URL.
/// - Required URL components (e.g., domain, host, or path segments) are missing.
/// - The URL structure does not match the expected format for a supported provider
///   (e.g., missing identifiers like `doi`, `persistentId`, repository info, etc.).
/// - The domain is recognized but contains invalid or unsupported subtypes
///   (e.g., unsupported Hugging Face repo kind).
/// - The domain is unsupported.
/// - Additional resolution steps fail (e.g., fetching the default GitHub branch).
///
/// # Panics
///
/// This function may panic for domains that are explicitly marked as
/// unimplemented.
///
/// # Examples
///
/// ```no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let ds = datahugger::resolve("https://zenodo.org/record/12345").await?;
/// # Ok(())
/// # }
/// ```
#[allow(clippy::too_many_lines)]
pub async fn resolve(link: &str) -> Result<Dataset, Exn<DispatchError>> {
    let client = reqwest::Client::new();
    let client = reqwest_middleware::ClientBuilder::new(client).build();
    resolve_with_client(&client, link).await
}

/// Resolves a dataset URL into a [`Dataset`] using the provided HTTP client.
///
/// This is the same as [`resolve`], but lets the caller supply a client with
/// custom middleware, for example VCR record/replay.
#[allow(clippy::too_many_lines)]
pub async fn resolve_with_client(
    client: &ClientWithMiddleware,
    link: &str,
) -> Result<Dataset, Exn<DispatchError>> {
    let link = Url::from_str(link).or_raise(|| DispatchError {
        message: format!("'{link}' not a valid url"),
    })?;
    let scheme = link.scheme();
    let domain = link.domain().ok_or_else(|| DispatchError {
        message: "domain unresolved".to_string(),
    })?;
    let host_str = link.host_str().ok_or_else(|| DispatchError {
        message: format!("host_str unresolved from '{link}'"),
    })?;

    // DataOne spec hosted
    if DATAONE_DOMAINS.contains(domain) {
        // https://data.ess-dive.lbl.gov/view/doi%3A10.15485%2F1971251
        // resolved to xml at https://cn.dataone.org/cn/v2/object/doi%3A10.15485%2F1971251
        let base_url = format!("{scheme}://{host_str}");
        let base_url = Url::from_str(&base_url).or_raise(|| DispatchError {
            message: format!("'{base_url}' is not valid url"),
        })?;
        let mut segments = link.path_segments().ok_or_else(|| DispatchError {
            message: format!("'{link}' cannot be base"),
        })?;
        let id = segments
            .find(|pat| pat.starts_with("doi"))
            .ok_or_raise(|| DispatchError {
                message: format!("expect 'doi' in '{link}'"),
            })?;

        let dataset = Dataset::new(Dataone::new(&base_url, id));
        return Ok(dataset);
    }

    // Dataverse spec hosted
    if DATAVERSE_DOMAINS.contains(domain) {
        // https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD
        // https://dataverse.harvard.edu/file.xhtml?persistentId=doi:10.7910/DVN/KBHLOD/JCJCJC
        let mut segments = link.path_segments().ok_or_else(|| DispatchError {
            message: format!("'{link}' cannot be base"),
        })?;
        let typ = segments.next().ok_or_else(|| DispatchError {
            message: format!("'{link}' no segments found"),
        })?;
        let queries = link.query_pairs();
        let queries = queries.collect::<HashMap<_, _>>();
        let Some(id) = queries.get("persistentId") else {
            exn::bail!(DispatchError {
                message: "query does not contain 'persistentId'".to_string()
            })
        };

        let typ = typ.strip_suffix(".xhtml").ok_or_else(|| DispatchError {
            message: "segment not in format *.xhtml".to_string(),
        })?;
        let base_url = format!("{scheme}://{host_str}");
        let base_url = Url::from_str(&base_url).or_raise(|| DispatchError {
            message: format!("'{base_url}' is not valid url"),
        })?;
        let version = ":latest-published".to_string();
        match typ {
            "dataset" => {
                let dataset = Dataset::new(DataverseDataset::new(id.as_ref(), &base_url, &version));
                return Ok(dataset);
            }
            "file" => {
                let dataset = Dataset::new(DataverseFile::new(id.as_ref(), &base_url, &version));
                return Ok(dataset);
            }
            ty => exn::bail!(DispatchError {
                message: format!("{ty} is not valid type, can only be 'dataset' or 'file'")
            }),
        }
    }

    {
        // Direct Onedata share URL: https://<onezone>/share/<share_id>
        // e.g. https://demo.onedata.org/share/7d66329c72b852dad4ea96186999bac2ch0687
        let segments: Vec<_> = link
            .path_segments()
            .map(|s| s.collect())
            .unwrap_or_default();

        if domain.ends_with("onedata.org")
            && segments.first() == Some(&"share")
            && segments.len() == 2
        {
            // unwrap safe since there is already a if-gaurd in the branch
            let domain = link.domain().unwrap();
            let id = segments[1];

            let url = format!("https://{domain}/api/v3/onezone/shares/{id}/public");
            let resp = client
                .get(url.clone())
                .send()
                .await
                .or_raise(|| DispatchError {
                    message: format!("fail at client sent GET '{}'", url),
                })?;
            let resp: JsonValue = resp.json().await.or_raise(|| DispatchError {
                message: format!("fail GET {}, unable to convert to json", url),
            })?;

            let file_id: String = json_extract(&resp, "rootFileId").or_raise(|| DispatchError {
                message: "share metadata missing 'rootFileId'".to_string(),
            })?;

            let dataset = Dataset::new(OnedataDataset::new(domain, file_id));
            return Ok(dataset);
        }
    }

    {
        // Direct DABAR share URL: https://urn.nsk.hr/<id>
        // e.g.
        // PID https://urn.nsk.hr/urn:nbn:hr:193:206659
        // resolves/redirects to:
        // https://repository.biotech.uniri.hr/object/biotechri:715
        // This gives the “local ID”, which is the input for:
        // https://dabar.srce.hr/oai/?verb=GetRecord&metadataPrefix=mods&identifier=oai:dabar.srce.hr:biotechri_715

        // no redirect and extract the redirect dest
        if domain.ends_with("urn.nsk.hr") {
            let client = reqwest::Client::builder()
                .redirect(Policy::none())
                .build()
                .or_raise(|| DispatchError {
                    message: "No direct policy client fail to build".to_string(),
                })?;
            let client = reqwest_middleware::ClientBuilder::new(client).build();
            return dabar_dataset_resolve(&client, link.as_str()).await;
        }
    }

    {
        if domain.ends_with("ark.dasch.swiss") {
            return dasch_dataset_resolve(client, &link).await;
        }
    }

    match domain {
        "arxiv.org" => {
            let mut segments = link.path_segments().ok_or_else(|| DispatchError {
                message: format!("cannot get path segments of url '{}'", link.as_str()),
            })?;
            let id = segments
                .next()
                .and_then(|_| segments.next())
                .ok_or(DispatchError {
                    message: format!("connot get record id from '{link}'"),
                })?;

            let dataset = Dataset::new(Arxiv::new(id));
            Ok(dataset)
        }
        d if HAL_DOMAINS
            .iter()
            .any(|&hal_domain| d.ends_with(hal_domain)) =>
        {
            let mut segments = link.path_segments().ok_or_else(|| DispatchError {
                message: format!("cannot get path segments of url '{}'", link.as_str()),
            })?;
            let id = segments.next().ok_or(DispatchError {
                message: format!("connot get record id from '{link}'"),
            })?;

            // Remove version suffix (e.g., "hal-04707203v2" -> "hal-04707203")
            let id = if let Some(pos) = id.rfind('v') {
                &id[..pos] // Everything before the 'v'
            } else {
                id // No 'v' found, use as-is
            };

            let dataset = Dataset::new(HalScience::new(id));
            Ok(dataset)
        }
        "huggingface.co" => {
            eprintln!(
                "\x1b[33mwarning:\x1b[0m for reliable downloads, consider using the official Hugging Face APIs:\n\
                 \x1b[36m  - Rust:\x1b[0m hf_hub\n\
                 \x1b[36m  - Python:\x1b[0m datasets\n\
                 \n\
                 \x1b[2mFor example, datahugger would handle caching, retries, and consistency for you.\x1b[0m"
            );
            let mut segments = link.path_segments().ok_or_else(|| DispatchError {
                message: format!("cannot get path segments of url '{}'", link.as_str()),
            })?;

            let kind = segments.next().ok_or_else(|| DispatchError {
                message: format!("missing repo kind in url '{}'", link.as_str()),
            })?;

            // Currently only datasets are supported
            if kind != "datasets" {
                exn::bail!(DispatchError {
                    message: format!("unsupported Hugging Face repo kind '{kind}'"),
                });
            }

            let owner = segments.next().ok_or_else(|| DispatchError {
                message: format!("missing owner in url '{}'", link.as_str()),
            })?;

            let repo = segments.next().ok_or_else(|| DispatchError {
                message: format!("missing repo name in url '{}'", link.as_str()),
            })?;

            // URL forms:
            // /datasets/{owner}/{repo}
            // /datasets/{owner}/{repo}/tree/{revision}/...
            let (revision, _subpath) = match segments.next() {
                Some("tree") => {
                    let rev = segments.next().ok_or_else(|| DispatchError {
                        message: format!("missing revision in url '{}'", link.as_str()),
                    })?;
                    let rest: Vec<&str> = segments.collect();
                    (rev, rest.join("/"))
                }
                _ => ("main", String::new()),
            };

            let dataset = Dataset::new(HuggingFace::new(owner, repo, revision));
            Ok(dataset)
        }
        "archive.materialscloud.org" => {
            let segments = link
                .path_segments()
                .ok_or_else(|| DispatchError {
                    message: format!("cannot get path segments of url '{}'", link.as_str()),
                })?
                .collect::<Vec<&str>>();
            let record_id = if segments.len() >= 2 {
                segments[1]
            } else {
                exn::bail!(DispatchError {
                    message: format!("unable to parse dryad dataset id from '{link}'",)
                })
            };
            let dataset = Dataset::new(MaterialsCloud::new(record_id));
            Ok(dataset)
        }
        "zenodo.org" => {
            let segments = link
                .path_segments()
                .ok_or_else(|| DispatchError {
                    message: format!("cannot get path segments of url '{}'", link.as_str()),
                })?
                .collect::<Vec<&str>>();
            let record_id = if segments.len() >= 2 {
                segments[1]
            } else {
                exn::bail!(DispatchError {
                    message: format!("unable to parse dryad dataset id from '{link}'",)
                })
            };
            let dataset = Dataset::new(Zenodo::new(record_id));
            Ok(dataset)
        }
        "opendata.cern.ch" => {
            // example url: https://opendata.cern.ch/record/82204
            // the last (non-empty) path segment is the record id
            let record_id = link
                .path_segments()
                .ok_or_else(|| DispatchError {
                    message: format!("cannot get path segments of url '{}'", link.as_str()),
                })?
                .rfind(|s| !s.is_empty())
                .filter(|s| s.chars().all(|c| c.is_ascii_digit()))
                .ok_or_else(|| DispatchError {
                    message: format!("unable to parse cern record id from '{link}'"),
                })?;
            let dataset = Dataset::new(Cern::new(record_id));
            Ok(dataset)
        }
        "github.com" => {
            let (parsed, _url) = parse_github_link(link.as_ref()).map_err(|e| DispatchError {
                message: e.to_string(),
            })?;

            let dataset = if let Some(refspec) = parsed.reference {
                Dataset::new(GitHub::new(
                    &parsed.owner,
                    &parsed.repo,
                    &refspec,
                    parsed.path,
                ))
            } else {
                let branch_or_commit =
                    github_get_default_branch_commit(&parsed.owner, &parsed.repo).await?;

                Dataset::new(GitHub::new(
                    &parsed.owner,
                    &parsed.repo,
                    &branch_or_commit,
                    parsed.path,
                ))
            };

            Ok(dataset)
        }
        "datadryad.org" => {
            // example url: https://datadryad.org/dataset/doi:10.5061/dryad.mj8m0
            let segments = link
                .path_segments()
                .ok_or_else(|| DispatchError {
                    message: format!("cannot get path segments of url '{}'", link.as_str()),
                })?
                .collect::<Vec<&str>>();
            // id is 'doi:10.5061/dryad.mj8m0'
            let record_id = if segments.len() >= 3 && segments[0] == "dataset" {
                format!("{}/{}", segments[1], segments[2])
            } else {
                exn::bail!(DispatchError {
                    message: format!("unable to parse dryad dataset id from '{link}'",)
                })
            };
            let base_url = Url::from_str("https://datadryad.org/").or_raise(|| DispatchError {
                message: "invalid base url".to_string(),
            })?;

            let dataset = Dataset::new(DataDryad::new(record_id, &base_url));
            Ok(dataset)
        }
        "osf.io" => {
            let mut segments = link.path_segments().ok_or_else(|| DispatchError {
                message: format!("cannot get path segments of url '{}'", link.as_str()),
            })?;

            let id = segments.next().ok_or_else(|| DispatchError {
                message: format!("no segments path in url '{}'", link.as_str()),
            })?;

            let dataset = Dataset::new(OSF::new(id));
            Ok(dataset)
        }
        "www.swissubase.ch" => {
            let segments = link
                .path_segments()
                .ok_or_else(|| DispatchError {
                    message: format!("cannot get path segments of url '{}'", link.as_str()),
                })?
                .collect::<Vec<&str>>();

            if segments.last().copied() != Some("overview") {
                exn::bail!(DispatchError {
                    message: format!("expected url to end with 'overview', got '{link}'"),
                });
            }

            let dataset_id = segments.iter().rev().nth(1).ok_or_else(|| DispatchError {
                message: format!("unable to parse swissubase dataset id from '{link}'"),
            })?;

            let dataset = Dataset::new(SwissUbase::new(dataset_id.to_string()));
            Ok(dataset)
        }
        "mdposit.mddbr.eu" => {
            let fragment = link.fragment().ok_or_else(|| DispatchError {
                message: format!("cannot get fragment of url '{}'", link.as_str()),
            })?;

            // fragment = "/id/MD-A00001/overview"
            let segments: Vec<&str> = fragment.split('/').filter(|s| !s.is_empty()).collect();

            if segments.last().copied() != Some("overview") {
                exn::bail!(DispatchError {
                    message: format!("expected url to end with 'overview', got '{link}'"),
                });
            }

            let dataset_id = segments.iter().rev().nth(1).ok_or_else(|| DispatchError {
                message: format!("unable to parse Mdepsoit dataset id from '{link}'"),
            })?;

            let dataset = Dataset::new(Mdposit::new(dataset_id.to_string()));
            Ok(dataset)
        }
        "data.mendeley.com" => {
            unimplemented!("help us! open an issue to request or PR to help us.")
        }
        "data.4tu.nl" => {
            unimplemented!("help us! open an issue to request or PR to help us.")
        }
        // DataVerse repositories (extracted from re3data)
        "b2share.eudat.eu" | "data.europa.eu" => {
            unimplemented!("help us! open an issue to request or PR to help us.")
        }
        _ => {
            exn::bail!(DispatchError {
                message: format!("unknown domain: {domain}")
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    #[tokio::test]
    async fn test_resolve_dataverse_default() {
        // dataset
        let url = "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD";
        let qr = resolve(url).await.unwrap();
        let qr = qr
            .backend
            .as_any()
            .downcast_ref::<DataverseDataset>()
            .unwrap();
        assert_eq!(qr.id.as_str(), "doi:10.7910/DVN/KBHLOD");

        // file
        let url =
            "https://dataverse.harvard.edu/file.xhtml?persistentId=doi:10.7910/DVN/KBHLOD/DHJ45U";
        let qr = resolve(url).await.unwrap();
        let qr = qr.backend.as_any().downcast_ref::<DataverseFile>().unwrap();
        assert_eq!(qr.id.as_str(), "doi:10.7910/DVN/KBHLOD/DHJ45U");
    }

    #[tokio::test]
    async fn test_resolve_default() {
        // osf.io
        for url in ["https://osf.io/dezms/overview", "https://osf.io/dezms/"] {
            let qr = resolve(url).await.unwrap();
            let qr = qr.backend.as_any().downcast_ref::<OSF>().unwrap();
            assert_eq!(qr.id.as_str(), "dezms");
        }

        // arxiv
        let url = "https://arxiv.org/abs/2101.00001v1";
        let qr = resolve(url).await.unwrap();
        let qr = qr.backend.as_any().downcast_ref::<Arxiv>().unwrap();
        assert_eq!(qr.id.as_str(), "2101.00001v1");

        // Dataone
        let url = "https://arcticdata.io/catalog/view/doi%3A10.18739%2FA2542JB2X";
        let qr = resolve(url).await.unwrap();
        let qr = qr.backend.as_any().downcast_ref::<Dataone>().unwrap();
        assert_eq!(qr.id.as_str(), "doi%3A10.18739%2FA2542JB2X");
        assert_eq!(qr.base_url.as_str(), "https://arcticdata.io/");

        // dryad
        let url = "https://datadryad.org/dataset/doi:10.5061/dryad.mj8m0";
        let qr = resolve(url).await.unwrap();
        let qr = qr.backend.as_any().downcast_ref::<DataDryad>().unwrap();
        assert_eq!(qr.id.as_str(), "doi:10.5061/dryad.mj8m0");

        // github
        // let url = "https://github.com/EOSC-Data-Commons/datahugger-ng";
        // let qr = resolve(url).await.unwrap();
        // let qr = qr.backend.as_any().downcast_ref::<GitHub>().unwrap();
        // assert_eq!(qr.owner.as_str(), "EOSE-Data-Commons");
        // assert_eq!(qr.repo.as_str(), "datahugger-ng");
        // assert_eq!(
        //     qr.branch_or_commit.as_str(),
        //     "<commit number that can change because by default is the commit of default branch>"
        // );

        // hal
        let url = "https://hal.science/cel-01830944";
        let qr = resolve(url).await.unwrap();
        let qr = qr.backend.as_any().downcast_ref::<HalScience>().unwrap();
        assert_eq!(qr.id.as_str(), "cel-01830944");

        // huggingface
        let url = "https://huggingface.co/datasets/HuggingFaceFW/finepdfs";
        let qr = resolve(url).await.unwrap();
        let qr = qr.backend.as_any().downcast_ref::<HuggingFace>().unwrap();
        assert_eq!(qr.owner.as_str(), "HuggingFaceFW");
        assert_eq!(qr.repo.as_str(), "finepdfs");
        assert_eq!(qr.revision.as_str(), "main");

        // zenodo
        let url = "https://zenodo.org/records/17867222";
        let qr = resolve(url).await.unwrap();
        let qr = qr.backend.as_any().downcast_ref::<Zenodo>().unwrap();
        assert_eq!(qr.id.as_str(), "17867222");

        // cern
        for url in [
            "https://opendata.cern.ch/record/82204",
            "https://opendata.cern.ch/record/82204/",
        ] {
            let qr = resolve(url).await.unwrap();
            let qr = qr.backend.as_any().downcast_ref::<Cern>().unwrap();
            assert_eq!(qr.id.as_str(), "82204");
        }
        assert!(resolve("https://opendata.cern.ch/record").await.is_err());
    }

    #[tokio::test]
    async fn test_resolve_doi_to_url() {
        // test valid doi and mock HTTP call
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/10.34894/0B7ZLK"))
            .and(query_param("type", "URL"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "responseCode": 1,
        "values": [
            {
                "index": 1,
                "type": "URL",
                "data": {
                    "format": "string",
                    "value": "https://dataverse.nl/citation?persistentId=doi:10.34894/0B7ZLK"
                },
                "ttl": 86400,
                "timestamp": "2021-12-23T16:59:30Z"
            }
        ]
    })))
            .mount(&mock_server)
            .await;

        let client = reqwest::Client::builder()
            .use_native_tls()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let client = reqwest_middleware::ClientBuilder::new(client).build();

        let res = resolve_doi_to_url_with_base(
            &client,
            "10.34894/0B7ZLK",
            Some(&mock_server.uri()),
            false,
        )
        .await;

        assert!(res.is_ok());

        let url = res.unwrap();
        assert_eq!(
            url,
            "https://dataverse.nl/citation?persistentId=doi:10.34894/0B7ZLK"
        );

        // test an invalid DOI
        let res = resolve_doi_to_url_with_base(
            &client,
            "https://doi.org/10.34894/0B7ZLK",
            Some(&mock_server.uri()),
            false,
        )
        .await;

        assert!(res.is_err());

        assert_eq!(
            res.unwrap_err().message,
            "Invalid DOI: 'https://doi.org/10.34894/0B7ZLK'"
        );
    }
}
