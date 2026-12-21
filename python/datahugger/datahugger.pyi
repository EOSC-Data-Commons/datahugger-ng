from dataclasses import dataclass
import pathlib

from typing import Literal, Protocol, TypeVar, AsyncIterator, Iterator

T = TypeVar("T", covariant=True)

Spec = Literal["dataverse", "zenodo", "hal", "dabar", "mdposit", "dasch", "cern"]

class SyncAsyncIterator(Protocol[T]):
    def __aiter__(self) -> AsyncIterator[T]: ...
    async def __anext__(self) -> T: ...
    def __iter__(self) -> Iterator[T]: ...
    def __next__(self) -> T: ...

class Entry(object):
    """base entry for file and dir"""

@dataclass
class DirEntry(Entry):
    path_crawl_rel: pathlib.Path
    root_url: str
    api_url: str

@dataclass
class FileEntry(Entry):
    filename: str | None
    file_identifier: str | None
    path_crawl_rel: pathlib.Path
    download_url: str
    size: int | None
    checksum: list[tuple[str, str]]
    mimetype: str | None
    version: str | None
    creation_date: str | None
    last_modification_date: str | None
    downloadable: bool

@dataclass
class FileInZipEntry(Entry):
    filename: str | None
    file_identifier: str | None
    path_crawl_rel: pathlib.Path
    mimetype: str | None

@dataclass
class ZipEntry(Entry):
    download_url: str
    size: int | None
    checksum: list[tuple[str, str]]
    version: str | None
    creation_date: str | None
    last_modification_date: str | None
    files: list[FileInZipEntry]

class Dataset(object):
    def download_with_validation(
        self,
        dst_dir: pathlib.Path,
        limit: int = 0,
        includes: list[str] | None = None,
        excludes: list[str] | None = None,
    ) -> int:
        """blocking call, using rust's async runtime, return number of files it downloads"""
    def crawl_file(self) -> SyncAsyncIterator[FileEntry]:
        """returns a stream that can be either sync or async iterator over `FileEntry`"""
    def crawl(self) -> SyncAsyncIterator[FileEntry | DirEntry | ZipEntry]:
        """returns a stream that can be either sync or async iterator over `FileEntry | DirEntry`"""
    def root_url(self) -> str: ...

def analyze(
    content: str,
    spec: Spec,
    id: str | None = None,
    url: str | None = None,
) -> Dataset:
    """Analyze metadata that was fetched elsewhere. Makes no metadata request.

    `content` is the unmodified response body of the provider's API, `spec` names
    the API type. `id` and `url` complete the information that the content lacks;
    which of them is needed depends on the spec:

    | spec      | content (API response)                      | id                                            | url                       |
    |-----------|---------------------------------------------|-----------------------------------------------|---------------------------|
    | dataverse | `/api/datasets/:persistentId/versions/:latest-published` JSON | required, persistent id, e.g. `doi:10.7910/DVN/KBHLOD` | required, any URL on the instance host (only the host is used) |
    | zenodo    | `/api/records/<id>/files` JSON              | required, e.g. `931707`                       | optional, host `zenodo.org` |
    | hal       | `search/?q=halId_s:<id>` JSON               | required, e.g. `hal-02661316`                 | optional, host `api.archives-ouvertes.fr` |
    | cern      | `/api/records/<id>` JSON (`metadata` part is enough) | required, e.g. `82204`               | optional, host `opendata.cern.ch` |
    | mdposit   | `/api/rest/v2/projects/<id>/filenotes` JSON | required, the file links are built from it, e.g. `MD-A0001` | optional, host `mdposit.mddbr.eu` |
    | dasch     | `/dpe/records/<project>/<record>/file` JSON | optional, not used                            | optional, host `repository.dasch.swiss` |
    | dabar     | OAI-PMH `GetRecord` MODS XML                | optional, not used                            | optional, not checked     |

    Only the host of `url` is used, so the configured base endpoint of an instance
    (or any URL on it) can be passed as-is. For the fixed-host specs a different host
    is rejected. DABAR crawling still sends a HEAD request per file to learn the file name.

    Raises:
        ValueError: unknown spec, a required argument is missing, or `url` is
            invalid or does not belong to the spec.
        RuntimeError: raised later, while crawling, if the content cannot be parsed.
    """

def resolve(url: str, /) -> Dataset:
    """returns a dataset for the given domain"""

class DOIResolver:
    def __init__(self, timeout: int = 5) -> None:
        """Create a new DOIResolver instance.

        Args:
            timeout: HTTP timeout in seconds. Defaults to 5.
        """
    def resolve(self, doi: str, follow_redirects: bool = True) -> str:
        """Resolve a single DOI to a URL.

        Args:
            doi: The DOI to resolve, e.g. '10.1000/xyz123'.
            follow_redirects: Whether to follow redirects. Defaults to True.
        """
    def resolve_many(self, dois: list[str], follow_redirects: bool = True) -> list[str]:
        """Resolve multiple DOIs to URLs.

        Args:
          dois: List of DOIs to resolve.
          follow_redirects: Whether to follow redirects. Defaults to True.
        """
