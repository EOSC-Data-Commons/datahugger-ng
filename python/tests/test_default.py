import asyncio
import json
import pathlib
import pytest
from datahugger import (
    FileEntry,
    resolve,
    DOIResolver,
    analyze,
)


def test_resolve_default():
    ds = resolve(
        "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD"
    )

    assert (
        ds.root_url()
        == "https://dataverse.harvard.edu/api/datasets/:persistentId/versions/:latest-published?persistentId=doi%3A10.7910%2FDVN%2FKBHLOD"
    )


@pytest.mark.vcr("doi_resolver")
def test_resolve_doi_blocking():
    doi_resolver = DOIResolver(timeout=30)

    url = doi_resolver.resolve("10.34894/0B7ZLK", False)
    assert url == "https://dataverse.nl/citation?persistentId=doi:10.34894/0B7ZLK"

    url = doi_resolver.resolve("10.34894/0B7ZLK")
    assert url == "https://dataverse.nl/dataset.xhtml?persistentId=doi:10.34894/0B7ZLK"

    urls = doi_resolver.resolve_many(
        ["10.34894/0B7ZLK", "10.17026/DANS-2AC-ETD6", "10.17026/DANS-2BA-UAVX"], False
    )

    assert urls == [
        "https://dataverse.nl/citation?persistentId=doi:10.34894/0B7ZLK",
        "https://phys-techsciences.datastations.nl/citation?persistentId=doi:10.17026/DANS-2AC-ETD6",
        "https://phys-techsciences.datastations.nl/citation?persistentId=doi:10.17026/DANS-2BA-UAVX",
    ]

    urls = doi_resolver.resolve_many(
        ["10.34894/0B7ZLK", "10.17026/DANS-2AC-ETD6", "10.17026/DANS-2BA-UAVX"]
    )

    assert urls == [
        "https://dataverse.nl/dataset.xhtml?persistentId=doi:10.34894/0B7ZLK",
        "https://phys-techsciences.datastations.nl/dataset.xhtml?persistentId=doi:10.17026/DANS-2AC-ETD6",
        "https://phys-techsciences.datastations.nl/dataset.xhtml?persistentId=doi:10.17026/DANS-2BA-UAVX",
    ]


def test_dataclass_constructor():
    entry = FileEntry(
        None,
        None,
        pathlib.Path("/tmp/x"),
        "https://example.com/download_url",
        None,
        [],
        None,
        None,
        None,
        None,
        False,
    )
    assert str(entry.path_crawl_rel.as_posix()) == "/tmp/x"
    assert entry.download_url == "https://example.com/download_url"
    assert entry.size is None
    assert entry.checksum == []

    entry.size = 12
    assert entry.size == 12


@pytest.mark.vcr("dataverse_api")
def test_crawl_blocking():
    ds = resolve(
        "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD"
    )
    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("dataverse_file_api")
def test_crawl_blocking_file():
    ds = resolve(
        "https://dataverse.harvard.edu/file.xhtml?persistentId=doi:10.7910/DVN/KBHLOD/DHJ45U"
    )
    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("dataverse_api")
def test_dataverse_from_json(vcr):
    dataverse = vcr.text(
        "https://dataverse.harvard.edu/api/datasets/:persistentId/versions/:latest-published?persistentId=doi:10.7910/DVN/KBHLOD"
    )

    ds = analyze(
        dataverse,
        "dataverse",
        "doi:10.7910/DVN/KBHLOD",
        url="https://dataverse.harvard.edu/api/datasets/:persistentId/versions/:latest-published",
    )

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("zenodo_api")
def test_zenodo_from_json(vcr):
    zenodo = vcr.text("https://zenodo.org/api/records/17867222/files")

    ds = analyze(zenodo, "zenodo", "17867222")

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("hal_api")
def test_hal_from_json(vcr):
    hal = vcr.text(
        "https://api.archives-ouvertes.fr/search/?q=halId_s:hal-02661316&wt=json&fl=halId_s,fileMain_s,files_s,fileType_s,modifiedDate_tdate,producedDate_tdate,version_i"
    )

    ds = analyze(hal, "hal", "hal-02661316")

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("dabar_resolver")
def test_dabar_from_xml1(vcr):
    dabar = vcr.text(
        "https://dabar.srce.hr/oai/?verb=GetRecord&metadataPrefix=mods&identifier=oai:dabar.srce.hr:biotechri:715"
    )

    ds = analyze(dabar, "dabar", "biotechri:715")

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("dabar_xml_irb")
def test_dabar_from_xml2(vcr):
    dabar = vcr.text(
        "https://data.fulir.irb.hr/oai/?verb=GetRecord&metadataPrefix=mods&identifier=oai:data.fulir.irb.hr:irb_106"
    )

    ds = analyze(dabar, "dabar", "irb:106")

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("mdposit_api")
def test_mdposit_from_json(vcr):
    mdposit = vcr.text("https://irb-dev.mddbr.eu/api/rest/v1/projects/A0001/filenotes")

    ds = analyze(mdposit, "mdposit", "MD-A0001")

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("swissubase_api")
def test_crawl_swissubase():
    ds = resolve(
        "https://www.swissubase.ch/en/catalogue/studies/1223/latest/datasets/114/4300/overview"
    )

    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("mdposit_api")
def test_crawl_mdposit():
    ds = resolve("https://mdposit.mddbr.eu/#/id/MD-A0000A/overview")

    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("dasch_api")
def test_crawl_dasch():
    ds = resolve(
        "https://ark.dasch.swiss/ark:/72163/1/0803/0KCLgPG6XM6qGje=0BC8tAC.20110414T075804Z"
    )

    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("dasch_api")
def test_dasch_from_json(vcr):
    dasch = vcr.text(
        "https://repository.dasch.swiss/dpe/records/0803/0KCLgPG6XM6qGje=0BC8tAC/file"
    )

    ds = analyze(dasch, "dasch", "0KCLgPG6XM6qGje=0BC8tAC")

    for i in ds.crawl_file():
        print(i)


@pytest.mark.vcr("dataverse_api")
@pytest.mark.asyncio
async def test_crawl_async():
    """not a rigorous test but the async is happening that clock ticks before crawling complete."""
    ds = resolve(
        "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD"
    )

    async def do_other_work():
        for _ in range(5):
            print("tick")
            await asyncio.sleep(0.1)

    async def crawl_task():
        async for i in ds.crawl_file():
            print("crawl:", i)

    # run both concurrently
    _ = await asyncio.gather(crawl_task(), do_other_work())


@pytest.mark.vcr("cern_api")
def test_cern_from_json(vcr):
    response = json.loads(vcr.text("https://opendata.cern.ch/api/records/82204"))
    metadata = json.dumps(response["metadata"])

    ds = analyze(metadata, "cern", "82204")

    for i in ds.crawl_file():
        print(i)


def test_analyze_dataverse_root_matches_resolve():
    """analyze does not need the network and reports the same root as resolve."""
    ds = analyze(
        "{}",
        "dataverse",
        "doi:10.7910/DVN/KBHLOD",
        url="https://dataverse.harvard.edu/api/datasets/:persistentId/versions/:latest-published",
    )

    assert (
        ds.root_url()
        == "https://dataverse.harvard.edu/api/datasets/:persistentId/versions/:latest-published?persistentId=doi%3A10.7910%2FDVN%2FKBHLOD"
    )


def test_analyze_dataverse_any_host():
    """hosts that resolve() does not know about work, the spec is given explicitly."""
    ds = analyze(
        "{}", "dataverse", "doi:10.1/x", url="https://dv.dataverse.lv/some/path?q=1"
    )

    assert ds.root_url().startswith("https://dv.dataverse.lv/api/datasets/")


@pytest.mark.parametrize(
    "spec, id, root",
    [
        ("zenodo", "931707", "https://zenodo.org/api/records/931707/files"),
        ("cern", "82204", "https://opendata.cern.ch/api/records/82204"),
        ("mdposit", "MD-A0001", "https://mdposit.mddbr.eu/"),
    ],
)
def test_analyze_root_url(spec, id, root):
    assert analyze("{}", spec, id).root_url() == root


def test_analyze_url_is_optional_where_not_needed():
    analyze("{}", "dabar")
    analyze("{}", "dasch")
    analyze("{}", "dabar", url="https://data.fulir.irb.hr/oai/")


@pytest.mark.parametrize(
    "spec, id, url",
    [
        ("onedata", "x", None),  # unknown spec
        ("zenodo", None, None),  # id missing
        ("zenodo", "", None),  # id empty
        ("mdposit", None, None),  # id missing
        ("dataverse", "doi:10.1/x", None),  # url missing
        ("dataverse", None, "https://dataverse.nl"),  # id missing
        ("zenodo", "1", "https://example.org/api/records"),  # wrong host
        ("mdposit", "MD-A0001", "https://irb-dev.mddbr.eu/api/rest/v1"),  # wrong host
        ("zenodo", "1", "not a url"),
        ("zenodo", "1", "mailto:a@b.org"),  # invalid url
    ],
)
def test_analyze_invalid_arguments(spec, id, url):
    with pytest.raises(ValueError):
        analyze("{}", spec, id, url)


def test_analyze_unparsable_content_fails_when_crawling():
    ds = analyze("not json", "zenodo", "1")

    with pytest.raises(RuntimeError):
        list(ds.crawl_file())
