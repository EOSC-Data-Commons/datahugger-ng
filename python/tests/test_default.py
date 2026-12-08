import asyncio
import json
import pathlib
import pytest
from pathlib import Path
from datahugger import (
    FileEntry,
    resolve,
    DOIResolver,
    DataverseJsonSrcDataset,
    ZenodoJsonSrcDataset,
    HalJsonSrcDataset,
    DabarXmlSrcDataset,
    MdpositJsonSrcDataset,
    DaschJsonSrcDataset,
    CernJsonSrcDataset,
)
import requests


def test_resolve_default():
    ds = resolve(
        "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD"
    )

    assert (
        ds.root_url()
        == "https://dataverse.harvard.edu/api/datasets/:persistentId/versions/:latest-published?persistentId=doi%3A10.7910%2FDVN%2FKBHLOD"
    )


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


def test_download(tmp_path: Path) -> None:
    """real call to download, can be not stable. Since it is only for the non-recommended API,
    this test is acceptable.
    """
    ds = resolve(
        "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD"
    )
    nf = ds.download_with_validation(
        tmp_path,
        includes=None,
        excludes=["tutorial4.py"],
    )

    assert "tutorial4.py" not in [i.name for i in tmp_path.iterdir()]
    assert nf == 6

    assert sorted([i.name for i in tmp_path.iterdir()]) == [
        "ECM_matrix.py",
        "Markov_comp.py",
        "Markov_learning.py",
        "tutorial1.py",
        "tutorial2.py",
        "tutorial3.py",
    ]


def test_dump_meta() -> None:
    import json

    ds = resolve(
        "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD"
    )
    metadata = json.loads(ds.dump_meta())

    assert metadata["record_url"] == (
        "https://dataverse.harvard.edu/api/datasets/:persistentId/"
        "versions/:latest-published?persistentId=doi%3A10.7910%2FDVN%2FKBHLOD"
    )
    files = [e for e in metadata["entries"] if e["type"] == "file"]
    assert len(files) == 7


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


def test_crawl_blocking():
    ds = resolve(
        "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD"
    )
    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


def test_crawl_blocking_file():
    ds = resolve(
        "https://dataverse.harvard.edu/file.xhtml?persistentId=doi:10.7910/DVN/KBHLOD/DHJ45U"
    )
    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


def test_dataverse_from_json():
    try:
        response = requests.get(
            "https://dataverse.harvard.edu/api/datasets/:persistentId/versions/:latest-published?persistentId=doi:10.7910/DVN/KBHLOD",
            timeout=60,
        )
        response.raise_for_status()
        dataverse = response.text

    except Exception as e:
        print("fetching JSON failed")
        raise e

    ds = DataverseJsonSrcDataset(
        "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/KBHLOD",
        dataverse,
    )

    for i in ds.crawl_file():
        print(i)


def test_zenodo_from_json():
    try:
        response = requests.get(
            "https://zenodo.org/api/records/19109278/files",
            timeout=60,
        )
        response.raise_for_status()
        zenodo = response.text

    except Exception as e:
        print("fetching JSON failed")
        raise e

    ds = ZenodoJsonSrcDataset(
        "19109278",
        zenodo,
    )

    for i in ds.crawl_file():
        print(i)


def test_hal_from_json():
    try:
        response = requests.get(
            "https://api.archives-ouvertes.fr/search/?q=halId_s:hal-02661316&wt=json&fl=halId_s,fileMain_s,files_s,fileType_s,modifiedDate_tdate,producedDate_tdate,version_i",
            timeout=60,
        )
        response.raise_for_status()
        hal = response.text

    except Exception as e:
        print("fetching JSON failed")
        raise e

    ds = HalJsonSrcDataset(
        "hal-02661316",
        hal,
    )

    for i in ds.crawl_file():
        print(i)


def test_dabar_from_xml1():
    try:
        response = requests.get(
            "https://dabar.srce.hr/oai/?verb=GetRecord&metadataPrefix=mods&identifier=oai:dabar.srce.hr:biotechri_715",
            timeout=60,
        )
        response.raise_for_status()
        dabar = response.text

    except Exception as e:
        print("fetching JSON failed")
        raise e

    ds = DabarXmlSrcDataset("biotechri:715", dabar)

    for i in ds.crawl_file():
        print(i)


def test_dabar_from_xml2():
    try:
        response = requests.get(
            "https://data.fulir.irb.hr/oai/?verb=GetRecord&metadataPrefix=mods&identifier=oai:data.fulir.irb.hr:irb_106",
            timeout=60,
        )
        response.raise_for_status()
        dabar = response.text

    except Exception:
        print("fetching JSON failed")
        raise

    ds = DabarXmlSrcDataset("irb:106", dabar)

    for i in ds.crawl_file():
        print(i)


def test_mdposit_from_json():
    try:
        response = requests.get(
            "https://irb-dev.mddbr.eu/api/rest/v1/projects/A0001/filenotes",
            timeout=60,
        )
        response.raise_for_status()
        mdposit = response.text

    except Exception:
        print("fetching JSON failed")
        raise

    ds = MdpositJsonSrcDataset("MD-A0001", mdposit)

    for i in ds.crawl_file():
        print(i)


def test_crawl_swissubase():
    ds = resolve(
        "https://www.swissubase.ch/en/catalogue/studies/1223/latest/datasets/114/4300/overview"
    )

    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


def test_crawl_mdposit():
    ds = resolve("https://mdposit.mddbr.eu/#/id/MD-A0000A/overview")

    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


def test_crawl_dasch():
    ds = resolve(
        "https://ark.dasch.swiss/ark:/72163/1/0803/0KCLgPG6XM6qGje=0BC8tAC.20110414T075804Z"
    )

    for i in ds.crawl():
        print(i)

    for i in ds.crawl_file():
        print(i)


def test_dasch_from_json():
    try:
        response = requests.get(
            "https://repository.dasch.swiss/dpe/records/0803/0KCLgPG6XM6qGje=0BC8tAC/file",
            timeout=60,
        )
        response.raise_for_status()
        dasch = response.text

    except Exception:
        print("fetching JSON failed")
        raise

    ds = DaschJsonSrcDataset("0KCLgPG6XM6qGje=0BC8tAC", dasch)

    for i in ds.crawl_file():
        print(i)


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


def test_cern_from_json():
    try:
        response = requests.get(
            "https://opendata.cern.ch/api/records/82204",
            timeout=60,
        )
        response.raise_for_status()
        metadata = json.dumps(response.json()["metadata"])
    except Exception as e:
        print("fetching JSON failed")
        raise e

    ds = CernJsonSrcDataset("82204", metadata)

    for i in ds.crawl_file():
        print(i)
