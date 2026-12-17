"""VCR helpers for the Python test suite.

All cassettes in ``tests/fixtures`` are recorded by the Rust tests. The Python
tests only replay them through the VCR middleware exposed by the bindings.
"""

from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any, cast
from urllib.parse import unquote

import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures"


class Cassette:
    """Reader for the Rust ``reqwest-vcr`` cassette format."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def text(self, url: str) -> str:
        """Return the recorded body for ``url``."""
        for interaction in self._load()["http_interactions"]:
            request = interaction["request"]
            if request["method"].lower() != "get":
                continue
            # Cassettes may store percent-encoded URLs while requests uses the
            # decoded form, or vice versa.
            if unquote(request["uri"]) == unquote(url):
                body = interaction["response"]["body"]
                if body.get("encoding") == "base64":
                    return base64.b64decode(body["string"]).decode()
                return cast(str, body["string"])

        raise LookupError(f"no recorded HTTP interaction for GET {url} in {self.path}")

    def _load(self) -> dict[str, Any]:
        return cast(dict[str, Any], json.loads(self.path.read_text(encoding="utf-8")))


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "vcr(name): replay the cassette tests/fixtures/<name>.json",
    )


@pytest.fixture(autouse=True)
def vcr(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Cassette | None:
    """Point the Rust extension at a cassette and expose it to the test."""
    marker = request.node.get_closest_marker("vcr")
    if marker is None:
        monkeypatch.delenv("DATAHUGGER_VCR_FIXTURE", raising=False)
        return None

    name = marker.args[0]
    path = FIXTURES_DIR / f"{name}.json"
    monkeypatch.setenv("DATAHUGGER_VCR_FIXTURE", str(path))
    return Cassette(path)
