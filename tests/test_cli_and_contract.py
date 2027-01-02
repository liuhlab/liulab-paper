"""Contract tests for the consolidated CLI subpackage, lazy top-level root, and package layout."""

from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from _fake_gcs import FakeGcsBackend
from _fake_http import FakeResponse, FakeTransport, json_response

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def _make_png_bytes(width: int, height: int) -> bytes:
    import io

    from PIL import Image

    buf = io.BytesIO()
    Image.new("RGB", (width, height), color=(20, 120, 180)).save(buf, format="PNG")
    return buf.getvalue()


def test_cli_ingest_upload_passes_project_via_shared_gcs_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from labpaper.cli import app
    from labpaper.cli.common import use_cli_factories

    img = tmp_path / "fig1.png"
    img.write_bytes(_make_png_bytes(1600, 900))
    sa_path = tmp_path / "sa.json"
    sa_path.write_text("{}", encoding="utf-8")

    backend = FakeGcsBackend()
    captured: list[dict[str, Any]] = []

    def fake_gcs_factory(
        bucket: str,
        prefix: str = "",
        credentials: Path | None = None,
        project: str | None = None,
    ) -> FakeGcsBackend:
        captured.append(
            {
                "bucket": bucket,
                "prefix": prefix,
                "credentials": credentials,
                "project": project,
            }
        )
        return backend

    runner = CliRunner()
    with use_cli_factories(gcs_backend=fake_gcs_factory):
        res = runner.invoke(
            app,
            [
                "ingest-upload",
                "--bucket",
                "lab-papers",
                "--prefix",
                "prod",
                "--credentials",
                str(sa_path),
                "--project",
                "liu-gcp-proj",
                "--paper",
                "39000032",
                "--file",
                str(img),
                "--kind",
                "figure",
                "--item",
                "fig1",
                "--uploader",
                "alice",
                "--note",
                "Author PNG",
                "--batch-id",
                "cli-proj-batch-1",
            ],
        )

    assert res.exit_code == 0, res.output
    payload = json.loads(res.output)
    assert payload["paper_key"] == "39000032"
    assert payload["state"] == "held"
    assert captured == [
        {
            "bucket": "lab-papers",
            "prefix": "prod",
            "credentials": sa_path,
            "project": "liu-gcp-proj",
        }
    ]
    assert backend.head("inbox/lims/cli-proj-batch-1/_READY.json") is not None

    # GOOGLE_CLOUD_PROJECT envvar fallback works via the shared option builder.
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "env-gcp-proj")
    with use_cli_factories(gcs_backend=fake_gcs_factory):
        res_env = runner.invoke(
            app,
            [
                "ingest-upload",
                "--bucket",
                "lab-papers",
                "--paper",
                "39000032",
                "--file",
                str(img),
                "--kind",
                "figure",
                "--item",
                "fig1",
                "--uploader",
                "alice",
                "--note",
                "Env project",
                "--batch-id",
                "cli-proj-batch-2",
            ],
        )
    assert res_env.exit_code == 0, res_env.output
    assert captured[-1]["project"] == "env-gcp-proj"

    # Every cloud command exposes all four shared GCS flags.
    cloud_cmds = (
        ["status", "--help"],
        ["compact", "--help"],
        ["pull-delta", "--help"],
        ["push-batch", "--help"],
        ["migrate-from-labdata", "--help"],
        ["ingest-upload", "--help"],
        ["authors", "approve-author", "--help"],
    )
    for argv in cloud_cmds:
        help_res = runner.invoke(app, argv)
        assert help_res.exit_code == 0, help_res.output
        plain = _ANSI_RE.sub("", help_res.output)
        for flag in ("--bucket", "--prefix", "--credentials", "--project"):
            assert flag in plain, f"{argv} missing {flag}"


def test_cli_authors_propose_and_status_use_injected_http_transport(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from labpaper.authors.guard import load_dossier
    from labpaper.cli import app
    from labpaper.cli.common import use_cli_factories
    from labpaper.store.layout import init_store
    from labpaper.sync.status import StoreStatus, write_status

    # Ensure local OpenAlex account env/config does not interfere with offline CLI tests.
    monkeypatch.delenv("OPENALEX_KEYS", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))

    def handler(
        method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "pub.orcid.org/v3.0/0000-0002-1825-0097/employments" in url:
            return json_response(
                {
                    "affiliation-group": [
                        {
                            "summaries": [
                                {
                                    "employment-summary": {
                                        "organization": {
                                            "name": "Babbage Analytical Institute",
                                            "disambiguated-organization": {
                                                "disambiguation-source": "ROR",
                                                "disambiguated-organization-identifier": "https://ror.org/012345678",
                                            },
                                        },
                                        "start-date": {"year": {"value": "2020"}},
                                        "end-date": None,
                                        "role-title": "Principal Investigator",
                                    }
                                }
                            ]
                        }
                    ]
                }
            )
        if "api.openalex.org/authors" in url and "orcid" in url:
            return json_response(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5000000001",
                            "display_name": "Ada Lovelace",
                            "display_name_alternatives": ["A. Lovelace"],
                            "orcid": "https://orcid.org/0000-0002-1825-0097",
                            "last_known_institutions": [
                                {
                                    "id": "https://openalex.org/I100000001",
                                    "display_name": "Babbage Analytical Institute",
                                    "ror": "https://ror.org/012345678",
                                    "lineage": ["https://openalex.org/I100000001"],
                                }
                            ],
                        }
                    ]
                }
            )
        if "api.openalex.org/authors" in url and "search=" in url:
            return json_response(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5000000001",
                            "display_name": "Ada Lovelace",
                            "orcid": "https://orcid.org/0000-0002-1825-0097",
                            "last_known_institutions": [],
                        },
                        {
                            "id": "https://openalex.org/A5999999999",
                            "display_name": "Ada Lovelace",
                            "orcid": None,
                            "last_known_institutions": [
                                {
                                    "id": "https://openalex.org/I999999999",
                                    "display_name": "Unrelated Homonym Lab",
                                    "ror": "https://ror.org/099999999",
                                    "lineage": ["https://openalex.org/I999999999"],
                                }
                            ],
                        },
                    ]
                }
            )
        if "open.feishu.cn/open-apis/bot/v2/hook/test-cli" in url and method == "POST":
            return json_response({"code": 0})
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    runner = CliRunner()
    out_yaml = tmp_path / "ada.yaml"

    with use_cli_factories(http_transport=lambda: transport):
        res = runner.invoke(
            app,
            [
                "authors",
                "propose",
                "Ada Lovelace",
                "--orcid",
                "0000-0002-1825-0097",
                "--focus",
                "Algorithms",
                "--out",
                str(out_yaml),
            ],
        )
    assert res.exit_code == 0, res.output
    assert out_yaml.is_file()
    dossier = load_dossier(out_yaml)
    assert dossier.author_id == "t2:ada-lovelace"
    assert dossier.orcids == ("0000-0002-1825-0097",)
    assert "A5000000001" in dossier.included_openalex_ids
    assert "A5999999999" in dossier.excluded_openalex_ids
    assert len(dossier.career_timeline) == 1
    assert any("pub.orcid.org" in call["url"] for call in transport.calls)
    assert any("api.openalex.org/authors" in call["url"] for call in transport.calls)

    # `status --check-health --feishu-webhook` also routes through the injected transport.
    store = init_store(tmp_path / "status-store")
    write_status(
        store,
        StoreStatus(
            last_run_at="2026-06-01T00:00:00Z",
            outcome="error",
            release_id="rel-err-1",
            error="disk full",
        ),
    )
    with use_cli_factories(http_transport=lambda: transport):
        status_res = runner.invoke(
            app,
            [
                "status",
                "--root",
                str(store),
                "--check-health",
                "--feishu-webhook",
                "https://open.feishu.cn/open-apis/bot/v2/hook/test-cli",
            ],
        )
    assert status_res.exit_code == 1
    assert any(call["method"] == "POST" and "test-cli" in call["url"] for call in transport.calls)


def test_fresh_interpreter_import_labpaper_and_read_stay_lean() -> None:
    # Single subprocess checks `import labpaper` first, then `import labpaper.read`,
    # keeping subprocess startup cost well below the 2 s per-test limit.
    script = (
        "import sys, labpaper; "
        "root_bad = [m for m in "
        "('typer', 'google.cloud.storage', 'pymupdf', 'fitz', 'PIL', 'pyarrow', "
        "'labpaper.cli', 'labpaper.sync', 'labpaper.acquire') "
        "if m in sys.modules]; "
        "assert not root_bad, f'import labpaper eagerly loaded: {root_bad}'; "
        "import labpaper.read; "
        "read_bad = [m for m in "
        "('typer', 'google.cloud.storage', 'pymupdf', 'fitz', 'PIL', 'labpaper.cli') "
        "if m in sys.modules]; "
        "assert not read_bad, f'import labpaper.read eagerly loaded: {read_bad}'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        check=True,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0


def test_top_level_lazy_exports_resolve_gcs_and_errors_and_reject_unknown() -> None:
    import labpaper
    from labpaper import errors as errors_mod
    from labpaper import keys as keys_mod
    from labpaper.store import release as release_mod
    from labpaper.sync import gcs as gcs_mod

    expected_map: dict[str, Any] = {
        "GcsBackend": gcs_mod.GcsBackend,
        "GoogleCloudStorageBackend": gcs_mod.GoogleCloudStorageBackend,
        "GcsObject": gcs_mod.GcsObject,
        "RcloneRunner": gcs_mod.RcloneRunner,
        "SubprocessRclone": gcs_mod.SubprocessRclone,
        "GcsError": errors_mod.GcsError,
        "PreconditionFailedError": errors_mod.PreconditionFailedError,
        "NotModifiedError": errors_mod.NotModifiedError,
        "DeleteGuardError": errors_mod.DeleteGuardError,
        "RcloneError": errors_mod.RcloneError,
        "PdfDependencyError": errors_mod.PdfDependencyError,
        "MigrationError": errors_mod.MigrationError,
        "normalize_orcid": keys_mod.normalize_orcid,
        "ReleaseHead": release_mod.ReleaseHead,
    }
    for name, target in expected_map.items():
        assert name in labpaper.__all__, f"{name} missing from labpaper.__all__"
        assert name in dir(labpaper), f"{name} missing from dir(labpaper)"
        assert getattr(labpaper, name) is target

    unknown_symbol = "does_not_exist_in_labpaper"
    with pytest.raises(AttributeError, match="no attribute"):
        getattr(labpaper, unknown_symbol)


def test_package_root_layout_and_typer_isolation_invariant() -> None:
    import labpaper

    pkg_root = Path(labpaper.__file__).resolve().parent
    expected_entries = {
        "__init__.py",
        "py.typed",
        "errors.py",
        "keys.py",
        "links.py",
        "store",
        "read",
        "acquire",
        "curation",
        "authors",
        "sync",
        "cli",
    }
    actual_entries = {
        entry.name
        for entry in pkg_root.iterdir()
        if entry.name != "__pycache__" and not entry.name.startswith(".")
    }
    assert actual_entries == expected_entries

    # Zero non-cli modules may import typer.
    typer_importers: list[str] = []
    for py_file in sorted(pkg_root.rglob("*.py")):
        rel = py_file.relative_to(pkg_root)
        if rel.parts[0] == "cli":
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "typer" or alias.name.startswith("typer."):
                        typer_importers.append(rel.as_posix())
            elif (
                isinstance(node, ast.ImportFrom)
                and node.module
                and (node.module == "typer" or node.module.startswith("typer."))
            ):
                typer_importers.append(rel.as_posix())
    assert typer_importers == [], f"non-cli modules importing typer: {typer_importers}"
