"""Core store behavior tests at the local store seam."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

from labpaper.errors import InvalidKeyError, LockError, LockTimeoutError
from labpaper.keys import (
    article_base,
    is_local_key,
    is_placeholder,
    new_local_key,
    norm_doi,
    paper_dir,
    paper_key,
    safe_name,
    stored_name,
)
from labpaper.store import lock as lock_mod
from labpaper.store.layout import (
    JOURNAL,
    LOCK,
    MARKER,
    RELEASES,
    init_store,
    open_plain,
    pointer_path,
)
from labpaper.store.lock import LOCK_OWNER_ENV, Owner, StoreLock, store_lock
from labpaper.store.release import current_head, filtered_read
from labpaper.store.schemas import FILES, PAPERS
from labpaper.store.tables import PaperTables, heal
from labpaper.store.tiny import TinyFile, TinyPaper, build_tiny_store


def test_paper_key_normalizes_pmid_doi_and_local_keys_and_rejects_invalid() -> None:
    assert paper_key("39637862") == "39637862"
    assert paper_key("PMID:39637862") == "39637862"
    assert paper_key("  pmid:39637862  ") == "39637862"
    assert paper_key("10.1101/2024.01.15.575678") == "10.1101/2024.01.15.575678"
    assert paper_key("DOI:10.1038/S41586-024-07000-1") == "10.1038/s41586-024-07000-1"
    assert paper_key("https://dx.doi.org/10.1101/2024.01.15.575678") == "10.1101/2024.01.15.575678"
    assert norm_doi("https://doi.org/10.1038/Nature123") == "10.1038/nature123"

    local = new_local_key()
    assert is_local_key(local)
    assert local.startswith("local:")
    assert len(local.removeprefix("local:")) == 26
    assert paper_key(local.lower()) == local

    assert paper_dir("39637862").as_posix() == "papers/39637nnn/39637862"
    assert paper_dir("123").as_posix() == "papers/nnn/123"
    assert paper_dir("10.1101/2024.01.15.575678").as_posix() == (
        "papers/doi/10.1101%2F2024.01.15.575678"
    )
    assert paper_dir(local).as_posix() == f"papers/local/{local.removeprefix('local:')}"
    assert article_base("39637862") == "39637862"
    assert article_base("10.1101/2024.01.15.575678") == "10.1101%2F2024.01.15.575678"
    assert article_base(local) == local.removeprefix("local:")

    for bad in (
        "",
        "   ",
        "0",
        "not-a-key",
        "10.1234",
        "local:short",
        "local:INVALID_CHARS_0123456789",
    ):
        with pytest.raises(InvalidKeyError):
            paper_key(bad)


def test_is_placeholder_filters_small_bioproject_only_pmids() -> None:
    assert is_placeholder("99999", {"BioProject XML"})
    assert is_placeholder("1234", [])
    assert not is_placeholder("99999", {"BioProject XML", "PubMed"})
    assert not is_placeholder("100000", {"BioProject XML"})
    assert not is_placeholder("10.1101/2024.01.15.575678", {"BioProject XML"})
    assert not is_placeholder(new_local_key(), {"BioProject XML"})


def test_stored_name_caps_long_filenames_to_200_utf8_bytes_and_rejects_unsafe() -> None:
    assert safe_name("MOESM1_ESM.pdf")
    for unsafe in ("", ".hidden", "a/b.pdf", r"a\b.pdf", "bad\x00name.pdf"):
        assert not safe_name(unsafe)
        with pytest.raises(ValueError, match="unsafe"):
            stored_name(unsafe)

    assert stored_name("Figure_1.png") == "Figure_1.png"

    long_ascii = "supplement_" + ("a" * 240) + ".xlsx"
    capped_ascii = stored_name(long_ascii)
    assert len(capped_ascii.encode("utf-8")) <= 200
    assert capped_ascii.endswith(".xlsx")
    assert "~" in capped_ascii
    assert capped_ascii == stored_name(long_ascii)
    assert capped_ascii != stored_name(long_ascii.replace(".xlsx", "_v2.xlsx"))

    long_utf8 = ("\u03b1" * 120) + ".tiff"
    capped_utf8 = stored_name(long_utf8)
    assert len(capped_utf8.encode("utf-8")) <= 200
    assert capped_utf8.endswith(".tiff")

    huge_suffix = ("x" * 195) + "." + ("y" * 25)
    capped_suffix = stored_name(huge_suffix)
    assert len(capped_suffix.encode("utf-8")) <= 200
    assert "." not in capped_suffix


def test_store_lock_blocks_concurrent_writer_until_release_and_times_out_when_busy(
    tmp_path: Path,
) -> None:
    ready = tmp_path / "ready"
    release = tmp_path / "release"
    child_code = (
        "import time\n"
        "from pathlib import Path\n"
        "from labpaper.store.lock import store_lock\n"
        f"root = Path({str(tmp_path)!r})\n"
        f"ready = Path({str(ready)!r})\n"
        f"release = Path({str(release)!r})\n"
        "with store_lock(root, 'child-writer'):\n"
        "    ready.write_text('ok')\n"
        "    deadline = time.monotonic() + 5.0\n"
        "    while not release.exists() and time.monotonic() < deadline:\n"
        "        time.sleep(0.01)\n"
    )
    env = {k: v for k, v in os.environ.items() if k != LOCK_OWNER_ENV}
    proc = subprocess.Popen([sys.executable, "-c", child_code], env=env)
    try:
        deadline = time.monotonic() + 1.5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert ready.exists()

        # Short timeout fails with LockTimeoutError while child holds the lock.
        with (
            pytest.raises(LockTimeoutError),
            store_lock(tmp_path, "impatient", timeout=0.04, poll=0.01),
        ):
            pass

        # Signal child to release shortly, then verify blocking wait acquires cleanly.
        release.write_text("go")
        with store_lock(tmp_path, "waiting-writer", timeout=1.5, poll=0.01) as owner:
            assert owner.holder == "waiting-writer"
            assert os.environ.get(LOCK_OWNER_ENV) == owner.token()
            # Re-entrant acquisition in the same owner succeeds without releasing outer lock.
            with store_lock(tmp_path, "nested", timeout=0.0):
                assert (tmp_path / LOCK).is_file()
            assert (tmp_path / LOCK).is_file()
        assert not (tmp_path / LOCK).exists()
    finally:
        release.write_text("go")
        proc.wait(timeout=2)


def test_store_lock_recovers_from_stale_dead_pid_and_ended_slurm_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_file = tmp_path / LOCK

    # 1. Dead PID on same host is automatically reclaimed.
    dead_owner = Owner(
        holder="crashed",
        job=None,
        host=socket.gethostname(),
        pid=999_999_999,
        started="2026-01-01T00:00:00Z",
    )
    lock_file.write_text(json.dumps(dead_owner.record()), encoding="utf-8")
    with StoreLock(lock_file, "reclaimer", timeout=0.0) as mine:
        assert mine.pid == os.getpid()

    # 2. Remote host with ended Slurm job is reclaimed via show_slurm_job seam.
    remote_slurm = Owner(
        holder="hpc-job",
        job="424242",
        host="remote-node-01",
        pid=1234,
        started="2026-01-01T00:00:00Z",
    )
    lock_file.write_text(json.dumps(remote_slurm.record()), encoding="utf-8")
    monkeypatch.setattr(lock_mod, "show_slurm_job", lambda jid: "JobId=424242 JobState=COMPLETED\n")
    with StoreLock(lock_file, "after-slurm", timeout=0.0) as mine:
        assert mine.holder == "after-slurm"

    # 3. Remote host without Slurm info refuses unless owner_gone=True.
    remote_unknown = Owner(
        holder="other-laptop",
        job=None,
        host="other-host.local",
        pid=5555,
        started="2026-01-01T00:00:00Z",
    )
    lock_file.write_text(json.dumps(remote_unknown.record()), encoding="utf-8")
    with pytest.raises(LockError), StoreLock(lock_file, "blocked", timeout=0.0):
        pass
    with StoreLock(lock_file, "forced", timeout=0.0, owner_gone=True) as mine:
        assert mine.holder == "forced"
    assert not lock_file.exists()


def test_write_file_stores_zstd_compressed_with_uncompressed_size_and_md5(tmp_path: Path) -> None:
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, dt.date(2026, 4, 1))
    tables.add_paper({"paper": "39637862", "pmid": 39637862, "status": "fetched"})

    xml_bytes = b"<article><body><p>Hello world</p></body></article>"
    pdf_bytes = b"%PDF-1.7\n1 0 obj\n<<>>\nendobj\n"
    long_supp_name = "Supplemental_Data_" + ("x" * 220) + ".tsv"
    tsv_bytes = b"gene\tlog2fc\nTP53\t2.5\n"

    xml_row = tables.write_file("39637862", "xml", "39637862.xml", xml_bytes, tier="pmc")
    pdf_row = tables.write_file("39637862", "pdf", "39637862.pdf", pdf_bytes, tier="openalex")
    supp_row = tables.write_file("39637862", "supplement", long_supp_name, tsv_bytes, tier="pmc")

    assert xml_row["path"].endswith(".xml.zst")
    assert xml_row["size"] == len(xml_bytes)
    assert xml_row["md5"] == hashlib.md5(xml_bytes, usedforsecurity=False).hexdigest()
    assert (root / xml_row["path"]).read_bytes() != xml_bytes
    with open_plain(root / xml_row["path"]) as fh:
        assert fh.read() == xml_bytes

    assert pdf_row["path"].endswith(".pdf")
    assert pdf_row["size"] == len(pdf_bytes)
    assert pdf_row["md5"] == hashlib.md5(pdf_bytes, usedforsecurity=False).hexdigest()
    with open_plain(root / pdf_row["path"]) as fh:
        assert fh.read() == pdf_bytes

    assert supp_row["name"] == long_supp_name
    assert len(Path(supp_row["path"]).name.removesuffix(".zst").encode("utf-8")) <= 200
    assert supp_row["path"].endswith(".tsv.zst")
    assert supp_row["size"] == len(tsv_bytes)
    with open_plain(root / supp_row["path"]) as fh:
        assert fh.read() == tsv_bytes


def test_atomic_two_phase_save_creates_immutable_release_and_swaps_current_pointer(
    tmp_path: Path,
) -> None:
    root = init_store(tmp_path / "store")
    today = dt.date(2026, 4, 1)
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39637862", "pmid": 39637862, "status": "fetched", "added": today})
    tables.add_paper(
        {
            "paper": "10.1101/2024.01.15.575678",
            "doi": "10.1101/2024.01.15.575678",
            "status": "waiting",
            "reason": "pmc-sync",
            "added": today,
        }
    )
    tables.put_info({"paper": "39637862", "pmid": 39637862, "title": "Paper A"})
    tables.write_file("39637862", "xml", "39637862.xml", b"<article/>", tier="pmc")

    rel1 = tables.save(today, release_id="rel-001")
    assert rel1 == "rel-001"
    head1 = current_head(root)
    assert head1 is not None
    assert head1["release_id"] == "rel-001"
    assert head1["previous_release_id"] is None
    assert (root / RELEASES / "rel-001" / "papers.parquet").is_file()
    assert (root / RELEASES / "rel-001" / "manifest.parquet").is_file()
    assert tables.status_tallies() == {"fetched": {"": 1}, "waiting": {"pmc-sync": 1}}

    # Second save creates a new immutable release without altering rel-001.
    tables.add_paper(
        {"paper": "12345678", "pmid": 12345678, "status": "manual", "reason": "no-route"}
    )
    rel2 = tables.save(today, release_id="rel-002")
    assert rel2 == "rel-002"
    head2 = current_head(root)
    assert head2 is not None
    assert head2["release_id"] == "rel-002"
    assert head2["previous_release_id"] == "rel-001"

    pinned_id, rel1_rows = filtered_read(root, PAPERS, release_id="rel-001")
    assert pinned_id == "rel-001"
    assert len(rel1_rows) == 2

    active_id, filtered_rows = filtered_read(root, PAPERS, filters=[("status", "==", "manual")])
    assert active_id == "rel-002"
    assert [r["paper"] for r in filtered_rows] == ["12345678"]


@pytest.mark.parametrize(
    ("label", "expected_rel"),
    [
        ("pre_saving", "rel-base"),
        ("pre_head", "rel-rekey"),
        ("post_saving", "rel-rekey"),
    ],
)
def test_crash_during_two_phase_save_heals_cleanly_on_reload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, label: str, expected_rel: str
) -> None:
    class Crash(BaseException):
        pass

    today = dt.date(2026, 4, 1)
    doi = "10.1101/2024.01.15.575678"
    pmid = "39637862"
    store = init_store(tmp_path / f"store-{label}")
    base = PaperTables.load(store, today)
    base.add_paper({"paper": doi, "doi": doi, "status": "fetched"})
    base.write_file(doi, "pdf", f"{article_base(doi)}.pdf", b"%PDF-1.7\n", tier="host")
    base.save(today, release_id="rel-base")

    predicates = {
        "pre_saving": lambda op, p: op == "replace" and p.name == ".saving-tables.json",
        "pre_head": lambda op, p: op == "replace" and p.name == "head.json",
        "post_saving": lambda op, p: op == "unlink" and p.name.endswith(".pdf"),
    }
    should_crash = predicates[label]

    tables = PaperTables.load(store, today)
    tables.rekey(doi, pmid, own_doi=doi)

    orig_replace = Path.replace
    orig_unlink = Path.unlink

    def guarded_replace(self: Path, target: Path | str) -> Path:
        if should_crash("replace", Path(target)):
            raise Crash(label)
        return orig_replace(self, target)

    def guarded_unlink(self: Path, missing_ok: bool = False) -> None:
        if self.exists() and should_crash("unlink", self):
            raise Crash(label)
        orig_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "replace", guarded_replace)
    monkeypatch.setattr(Path, "unlink", guarded_unlink)
    with pytest.raises(Crash):
        tables.save(today, release_id="rel-rekey")
    monkeypatch.undo()

    if label == "post_saving":
        heal(store, today)
    recovered = PaperTables.load(store, today)
    head = current_head(store)
    assert head is not None
    assert head["release_id"] == expected_rel
    assert len(recovered.papers) == 1
    for row in recovered.files:
        assert (store / row["path"]).is_file()
    if expected_rel == "rel-base":
        assert not (store / paper_dir(pmid)).exists()
    else:
        assert not (store / paper_dir(doi)).exists()


def test_daily_journal_replays_files_and_attempts_after_interruption_and_ignores_truncated_tail(
    tmp_path: Path,
) -> None:
    root = init_store(tmp_path / "store")
    today = dt.date(2026, 4, 2)
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39637862", "pmid": 39637862, "status": "waiting"})
    tables.attempt(
        {
            "paper": "39637862",
            "tier": "openalex",
            "date": today,
            "account": "bot@lab.org",
            "outcome": "error",
            "detail": "timeout",
        }
    )
    tables.save(today, release_id="rel-001")

    # Simulate an interrupted pass with journal=True (never calling save()).
    running = PaperTables.load(root, today, journal=True)
    running.write_file(
        "39637862", "pdf", "39637862.pdf", b"%PDF-1.7\nbody", tier="openalex", fetched=today
    )
    # Duplicate of already-saved attempt + one brand new attempt.
    running.attempt(
        {
            "paper": "39637862",
            "tier": "openalex",
            "date": today,
            "account": "bot@lab.org",
            "outcome": "error",
            "detail": "timeout",
        }
    )
    running.attempt(
        {
            "paper": "39637862",
            "tier": "openalex",
            "date": today,
            "account": "bot@lab.org",
            "outcome": "fetched",
            "detail": "ok",
        }
    )
    assert (root / JOURNAL).is_file()
    # Append a truncated JSON line simulating power loss mid-write.
    with (root / JOURNAL).open("a", encoding="utf-8") as fh:
        fh.write('{"kind": "file", "row": {"paper": "39637862"')

    # Reload replays valid entries, deduplicates attempts, commits a new release, and clears journal.
    reloaded = PaperTables.load(root, today)
    assert not (root / JOURNAL).exists()
    assert len(list(reloaded.files)) == 1
    assert len(reloaded.attempts) == 2
    assert {a["outcome"] for a in reloaded.attempts} == {"error", "fetched"}
    _, persisted_files = filtered_read(root, FILES)
    assert len(persisted_files) == 1
    assert persisted_files[0]["fetched"] == today


def test_doi_alias_resolution_finds_canonical_key_across_doi_and_other_dois(tmp_path: Path) -> None:
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, dt.date(2026, 4, 1))
    tables.add_paper(
        {
            "paper": "39637862",
            "pmid": 39637862,
            "doi": "10.1038/s41586-024-07000-1",
            "other_dois": ["10.1101/2024.01.15.575678", "10.1101/2023.12.01.999999"],
        }
    )
    local = new_local_key()
    tables.add_paper({"paper": local})

    assert tables.resolve_key("PMID:39637862") == "39637862"
    assert tables.resolve_key("https://doi.org/10.1038/S41586-024-07000-1") == "39637862"
    assert tables.resolve_key("DOI:10.1101/2024.01.15.575678") == "39637862"
    assert tables.resolve_key("10.1101/2023.12.01.999999") == "39637862"
    assert tables.resolve_key(local.lower()) == local
    assert tables.resolve_key("10.1101/unknown.doi") is None


def test_rekey_transitions_local_to_doi_to_pmid_moving_files_without_dangling_pointers(
    tmp_path: Path,
) -> None:
    root = init_store(tmp_path / "store")
    today = dt.date(2026, 4, 1)
    tables = PaperTables.load(root, today)

    local = new_local_key()
    preprint_doi = "10.1101/2025.02.10.123456"
    pub_doi = "10.1038/s41586-025-00001-x"
    pmid = "40123456"

    tables.add_paper({"paper": local, "status": "fetched", "added": today})
    tables.put_info({"paper": local, "title": "Draft Manuscript"})
    tables.put_source(
        {"paper": local, "source_type": "lab_curated", "source_id": "manual", "active": True}
    )
    tables.put_item({"paper": local, "item_id": "fig_1", "item_type": "main_fig", "state": "held"})
    tables.put_curation_note({"paper": local, "note_id": "n1", "kind": "note", "value": "key read"})
    tables.write_file(local, "pdf", f"{article_base(local)}.pdf", b"%PDF-1.7\ndraft", tier="host")
    tables.write_file(local, "supplement", "TableS1.csv", b"a,b\n1,2\n", tier="host")
    tables.put_item_file(
        {"paper": local, "item_id": "fig_1", "file_kind": "supplement", "file_name": "TableS1.csv"}
    )
    tables.attempt({"paper": local, "tier": "host", "date": today, "outcome": "fetched"})
    tables.save(today, release_id="rel-local")

    # Step 1: local:<ulid> -> preprint DOI.
    tables = PaperTables.load(root, today)
    assert tables.rekey(local, preprint_doi) == preprint_doi
    tables.save(today, release_id="rel-doi")

    tables = PaperTables.load(root, today)
    assert local not in tables.papers
    assert preprint_doi in tables.papers
    assert tables.papers[preprint_doi]["doi"] == preprint_doi
    assert tables.papers[preprint_doi]["other_dois"] is None
    assert tables.info[preprint_doi]["title"] == "Draft Manuscript"
    assert not (root / paper_dir(local)).exists()
    doi_files = {f["kind"]: f for f in tables.files if f["paper"] == preprint_doi}
    assert doi_files["pdf"]["name"] == f"{article_base(preprint_doi)}.pdf"
    assert (root / doi_files["pdf"]["path"]).is_file()
    assert (root / doi_files["supplement"]["path"]).is_file()

    # Step 2: preprint DOI -> PMID with published DOI (merges cleanly and preserves preprint alias).
    assert tables.rekey(preprint_doi, pmid, own_doi=pub_doi) == pmid
    tables.save(today, release_id="rel-pmid")

    tables = PaperTables.load(root, today)
    assert preprint_doi not in tables.papers
    assert pmid in tables.papers
    assert tables.papers[pmid]["pmid"] == int(pmid)
    assert tables.papers[pmid]["doi"] == pub_doi
    assert tables.papers[pmid]["other_dois"] == [preprint_doi]
    assert tables.resolve_key(preprint_doi) == pmid
    assert tables.resolve_key(pub_doi) == pmid
    assert not (root / paper_dir(preprint_doi)).exists()

    pmid_files = {f["kind"]: f for f in tables.files if f["paper"] == pmid}
    assert pmid_files["pdf"]["path"] == f"papers/40123nnn/{pmid}/{pmid}.pdf"
    assert pmid_files["supplement"]["path"] == f"papers/40123nnn/{pmid}/suppl/TableS1.csv.zst"
    assert (root / pmid_files["pdf"]["path"]).is_file()
    with open_plain(root / pmid_files["supplement"]["path"]) as fh:
        assert fh.read() == b"a,b\n1,2\n"
    assert all(a["paper"] == pmid for a in tables.attempts)
    assert all(s["paper"] == pmid for s in tables.sources)
    assert all(i["paper"] == pmid for i in tables.items)
    assert all(n["paper"] == pmid for n in tables.curation_notes)


def test_build_tiny_store_creates_self_contained_release_without_touching_user_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_dir = tmp_path / "xdg-config"
    monkeypatch.setenv("XDG_CONFIG_HOME", str(cfg_dir))
    local = new_local_key()

    root = build_tiny_store(
        tmp_path / "tiny-store",
        [
            TinyPaper(
                key="PMID:39637862",
                title="Tiny PMID Paper",
                journal="Nature",
                published=dt.date(2025, 1, 15),
                doi="10.1038/s41586-025-00001-x",
                files=(TinyFile("xml", "39637862.xml", b"<article><p>Body</p></article>"),),
                sources=(("tier2_author", "t2:sample"),),
            ),
            TinyPaper(
                key="https://doi.org/10.1101/2025.03.01.654321",
                title="Tiny Preprint",
                files=(TinyFile("pdf", "10.1101%2F2025.03.01.654321.pdf", b"%PDF-1.7\n"),),
            ),
            TinyPaper(key=local, title="Unpublished Draft"),
        ],
    )

    assert (root / MARKER).is_file()
    assert not pointer_path().exists()
    head = current_head(root)
    assert head is not None
    assert head["release_id"] == "tiny-0001"

    loaded = PaperTables.load(root, dt.date(2026, 4, 1))
    assert set(loaded.papers) == {"39637862", "10.1101/2025.03.01.654321", local}
    assert loaded.papers["39637862"]["priority"] is True
    assert loaded.info["39637862"]["title"] == "Tiny PMID Paper"
    xml_row = next(f for f in loaded.files if f["paper"] == "39637862" and f["kind"] == "xml")
    with open_plain(root / xml_row["path"]) as fh:
        assert fh.read() == b"<article><p>Body</p></article>"
