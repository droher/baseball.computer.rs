from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import ModuleType

import pytest


def load_build_sources() -> ModuleType:
    path = Path(__file__).with_name("build_sources.py")
    spec = importlib.util.spec_from_file_location("baseball_build_sources", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"could not load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


build_sources = load_build_sources()
ABC_SHA256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
REVISION = {"revision": "2026.08-c5", "tree_sha256": "f00d"}
PARSER = {"commit": "abc123", "dirty": False, "binary_sha256": "beef"}


def write_sources(out: Path) -> None:
    for folder in ("event", "misc", "baseballdatabank", "ngl_stats", "biodata"):
        (out / folder).mkdir(parents=True)
        (out / folder / f"{folder}_table.parquet").write_bytes(b"abc")
    (out / "misc" / "gamelog.csv").write_text("not published\n")


def test_manifest_lists_every_parquet_with_its_digest_and_names_the_revision(tmp_path: Path) -> None:
    write_sources(tmp_path)

    manifest = json.loads(build_sources.write_manifest(tmp_path, REVISION, PARSER).read_text())

    assert manifest["revision"] == "2026.08-c5"
    assert manifest["corpus"] == REVISION
    assert manifest["parser"] == PARSER
    assert set(manifest["files"]) == {
        "event/event_table.parquet",
        "misc/misc_table.parquet",
        "baseballdatabank/baseballdatabank_table.parquet",
        "ngl_stats/ngl_stats_table.parquet",
        "biodata/biodata_table.parquet",
    }
    assert all(entry == {"sha256": ABC_SHA256, "bytes": 3} for entry in manifest["files"].values())


def test_manifest_refuses_a_source_folder_with_no_parquet(tmp_path: Path) -> None:
    write_sources(tmp_path)
    (tmp_path / "ngl_stats" / "ngl_stats_table.parquet").unlink()

    with pytest.raises(SystemExit, match="ngl_stats"):
        build_sources.write_manifest(tmp_path, REVISION, PARSER)


def test_output_must_be_empty(tmp_path: Path) -> None:
    build_sources.check_output(tmp_path / "new")
    build_sources.check_output(tmp_path)
    (tmp_path / "leftover").write_text("x")

    with pytest.raises(SystemExit, match="not empty"):
        build_sources.check_output(tmp_path)


def test_corpus_without_a_revision_stamp_is_refused(tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match="REVISION.json"):
        build_sources.read_revision(tmp_path)
    (tmp_path / "REVISION.json").write_text(json.dumps({"files": 3}))
    with pytest.raises(SystemExit, match="names no revision"):
        build_sources.read_revision(tmp_path)
    (tmp_path / "REVISION.json").write_text(json.dumps(REVISION))
    assert build_sources.read_revision(tmp_path) == REVISION
