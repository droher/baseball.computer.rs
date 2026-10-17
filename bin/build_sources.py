import argparse
import hashlib
import json
import logging
import platform
import shutil
import subprocess
import sys
from importlib import metadata
from pathlib import Path
from typing import cast

LOG = logging.getLogger(__name__)
BIN = Path(__file__).resolve().parent
REPO = BIN.parent
MANIFEST = "sources.json"
REVISION = "REVISION.json"
SOURCE_DIRS = ("event", "misc", "baseballdatabank", "ngl_stats", "biodata")


def check_output(out: Path) -> None:
    if out.exists() and any(out.iterdir()):
        raise SystemExit(f"{out} is not empty; choose a fresh output folder")


def read_revision(corpus: Path) -> dict[str, object]:
    path = corpus / REVISION
    if not path.is_file():
        raise SystemExit(
            f"{path} is missing; build the corpus with `mirror apply` or `mirror materialize`"
        )
    revision = cast(dict[str, object], json.loads(path.read_text()))
    if not isinstance(revision.get("revision"), str):
        raise SystemExit(f"{path} names no revision")
    return revision


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def file_entries(out: Path) -> dict[str, dict[str, object]]:
    return {
        path.relative_to(out).as_posix(): {
            "sha256": sha256(path),
            "bytes": path.stat().st_size,
        }
        for folder in SOURCE_DIRS
        for path in sorted((out / folder).glob("*.parquet"))
    }


def git_state(repo: Path) -> dict[str, object]:
    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
        ).stdout

    return {
        "commit": git("rev-parse", "HEAD").strip(),
        "dirty": bool(git("status", "--porcelain", "--untracked-files=no")),
    }


def environment() -> dict[str, object]:
    return {
        "python": platform.python_version(),
        "platform": platform.platform(),
        **{
            package: metadata.version(package)
            for package in ("pyarrow", "pandas", "numpy")
        },
    }


def write_manifest(
    out: Path, revision: dict[str, object], parser: dict[str, object]
) -> Path:
    files = file_entries(out)
    missing = [
        folder
        for folder in SOURCE_DIRS
        if not any(name.startswith(f"{folder}/") for name in files)
    ]
    if missing:
        raise SystemExit(f"No parquet written for {', '.join(missing)}")
    manifest = {
        "revision": revision["revision"],
        "corpus": revision,
        "parser": parser,
        "environment": environment(),
        "files": files,
    }
    path = out / MANIFEST
    _ = path.write_text(json.dumps(manifest, indent=2) + "\n")
    LOG.info("Wrote %d files for %s -> %s", len(files), revision["revision"], path)
    return path


def run(args: list[object], log: Path | None = None) -> None:
    command = [str(arg) for arg in args]
    LOG.info("Running %s", " ".join(command))
    if log is None:
        _ = subprocess.run(command, check=True)
        return
    with log.open("w") as stream:
        _ = subprocess.run(command, check=True, stdout=stream, stderr=subprocess.STDOUT)


def build(corpus: Path, out: Path, parser: Path, keep_csv: bool) -> Path:
    check_output(out)
    revision = read_revision(corpus)
    if not parser.is_file():
        raise SystemExit(f"{parser} is missing; run `cargo build --release`")
    out.mkdir(parents=True, exist_ok=True)
    python = sys.executable
    run([python, BIN / "corpus_coverage.py", "--corpus", corpus])
    csv_dir = out / "csv"
    csv_dir.mkdir()
    run([parser, "-i", corpus / "retrosheet", "-o", csv_dir], log=out / "parser.log")
    run([python, BIN / "parquet.py", "--csv", csv_dir, "--out", out / "event"])
    run(
        [
            python,
            BIN / "simple_files.py",
            "--corpus",
            corpus,
            "--misc-out",
            out / "misc",
            "--lahman-out",
            out / "baseballdatabank",
            "--ngl-stats-out",
            out / "ngl_stats",
        ]
    )
    run([python, BIN / "biodata.py", "--corpus", corpus, "--output", out / "biodata"])
    _ = shutil.move(csv_dir / "findings.csv", out / "findings.csv")
    if not keep_csv:
        shutil.rmtree(csv_dir)
    return write_manifest(
        out, revision, {**git_state(REPO), "binary_sha256": sha256(parser)}
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build every warehouse source from one Corpus revision"
    )
    _ = parser.add_argument(
        "--corpus", type=Path, required=True, help="Corpus revision root"
    )
    _ = parser.add_argument(
        "--out", type=Path, required=True, help="Empty folder for the sources"
    )
    _ = parser.add_argument(
        "--parser", type=Path, default=REPO / "target" / "release" / "baseball-computer"
    )
    _ = parser.add_argument(
        "--keep-csv", action="store_true", help="Keep the parser's CSVs under csv/"
    )
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s: %(message)s"
    )
    _ = build(
        cast(Path, args.corpus).resolve(),
        cast(Path, args.out).resolve(),
        cast(Path, args.parser).resolve(),
        cast(bool, args.keep_csv),
    )


if __name__ == "__main__":
    main()
