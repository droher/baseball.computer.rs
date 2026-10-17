import argparse
import glob
import os
import sys
from pathlib import Path

import pyarrow as pa
from pyarrow import csv, parquet

# pyarrow.csv.read_csv raises on a zero-byte CSV. The Rust parser writes one
# CSV per EventFileSchema variant, but two box-score line variants
# (`box_score_team_batting_lines`, `box_score_team_fielding_lines`) come from
# Retrosheet `btline`/`dtline` records that the corpus does not currently
# contain — only `tline` (-> miscellaneous) is emitted.
#
# SQLMesh sources expect the parquet files regardless. Provide an empty-schema
# fallback for these tables so an empty source still parses. Keep this in
# sync with the row structs in src/event_file/box_score.rs:
#   - TeamBattingLine = (side, BattingLineStats)
#   - TeamDefenseLine = (side, DefenseLineStats)
# wrapped by BoxScoreWritableRecord which prepends game_id.
EMPTY_SCHEMA_FALLBACK: dict[str, pa.Schema] = {
    "box_score_team_batting_lines": pa.schema(
        [
            ("game_id", pa.string()),
            ("side", pa.string()),
            ("at_bats", pa.int8()),
            ("runs", pa.int8()),
            ("hits", pa.int8()),
            ("doubles", pa.int8()),
            ("triples", pa.int8()),
            ("home_runs", pa.int8()),
            ("rbi", pa.int8()),
            ("sacrifice_hits", pa.int8()),
            ("sacrifice_flies", pa.int8()),
            ("hit_by_pitch", pa.int8()),
            ("walks", pa.int8()),
            ("intentional_walks", pa.int8()),
            ("strikeouts", pa.int8()),
            ("stolen_bases", pa.int8()),
            ("caught_stealing", pa.int8()),
            ("grounded_into_double_plays", pa.int8()),
            ("reached_on_interference", pa.int8()),
        ]
    ),
    "box_score_team_fielding_lines": pa.schema(
        [
            ("game_id", pa.string()),
            ("side", pa.string()),
            ("outs_played", pa.int8()),
            ("putouts", pa.int8()),
            ("assists", pa.int8()),
            ("errors", pa.int8()),
            ("double_plays", pa.int8()),
            ("triple_plays", pa.int8()),
            ("passed_balls", pa.int8()),
        ]
    ),
    "event_pitch_sequence_status": pa.schema(
        [
            ("game_id", pa.string()),
            ("event_id", pa.uint8()),
            ("event_key", pa.int32()),
            ("appearance_start_event_id", pa.uint8()),
            ("status", pa.string()),
            ("raw_pitch_sequence", pa.string()),
        ]
    ),
    "event_pitch_sequence_issues": pa.schema(
        [
            ("game_id", pa.string()),
            ("event_id", pa.uint8()),
            ("event_key", pa.int32()),
            ("appearance_start_event_id", pa.uint8()),
            ("sequence_id", pa.uint8()),
            ("reason", pa.string()),
            ("prior_event_id", pa.uint8()),
            ("prior_raw_pitch_sequence", pa.string()),
            ("current_raw_pitch_sequence", pa.string()),
        ]
    ),
}

PITCH_AUDIT_SCHEMAS = {
    stem: schema
    for stem, schema in EMPTY_SCHEMA_FALLBACK.items()
    if stem in {"event_pitch_sequence_status", "event_pitch_sequence_issues"}
}

SCORER_PROVENANCE_COLUMNS = ("official_scorer", "source_scorer")


def restore_scorer_provenance_strings(local_file: str, table: pa.Table) -> pa.Table:
    columns = [name for name in SCORER_PROVENANCE_COLUMNS if name in table.column_names]
    if not columns:
        return table
    scorer_table = csv.read_csv(
        local_file,
        convert_options=csv.ConvertOptions(
            column_types={name: pa.string() for name in columns},
            include_columns=columns,
            null_values=[""],
            strings_can_be_null=True,
        ),
    )
    for name in columns:
        index = table.column_names.index(name)
        table = table.set_column(index, name, scorer_table[name])
    return table


def file_to_data_frame_to_parquet(local_file: str, parquet_file: str) -> None:
    stem = Path(local_file).stem
    schema = PITCH_AUDIT_SCHEMAS.get(stem)
    explicit_types = (
        {field.name: field.type for field in schema}
        if schema is not None
        else {"event_key": pa.int32()}
    )
    table = csv.read_csv(
        local_file,
        convert_options=csv.ConvertOptions(
            strings_can_be_null=schema is None,
            column_types=explicit_types,
        ),
    )
    if stem in {"games", "box_score_games"}:
        table = restore_scorer_provenance_strings(local_file, table)
    sort_keys = (
        ["event_key"] if "event_key" in table.column_names else table.column_names
    )
    table = table.sort_by([(name, "ascending") for name in sort_keys])
    parquet.write_table(
        table,
        parquet_file,
        compression="zstd",
        use_dictionary=[c for c in table.column_names if c != "event_key"],
        column_encoding={"event_key": "DELTA_BINARY_PACKED"},
    )


def write_empty_parquet(stem: str, parquet_file: str) -> bool:
    """Emit an empty parquet using EMPTY_SCHEMA_FALLBACK if available."""
    schema = EMPTY_SCHEMA_FALLBACK.get(stem)
    if schema is None:
        return False
    table = pa.Table.from_pylist([], schema=schema)
    parquet.write_table(table, parquet_file, compression="zstd")
    print(f"  -> emitted empty parquet for {stem} (no rows in corpus)")
    return True


NOT_TABLES = frozenset({"findings"})


def convert_directory(csv_dir: Path, parquet_dir: Path) -> tuple[list[str], list[str]]:
    converted = []
    failed = []
    for f in sorted(glob.glob(f"{csv_dir}/*.csv")):
        print(f)
        fname = Path(f).stem
        if fname in NOT_TABLES:
            print(f"  -> skipped {fname}: not a warehouse table")
            continue
        parquet_path = f"{parquet_dir}/{fname}.parquet"
        if os.path.getsize(f) == 0:
            if not write_empty_parquet(fname, parquet_path):
                print(f"  -> skipped empty CSV (no fallback schema): {fname}")
            continue
        try:
            file_to_data_frame_to_parquet(f, parquet_path)
        except (OSError, ValueError, pa.ArrowException) as e:
            print(f"  -> failed {fname}: {e}")
            failed.append(fname)
            continue
        converted.append(fname)
    return converted, failed


if __name__ == "__main__":
    arguments = argparse.ArgumentParser(
        description="Convert the parser's CSVs to parquet"
    )
    arguments.add_argument("--csv", type=Path, default=Path("csv"))
    arguments.add_argument("--out", type=Path, default=Path("parquet"))
    options = arguments.parse_args()
    options.out.mkdir(parents=True, exist_ok=True)
    _, failures = convert_directory(options.csv, options.out)
    if failures:
        sys.exit(f"Failed to convert {len(failures)} tables: {', '.join(failures)}")
