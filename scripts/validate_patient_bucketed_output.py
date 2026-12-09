#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


STABLE_STRING_COLUMNS = [
    "subject_id",
    "event_type",
    "code",
    "code_system",
    "value_num",
    "value_text",
    "unit",
    "comparator",
    "source_table",
    "provenance_id",
    "encounter_id",
    "site",
    "ecg_id",
]
SORT_COLUMNS = ["subject_id", "time", "event_type", "code"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate a finalized patient-bucketed MEDS parquet dataset."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="Source output directory, e.g. /data/.../meds_pipeline_output/ahs",
    )
    parser.add_argument(
        "--dataset-dir",
        type=Path,
        default=None,
        help="Final dataset directory. Defaults to {output-dir}/{source}_meds_core_by_patient.",
    )
    parser.add_argument(
        "--expected-components",
        default=None,
        help="Comma-separated component order expected in the staging manifest.",
    )
    parser.add_argument(
        "--progress",
        action="store_true",
        help="Print progress every 32 bucket files.",
    )
    return parser.parse_args()


def read_manifest(output_dir: Path) -> dict:
    manifest_path = output_dir / "_staging_meds_core_by_patient" / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Missing staging manifest: {manifest_path}")
    return json.loads(manifest_path.read_text(encoding="utf-8"))


def parquet_schema(path: Path) -> pa.Schema:
    return pq.read_schema(path).remove_metadata()


def expected_bucket_labels(num_buckets: int) -> list[str]:
    width = max(3, len(str(num_buckets - 1)))
    return [f"{bucket:0{width}d}" for bucket in range(num_buckets)]


def bucket_path(dataset_dir: Path, bucket: str) -> Path | None:
    flat_path = dataset_dir / f"bucket{bucket}.parquet"
    if flat_path.exists():
        return flat_path
    legacy_path = dataset_dir / f"bucket={bucket}" / "part-000.parquet"
    if legacy_path.exists():
        return legacy_path
    return None


def relative_file_path(dataset_dir: Path, path: Path) -> str:
    return f"{dataset_dir.name}/{path.relative_to(dataset_dir).as_posix()}"


def patient_index_path(output_dir: Path, source: str) -> Path:
    return output_dir / f"{source}_patient_index.parquet"


def patient_index_for_bucket(
    source: str,
    bucket: str,
    rel_path: str,
    df: pd.DataFrame,
) -> pd.DataFrame:
    index = (
        df.groupby("subject_id", sort=True, observed=True)
        .agg(
            row_count=("subject_id", "size"),
            min_time=("time", "min"),
            max_time=("time", "max"),
        )
        .reset_index()
    )
    index.insert(0, "source", source)
    index.insert(2, "bucket", bucket)
    index.insert(3, "file_path", rel_path)
    return normalize_patient_index(index)


def normalize_patient_index(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy(deep=False)
    for column in ("source", "subject_id", "bucket", "file_path"):
        out[column] = out[column].astype("string")
    out["row_count"] = out["row_count"].astype("int64")
    out["min_time"] = pd.to_datetime(out["min_time"], errors="coerce").astype("datetime64[ns]")
    out["max_time"] = pd.to_datetime(out["max_time"], errors="coerce").astype("datetime64[ns]")
    return out[["source", "subject_id", "bucket", "file_path", "row_count", "min_time", "max_time"]]


def sort_patient_index(df: pd.DataFrame) -> pd.DataFrame:
    return normalize_patient_index(df).sort_values(
        ["subject_id", "bucket", "file_path"],
        kind="mergesort",
    ).reset_index(drop=True)


def validate(args: argparse.Namespace) -> dict:
    manifest = read_manifest(args.output_dir)
    source = manifest["source"]
    num_buckets = int(manifest["num_buckets"])
    dataset_dir = args.dataset_dir or args.output_dir / f"{source}_meds_core_by_patient"
    expected_components = (
        [component.strip() for component in args.expected_components.split(",") if component.strip()]
        if args.expected_components
        else None
    )

    manifest_components = [component["name"] for component in manifest.get("components", [])]
    component_rows = {
        component["name"]: int(component["row_count"])
        for component in manifest.get("components", [])
    }
    manifest_row_sum = sum(component_rows.values())

    expected_buckets = expected_bucket_labels(num_buckets)
    bucket_paths: list[tuple[str, Path]] = []
    missing_expected_bucket_files = []
    layout = None
    for bucket in expected_buckets:
        path = bucket_path(dataset_dir, bucket)
        if path is None:
            missing_expected_bucket_files.append(bucket)
            continue
        bucket_paths.append((bucket, path))
        current_layout = "flat" if path.name == f"bucket{bucket}.parquet" else "legacy_hive"
        layout = current_layout if layout is None else layout

    first_schema = parquet_schema(bucket_paths[0][1]) if bucket_paths else None
    schemas_equal = True
    schema_mismatches: list[str] = []
    total_rows = 0
    patient_bucket: dict[str, str] = {}
    cross_bucket_patients: list[tuple[str, str, str]] = []
    unsorted_buckets: list[str] = []
    expected_index_parts = []
    valid_file_paths = {relative_file_path(dataset_dir, path) for _, path in bucket_paths}

    for idx, (bucket, path) in enumerate(bucket_paths, start=1):
        schema = parquet_schema(path)
        if first_schema is not None and schema != first_schema:
            schemas_equal = False
            schema_mismatches.append(str(path))

        total_rows += pq.ParquetFile(path).metadata.num_rows

        df = pq.read_table(path, columns=SORT_COLUMNS).to_pandas()
        if len(df):
            rel_path = relative_file_path(dataset_dir, path)
            expected_index_parts.append(patient_index_for_bucket(source, bucket, rel_path, df))
            for subject_id in pd.unique(df["subject_id"].dropna().astype(str)):
                previous_bucket = patient_bucket.get(subject_id)
                if previous_bucket is None:
                    patient_bucket[subject_id] = bucket
                elif previous_bucket != bucket:
                    cross_bucket_patients.append((subject_id, previous_bucket, bucket))
                    if len(cross_bucket_patients) >= 20:
                        break

            sorted_df = df.sort_values(
                SORT_COLUMNS,
                kind="mergesort",
                na_position="last",
            ).reset_index(drop=True)
            if not df.reset_index(drop=True).equals(sorted_df):
                unsorted_buckets.append(bucket)

        if args.progress and idx % 32 == 0:
            print(
                f"validated_files={idx} total_rows_so_far={total_rows}",
                flush=True,
            )

    schema_types = {field.name: field.type for field in first_schema} if first_schema else {}
    expected_types = {"time": pa.timestamp("ns")}
    for column in STABLE_STRING_COLUMNS:
        expected_types[column] = pa.string()

    type_mismatches = []
    for column, expected_type in expected_types.items():
        actual_type = schema_types.get(column)
        if actual_type != expected_type:
            type_mismatches.append(
                {
                    "column": column,
                    "expected": str(expected_type),
                    "actual": str(actual_type),
                }
            )

    expected_index = (
        sort_patient_index(pd.concat(expected_index_parts, ignore_index=True))
        if expected_index_parts
        else normalize_patient_index(
            pd.DataFrame(
                columns=["source", "subject_id", "bucket", "file_path", "row_count", "min_time", "max_time"]
            )
        )
    )
    index_path = patient_index_path(args.output_dir, source)
    patient_index_exists = index_path.exists()
    patient_index_rows = 0
    patient_index_subject_unique = False
    patient_index_matches_output = False
    invalid_index_file_paths: list[str] = []
    patient_index_row_sum_matches_total = False
    if patient_index_exists:
        actual_index = sort_patient_index(pd.read_parquet(index_path))
        patient_index_rows = len(actual_index)
        patient_index_subject_unique = not actual_index["subject_id"].duplicated().any()
        invalid_index_file_paths = sorted(
            set(actual_index["file_path"].astype(str)).difference(valid_file_paths)
        )
        patient_index_row_sum_matches_total = int(actual_index["row_count"].sum()) == total_rows
        patient_index_matches_output = actual_index.equals(expected_index)

    result = {
        "manifest_components": manifest_components,
        "expected_components_match": (
            True if expected_components is None else manifest_components == expected_components
        ),
        "component_rows": component_rows,
        "manifest_row_sum": manifest_row_sum,
        "layout": layout,
        "file_count": len(bucket_paths),
        "missing_expected_bucket_files": missing_expected_bucket_files[:20],
        "total_rows": total_rows,
        "total_rows_equals_manifest_sum": total_rows == manifest_row_sum,
        "schemas_equal": schemas_equal,
        "schema_mismatch_count": len(schema_mismatches),
        "schema_mismatch_sample": schema_mismatches[:5],
        "type_mismatch_count": len(type_mismatches),
        "type_mismatches": type_mismatches,
        "time_type": str(schema_types.get("time")),
        "stable_column_types": {
            column: str(schema_types.get(column)) for column in STABLE_STRING_COLUMNS
        },
        "unique_patients": len(patient_bucket),
        "cross_bucket_count_sample": len(cross_bucket_patients),
        "cross_bucket_sample": cross_bucket_patients[:5],
        "unsorted_bucket_count_sample": len(unsorted_buckets),
        "unsorted_bucket_sample": unsorted_buckets[:10],
        "patient_index_exists": patient_index_exists,
        "patient_index_path": str(index_path),
        "patient_index_rows": patient_index_rows,
        "patient_index_subject_unique": patient_index_subject_unique,
        "patient_index_row_sum_matches_total": patient_index_row_sum_matches_total,
        "patient_index_matches_output": patient_index_matches_output,
        "invalid_patient_index_file_path_count": len(invalid_index_file_paths),
        "invalid_patient_index_file_path_sample": invalid_index_file_paths[:5],
    }
    return result


def failed_checks(result: dict, args: argparse.Namespace, manifest: dict) -> list[str]:
    failed = []
    if not result["expected_components_match"]:
        failed.append("manifest_components")
    if result["layout"] != "flat":
        failed.append("layout")
    if result["file_count"] != int(manifest["num_buckets"]):
        failed.append("file_count")
    if result["missing_expected_bucket_files"]:
        failed.append("missing_bucket_files")
    if not result["total_rows_equals_manifest_sum"]:
        failed.append("total_rows")
    if not result["schemas_equal"]:
        failed.append("schemas_equal")
    if result["type_mismatch_count"]:
        failed.append("type_mismatches")
    if result["cross_bucket_count_sample"]:
        failed.append("cross_bucket_patients")
    if result["unsorted_bucket_count_sample"]:
        failed.append("unsorted_buckets")
    if not result["patient_index_exists"]:
        failed.append("patient_index_exists")
    if not result["patient_index_subject_unique"]:
        failed.append("patient_index_subject_unique")
    if not result["patient_index_row_sum_matches_total"]:
        failed.append("patient_index_row_sum")
    if result["invalid_patient_index_file_path_count"]:
        failed.append("patient_index_file_path")
    if not result["patient_index_matches_output"]:
        failed.append("patient_index_matches_output")
    return failed


def main() -> int:
    args = parse_args()
    manifest = read_manifest(args.output_dir)
    result = validate(args)
    print(json.dumps(result, indent=2, sort_keys=True))
    failed = failed_checks(result, args, manifest)
    if failed:
        print("VALIDATION_FAILED: " + ", ".join(failed), file=sys.stderr)
        return 1
    print("VALIDATION_PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
