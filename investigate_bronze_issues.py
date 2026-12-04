#!/usr/bin/env python3
"""Investigate Bronze and Silver issues which affect the 18 required Parquet files."""

from __future__ import annotations

import argparse
import io
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
import openpyxl
from openpyxl.styles import Alignment, Font, PatternFill
import pandas as pd


DEFAULT_RAW_S3_ROOT = (
    "s3://nhai-dhms-uat/nsv-extracted-bronze-layer/"
    "/unity-catalog/7474657023733156/__unitystorage/catalogs/"
    "55f24056-457d-4fa3-8b3e-37e087c38424/volumes/"
    "c64fa424-f253-41fb-88aa-7cc7169eea13/final_bronze_output"
)
DEFAULT_INPUT_S3_URI = "s3://dhms-new-stgae/DHMS/NSV/Silver/logs check/all_surveys.xlsx"
DEFAULT_OUTPUT_S3_PREFIX = "s3://dhms-new-stgae/DHMS/NSV/Silver/logs check/"

EXPECTED_PARQUET_FILES = [
    "geometry_child.parquet",
    "geometry_parent.parquet",
    "master_chainage.parquet",
    "master_cracking_1000m_lane.parquet",
    "master_cracking_10m.parquet",
    "master_cracking_as_per_ca.parquet",
    "master_pothole.parquet",
    "master_ravelling_1000m_lane.parquet",
    "master_ravelling_10m.parquet",
    "master_ravelling.parquet",
    "master_roughness_1000m_lane.parquet",
    "master_roughness_as_per_ca.parquet",
    "master_roughness_child_10m.parquet",
    "master_roughness_parent.parquet",
    "master_rutting_1000m_lane.parquet",
    "master_rutting_as_per_ca.parquet",
    "master_rutting_child_10m.parquet",
    "master_rutting_parent.parquet",
]

OUTPUT_COLUMNS = [
    "zone", "phase", "cycle", "upc", "status", "tables", "18 parquets",
    "dq_fail", "error", "status_dq", "fail_count", "Issue explanation",
]
OUTPUT_HEADERS = [
    "zone", "phase", "cycle", "upc", "status", "tables", "18 parquets",
    "dq_fail", "error", "status", "fail_count", "Issue explanation",
]


@dataclass
class BronzeInspection:
    queried: bool = False
    found_in_nsv: bool = False
    found_in_backup: bool = False
    alternate_locations: list[str] = field(default_factory=list)
    files: list[dict[str, Any]] = field(default_factory=list)
    zero_byte_files: list[str] = field(default_factory=list)
    file_findings: list[str] = field(default_factory=list)
    error_note: str = ""


def parse_s3_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith("s3://"):
        raise ValueError(f"Invalid S3 URI: {uri}")
    without_scheme = uri[5:]
    slash_idx = without_scheme.find("/")
    if slash_idx == -1:
        return without_scheme, ""
    return without_scheme[:slash_idx], without_scheme[slash_idx + 1:].rstrip("/")


def parse_braced_list(val: Any) -> list[str]:
    if pd.isna(val):
        return []
    text = str(val).strip()
    if text.startswith("{") and text.endswith("}"):
        text = text[1:-1].strip()
    if not text:
        return []
    return [part.strip() for part in text.split(":")]


def check_aws_credentials() -> tuple[bool, str]:
    try:
        boto3.client("sts").get_caller_identity()
        return True, ""
    except (NoCredentialsError, ClientError, BotoCoreError) as exc:
        return False, str(exc)


def list_s3_objects(s3_client: Any, bucket: str, prefix: str) -> list[dict[str, Any]]:
    paginator = s3_client.get_paginator("list_objects_v2")
    objects: list[dict[str, Any]] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            objects.append({
                "key": key,
                "name": key.split("/")[-1],
                "size": obj.get("Size", 0),
            })
    return objects


def inspect_bronze_survey(
    s3_client: Any | None,
    nsv_bucket: str,
    nsv_prefix: str,
    bkp_bucket: str,
    bkp_prefix: str,
    zone: str,
    phase: str,
    cycle: str,
    upc: str,
) -> BronzeInspection:
    info = BronzeInspection()
    if s3_client is None:
        return info

    info.queried = True
    rel_path = f"Zone={zone}/Phase={phase}/Cycle={cycle}/UPC={upc}/"
    try:
        nsv_objects = list_s3_objects(s3_client, nsv_bucket, f"{nsv_prefix}/{rel_path}")
        if nsv_objects:
            info.found_in_nsv = True
            info.files.extend(nsv_objects)

        bkp_objects = list_s3_objects(s3_client, bkp_bucket, f"{bkp_prefix}/{rel_path}")
        if bkp_objects:
            info.found_in_backup = True
            info.files.extend(bkp_objects)

        info.zero_byte_files = [obj["name"] for obj in info.files if obj["size"] == 0]
    except (ClientError, BotoCoreError) as exc:
        info.error_note = f"S3 read error: {exc}"
    return info


def get_missing_parquet_files(tables_val: Any, bronze: BronzeInspection) -> list[str]:
    """Return expected Parquet names not present in the survey inspection."""
    table_count = 0 if pd.isna(tables_val) else int(float(tables_val))
    if table_count >= len(EXPECTED_PARQUET_FILES):
        return []

    available = {
        str(obj["name"]).strip().lower()
        for obj in bronze.files
        if str(obj["name"]).strip().lower().endswith(".parquet")
    }

    missing = [
        filename for filename in EXPECTED_PARQUET_FILES
        if filename.lower() not in available
    ]

    # When an exact filename is unavailable, use the workbook count to report
    # the expected number of missing files instead of reporting every file.
    if not bronze.queried:
        return missing
    if len(missing) > len(EXPECTED_PARQUET_FILES) - table_count:
        missing = missing[:len(EXPECTED_PARQUET_FILES) - table_count]
    return missing


def explain_error_simple(error_val: Any, status: str) -> str:
    if pd.isna(error_val) or not str(error_val).strip():
        if str(status).upper() == "SUCCESS":
            return "No job error. The job finished, but data checks found problems."
        return "No error message was recorded."

    err = str(error_val).strip()
    if "KeyError: 'Cracking'" in err:
        return "The program looked for a column named 'Cracking', but that column is missing or has a different name."
    if "No module named 'openpyxl'" in err:
        return "The 'openpyxl' tool is not installed on the server."
    if "NAType" in err and "float()" in err:
        return "The program found an empty (NA) cell instead of a number."
    if "KeyboardInterrupt" in err:
        return "The job stopped because it was cancelled or interrupted."
    if "Survey prefix not found" in err:
        return "The survey folder was not found in the Bronze Zone folders."
    return f"The job failed with this error: {err}"


def explain_dq_item(section: str, check: str, scope: str, detail: str) -> str:
    sec = section.strip()
    chk = check.strip()
    scp = scope.strip()
    dtl = detail.strip()

    if sec == "dlm_logs":
        return "The Silver dq_report.csv file is missing. Fix: Re-run the Silver job and generate the log files."
    if sec.startswith("V1"):
        return f"Table '{scp}' is empty (0 rows). The Bronze source data is missing or has no valid rows. Fix: Check the Bronze input file and re-run."
    if sec.startswith("V3"):
        return f"In table '{scp}', a road section check failed ({chk} {dtl}). Fix: Verify CA start/end chainage in Bronze."
    if sec.startswith("V6"):
        return f"Potholes check failed for '{scp}' ({chk} {dtl}). Fix: Remove duplicate pothole IDs or fix missing fields in Bronze."
    if sec.startswith("V9"):
        return f"Table '{scp}' or chainage/GPS data is invalid or empty ({chk} {dtl}). Fix: Check master_chainage, 10m grid, and lat/long coverage in Bronze."
    return f"Validation check failed in {sec} for '{scp}': {chk} {dtl}."


def explain_18_parquets(
    val_18p: Any,
    tables_val: Any,
    bronze: BronzeInspection,
) -> str:
    if str(val_18p).strip().upper() == "YES":
        return "YES"

    table_count = 0 if pd.isna(tables_val) else int(float(tables_val))
    missing = get_missing_parquet_files(tables_val, bronze)
    base = f"NO - {table_count} of 18 parquets exist."

    if missing:
        base += " Missing Parquet file(s): " + "; ".join(missing) + "."
    elif table_count < len(EXPECTED_PARQUET_FILES):
        base += " The exact missing filename(s) could not be verified."

    if bronze.zero_byte_files:
        base += " Empty 0-byte Bronze files found: " + ", ".join(bronze.zero_byte_files[:5]) + "."
    return base


def build_issue_explanation(row: pd.Series, bronze: BronzeInspection) -> str:
    issues: list[str] = []
    status = str(row["status"]).strip().upper()

    if str(row["18 parquets"]).strip().upper() == "NO":
        table_count = 0 if pd.isna(row["tables"]) else int(float(row["tables"]))
        missing = get_missing_parquet_files(row["tables"], bronze)
        if missing:
            issues.append(
                f"Only {table_count} of 18 Parquet files were created. "
                "Missing Parquet file(s): " + "; ".join(missing) + "\. "
                "Fix: Check these files in Bronze/Silver and re-run the survey."
            )
        else:
            issues.append(
                f"Only {table_count} of 18 Parquet files were created. "
                "The exact missing filename(s) could not be verified. "
                "Fix: Check the required Bronze data and re-run the survey."
            )

    if status == "NOT_FOUND":
        issues.append("The survey folder was not found in the expected Bronze Zone folder. Fix: Confirm Zone/Phase/Cycle/UPC in Bronze and update the run list.")
    elif status == "MISSING_LOG":
        issues.append("The Silver run log (run_summary.csv) is missing. Fix: Re-run the Silver pipeline and create the log files.")
    elif status == "FAILED":
        err = "" if pd.isna(row["error"]) else str(row["error"])
        simple_err = explain_error_simple(err, status)
        if "Cracking" in err:
            fix = "Check or rename the missing 'Cracking' column in Bronze, then re-run."
        elif "NAType" in err:
            fix = "Clean empty numeric values in Bronze, then re-run."
        else:
            fix = "Fix the Bronze or pipeline error and re-run."
        issues.append(f"{simple_err} Fix: {fix}")

    sections = parse_braced_list(row.get("section"))
    checks = parse_braced_list(row.get("check"))
    scopes = parse_braced_list(row.get("scope"))
    details = parse_braced_list(row.get("detail"))
    for idx, sec in enumerate(sections):
        if sec == "dlm_logs" and status in {"FAILED", "MISSING_LOG"}:
            continue
        chk = checks[idx] if idx < len(checks) else ""
        scp = scopes[idx] if idx < len(scopes) else ""
        dtl = details[idx] if idx < len(details) else ""
        issues.append(explain_dq_item(sec, chk, scp, dtl))

    if bronze.queried and bronze.file_findings:
        issues.append("Bronze S3 inspection: " + " | ".join(bronze.file_findings))
    elif not bronze.queried:
        issues.append("Bronze S3 was not queried (no AWS credentials). Run with AWS credentials to identify exact missing files.")

    formatted = ", ".join(f"Issue {i + 1} : {text}" for i, text in enumerate(issues))
    return "{ " + formatted + " }"


def write_styled_excel(df_out: pd.DataFrame, path: str) -> None:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Bronze_Silver_Issues"

    header_fill = PatternFill(start_color="D9E1F2", end_color="D9E1F2", fill_type="solid")
    header_font = Font(bold=True, size=11)
    ws.append(OUTPUT_HEADERS)
    for col_idx in range(1, len(OUTPUT_HEADERS) + 1):
        cell = ws.cell(row=1, column=col_idx)
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)

    for row_values in df_out.itertuples(index=False, name=None):
        ws.append(list(row_values))

    widths = [8, 8, 8, 22, 14, 9, 42, 10, 48, 10, 12, 75]
    for idx, width in enumerate(widths, start=1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(idx)].width = width
    for row in ws.iter_rows(min_row=2, max_row=ws.max_row):
        for cell in row:
            cell.alignment = Alignment(vertical="top", wrap_text=True)
    ws.freeze_panes = "A2"
    wb.save(path)


def main() -> None:
    script_dir = os.path.dirname(os.path.abspath(__file__))
    parser = argparse.ArgumentParser(description="Investigate Bronze Layer issues for Silver population failures.")
    parser.add_argument("--input", default=os.environ.get("INPUT_S3_URI", DEFAULT_INPUT_S3_URI))
    parser.add_argument("--output-xlsx", default=os.path.join(script_dir, "bronze_silver_issue_report.xlsx"))
    parser.add_argument("--output-csv", default=os.path.join(script_dir, "bronze_silver_issue_report.csv"))
    parser.add_argument("--output-s3-prefix", default=os.environ.get("OUTPUT_S3_PREFIX", DEFAULT_OUTPUT_S3_PREFIX))
    parser.add_argument("--no-s3-upload", action="store_true")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()

    bronze_root = os.environ.get("BRONZE_S3_ROOT", os.environ.get("RAW_S3_ROOT", DEFAULT_RAW_S3_ROOT))
    nsv_root = os.environ.get("BRONZE_NSV_ROOT", f"{bronze_root}/Source=NSV")
    bkp_root = os.environ.get("BRONZE_NSV_BACKUP_ROOT", f"{bronze_root}/Source=NSV_Backup")

    s3_client = None
    if not args.offline:
        ok, error_message = check_aws_credentials()
        if ok:
            s3_client = boto3.client("s3")
            print("AWS S3 connected.")
        else:
            print(f"WARNING: AWS credentials not available ({error_message}).")

    nsv_bucket, nsv_prefix = parse_s3_uri(nsv_root)
    bkp_bucket, bkp_prefix = parse_s3_uri(bkp_root)

    if args.input.startswith("s3://"):
        if s3_client is None:
            raise RuntimeError("AWS credentials are required to read the S3 input workbook")
        bucket, key = parse_s3_uri(args.input)
        workbook_bytes = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        df = pd.read_excel(io.BytesIO(workbook_bytes), sheet_name="Survey Logs Check", header=1)
    else:
        df = pd.read_excel(args.input, sheet_name="Survey Logs Check", header=1)

    mask = (
        df["status"].astype(str).str.upper().isin(["FAILED", "MISSING_LOG", "NOT_FOUND"])
        | (df["18 parquets"].astype(str).str.upper() == "NO")
        | (df["status.1"].astype(str).str.upper() == "FAIL")
    )
    flagged = df[mask].copy().reset_index(drop=True)
    print(f"Loaded {len(df)} rows; {len(flagged)} rows require investigation.")

    inspections: dict[int, BronzeInspection] = {}
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futures = {}
        for idx, row in flagged.iterrows():
            future = pool.submit(
                inspect_bronze_survey,
                s3_client,
                nsv_bucket,
                nsv_prefix,
                bkp_bucket,
                bkp_prefix,
                str(row["zone"]).strip(),
                str(row["phase"]).strip(),
                str(row["cycle"]).strip(),
                str(row["upc"]).strip(),
            )
            futures[future] = idx
        for future in as_completed(futures):
            inspections[futures[future]] = future.result()

    output_rows: list[dict[str, Any]] = []
    for idx, row in flagged.iterrows():
        bronze = inspections[idx]
        output_rows.append({
            "zone": row["zone"],
            "phase": row["phase"],
            "cycle": row["cycle"],
            "upc": row["upc"],
            "status": row["status"],
            "tables": "" if pd.isna(row["tables"]) else int(float(row["tables"])),
            "18 parquets": explain_18_parquets(row["18 parquets"], row["tables"], bronze),
            "dq_fail": "" if pd.isna(row["dq_fail"]) else int(float(row["dq_fail"])),
            "error": explain_error_simple(row["error"], row["status"]),
            "status_dq": row["status.1"],
            "fail_count": "" if pd.isna(row["fail_count"]) else int(float(row["fail_count"])),
            "Issue explanation": build_issue_explanation(row, bronze),
        })

    df_out = pd.DataFrame(output_rows, columns=OUTPUT_COLUMNS)
    df_out.columns = OUTPUT_HEADERS
    df_out.to_csv(args.output_csv, index=False)
    write_styled_excel(df_out, args.output_xlsx)
    print(f"Saved Excel report: {args.output_xlsx}")
    print(f"Saved CSV report:   {args.output_csv}")

    if s3_client is not None and not args.no_s3_upload:
        bucket, prefix = parse_s3_uri(args.output_s3_prefix)
        for local_path in (args.output_xlsx, args.output_csv):
            filename = os.path.basename(local_path)
            key = f"{prefix}/{filename}" if prefix else filename
            s3_client.upload_file(local_path, bucket, key)
            print(f"Uploaded to S3: s3://{bucket}/{key}")


if __name__ == "__main__":
    main()
