#!/usr/bin/env python3
"""Investigate Bronze Layer issues affecting Silver Layer population.

Reads `all.xlsx`, filters surveys that require investigation, inspects the
corresponding Bronze S3 folders, and writes a 12-column report.
"""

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
    slash_index = without_scheme.find("/")
    if slash_index == -1:
        return without_scheme, ""
    return without_scheme[:slash_index], without_scheme[slash_index + 1:].rstrip("/")


def parse_braced_list(value: Any) -> list[str]:
    if pd.isna(value):
        return []
    text = str(value).strip()
    if text.startswith("{") and text.endswith("}"):
        text = text[1:-1].strip()
    if not text:
        return []
    return [item.strip() for item in text.split(":")]


def check_aws_credentials() -> tuple[bool, str]:
    try:
        boto3.client("sts").get_caller_identity()
        return True, ""
    except (NoCredentialsError, ClientError, BotoCoreError) as exc:
        return False, str(exc)


def list_s3_objects(s3_client: Any, bucket: str, prefix: str) -> list[dict[str, Any]]:
    objects: list[dict[str, Any]] = []
    paginator = s3_client.get_paginator("list_objects_v2")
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
    relative_path = f"Zone={zone}/Phase={phase}/Cycle={cycle}/UPC={upc}/"

    try:
        nsv_objects = list_s3_objects(
            s3_client, nsv_bucket, f"{nsv_prefix}/{relative_path}"
        )
        if nsv_objects:
            info.found_in_nsv = True
            info.files.extend(nsv_objects)

        bkp_objects = list_s3_objects(
            s3_client, bkp_bucket, f"{bkp_prefix}/{relative_path}"
        )
        if bkp_objects:
            info.found_in_backup = True
            info.files.extend(bkp_objects)

        info.zero_byte_files = [
            obj["name"] for obj in info.files if obj["size"] == 0
        ]
    except (ClientError, BotoCoreError) as exc:
        info.error_note = f"S3 read error: {exc}"

    return info


def inspect_silver_survey(
    s3_client: Any | None,
    silver_root: str,
    zone: str,
    phase: str,
    cycle: str,
    upc: str,
) -> list[dict[str, Any]]:
    """List exact Silver Parquet files when --silver-s3-root is supplied."""
    if s3_client is None or not silver_root:
        return []

    silver_bucket, silver_prefix = parse_s3_uri(silver_root)
    relative_path = f"Zone={zone}/Phase={phase}/Cycle={cycle}/UPC={upc}/"
    candidates = (
        f"{silver_prefix}/{relative_path}",
        f"{silver_prefix}/{zone}/{phase}/{cycle}/{upc}/",
        f"{silver_prefix}/",
    )

    for prefix in candidates:
        objects = list_s3_objects(s3_client, silver_bucket, prefix)
        parquet_files = [
            obj for obj in objects
            if obj["name"].lower().endswith(".parquet")
        ]
        if parquet_files:
            return parquet_files
    return []


def explain_error_simple(error_value: Any, status: str) -> str:
    if pd.isna(error_value) or not str(error_value).strip():
        if str(status).upper() == "SUCCESS":
            return "No job error. The job finished, but data checks found problems."
        return "No error message was recorded."

    error = str(error_value).strip()
    if "KeyError: 'Cracking'" in error:
        return "The program looked for a column named 'Cracking', but that column is missing or has a different name."
    if "No module named 'openpyxl'" in error:
        return "The 'openpyxl' tool is not installed on the server."
    if "NAType" in error and "float()" in error:
        return "The program found an empty (NA) cell instead of a number."
    if "KeyboardInterrupt" in error:
        return "The job stopped because it was cancelled or interrupted."
    if "Survey prefix not found" in error:
        return "The survey folder was not found in the Bronze Zone folders."
    return f"The job failed with this error: {error}"


def get_missing_parquet_files(
    tables_value: Any,
    silver_files: list[dict[str, Any]],
) -> tuple[int, list[str]]:
    table_count = 0 if pd.isna(tables_value) else int(float(tables_value))
    missing_count = len(EXPECTED_PARQUET_FILES) - table_count

    if table_count >= len(EXPECTED_PARQUET_FILES):
        return table_count, []
    if missing_count <= 0:
        return table_count, []

    available = {
        str(obj["name"]).strip().lower()
        for obj in silver_files
        if str(obj["name"]).strip().lower().endswith(".parquet")
    }

    missing_names = [
        filename for filename in EXPECTED_PARQUET_FILES
        if filename.lower() not in available
    ] if silver_files else []

    return table_count, missing_names


def explain_18_parquets(
    value_18: Any,
    tables_value: Any,
    silver_files: list[dict[str, Any]],
    bronze: BronzeInspection,
) -> str:
    if str(value_18).strip().upper() == "YES":
        return "YES"

    table_count, missing_names = get_missing_parquet_files(tables_value, silver_files)
    base = f"NO - {table_count} of 18 parquets exist."

    missing_count = len(EXPECTED_PARQUET_FILES) - table_count
    if missing_count > 0:
        if missing_names:
            base += " Missing: " + ", ".join(missing_names) + "."
        else:
            base += f" {missing_count} Parquet file(s) are missing."

    if bronze.zero_byte_files:
        base += " Empty 0-byte Bronze files found: " + ", ".join(bronze.zero_byte_files[:5]) + "."
    return base


def explain_dq_item(section: str, check: str, scope: str, detail: str) -> str:
    sec = section.strip()
    chk = check.strip()
    scp = scope.strip()
    dtl = detail.strip()

    if sec == "dlm_logs":
        return "The Silver validation report file (dq_report.csv) is missing. Fix: Re-run the Silver job and make sure it writes the log files."
    if sec.startswith("V1"):
        return f"Table '{scp}' is empty (0 rows). The Bronze source data for '{scp}' is missing or has no valid rows. Fix: Check the Bronze input file and re-run."
    if sec.startswith("V3"):
        if "1000" in chk:
            return f"In table '{scp}', a road section is longer than 1000 meters. Fix: Fix the start/end chainage in Bronze so each row is <= 1000 m."
        return f"CA child check failed for '{scp}' ({chk} {dtl}). Fix: Verify lane intervals and thresholds in Bronze."
    if sec.startswith("V6"):
        return f"Potholes check failed for '{scp}' ({chk} {dtl}). Fix: Remove duplicate pothole IDs or fix missing fields in Bronze."
    if sec.startswith("V9"):
        if "empty" in chk.lower():
            return f"Table '{scp}' (master_chainage) is completely empty. Fix: Add valid chainage and GPS data to Bronze and re-run."
        return f"Chainage/GPS check failed for '{scp}' ({chk} {dtl}). Fix: Check 10m grid and lat/long coverage in Bronze."
    return f"Validation check failed in {sec} for '{scp}': {chk} {dtl}."


def build_issue_explanation(
    row: pd.Series,
    bronze: BronzeInspection,
    silver_files: list[dict[str, Any]],
) -> str:
    issues: list[str] = []
    status = str(row["status"]).strip().upper()

    if str(row["18 parquets"]).strip().upper() == "NO":
        table_count, missing_names = get_missing_parquet_files(row["tables"], silver_files)
        missing_count = len(EXPECTED_PARQUET_FILES) - table_count
        if missing_count > 0:
            if missing_names:
                issues.append(
                    f"Only {table_count} of 18 Parquet files were created. "
                    "Missing: " + ", ".join(missing_names)
                    + ". Fix: Check these required files and re-run."
                )
            else:
                issues.append(
                    f"Only {table_count} of 18 Parquet files were created. "
                    f"{missing_count} Parquet file(s) are missing. "
                    "Fix: Check the required Bronze data and re-run."
                )

    if status == "NOT_FOUND":
        issues.append("The survey folder was not found in the expected Bronze Zone folder. Fix: Confirm the correct Zone/Phase/Cycle/UPC in Bronze and update the run list.")
    elif status == "MISSING_LOG":
        issues.append("The Silver run log (run_summary.csv) is missing. Fix: Re-run the Silver pipeline and create the log files.")
    elif status == "FAILED":
        error = "" if pd.isna(row["error"]) else str(row["error"])
        simple_error = explain_error_simple(error, status)
        if "openpyxl" in error:
            fix = "Install 'openpyxl' in the Silver runtime and re-run."
        elif "Cracking" in error:
            fix = "Check the Bronze Cracking file and fix or rename the missing 'Cracking' column, then re-run."
        elif "NAType" in error:
            fix = "Clean empty (NA) values in numeric Bronze columns and re-run."
        else:
            fix = "Fix the Bronze or pipeline error and re-run."
        issues.append(f"{simple_error} Fix: {fix}")

    sections = parse_braced_list(row.get("section"))
    checks = parse_braced_list(row.get("check"))
    scopes = parse_braced_list(row.get("scope"))
    details = parse_braced_list(row.get("detail"))

    for index, section in enumerate(sections):
        if section == "dlm_logs" and status in {"FAILED", "MISSING_LOG"}:
            continue
        check = checks[index] if index < len(checks) else ""
        scope = scopes[index] if index < len(scopes) else ""
        detail = details[index] if index < len(details) else ""
        issues.append(explain_dq_item(section, check, scope, detail))

    if bronze.queried and bronze.file_findings:
        issues.append("Bronze S3 inspection: " + " | ".join(bronze.file_findings))
    elif not bronze.queried:
        issues.append("Bronze S3 was not queried (no AWS credentials). Run with AWS credentials to inspect the exact Bronze files.")

    formatted = ", ".join(
        f"Issue {index + 1} : {message}"
        for index, message in enumerate(issues)
    )
    return "{ " + formatted + " }"


def write_styled_excel(df_out: pd.DataFrame, path: str) -> None:
    workbook = openpyxl.Workbook()
    worksheet = workbook.active
    worksheet.title = "Bronze_Silver_Issues"

    header_fill = PatternFill(start_color="D9E1F2", end_color="D9E1F2", fill_type="solid")
    header_font = Font(bold=True, size=11)

    worksheet.append(OUTPUT_HEADERS)
    for column_index in range(1, len(OUTPUT_HEADERS) + 1):
        cell = worksheet.cell(row=1, column=column_index)
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)

    for row_values in df_out.itertuples(index=False, name=None):
        worksheet.append(list(row_values))

    widths = [8, 8, 8, 22, 14, 9, 42, 10, 48, 10, 12, 75]
    for index, width in enumerate(widths, start=1):
        worksheet.column_dimensions[openpyxl.utils.get_column_letter(index)].width = width

    for row in worksheet.iter_rows(min_row=2, max_row=worksheet.max_row):
        for cell in row:
            cell.alignment = Alignment(vertical="top", wrap_text=True)

    worksheet.freeze_panes = "A2"
    workbook.save(path)


def main() -> None:
    script_dir = os.path.dirname(os.path.abspath(__file__))
    parser = argparse.ArgumentParser(description="Investigate Bronze and Silver Parquet issues.")
    parser.add_argument("--input", default=os.environ.get("INPUT_S3_URI", DEFAULT_INPUT_S3_URI))
    parser.add_argument("--output-xlsx", default=os.path.join(script_dir, "bronze_silver_issue_report.xlsx"))
    parser.add_argument("--output-csv", default=os.path.join(script_dir, "bronze_silver_issue_report.csv"))
    parser.add_argument("--output-s3-prefix", default=os.environ.get("OUTPUT_S3_PREFIX", DEFAULT_OUTPUT_S3_PREFIX))
    parser.add_argument("--silver-s3-root", default=os.environ.get("SILVER_S3_ROOT", ""), help="S3 root that contains the generated 18 Silver Parquet files")
    parser.add_argument("--no-s3-upload", action="store_true")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()

    bronze_root = os.environ.get("BRONZE_S3_ROOT", os.environ.get("RAW_S3_ROOT", DEFAULT_RAW_S3_ROOT))
    nsv_root = os.environ.get("BRONZE_NSV_ROOT", f"{bronze_root}/Source=NSV")
    backup_root = os.environ.get("BRONZE_NSV_BACKUP_ROOT", f"{bronze_root}/Source=NSV_Backup")

    s3_client = None
    if not args.offline:
        credentials_available, credential_error = check_aws_credentials()
        if credentials_available:
            s3_client = boto3.client("s3")
            print("AWS S3 connected.")
        else:
            print(f"WARNING: AWS credentials not available ({credential_error}).")

    nsv_bucket, nsv_prefix = parse_s3_uri(nsv_root)
    backup_bucket, backup_prefix = parse_s3_uri(backup_root)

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
    silver_inspections: dict[int, list[dict[str, Any]]] = {}

    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futures = {}
        for index, row in flagged.iterrows():
            future = pool.submit(
                inspect_bronze_survey,
                s3_client,
                nsv_bucket,
                nsv_prefix,
                backup_bucket,
                backup_prefix,
                str(row["zone"]).strip(),
                str(row["phase"]).strip(),
                str(row["cycle"]).strip(),
                str(row["upc"]).strip(),
            )
            futures[future] = (index, "bronze", row)

            if args.silver_s3_root:
                silver_future = pool.submit(
                    inspect_silver_survey,
                    s3_client,
                    args.silver_s3_root,
                    str(row["zone"]).strip(),
                    str(row["phase"]).strip(),
                    str(row["cycle"]).strip(),
                    str(row["upc"]).strip(),
                )
                futures[silver_future] = (index, "silver", row)

        for future in as_completed(futures):
            index, file_type, _ = futures[future]
            if file_type == "bronze":
                inspections[index] = future.result()
            else:
                silver_inspections[index] = future.result()

    output_rows: list[dict[str, Any]] = []
    for index, row in flagged.iterrows():
        bronze = inspections.get(index, BronzeInspection())
        silver_files = silver_inspections.get(index, [])
        sections = parse_braced_list(row.get("section"))

        output_rows.append({
            "zone": row["zone"],
            "phase": row["phase"],
            "cycle": row["cycle"],
            "upc": row["upc"],
            "status": row["status"],
            "tables": "" if pd.isna(row["tables"]) else int(float(row["tables"])),
            "18 parquets": explain_18_parquets(row["18 parquets"], row["tables"], silver_files, bronze),
            "dq_fail": "" if pd.isna(row["dq_fail"]) else int(float(row["dq_fail"])),
            "error": explain_error_simple(row["error"], row["status"]),
            "status_dq": row["status.1"],
            "fail_count": "" if pd.isna(row["fail_count"]) else int(float(row["fail_count"])),
            "Issue explanation": build_issue_explanation(row, bronze, silver_files),
        })

    df_out = pd.DataFrame(output_rows, columns=OUTPUT_COLUMNS)
    df_out.columns = OUTPUT_HEADERS
    df_out.to_csv(args.output_csv, index=False)
    write_styled_excel(df_out, args.output_xlsx)

    print(f"Saved Excel report: {args.output_xlsx}")
    print(f"Saved CSV report:   {args.output_csv}")

    if s3_client is not None and not args.no_s3_upload:
        output_bucket, output_prefix = parse_s3_uri(args.output_s3_prefix)
        for local_path in (args.output_xlsx, args.output_csv):
            filename = os.path.basename(local_path)
            s3_key = f"{output_prefix}/{filename}" if output_prefix else filename
            s3_client.upload_file(local_path, output_bucket, s3_key)
            print(f"Uploaded to S3: s3://{output_bucket}/{s3_key}")


if __name__ == "__main__":
    main()
