#!/usr/bin/env python3
"""Investigate Bronze Layer issues affecting Silver Layer population.

Reads `all.xlsx`, filters surveys requiring investigation based on:
  - Col H (status): FAILED, MISSING_LOG, NOT_FOUND
  - Col P (18 parquets): NO
  - Col Q (dq_report status): FAIL

Inspects the corresponding Bronze S3 folders (Source=NSV and Source=NSV_Backup)
when AWS credentials are available, and outputs a 12-column report in simple,
ASD-STE 100 style language with root causes and corrective actions.
"""

from __future__ import annotations

import argparse
import io
import os
import re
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
DEFAULT_OUTPUT_S3_PREFIX = "s3://dhms-new-stgae/DHMS/NSV/Silver/logs check/"

OUTPUT_COLUMNS = [
    "zone",
    "phase",
    "cycle",
    "upc",
    "status",
    "tables",
    "18 parquets",
    "dq_fail",
    "error",
    "status_dq",
    "fail_count",
    "Issue explanation",
]

OUTPUT_HEADERS = [
    "zone",
    "phase",
    "cycle",
    "upc",
    "status",
    "tables",
    "18 parquets",
    "dq_fail",
    "error",
    "status",
    "fail_count",
    "Issue explanation",
]


@dataclass
class BronzeInspection:
    """Results from inspecting a survey's Bronze S3 location."""

    queried: bool = False
    found_in_nsv: bool = False
    found_in_backup: bool = False
    alternate_locations: list[str] = field(default_factory=list)
    files: list[dict[str, Any]] = field(default_factory=list)
    zero_byte_files: list[str] = field(default_factory=list)
    file_findings: list[str] = field(default_factory=list)
    error_note: str = ""


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """Split an s3:// URI into (bucket, key_prefix) preserving double slashes."""
    if not uri.startswith("s3://"):
        raise ValueError(f"Invalid S3 URI: {uri}")
    without_scheme = uri[len("s3://") :]
    slash_idx = without_scheme.find("/")
    if slash_idx == -1:
        return without_scheme, ""
    bucket = without_scheme[:slash_idx]
    prefix = without_scheme[slash_idx + 1 :].rstrip("/")
    return bucket, prefix


def parse_braced_list(val: Any) -> list[str]:
    """Parse '{ A : B : C }' strings from all.xlsx into a list of items."""
    if pd.isna(val):
        return []
    text = str(val).strip()
    if text.startswith("{") and text.endswith("}"):
        text = text[1:-1].strip()
    if not text:
        return []
    return [part.strip() for part in text.split(":")]


def check_aws_credentials() -> tuple[bool, str]:
    """Check whether AWS credentials are available for S3 access."""
    try:
        sts = boto3.client("sts")
        sts.get_caller_identity()
        return True, ""
    except (NoCredentialsError, ClientError, BotoCoreError) as exc:
        return False, str(exc)


def list_s3_objects(s3_client: Any, bucket: str, prefix: str) -> list[dict[str, Any]]:
    """List all S3 objects under a given prefix."""
    paginator = s3_client.get_paginator("list_objects_v2")
    objects: list[dict[str, Any]] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            objects.append(
                {
                    "key": key,
                    "name": key.split("/")[-1],
                    "size": obj.get("Size", 0),
                }
            )
    return objects


def find_upc_anywhere(
    s3_client: Any, bucket: str, root_prefix: str, upc: str
) -> list[str]:
    """Search candidate Zone=* prefixes under root_prefix for a given UPC."""
    matches: list[str] = []
    paginator = s3_client.get_paginator("list_objects_v2")
    # List Zone=*/ folders first
    for page in paginator.paginate(
        Bucket=bucket, Prefix=f"{root_prefix}/", Delimiter="/"
    ):
        for cp in page.get("CommonPrefixes", []):
            zone_prefix = cp["Prefix"]
            for sub_page in paginator.paginate(
                Bucket=bucket, Prefix=zone_prefix, Delimiter="/"
            ):
                for phase_cp in sub_page.get("CommonPrefixes", []):
                    for cyc_page in paginator.paginate(
                        Bucket=bucket, Prefix=phase_cp["Prefix"], Delimiter="/"
                    ):
                        for cyc_cp in cyc_page.get("CommonPrefixes", []):
                            candidate = f"{cyc_cp['Prefix']}UPC={upc}/"
                            resp = s3_client.list_objects_v2(
                                Bucket=bucket, Prefix=candidate, MaxKeys=1
                            )
                            if resp.get("KeyCount", 0) > 0:
                                matches.append(candidate)
    return matches


def inspect_bronze_file_content(
    s3_client: Any,
    bucket: str,
    obj: dict[str, Any],
    error_text: str,
    sections: list[str],
) -> list[str]:
    """Inspect a Bronze file in memory when the failure points to schema/data issues."""
    findings: list[str] = []
    name = obj["name"]
    lower = name.lower()
    size = obj["size"]
    if size == 0:
        return [f"File '{name}' is empty (0 bytes)."]

    # Only download reasonably sized tabular files (< 50 MB) for inspection
    if size > 50 * 1024 * 1024:
        return []

    need_cracking = "Cracking" in error_text
    need_na_float = "NAType" in error_text
    need_chainage = any("V1" in s or "V9" in s for s in sections)
    need_ca_len = any("V3" in s for s in sections)

    if not (need_cracking or need_na_float or need_chainage or need_ca_len):
        return []

    try:
        raw = s3_client.get_object(Bucket=bucket, Key=obj["key"])["Body"].read()
        df: pd.DataFrame | None = None
        if lower.endswith(".csv"):
            df = pd.read_csv(io.BytesIO(raw))
        elif lower.endswith(".xlsx") or lower.endswith(".xls"):
            df = pd.read_excel(io.BytesIO(raw))
        elif lower.endswith(".parquet"):
            df = pd.read_parquet(io.BytesIO(raw))

        if df is None:
            return []

        if df.empty:
            findings.append(f"File '{name}' has 0 data rows.")
            return findings

        cols = [str(c) for c in df.columns]
        if need_cracking and "cracking" in lower:
            if "Cracking" not in cols:
                similar = [c for c in cols if "crack" in c.lower()]
                findings.append(
                    f"File '{name}' does not have column 'Cracking'. "
                    f"Available columns: {cols[:10]}"
                    + (f" (similar: {similar})" if similar else "")
                )

        if need_na_float:
            na_cols = [c for c in cols if df[c].isna().any()]
            if na_cols:
                findings.append(
                    f"File '{name}' has empty (NA) cells in columns: {na_cols[:8]}."
                )

        if need_chainage and any(
            k in lower for k in ("chainage", "geometry", "gps", "master")
        ):
            findings.append(
                f"Chainage/geometry file '{name}' has {len(df)} rows and columns {cols[:8]}."
            )

        if need_ca_len:
            start_col = next((c for c in cols if "start" in c.lower() and "chain" in c.lower()), None)
            end_col = next((c for c in cols if "end" in c.lower() and "chain" in c.lower()), None)
            if start_col and end_col:
                diffs = pd.to_numeric(df[end_col], errors="coerce") - pd.to_numeric(
                    df[start_col], errors="coerce"
                )
                bad = df[diffs.abs() > 1000]
                if not bad.empty:
                    findings.append(
                        f"File '{name}' has {len(bad)} rows with segment length > 1000 m "
                        f"(max {diffs.abs().max():.1f} m)."
                    )
    except Exception as exc:
        findings.append(f"Could not read '{name}': {exc}")

    return findings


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
    status: str,
    error_text: str,
    sections: list[str],
) -> BronzeInspection:
    """Inspect Bronze S3 folders for a single survey."""
    info = BronzeInspection()
    if s3_client is None:
        info.queried = False
        return info

    info.queried = True
    rel_path = f"Zone={zone}/Phase={phase}/Cycle={cycle}/UPC={upc}/"

    try:
        nsv_objs = list_s3_objects(s3_client, nsv_bucket, f"{nsv_prefix}/{rel_path}")
        if nsv_objs:
            info.found_in_nsv = True
            info.files.extend(nsv_objs)

        bkp_objs = list_s3_objects(s3_client, bkp_bucket, f"{bkp_prefix}/{rel_path}")
        if bkp_objs:
            info.found_in_backup = True
            info.files.extend(bkp_objs)

        info.zero_byte_files = [o["name"] for o in info.files if o["size"] == 0]

        if not info.files and str(status).upper() == "NOT_FOUND":
            alt_nsv = find_upc_anywhere(s3_client, nsv_bucket, nsv_prefix, upc)
            alt_bkp = find_upc_anywhere(s3_client, bkp_bucket, bkp_prefix, upc)
            info.alternate_locations = alt_nsv + alt_bkp

        for obj in info.files[:25]:
            bucket_for_obj = nsv_bucket if info.found_in_nsv else bkp_bucket
            info.file_findings.extend(
                inspect_bronze_file_content(
                    s3_client, bucket_for_obj, obj, error_text, sections
                )
            )
    except (ClientError, BotoCoreError) as exc:
        info.error_note = f"S3 read error: {exc}"

    return info


def explain_error_simple(error_val: Any, status: str) -> str:
    """Explain the technical error in simple, ASD-STE 100 style language."""
    if pd.isna(error_val) or not str(error_val).strip():
        if str(status).upper() == "SUCCESS":
            return "No job error. The job finished, but data checks found problems."
        return "No error message was recorded."

    err = str(error_val).strip()
    if "KeyError: 'Cracking'" in err:
        return (
            "The program looked for a column named 'Cracking' in the Bronze data file, "
            "but that column is missing or has a different name."
        )
    if "No module named 'openpyxl'" in err:
        return (
            "The program tried to open an Excel (.xlsx) file, but the 'openpyxl' tool "
            "is not installed on the server."
        )
    if "NAType" in err and "float()" in err:
        return (
            "The program tried to read a number from a cell, but the cell is empty (NA) "
            "instead of a number."
        )
    if "KeyboardInterrupt" in err:
        return "The job stopped before it finished because the system or user cancelled it."
    if "Survey prefix not found in candidate zones" in err:
        return (
            "The program could not find the survey folder in the expected Zone folders "
            "in Bronze."
        )
    if err.startswith("run_summary.csv missing at"):
        return (
            "The run summary file (run_summary.csv) is missing from the Silver log folder, "
            "so we cannot confirm if the run finished."
        )
    return f"The job failed with this error: {err}"


def explain_18_parquets(
    val_18p: Any,
    tables_val: Any,
    status: str,
    sections: list[str],
    bronze: BronzeInspection,
) -> str:
    """Explain why there are fewer than 18 Parquet files in simple language."""
    if str(val_18p).strip().upper() == "YES":
        return "YES"

    tables_str = "0" if pd.isna(tables_val) else str(int(float(tables_val)))
    st = str(status).upper()

    if bronze.queried and not bronze.found_in_nsv and not bronze.found_in_backup:
        base = f"NO - {tables_str} of 18 parquets exist. The survey folder is missing in Bronze."
    elif st == "NOT_FOUND":
        base = (
            f"NO - {tables_str} of 18 parquets exist. The program did not find the survey "
            "folder in Bronze, so it built 0 tables."
        )
    elif st == "FAILED":
        base = (
            f"NO - {tables_str} of 18 parquets exist. The job crashed with an error before "
            "it could write all 18 Parquet files."
        )
    elif st == "MISSING_LOG":
        base = (
            f"NO - {tables_str} of 18 parquets exist. The run log is missing and the "
            "output is incomplete."
        )
    elif any("V1" in s or "V9" in s for s in sections):
        base = (
            f"NO - Only {tables_str} of 18 parquets exist. The chainage and geometry "
            "tables have 0 rows, so the rest of the 18 tables could not be built."
        )
    elif tables_str == "17":
        base = (
            "NO - 17 of 18 parquets exist. 1 table is missing (usually because that defect "
            "type, such as potholes, had no data or its Bronze file was missing/empty)."
        )
    else:
        base = f"NO - Only {tables_str} of 18 parquets exist."

    if bronze.zero_byte_files:
        base += f" Empty 0-byte Bronze files found: {', '.join(bronze.zero_byte_files[:5])}."
    return base


def explain_dq_item(section: str, check: str, scope: str, detail: str) -> str:
    """Explain one DQ validation failure (V1-V9 or dlm_logs) in simple language."""
    sec = section.strip()
    chk = check.strip()
    scp = scope.strip()
    dtl = detail.strip()

    if sec == "dlm_logs":
        return (
            "The Silver validation report file (dq_report.csv) is missing from the log "
            "folder. Fix: Re-run the Silver job and make sure it writes the log files."
        )
    if sec.startswith("V1"):
        return (
            f"Table '{scp}' is empty (0 rows). The Bronze source data for '{scp}' is "
            "missing or has no valid rows. Fix: Check the Bronze input file and re-run."
        )
    if sec.startswith("V2"):
        return (
            f"Parent 1 km summary check failed for '{scp}' ({chk} {dtl}). "
            "Fix: Check LHS/RHS side labels and 1 km average values in Bronze."
        )
    if sec.startswith("V3"):
        if "1000" in chk:
            return (
                f"In table '{scp}', a road section is longer than 1000 meters. "
                "Each CA section must be 1000 meters or less. "
                "Fix: Fix the start/end chainage in Bronze so each row is <= 1000 m."
            )
        return (
            f"CA child check failed for '{scp}' ({chk} {dtl}). "
            "Fix: Verify lane intervals and thresholds in Bronze."
        )
    if sec.startswith("V4"):
        return (
            f"IRC 100m check failed for '{scp}' ({chk} {dtl}). "
            "Fix: Verify 100m chainage intervals and IRC values in Bronze."
        )
    if sec.startswith("V5"):
        return (
            f"10m check failed for '{scp}' ({chk} {dtl}). "
            "Every 10m step needs both 'As per CA' and 'As per IRC' rows. "
            "Fix: Check Bronze 10m records."
        )
    if sec.startswith("V6"):
        return (
            f"Potholes check failed for '{scp}' ({chk} {dtl}). "
            "Fix: Remove duplicate pothole IDs or fix missing fields in Bronze."
        )
    if sec.startswith("V7"):
        return (
            f"Parent-child link check failed for '{scp}' ({chk} {dtl}). "
            "Fix: Make sure every child row links to a valid parent ID and matching side."
        )
    if sec.startswith("V8"):
        return (
            f"Defect ID check failed for '{scp}' ({chk} {dtl}). "
            "Breach rows must have a display_defect_id; normal rows must not. "
            "Fix: Re-run ID generation."
        )
    if sec.startswith("V9"):
        if "empty" in chk.lower():
            return (
                f"Table '{scp}' (master_chainage) is completely empty. Without road "
                "chainage and GPS coordinates, Silver tables cannot be built. "
                "Fix: Add valid chainage and GPS (lat/long) data to Bronze and re-run."
            )
        return (
            f"Chainage/GPS check failed for '{scp}' ({chk} {dtl}). "
            "Fix: Check 10m grid, lat/long coverage, and start <= end chainage in Bronze."
        )
    return f"Validation check failed in {sec} for '{scp}': {chk} {dtl}."


def build_issue_explanation(
    row: pd.Series, bronze: BronzeInspection
) -> str:
    """Build the numbered '{ Issue 1 : ..., Issue 2 : ... }' explanation string."""
    issues: list[str] = []
    status = str(row["status"]).strip().upper()
    err = "" if pd.isna(row["error"]) else str(row["error"]).strip()

    # 1. Job / Log Status issue
    if status == "NOT_FOUND":
        msg = (
            "The survey folder was not found in the expected Bronze Zone folder. "
            "Fix: Confirm the correct Zone/Phase/Cycle/UPC in Bronze and update the run list."
        )
        if bronze.queried:
            if bronze.alternate_locations:
                msg += f" Found in Bronze at: {', '.join(bronze.alternate_locations)}."
            else:
                msg += " Checked Bronze S3 (NSV and NSV_Backup): folder does not exist anywhere."
        issues.append(msg)
    elif status == "MISSING_LOG":
        msg = (
            "The Silver run log (run_summary.csv) is missing, so we cannot verify the run. "
            "Fix: Re-run the Silver pipeline for this survey to generate logs."
        )
        if bronze.queried:
            loc = []
            if bronze.found_in_nsv:
                loc.append("Source=NSV")
            if bronze.found_in_backup:
                loc.append("Source=NSV_Backup")
            msg += (
                f" Bronze check: found {len(bronze.files)} files in {', '.join(loc)}."
                if loc
                else " Bronze check: no files found in NSV or NSV_Backup."
            )
        issues.append(msg)
    elif status == "FAILED":
        simple_err = explain_error_simple(err, status)
        if "openpyxl" in err:
            fix = "Install 'openpyxl' in the Silver runtime environment and re-run."
        elif "Cracking" in err:
            fix = (
                "Check the Bronze Cracking file and fix or rename the missing 'Cracking' "
                "column, then re-run."
            )
        elif "NAType" in err:
            fix = (
                "Clean empty (NA) values in numeric columns in the Bronze file (replace "
                "with 0 or valid numbers), then re-run."
            )
        elif "KeyboardInterrupt" in err:
            fix = "Re-run this survey without interrupting the job."
        else:
            fix = "Fix the error in Bronze or the pipeline and re-run."
        issues.append(f"{simple_err} Fix: {fix}")

    # 2. 18 Parquets issue (when not already explained as 0 tables from NOT_FOUND/FAILED)
    if str(row["18 parquets"]).strip().upper() == "NO" and status == "SUCCESS":
        tables_str = "0" if pd.isna(row["tables"]) else str(int(float(row["tables"])))
        if tables_str == "17":
            issues.append(
                "Only 17 of 18 Parquet tables were created. 1 table is missing because "
                "that data type (for example, potholes) has no rows or no Bronze file. "
                "Fix: Check if the Bronze file for the missing table exists and re-run."
            )
        else:
            issues.append(
                f"Only {tables_str} of 18 Parquet tables were created because required "
                "Bronze chainage/geometry tables are empty."
            )

    # 3. DQ Report failures (V1-V9)
    sections = parse_braced_list(row.get("section"))
    checks = parse_braced_list(row.get("check"))
    scopes = parse_braced_list(row.get("scope"))
    details = parse_braced_list(row.get("detail"))

    for idx, sec in enumerate(sections):
        # Skip redundant dlm_logs note if status is already FAILED or MISSING_LOG
        if sec == "dlm_logs" and status in {"FAILED", "MISSING_LOG"}:
            continue
        chk = checks[idx] if idx < len(checks) else ""
        scp = scopes[idx] if idx < len(scopes) else ""
        dtl = details[idx] if idx < len(details) else ""
        issues.append(explain_dq_item(sec, chk, scp, dtl))

    # 4. Append live Bronze S3 inspection findings if any
    if bronze.queried and bronze.file_findings:
        issues.append("Bronze S3 inspection: " + " | ".join(bronze.file_findings))
    elif not bronze.queried:
        issues.append(
            "Bronze S3 was not queried (no AWS credentials in this environment). "
            "Run this script with AWS credentials to inspect the exact Bronze files."
        )

    formatted = ", ".join(f"Issue {i + 1} : {txt}" for i, txt in enumerate(issues))
    return "{ " + formatted + " }"


def write_styled_excel(df_out: pd.DataFrame, path: str) -> None:
    """Write the 12-column report to Excel with clean formatting."""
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

    for row_vals in df_out.itertuples(index=False, name=None):
        ws.append(list(row_vals))

    widths = [8, 8, 8, 22, 14, 9, 42, 10, 48, 10, 12, 75]
    for idx, w in enumerate(widths, start=1):
        col_letter = openpyxl.utils.get_column_letter(idx)
        ws.column_dimensions[col_letter].width = w

    for row in ws.iter_rows(min_row=2, max_row=ws.max_row):
        for cell in row:
            cell.alignment = Alignment(vertical="top", wrap_text=True)

    ws.freeze_panes = "A2"
    wb.save(path)


def main() -> None:
    script_dir = os.path.dirname(os.path.abspath(__file__))
    parser = argparse.ArgumentParser(
        description="Investigate Bronze Layer issues for Silver population failures."
    )
    parser.add_argument(
        "--input",
        default=os.path.join(script_dir, "all.xlsx"),
        help="Path to all.xlsx",
    )
    parser.add_argument(
        "--output-xlsx",
        default=os.path.join(script_dir, "bronze_silver_issue_report.xlsx"),
        help="Output Excel path",
    )
    parser.add_argument(
        "--output-csv",
        default=os.path.join(script_dir, "bronze_silver_issue_report.csv"),
        help="Output CSV path",
    )
    parser.add_argument(
        "--output-s3-prefix",
        default=os.environ.get("OUTPUT_S3_PREFIX", DEFAULT_OUTPUT_S3_PREFIX),
        help="S3 prefix where output reports are uploaded when AWS credentials are available",
    )
    parser.add_argument(
        "--no-s3-upload",
        action="store_true",
        help="Do not upload output reports to S3",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Skip S3 queries and generate report from all.xlsx only",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Parallel S3 inspection workers",
    )
    args = parser.parse_args()

    raw_root = os.environ.get("RAW_S3_ROOT", DEFAULT_RAW_S3_ROOT)
    bronze_root = os.environ.get("BRONZE_S3_ROOT", raw_root)
    nsv_root = os.environ.get("BRONZE_NSV_ROOT", f"{bronze_root}/Source=NSV")
    bkp_root = os.environ.get("BRONZE_NSV_BACKUP_ROOT", f"{bronze_root}/Source=NSV_Backup")

    nsv_bucket, nsv_prefix = parse_s3_uri(nsv_root)
    bkp_bucket, bkp_prefix = parse_s3_uri(bkp_root)

    df = pd.read_excel(args.input, sheet_name="Survey Logs Check", header=1)

    mask = (
        df["status"].astype(str).str.upper().isin(["FAILED", "MISSING_LOG", "NOT_FOUND"])
        | (df["18 parquets"].astype(str).str.upper() == "NO")
        | (df["status.1"].astype(str).str.upper() == "FAIL")
    )
    flagged = df[mask].copy().reset_index(drop=True)
    print(f"Loaded {len(df)} rows from {args.input}; {len(flagged)} rows require investigation.")

    s3_client = None
    if not args.offline:
        ok, err_msg = check_aws_credentials()
        if ok:
            s3_client = boto3.client("s3")
            print(f"AWS S3 connected. Inspecting Bronze at:\n  NSV: {nsv_root}\n  BKP: {bkp_root}")
        else:
            print(
                f"WARNING: AWS credentials not available ({err_msg}). "
                "Running in offline mode (all.xlsx analysis only)."
            )

    inspections: dict[int, BronzeInspection] = {}
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futures = {}
        for idx, row in flagged.iterrows():
            sections = parse_braced_list(row.get("section"))
            err_txt = "" if pd.isna(row.get("error")) else str(row.get("error"))
            fut = pool.submit(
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
                str(row["status"]).strip(),
                err_txt,
                sections,
            )
            futures[fut] = idx

        for fut in as_completed(futures):
            idx = futures[fut]
            inspections[idx] = fut.result()

    output_rows: list[dict[str, Any]] = []
    for idx, row in flagged.iterrows():
        bronze = inspections[idx]
        sections = parse_braced_list(row.get("section"))
        output_rows.append(
            {
                "zone": row["zone"],
                "phase": row["phase"],
                "cycle": row["cycle"],
                "upc": row["upc"],
                "status": row["status"],
                "tables": "" if pd.isna(row["tables"]) else int(float(row["tables"])),
                "18 parquets": explain_18_parquets(
                    row["18 parquets"], row["tables"], row["status"], sections, bronze
                ),
                "dq_fail": "" if pd.isna(row["dq_fail"]) else int(float(row["dq_fail"])),
                "error": explain_error_simple(row["error"], row["status"]),
                "status_dq": row["status.1"],
                "fail_count": "" if pd.isna(row["fail_count"]) else int(float(row["fail_count"])),
                "Issue explanation": build_issue_explanation(row, bronze),
            }
        )

    df_out = pd.DataFrame(output_rows, columns=OUTPUT_COLUMNS)
    df_out.columns = OUTPUT_HEADERS
    df_out.to_csv(args.output_csv, index=False)
    write_styled_excel(df_out, args.output_xlsx)

    print(f"Saved Excel report: {args.output_xlsx}")
    print(f"Saved CSV report:   {args.output_csv}")

    if s3_client is not None and not args.no_s3_upload and args.output_s3_prefix:
        out_bucket, out_prefix = parse_s3_uri(args.output_s3_prefix)
        for local_path in (args.output_xlsx, args.output_csv):
            filename = os.path.basename(local_path)
            s3_key = f"{out_prefix}/{filename}" if out_prefix else filename
            s3_client.upload_file(local_path, out_bucket, s3_key)
            print(f"Uploaded to S3:     s3://{out_bucket}/{s3_key}")


if __name__ == "__main__":
    main()
