#!/usr/bin/env python3
"""Read-only Bronze S3 inventory. Input: ZONE PHASE CYCLE UPC, one per line."""
import argparse
import csv
import os
import re
import sys
from collections import defaultdict
from pathlib import Path

DEFAULT_ROOT = ('s3://nhai-dhms-uat/nsv-extracted-bronze-layer//unity-catalog/'
                '7474657023733156/__unitystorage/catalogs/'
                '55f24056-457d-4fa3-8b3e-37e087c38424/volumes/'
                'c64fa424-f253-41fb-88aa-7cc7169eea13/final_bronze_output')
DEFAULT_REPORT_S3_URI = 's3://dhms-new-stgae/DHMS/NSV/Silver/logs check/bronze_survey_report.xlsx'
UPC_RE = re.compile(r'([A-Z])[/_](\d+)[/_](\d+)[/_]([A-Z]{2})([-_][A-Z0-9-]+)?', re.I)

DEFAULT_SURVEYS = """
zone\tphase\tcycle\tupc
D\t1\t2\tN/02002/12001/KA
D\t1\t2\tN/02002/16001/KA
D\t1\t1\tN/02003/04001/KA
D\t1\t2\tN/02003/04001/KA
D\t1\t2\tN/02010/05001/KA
D\t2\t1\tN/04002/03001/KA
D\t1\t1\tN/04007/12003/KA
D\t1\t2\tN/04007/12003/KA
D\t2\t1\tN/04027/02001/KA
D\t1\t2\tN/08007/02901/KA
D\t1\t2\tN/08007/03001/KA
C\t1\t1\tN/01001/04003/MP
C\t1\t2\tN/01001/04003/MP
C\t1\t3\tN/01001/04003/MP
C\t1\t1\tN/01001/04005/MP
C\t1\t2\tN/01001/04005/MP
C\t1\t1\tN/02008/17001/MP
C\t1\t1\tN/02008/19001/MP
C\t1\t1\tN/02008/20001/MP
C\t1\t1\tN/04004/06001/MP
C\t1\t2\tN/04004/06001/MP
C\t1\t1\tN/04004/09001/MP
C\t1\t2\tN/04004/09001/MP
C\t1\t1\tN/04004/11001/MP
C\t1\t2\tN/04004/11001/MP
C\t2\t1\tN/04005/02001/MP
C\t2\t1\tN/04006/05002/MP
C\t1\t1\tN/04019/01003/MP
C\t1\t2\tN/04019/01003/MP
C\t1\t3\tN/04019/01003/MP
C\t1\t1\tN/04019/03001/MP
C\t1\t2\tN/04019/03001/MP
C\t1\t3\tN/04019/03001/MP
C\t1\t1\tN/04019/05001/MP
C\t1\t2\tN/04019/05001/MP
C\t2\t1\tN/04024/02002/MP
C\t2\t1\tN/04024/03001/MP
C\t1\t1\tN/04028/02001/MP
C\t1\t2\tN/04028/02001/MP
"""


def parse_upc(value):
    m = UPC_RE.fullmatch(value.strip())
    if not m:
        raise ValueError(f'Invalid UPC: {value}')
    p, a, b, state, suffix = m.groups()
    return p.upper(), a, b, state.upper(), (suffix or '').upper().replace('_', '-')


def signature(u):
    return int(u[1]), int(u[2]), u[3]


def canonical(u):
    return '_'.join(u[:4]) + u[4]


def read_batch(path=None):
    text = Path(path).read_text(encoding='utf-8-sig') if path else DEFAULT_SURVEYS
    result = []
    for no, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        parts = re.split(r'[\s,\t]+', line)
        if [p.upper() for p in parts] == ['ZONE', 'PHASE', 'CYCLE', 'UPC']:
            continue
        if len(parts) != 4:
            raise ValueError(f'Line {no}: expected ZONE PHASE CYCLE UPC')
        zone, phase, cycle, upc = parts
        if zone.upper() not in 'ABCDE' or len(zone) != 1 or not phase.isdigit() or not cycle.isdigit():
            raise ValueError(f'Line {no}: invalid zone, phase or cycle')
        result.append((zone.upper(), int(phase), int(cycle), parse_upc(upc)))
    if not result:
        raise ValueError('No surveys in batch file')
    return list(dict.fromkeys(result))


def split_s3(uri):
    if not uri.startswith('s3://'):
        raise ValueError('Expected s3:// URI')
    bucket, sep, key = uri[5:].partition('/')
    if not bucket or not sep:
        raise ValueError('Expected bucket and key prefix')
    return bucket, key.rstrip('/') + '/'


def partition(prefix, name):
    m = re.search(r'(?:^|/)' + name + r'[=_]([^/]+)', prefix, re.I)
    return m.group(1) if m else ''


def classify(request, actual, prefix):
    z, p, c, u = request
    same_location = (partition(prefix, 'Zone').upper() == z and
                     partition(prefix, 'Phase') == str(p) and
                     partition(prefix, 'Cycle') == str(c))
    if actual == u and same_location:
        return 'EXACT' if 'UPC=' + canonical(u) + '/' in prefix else 'FORMAT_VARIANT'
    if actual == u:
        return 'PARTITION_MISMATCH'
    return 'UPC_VARIANT' if same_location else 'UPC_AND_PARTITION_VARIANT'


def discover(s3, bucket, root, wanted):
    """Use delimiter only to discover folders; never descend into unrelated UPCs."""
    stack = [root]
    pager = s3.get_paginator('list_objects_v2')
    while stack:
        prefix = stack.pop()
        relative = prefix[len(root):].rstrip('/')
        m = re.search(r'(?:^|/)UPC[=_](' + UPC_RE.pattern + r')$', relative, re.I)
        if m:
            actual = parse_upc(m.group(1))
            if signature(actual) in wanted:
                yield prefix, actual
            continue
        m = re.search(r'(?:^|/)(' + UPC_RE.pattern + r')$', relative, re.I)
        if m:
            actual = parse_upc(m.group(1))
            if signature(actual) in wanted:
                yield prefix, actual
            continue
        for page in pager.paginate(Bucket=bucket, Prefix=prefix, Delimiter='/'):
            stack.extend(cp['Prefix'] for cp in page.get('CommonPrefixes', []))


def objects(s3, bucket, prefix):
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get('Contents', []):
            if not obj['Key'].endswith('/'):
                yield obj


def create_workbook(summary_csv, inventory_csv, workbook_path):
    """Create a readable XLSX with one comparison row per requested UPC."""
    from openpyxl import Workbook, load_workbook
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter

    grouped = {}
    with summary_csv.open(newline='', encoding='utf-8-sig') as source:
        for row in csv.DictReader(source):
            key = (row['zone'], row['phase'], row['cycle'], row['upc'])
            item = grouped.setdefault(key, {'zone': row['zone'], 'phase': row['phase'],
                                            'cycle': row['cycle'], 'upc': row['upc']})
            label = 'NSV_Backup' if row['source'] == 'NSV_Backup' else 'NSV'
            item.update({f'{label} status': row['match_type'],
                         f'{label} full S3 path': row['s3_prefix'],
                         f'{label} files': row['file_count'],
                         f'{label} parquet files': row['parquet_count'],
                         f'{label} error': row['error']})

    workbook = Workbook(write_only=True)
    summary = workbook.create_sheet('UPC Comparison')
    summary_headers = ['Zone', 'Phase', 'Cycle', 'UPC',
                       'NSV status', 'NSV full S3 path', 'NSV files', 'NSV parquet files', 'NSV error',
                       'NSV_Backup status', 'NSV_Backup full S3 path', 'NSV_Backup files',
                       'NSV_Backup parquet files', 'NSV_Backup error']
    summary.append(summary_headers)
    for item in grouped.values():
        summary.append([item.get(header.lower(), '') if header in ('Zone', 'Phase', 'Cycle', 'UPC')
                        else item.get(header, '') for header in summary_headers])

    detail = workbook.create_sheet('File Inventory')
    with inventory_csv.open(newline='', encoding='utf-8-sig') as source:
        for row in csv.reader(source):
            detail.append(row)

    # Apply readable defaults and filters after writing the source CSVs.
    # Reopen normally to style; write-only worksheets do not support styling.
    workbook.save(workbook_path)
    styled = load_workbook(workbook_path)
    for sheet in styled.worksheets:
        sheet.freeze_panes = 'A2'
        sheet.auto_filter.ref = sheet.dimensions
        for cell in sheet[1]:
            cell.font = Font(bold=True, color='FFFFFF')
            cell.fill = PatternFill('solid', fgColor='1F4E78')
            cell.alignment = Alignment(wrap_text=True, vertical='top')
        for column in sheet.columns:
            letter = get_column_letter(column[0].column)
            if sheet.title == 'UPC Comparison' and letter in ('F', 'K'):
                sheet.column_dimensions[letter].width = 95
            elif sheet.title == 'File Inventory' and letter == 'N':
                sheet.column_dimensions[letter].width = 100
            else:
                sheet.column_dimensions[letter].width = min(
                    max(14, max((len(str(cell.value or '')) for cell in column[:100]), default=0) + 2), 36)
    styled.save(workbook_path)


def run(args):
    import boto3
    from botocore.config import Config

    requests = read_batch(args.batch)
    wanted = defaultdict(list)
    for req in requests:
        wanted[signature(req[3])].append(req)
    s3 = boto3.client('s3', region_name=args.region,
                      config=Config(retries={'mode': 'standard', 'max_attempts': 5}))
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    summary_path = out / 'survey_summary.csv'
    inventory_path = out / 'file_inventory.csv'
    workbook_path = out / 'bronze_survey_report.xlsx'
    summary_fields = ['zone', 'phase', 'cycle', 'upc', 'source', 'match_type', 'actual_zone',
                      'actual_phase', 'actual_cycle', 'actual_upc', 'file_count', 'parquet_count',
                      's3_prefix', 'error']
    detail_fields = ['zone', 'phase', 'cycle', 'upc', 'source', 'match_type', 'actual_upc',
                     'date_partition', 'deliverable', 'lane', 'filename', 'size_bytes',
                     'last_modified', 's3_uri']
    found = set()
    errors = []
    with summary_path.open('w', newline='', encoding='utf-8-sig') as sf, \
            inventory_path.open('w', newline='', encoding='utf-8-sig') as df:
        sw, dw = csv.writer(sf), csv.writer(df)
        sw.writerow(summary_fields)
        dw.writerow(detail_fields)
        for source in ('NSV', 'NSV_Backup'):
            env_name = 'BRONZE_NSV_ROOT' if source == 'NSV' else 'BRONZE_NSV_BACKUP_ROOT'
            uri = os.getenv(env_name) or args.root.rstrip('/') + '/Source=' + source
            bucket, root = split_s3(uri)
            print(f'Scanning {uri}', flush=True)
            try:
                for prefix, actual in discover(s3, bucket, root, wanted):
                    related = wanted[signature(actual)]
                    counts = [0, 0]
                    try:
                        for obj in objects(s3, bucket, prefix):
                            key = obj['Key']
                            filename = key.rsplit('/', 1)[-1]
                            counts[0] += 1
                            counts[1] += filename.lower().endswith('.parquet')
                            date = '/'.join(f'{k}={partition(key, k)}'
                                            for k in ('year', 'month', 'day') if partition(key, k))
                            for req in related:
                                z, p, c, u = req
                                dw.writerow([z, p, c, canonical(u), source,
                                             classify(req, actual, prefix), canonical(actual), date,
                                             partition(key, 'Deliverable'), partition(key, 'Lane'),
                                             filename, obj['Size'], obj['LastModified'].isoformat(),
                                             f's3://{bucket}/{key}'])
                        error = ''
                    except Exception as exc:
                        error = str(exc)
                        errors.append(f'{source}: {prefix}: {error}')
                    for req in related:
                        z, p, c, u = req
                        found.add((req, source))
                        kind = classify(req, actual, prefix)
                        status = 'SCAN_ERROR' if error else (kind if counts[0] else 'EMPTY_PREFIX')
                        full_prefix = f's3://{bucket}/{prefix}'
                        sw.writerow([z, p, c, canonical(u), source, status,
                                     partition(prefix, 'Zone'), partition(prefix, 'Phase'),
                                     partition(prefix, 'Cycle'), canonical(actual), *counts,
                                     full_prefix, error])
                        print(f'{source} | {canonical(u)} | {status} | files={counts[0]} | {full_prefix}',
                              flush=True)
                    sf.flush()
                    df.flush()
            except Exception as exc:
                errors.append(f'{source}: {exc}')
                print(f'SCAN ERROR: {source}: {exc}', file=sys.stderr)
            source_errors = [e for e in errors if e.startswith(source + ':')]
            for req in requests:
                if (req, source) not in found:
                    z, p, c, u = req
                    sw.writerow([z, p, c, canonical(u), source,
                                 'SCAN_INCOMPLETE' if source_errors else 'NOT_FOUND',
                                 '', '', '', '', 0, 0, '', '; '.join(source_errors)])
            sf.flush()

    create_workbook(summary_path, inventory_path, workbook_path)
    print(f'Local Excel report: {workbook_path.resolve()}', flush=True)
    if not args.no_upload:
        report_bucket, report_key = split_s3(args.report_s3_uri)
        s3.upload_file(str(workbook_path), report_bucket, report_key,
                       ExtraArgs={'ContentType': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'})
        print(f'Uploaded Excel report: {args.report_s3_uri}', flush=True)
    print(f'CSV reports: {summary_path.resolve()} and {inventory_path.resolve()}', flush=True)
    return 2 if errors else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('-b', '--batch', default=None)
    parser.add_argument('--root', default=os.getenv('BRONZE_S3_ROOT') or
                        os.getenv('RAW_S3_ROOT') or DEFAULT_ROOT)
    parser.add_argument('--region', default=os.getenv('AWS_REGION', 'ap-south-1'))
    parser.add_argument('--output', default='bronze_search_output')
    parser.add_argument('--report-s3-uri', default=DEFAULT_REPORT_S3_URI,
                        help='S3 URI to which the Excel report is uploaded')
    parser.add_argument('--no-upload', action='store_true',
                        help='Create the local Excel report without uploading it to S3')
    args = parser.parse_args()
    try:
        return run(args)
    except Exception as exc:
        print(f'ERROR: {exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
