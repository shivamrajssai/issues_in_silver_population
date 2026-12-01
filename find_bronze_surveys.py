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
UPC_RE = re.compile(r'([A-Z])[/_](\d+)[/_](\d+)[/_]([A-Z]{2})([-_][A-Z0-9-]+)?', re.I)

DEFAULT_SURVEYS = """
zone	phase	cycle	upc
D	1	2	N/02002/12001/KA
D	1	2	N/02002/16001/KA
D	1	1	N/02003/04001/KA
D	1	2	N/02003/04001/KA
D	1	2	N/02010/05001/KA
D	2	1	N/04002/03001/KA
D	1	1	N/04007/12003/KA
D	1	2	N/04007/12003/KA
D	2	1	N/04027/02001/KA
D	1	2	N/08007/02901/KA
D	1	2	N/08007/03001/KA
C	1	1	N/01001/04003/MP
C	1	2	N/01001/04003/MP
C	1	3	N/01001/04003/MP
C	1	1	N/01001/04005/MP
C	1	2	N/01001/04005/MP
C	1	1	N/02008/17001/MP
C	1	1	N/02008/19001/MP
C	1	1	N/02008/20001/MP
C	1	1	N/04004/06001/MP
C	1	2	N/04004/06001/MP
C	1	1	N/04004/09001/MP
C	1	2	N/04004/09001/MP
C	1	1	N/04004/11001/MP
C	1	2	N/04004/11001/MP
C	2	1	N/04005/02001/MP
C	2	1	N/04006/05002/MP
C	1	1	N/04019/01003/MP
C	1	2	N/04019/01003/MP
C	1	3	N/04019/01003/MP
C	1	1	N/04019/03001/MP
C	1	2	N/04019/03001/MP
C	1	3	N/04019/03001/MP
C	1	1	N/04019/05001/MP
C	1	2	N/04019/05001/MP
C	2	1	N/04024/02002/MP
C	2	1	N/04024/03001/MP
C	1	1	N/04028/02001/MP
C	1	2	N/04028/02001/MP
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
        # A slash-form UPC spans four S3 prefix components.
        m = re.search(r'(?:^|/)UPC[=_](' + UPC_RE.pattern + r')$', relative, re.I)
        if m:
            actual = parse_upc(m.group(1))
            if signature(actual) in wanted:
                yield prefix, actual
            continue
        # Also allow a bare UPC folder (without UPC=).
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


def run(args):
    import boto3
    from botocore.config import Config
    requests = read_batch(args.batch)
    wanted = defaultdict(list)
    for req in requests:
        wanted[signature(req[3])].append(req)
    s3 = boto3.client('s3', region_name=args.region, config=Config(retries={'mode': 'standard', 'max_attempts': 5}))
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    summary_fields = ['zone','phase','cycle','upc','source','match_type','actual_zone','actual_phase','actual_cycle','actual_upc','file_count','parquet_count','s3_prefix','error']
    detail_fields = ['zone','phase','cycle','upc','source','match_type','actual_upc','date_partition','deliverable','lane','filename','size_bytes','last_modified','s3_uri']
    found = set()
    errors = []
    with (out/'survey_summary.csv').open('w', newline='', encoding='utf-8-sig') as sf, (out/'file_inventory.csv').open('w', newline='', encoding='utf-8-sig') as df:
        sw, dw = csv.writer(sf), csv.writer(df)
        sw.writerow(summary_fields); dw.writerow(detail_fields)
        for source in ('NSV', 'NSV_Backup'):
            uri = os.getenv('BRONZE_NSV_ROOT' if source == 'NSV' else 'BRONZE_NSV_BACKUP_ROOT') or args.root.rstrip('/') + '/Source=' + source
            bucket, root = split_s3(uri)
            print(f'Scanning {uri}', flush=True)
            try:
                for prefix, actual in discover(s3, bucket, root, wanted):
                    related = wanted[signature(actual)]
                    counts = [0, 0]
                    try:
                        for obj in objects(s3, bucket, prefix):
                            key = obj['Key']; filename = key.rsplit('/', 1)[-1]
                            counts[0] += 1; counts[1] += filename.lower().endswith('.parquet')
                            date = '/'.join(f'{k}={partition(key,k)}' for k in ('year','month','day') if partition(key,k))
                            for req in related:
                                z,p,c,u = req
                                dw.writerow([z,p,c,canonical(u),source,classify(req,actual,prefix),canonical(actual),date,partition(key,'Deliverable'),partition(key,'Lane'),filename,obj['Size'],obj['LastModified'].isoformat(),f's3://{bucket}/{key}'])
                        error = ''
                    except Exception as exc:
                        error = str(exc); errors.append(f'{source}: {prefix}: {error}')
                    for req in related:
                        z,p,c,u = req; found.add((req,source))
                        kind = classify(req,actual,prefix)
                        status = 'SCAN_ERROR' if error else (kind if counts[0] else 'EMPTY_PREFIX')
                        sw.writerow([z,p,c,canonical(u),source,status,partition(prefix,'Zone'),partition(prefix,'Phase'),partition(prefix,'Cycle'),canonical(actual),*counts,f's3://{bucket}/{prefix}',error])
                        print(f'{source} | {canonical(u)} | {status} | files={counts[0]} | {prefix}', flush=True)
                    sf.flush(); df.flush()
            except Exception as exc:
                errors.append(f'{source}: {exc}')
                print(f'SCAN ERROR: {source}: {exc}', file=sys.stderr)
            source_errors = [e for e in errors if e.startswith(source+':')]
            for req in requests:
                if (req,source) not in found:
                    z,p,c,u = req
                    sw.writerow([z,p,c,canonical(u),source,'SCAN_INCOMPLETE' if source_errors else 'NOT_FOUND','','','','',0,0,'','; '.join(source_errors)])
        print(f'Reports: {out.resolve()}', flush=True)
    return 2 if errors else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('-b','--batch', default=None)
    parser.add_argument('--root', default=os.getenv('BRONZE_S3_ROOT') or os.getenv('RAW_S3_ROOT') or DEFAULT_ROOT)
    parser.add_argument('--region', default=os.getenv('AWS_REGION','ap-south-1'))
    parser.add_argument('--output', default='bronze_search_output')
    args = parser.parse_args()
    try:
        return run(args)
    except Exception as exc:
        print(f'ERROR: {exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
