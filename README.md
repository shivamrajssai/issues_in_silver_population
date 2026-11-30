# Bronze-Silver Population Issue Investigator

Single-script utility to review `all.xlsx` survey validation results, inspect the corresponding Bronze S3 folders (`Source=NSV` and `Source=NSV_Backup`), and generate a 12-column report in simple, ASD-STE 100 style language explaining root causes and corrective actions.

## Usage

```bash
# With AWS credentials configured (live Bronze S3 inspection):
python3 investigate_bronze_issues.py

# Offline mode (from all.xlsx only):
python3 investigate_bronze_issues.py --offline
```

## Environment Variables

- `RAW_S3_ROOT`
- `BRONZE_S3_ROOT`
- `BRONZE_NSV_ROOT`
- `BRONZE_NSV_BACKUP_ROOT`

## Output

- `bronze_silver_issue_report.xlsx`
- `bronze_silver_issue_report.csv`
