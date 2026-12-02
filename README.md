# Glue ETL Demo: CSV → Parquet + Data Catalog → Athena

```
s3://<bucket>/raw/leave_requests/leave_requests.csv     (messy CSV)
      │  Glue crawler  → table raw_leave_requests (schema inferred)
      │  Glue job (PySpark, Glue 5.0, 2 × G.1X)
      │     trim, standardise case, cast types, de-duplicate, validate
      ├─► s3://<bucket>/curated/leave_requests/year=/month=/*.parquet  → table leave_requests
      └─► s3://<bucket>/rejected/leave_requests/*.csv  (bad rows + reject_reason)
Athena (workgroup glue-etl-demo) → SQL on hr_analytics.leave_requests
```

| Path | What |
|---|---|
| `data/leave_requests.csv` | 15 sample rows with a duplicate, a missing ID, a bad date, end-before-start and negative days |
| `glue/leave_etl.py` | The Glue job. `transform()` is plain PySpark, `main()` is the Glue wrapper |
| `tests/test_transform.py` | Local unit tests for `transform()` (PySpark + Java 17) |
| `infra/glue.yaml` | CloudFormation: bucket, Glue role, database, crawler, job, Athena workgroup |
| `.github/workflows/deploy.yml` | Tests → deploy → upload → crawler → job → Athena query → rejected rows |
| `.github/workflows/destroy.yml` | Empties the bucket and deletes the stack |

Repo secrets: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`.

Local tests:
```powershell
pip install pyspark==3.5.3 pytest
python -m pytest tests -q
```
