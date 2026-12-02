"""
AWS Glue ETL job (PySpark): raw leave-request CSV -> clean, partitioned Parquet + Glue Data Catalog table.

  s3://<bucket>/raw/leave_requests/*.csv            (messy input)
        │  extract  : read CSV with Spark
        │  transform: trim, standardise case, cast types, de-duplicate, validate
        │  load     : clean rows -> Parquet partitioned by year/month + catalog table (query with Athena)
        ▼             bad rows   -> s3://<bucket>/rejected/ as CSV with a reject_reason column
  s3://<bucket>/curated/leave_requests/year=2026/month=1/part-*.parquet

Job parameters (set as DefaultArguments in infra/glue.yaml):
  --SOURCE_PATH  --TARGET_PATH  --REJECTED_PATH  --DATABASE  --TABLE

`transform()` is plain PySpark (no Glue imports) so it can be unit-tested locally: see tests/.
"""

import sys

from pyspark.sql import DataFrame, functions as F

STRING_COLUMNS = ["request_id", "employee_id", "employee_name", "department", "leave_type", "status"]


def transform(raw: DataFrame) -> tuple:
    """Return (clean_df, rejected_df). Pure Spark: no Glue dependencies."""
    df = raw
    # 1. Trim spaces in every text column; empty strings become null
    for c in STRING_COLUMNS:
        df = df.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))

    # 2. Standardise case: "sick"/"ANNUAL" -> "Sick"/"Annual"; short department codes stay upper (HR, IT)
    df = (df
          .withColumn("leave_type", F.initcap(F.lower("leave_type")))
          .withColumn("status", F.initcap(F.lower("status")))
          .withColumn("department", F.when(F.length("department") <= 2, F.upper("department"))
                                     .otherwise(F.initcap(F.lower("department")))))

    # 3. Cast types (invalid dates become null)
    df = (df
          .withColumn("start_date", F.to_date("start_date", "yyyy-MM-dd"))
          .withColumn("end_date", F.to_date("end_date", "yyyy-MM-dd"))
          .withColumn("days", F.col("days").cast("int")))

    # 4. Remove duplicate requests (same request_id sent twice)
    df = df.dropDuplicates(["request_id"])

    # 5. Validate: the first failing rule becomes the reject reason
    df = df.withColumn(
        "reject_reason",
        F.when(F.col("request_id").isNull(), "missing request_id")
         .when(F.col("employee_id").isNull(), "missing employee_id")
         .when(F.col("start_date").isNull() | F.col("end_date").isNull(), "invalid date")
         .when(F.col("end_date") < F.col("start_date"), "end_date before start_date")
         .when(F.col("days").isNull() | (F.col("days") <= 0), "days must be positive"))

    rejected = df.filter(F.col("reject_reason").isNotNull())
    clean = (df.filter(F.col("reject_reason").isNull())
               .drop("reject_reason")
               .withColumn("year", F.year("start_date"))         # partition columns
               .withColumn("month", F.month("start_date"))
               .select("request_id", "employee_id", "employee_name", "department", "leave_type",
                       "start_date", "end_date", "days", "status", "year", "month"))
    return clean, rejected


def main():
    # Glue-only imports: available inside the Glue job runtime
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH", "REJECTED_PATH",
                                         "DATABASE", "TABLE"])
    glue_context = GlueContext(SparkContext.getOrCreate())
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    # ---- Extract
    raw = spark.read.option("header", True).csv(args["SOURCE_PATH"])
    # ---- Transform
    clean, rejected = transform(raw)
    clean.cache()
    clean_count, rejected_count = clean.count(), rejected.count()
    print(f"[leave_etl] read={raw.count()} clean={clean_count} rejected={rejected_count}")

    # ---- Load (idempotent: clear the target first so a rerun doesn't duplicate rows)
    glue_context.purge_s3_path(args["TARGET_PATH"], {"retentionPeriod": 0})
    sink = glue_context.getSink(
        connection_type="s3", path=args["TARGET_PATH"],
        enableUpdateCatalog=True, updateBehavior="UPDATE_IN_DATABASE",   # create/update the catalog table
        partitionKeys=["year", "month"])
    sink.setFormat("glueparquet")
    sink.setCatalogInfo(catalogDatabase=args["DATABASE"], catalogTableName=args["TABLE"])
    sink.writeFrame(DynamicFrame.fromDF(clean, glue_context, "clean"))

    # Quarantine bad rows for review instead of silently dropping them
    rejected.coalesce(1).write.mode("overwrite").option("header", True).csv(args["REJECTED_PATH"])

    job.commit()


if __name__ == "__main__":
    main()
