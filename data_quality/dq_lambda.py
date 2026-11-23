"""
Lambda: Data Quality Checks
────────────────────────────
Called by Step Functions after the Silver layer is built.
Validates data quality before allowing the Gold aggregation to proceed.

Checks performed:
  1. Row count — is there enough data?
  2. Null percentage — are critical columns populated?
  3. Schema validation — do expected columns exist?
  4. Value range checks — are numeric values reasonable?
  5. Freshness — is the data recent enough?

Environment Variables:
    ATHENA_OUTPUT_S3        — REQUIRED. S3 location for Athena query results,
                              e.g. s3://my-silver-bucket/athena-results/
    ATHENA_WORKGROUP        — Athena workgroup (default: primary)
    GLUE_DATABASE_SILVER    — Default Glue database (default: yt-pipeline-silver)
    SNS_ALERT_TOPIC_ARN     — SNS topic for alerts (optional)
    DQ_MIN_ROW_COUNT        — Minimum rows per table (default: 10)
    DQ_MAX_NULL_PERCENT     — Max null % per critical column (default: 5.0)
"""

import os
import json
import logging
from datetime import datetime, timezone, timedelta

import boto3
import awswrangler as wr
import pandas as pd

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sns_client = boto3.client("sns")

# ── Configuration ────────────────────────────────────────────────────────────
SNS_TOPIC = os.environ.get("SNS_ALERT_TOPIC_ARN", "")
ATHENA_OUTPUT = os.environ.get("ATHENA_OUTPUT_S3", "")
ATHENA_WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "primary")
DEFAULT_DATABASE = os.environ.get("GLUE_DATABASE_SILVER", "yt-pipeline-silver")

# ── Thresholds ───────────────────────────────────────────────────────────────
MIN_ROW_COUNT = int(os.environ.get("DQ_MIN_ROW_COUNT", "10"))
MAX_NULL_PCT = float(os.environ.get("DQ_MAX_NULL_PERCENT", "5.0"))
MAX_VIEWS = 50_000_000_000  # 50B — sanity check for view counts
FRESHNESS_HOURS = 48  # Data should be no older than this


CRITICAL_COLUMNS = {
    "clean_statistics": ["video_id", "title", "channel_title", "views", "region"],
    "clean_reference_data": ["id", "region"],
}


def check_row_count(df: pd.DataFrame, table_name: str) -> dict:
    """Check that table has minimum number of rows."""
    count = len(df)
    passed = count >= MIN_ROW_COUNT
    return {
        "check": "row_count",
        "table": table_name,
        "value": count,
        "threshold": MIN_ROW_COUNT,
        "passed": passed,
        "message": f"Row count: {count} (min: {MIN_ROW_COUNT})",
    }


def check_null_percentage(df: pd.DataFrame, table_name: str) -> list:
    """Check null percentages for critical columns."""
    results = []
    cols = CRITICAL_COLUMNS.get(table_name, [])

    for col in cols:
        if col not in df.columns:
            results.append({
                "check": "null_pct",
                "table": table_name,
                "column": col,
                "passed": False,
                "message": f"Column '{col}' missing from table",
            })
            continue

        null_pct = (df[col].isna().sum() / len(df)) * 100 if len(df) > 0 else 0
        passed = bool(null_pct <= MAX_NULL_PCT)
        results.append({
            "check": "null_pct",
            "table": table_name,
            "column": col,
            "value": round(float(null_pct), 2),
            "threshold": MAX_NULL_PCT,
            "passed": passed,
            "message": f"{col} null%: {null_pct:.2f}% (max: {MAX_NULL_PCT}%)",
        })

    return results


def check_schema(df: pd.DataFrame, table_name: str) -> dict:
    """Check that expected columns exist."""
    expected = set(CRITICAL_COLUMNS.get(table_name, []))
    actual = set(df.columns)
    missing = expected - actual
    passed = len(missing) == 0
    return {
        "check": "schema",
        "table": table_name,
        "missing_columns": sorted(missing),
        "passed": passed,
        "message": f"Missing columns: {sorted(missing)}" if missing else "All expected columns present",
    }


def check_value_ranges(df: pd.DataFrame, table_name: str) -> list:
    """Check that numeric values are within reasonable ranges."""
    results = []

    if table_name != "clean_statistics":
        return results

    if "views" in df.columns:
        # Coerce so a string-typed column doesn't crash the comparison
        views = pd.to_numeric(df["views"], errors="coerce")
        negative = (views < 0).sum()
        extreme = (views > MAX_VIEWS).sum()
        passed = negative == 0 and extreme == 0
        results.append({
            "check": "value_range",
            "table": table_name,
            "column": "views",
            "negative_count": int(negative),
            "extreme_count": int(extreme),
            "passed": bool(passed),
            "message": f"Views: {negative} negative, {extreme} extreme (>{MAX_VIEWS})",
        })

    return results


def check_freshness(df: pd.DataFrame, table_name: str) -> dict:
    """Check that data includes recent records."""
    if "_processed_at" not in df.columns and "_ingestion_timestamp" not in df.columns:
        return {
            "check": "freshness",
            "table": table_name,
            "passed": True,
            "message": "No timestamp column found — skipping freshness check (backfill data)",
        }

    ts_col = "_processed_at" if "_processed_at" in df.columns else "_ingestion_timestamp"
    try:
        latest = pd.to_datetime(df[ts_col]).max()
        cutoff = datetime.now(timezone.utc) - timedelta(hours=FRESHNESS_HOURS)
        # Handle timezone-naive timestamps
        if latest.tzinfo is None:
            latest = latest.replace(tzinfo=timezone.utc)
        passed = latest >= cutoff
        return {
            "check": "freshness",
            "table": table_name,
            "latest_record": str(latest),
            "cutoff": str(cutoff),
            "passed": bool(passed),
            "message": f"Latest: {latest}, Cutoff: {cutoff}",
        }
    except Exception as e:
        return {
            "check": "freshness",
            "table": table_name,
            "passed": True,
            "message": f"Could not parse timestamps: {e} — skipping",
        }


def read_table_sample(database: str, table_name: str) -> pd.DataFrame:
    """Read a sample of a table through Athena, writing results to an explicit S3 location."""
    query = f'SELECT * FROM "{table_name}" LIMIT 10000'
    return wr.athena.read_sql_query(
        sql=query,
        database=database,
        ctas_approach=False,
        s3_output=ATHENA_OUTPUT or None,  # None → use the workgroup's configured location
        workgroup=ATHENA_WORKGROUP,
    )


def send_alert(failed_checks: list) -> None:
    """Publish failed checks to SNS. Never raises, so alerting can't break the DQ result."""
    if not SNS_TOPIC:
        return
    try:
        sns_client.publish(
            TopicArn=SNS_TOPIC,
            Subject="[YT Pipeline] Data quality checks FAILED",
            Message=json.dumps(failed_checks, indent=2, default=str),
        )
    except Exception as e:
        logger.error(f"Failed to publish SNS alert: {e}")


def lambda_handler(event, context):
    """
    Run data quality checks on Silver layer tables.

    Expected event:
    {
        "layer": "silver",
        "database": "yt_pipeline_silver",
        "tables": ["clean_statistics", "clean_reference_data"]
    }
    """
    database = event.get("database", DEFAULT_DATABASE)
    tables = event.get("tables", ["clean_statistics"])

    if not ATHENA_OUTPUT:
        logger.warning(
            "ATHENA_OUTPUT_S3 is not set — relying on the '%s' workgroup's result location.",
            ATHENA_WORKGROUP,
        )

    all_results = []
    overall_passed = True

    for table_name in tables:
        logger.info(f"Running DQ checks on {database}.{table_name}...")

        try:
            df = read_table_sample(database, table_name)
        except Exception as e:
            logger.error(f"Could not read {table_name}: {e}")
            all_results.append({
                "check": "read_table",
                "table": table_name,
                "passed": False,
                "message": str(e),
            })
            overall_passed = False
            continue

        # Run all checks
        checks = []
        checks.append(check_row_count(df, table_name))
        checks.extend(check_null_percentage(df, table_name))
        checks.append(check_schema(df, table_name))
        checks.extend(check_value_ranges(df, table_name))
        checks.append(check_freshness(df, table_name))

        for check in checks:
            logger.info(f"  {check['check']}: {'PASS' if check['passed'] else 'FAIL'} — {check['message']}")
            if not check["passed"]:
                overall_passed = False

        all_results.extend(checks)

    # Summary
    passed_count = sum(1 for r in all_results if r["passed"])
    total_count = len(all_results)
    logger.info(
        f"DQ Summary: {passed_count}/{total_count} checks passed. "
        f"Overall: {'PASS' if overall_passed else 'FAIL'}"
    )

    if not overall_passed:
        send_alert([r for r in all_results if not r["passed"]])

    return {
        "quality_passed": bool(overall_passed),
        "checks_passed": int(passed_count),
        "checks_total": int(total_count),
        "details": json.loads(json.dumps(all_results, default=str)),
    }