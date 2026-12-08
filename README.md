# ☁️ YouTube Trending Data Pipeline on AWS

**Serverless data engineering on AWS | Bronze → Silver → Gold**

A cloud data pipeline that collects trending YouTube video data, lands it in Amazon S3, shapes it into analytics-ready tables, checks its quality, and coordinates the whole run with AWS Step Functions.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Business Value](#2-business-value)
3. [Problem Statement and Goals](#3-problem-statement-and-goals)
4. [Architecture](#4-architecture)
5. [Medallion Layers](#5-medallion-layers)
6. [End-to-End Workflow](#6-end-to-end-workflow)
7. [Technology Stack](#7-technology-stack)
8. [AWS Resources](#8-aws-resources)
9. [Repository Structure](#9-repository-structure)
10. [Data Quality Framework](#10-data-quality-framework)
11. [Gold Tables](#11-gold-tables)
12. [Data Layout and Formats](#12-data-layout-and-formats)
13. [Configuration](#13-configuration)
14. [Setting Up and Running the Pipeline](#14-setting-up-and-running-the-pipeline)
15. [Querying the Data with Athena](#15-querying-the-data-with-athena)
16. [Monitoring and Troubleshooting](#16-monitoring-and-troubleshooting)
17. [Security](#17-security)
18. [Validation and Testing](#18-validation-and-testing)
19. [Current Implementation Notes](#19-current-implementation-notes)
20. [Limitations and Future Enhancements](#20-limitations-and-future-enhancements)
21. [Skills Demonstrated](#21-skills-demonstrated)

---

## 1. Project Overview

This project builds a three-layer data lake on AWS using Python. Data comes in from two places and ends up as tables that can be queried with SQL in Amazon Athena.

| Source | Content | How it arrives |
|---|---|---|
| **Kaggle files** | Trending-video CSVs and category JSON files for 10 regions (CA, DE, FR, GB, IN, JP, KR, MX, RU, US): 375,942 records with 16 columns | Uploaded to the Bronze bucket with `scripts/aws_copy.sh` |
| **YouTube Data API v3** | The 50 most popular videos, and the category list, for each configured region | Pulled by an ingestion Lambda function |

The pipeline is built from these AWS services:

- **Amazon S3** holds the Bronze, Silver and Gold layers.
- **AWS Lambda** handles API ingestion, category-data conversion and data quality checks.
- **AWS Glue (PySpark)** runs the heavy transformations.
- **AWS Glue Data Catalog** stores table and partition metadata.
- **AWS Step Functions** runs the steps in order and decides what happens next.
- **Amazon Athena** queries the catalogued tables with SQL.
- **Amazon SNS** sends success and failure notifications.
- **Amazon CloudWatch** collects the logs used for troubleshooting.
- **AWS IAM** controls what each service is allowed to do.

---

## 2. Business Value

Trending-video data is useful to media, marketing and content teams, but raw API responses and raw exports are hard to trust. They arrive in more than one format, contain nested fields, duplicates and gaps, and are usually refreshed by hand. Reports built directly on them can be wrong without anyone noticing. This pipeline replaces that manual, unchecked process with an automated one that ends in clean, validated tables.

**What the pipeline delivers**

- **A refresh that runs itself.** One orchestrated run takes data from ingestion to finished analytics tables, retrying on temporary failures.
- **Reports built on checked data only.** A quality gate stops the Gold build when the data fails its checks, so bad data never reaches the analytics layer.
- **One schema from two sources.** Historical Kaggle files and live API responses are brought into the same set of columns.
- **Shared business metrics.** Engagement rate, like ratio, times trending and category share are calculated once, in the Gold layer, so every analyst works from the same definitions.
- **Failures that are visible.** SNS notifications report problems at ingestion, transformation, quality checking and the Gold build.
- **A reusable pattern.** The layered lake, quality gate and orchestration are not specific to YouTube and fit any batch data feed.

**Questions the Gold tables help answer**

| Business question | Gold table | Example decision |
|---|---|---|
| Which categories dominate trending in each market? | `category_analytics` | Plan content and advertising by category and market |
| Which channels trend again and again? | `channel_analytics` | Shortlist creators for partnerships and sponsorships |
| How engaged is the audience? | `category_analytics`, `trending_analytics` | Favour categories with strong engagement, not just high volume |
| What does a typical trending day look like in a region? | `trending_analytics` | Track daily trending volume and engagement over time |

---

## 3. Problem Statement and Goals

**The problem.** Source data is rarely ready for analysis. API responses are nested, numbers can arrive as text, values go missing, the same video can appear more than once, and category IDs mean little without a lookup table. On top of that, this project has two input formats (Kaggle CSV and API JSON) and no manual way to know whether a refresh worked.

**The goals**

- Ingest trending videos for a configurable list of regions.
- Keep every source record in S3, unchanged, as the Bronze layer.
- Turn raw records into clean, typed, columnar Parquet tables (Silver).
- Process category reference data separately from video statistics.
- Validate the Silver data before anything is built on top of it.
- Build business-level tables (Gold) only when validation passes.
- Orchestrate the steps, with retries and conditional logic, in Step Functions.
- Send SNS notifications for successes and failures.
- Make the finished tables queryable in Athena through the Glue Data Catalog.

---

## 4. Architecture

![Pipeline architecture](images/pipeline-architecture.png)

**How one run flows through the state machine**

1. **Ingest.** Step Functions invokes the ingestion Lambda. Temporary Lambda errors are retried up to three times with increasing delays; any other failure sends an SNS alert and ends the run.
2. **Short wait.** The run pauses for 10 seconds so the newly written S3 objects are available to later steps.
3. **Transform in parallel.** Two branches run side by side: the category-conversion Lambda, and the Bronze-to-Silver Glue job. The Glue job is retried twice if it fails.
4. **Check quality.** The data-quality Lambda queries the Silver tables through Athena.
5. **Decide.** A Choice state continues only if the result says quality passed.
6. **Build Gold.** The Silver-to-Gold Glue job creates the analytics tables, with retries.
7. **Notify.** SNS publishes a success message. A failed ingestion, transformation, quality gate or Gold build publishes a message for that stage instead.

The two parallel branches do not depend on each other. The Gold job reads the category table only after both branches, and the quality check, have finished.

---

## 5. Medallion Layers

Each layer has its own purpose and its own level of trust.

### Bronze: raw, as received

- Holds the source data exactly as it arrived: Kaggle CSV and JSON files, and YouTube API responses.
- Keeps video statistics and category lookups under separate prefixes.
- API responses carry a small `_pipeline_metadata` block (ingestion ID, region, timestamp, video count, source) added by the ingestion Lambda.

```text
# Live API data
s3://<bronze-bucket>/youtube/raw_statistics/region=<region>/date=YYYY-MM-DD/hour=HH/<ingestion-id>.json
s3://<bronze-bucket>/youtube/raw_statistics_reference_data/region=<region>/date=YYYY-MM-DD/<region>_category_id.json

# Kaggle files (uploaded with scripts/aws_copy.sh)
s3://<bronze-bucket>/youtube/raw_statistics/region=<region>/<REGION>videos.csv
s3://<bronze-bucket>/youtube/raw_statistics_reference_data/region=<region>/<REGION>_category_id.json
```

### Silver: cleaned and standardised

- **Statistics** (`clean_statistics`): the Glue job detects whether a record came from the Kaggle CSV or the API, flattens the API structure, casts columns to proper types, drops records with no video ID, lower-cases region codes, converts trending dates to a real date, replaces missing counts with zero, calculates `like_ratio` and `engagement_rate`, and keeps one record per video, region and trending date.
- **Reference data** (`clean_reference_data`): the Lambda flattens each category file, removes duplicate category IDs, adds ingestion metadata, and rewrites only the affected region partition, so a rerun does not duplicate data.
- Both are written as Parquet and registered in the Glue Data Catalog.

### Gold: curated for analysis

- Built by the Silver-to-Gold Glue job, only after the quality check passes.
- Joins category names onto the statistics, then produces three aggregated tables (see [Gold Tables](#11-gold-tables)).
- If the category table cannot be read, the job carries on and labels categories as `Unknown` instead of failing.

---

## 6. End-to-End Workflow

| Step | Component | Responsibility |
|---|---|---|
| 1 | YouTube Data API v3 / Kaggle files | Provide trending videos and category lookups |
| 2 | Ingestion Lambda | Calls the API for each configured region and writes JSON to Bronze |
| 3 | Bronze S3 bucket | Stores the raw records |
| 4 | Step Functions Wait state | Pauses for 10 seconds before transformation |
| 5a | Category Lambda | Converts category JSON to Parquet in Silver |
| 5b | Bronze-to-Silver Glue job | Cleans and standardises video statistics |
| 6 | Glue Data Catalog | Holds table and partition metadata |
| 7 | Data-quality Lambda | Runs checks on the Silver tables through Athena |
| 8 | Choice state | Continues only if quality passed |
| 9 | Silver-to-Gold Glue job | Builds the three analytics tables |
| 10 | SNS | Sends success or failure notifications |
| 11 | Athena | Queries the catalogued tables with SQL |

---

## 7. Technology Stack

| Category | Technology | Use |
|---|---|---|
| Source | YouTube Data API v3, Kaggle datasets | Live and historical trending data |
| Language | Python | Lambda functions and Glue scripts |
| Storage | Amazon S3 | The three data lake layers |
| Serverless compute | AWS Lambda | Ingestion, category conversion, quality checks |
| ETL | AWS Glue, PySpark | Large-scale transformation |
| Python libraries | `boto3`, `awswrangler`, `pandas` | AWS access, Parquet writes, Athena queries |
| Orchestration | AWS Step Functions | Sequencing, parallel steps, retries, branching |
| Metadata | AWS Glue Data Catalog | Databases, tables and partitions |
| Query engine | Amazon Athena | SQL analysis |
| Notifications | Amazon SNS | Success and failure messages |
| Formats | CSV, JSON, Parquet | Raw and processed storage |

---

## 8. AWS Resources

The pipeline is deployed in the **Asia Pacific (Mumbai) region, `ap-south-1`**. These are the names used in this project; they are specific to one deployment, so replace them with your own (S3 bucket names must be globally unique).

| Resource | Name used here |
|---|---|
| Bronze, Silver and Gold buckets | `yt-data-pipeline-bronze-riffa`, `yt-data-pipeline-silver-riffa`, `yt-data-pipeline-gold-riffa` |
| Scripts bucket | `yt-data-pipeline-script-riffa` |
| Athena query-results bucket | `yt-data-pipeline-glue-athena-query-result-riffa` |
| SNS topic | `yt-data-pipeline-alerts-dev` |
| Glue databases | `yt_pipeline_bronze`, `yt_pipeline_silver`, `yt_pipeline_gold` |
| Lambda: ingestion | `yt-data-pipeline-youtube-ingestion-dev` |
| Lambda: category conversion | `yt-data-pipeline-json-to-parquet-dev` |
| Lambda: data quality | `yt-data-pipeline-data-quality-dev` |
| Glue job: Bronze to Silver | `yt-data-pipeline-bronze-to-silver-dev` |
| Glue job: Silver to Gold | `silver_to_gold_analytics` |
| Catalog tables | `raw_statistics` (Bronze), `clean_statistics` and `clean_reference_data` (Silver), `trending_analytics`, `channel_analytics` and `category_analytics` (Gold) |

> **Naming note:** a few names are spelled differently across files. For example, `scripts/information.md` lists the Glue databases with hyphens, while the state machine and Glue jobs use underscores. Pick one set of names and use it everywhere when you deploy.

---

## 9. Repository Structure

```text
data-pipeline-aws/
├── data/                                  # Kaggle data: CSV and category JSON for 10 regions
├── data_quality/
│   └── dq_lambda.py                       # Data-quality checks on the Silver tables
├── glue_jobs/
│   ├── bronze_to_silver_statistics.py     # Clean, standardise and de-duplicate statistics
│   └── silver_to_gold_analytics.py        # Build the three Gold analytics tables
├── lambda/
│   ├── json_to_parquet/
│   │   └── lambda_function.py             # Category JSON to Parquet in Silver
│   └── youtube_api_ingestion/
│       └── lambda_function.py             # Live ingestion from the YouTube Data API
├── scripts/
│   ├── aws_copy.sh                        # Upload the Kaggle files to the Bronze bucket
│   └── information.md                     # Bucket, database and topic names
├── step_functions/
│   └── pipeline_orchestration.json        # State machine definition
├── images/
│   └── pipeline-architecture.png          # Architecture diagram used in this README
└── README.md
```

Resources created only in the AWS Console, such as IAM roles, S3 event triggers, Glue crawlers and any schedule, are not stored in this repository.

---

## 10. Data Quality Framework

The data-quality Lambda is called by Step Functions after the Silver layer is built. For each table it is given (`clean_statistics` and `clean_reference_data`), it reads up to 10,000 rows through Athena and runs its checks on that sample, so results describe the sample rather than necessarily the whole table.

| Check | What it tests | Rule |
|---|---|---|
| **Row count** | The table has enough data | At least 10 rows (configurable) |
| **Null rate** | Critical columns are populated | At most 5% null (configurable) |
| **Schema** | Expected columns exist | No missing columns |
| **Value range** | View counts are plausible (statistics table only) | No negative values, none above 50 billion |
| **Freshness** | The data is recent | Latest record within the last 48 hours |

The critical columns are `video_id`, `title`, `channel_title`, `views` and `region` for statistics, and `id` and `region` for reference data. The 50-billion limit and the 48-hour window are fixed values in the code. If a table cannot be read, that counts as a failed check.

```text
Silver tables
      │
      ▼
Athena sample + checks
      │
      ▼
quality_passed true or false
      │
      ▼
Step Functions Choice
      ├── true  → Silver-to-Gold Glue job → success notification
      └── false → data-quality failure notification
```

Only an explicit `quality_passed: true` continues to Gold. Any other result takes the failure branch, and the Lambda also publishes the failed checks to SNS.

---

## 11. Gold Tables

| Table | One row per | Main measures |
|---|---|---|
| `trending_analytics` | Region and trending date | Videos, views, likes, dislikes, comments, average views, average like ratio, average engagement rate, peak views, unique channels, unique categories |
| `channel_analytics` | Channel and region | Distinct videos, views, likes, comments, average views, engagement rate, peak views, times trending, first and last trending date, categories, rank within the region by views |
| `category_analytics` | Category, region and trending date | Video count, views, likes, comments, engagement rate, unique channels, share of that day's views |

**Metric definitions**

- **Engagement rate** = (likes + dislikes + comments) ÷ views × 100.
- **Like ratio** = likes ÷ views × 100.
- **Times trending** = number of trending-date records for the channel.

---

## 12. Data Layout and Formats

| Layer | Format | Location pattern | Partitioning |
|---|---|---|---|
| Bronze | CSV and JSON | `youtube/raw_statistics/` and `youtube/raw_statistics_reference_data/` | `region=`; API data adds `date=` and `hour=` |
| Silver | Parquet | `youtube/statistics/` and `youtube/reference_data/` | `region` |
| Gold | Parquet (Snappy) | `youtube/trending_analytics/`, `youtube/channel_analytics/`, `youtube/category_analytics/` | `region` |

Parquet stores data by column, so Athena reads only the columns a query needs. A few conventions keep the catalog healthy:

- Region codes are lower-case everywhere (the ingestion Lambda and the Silver job both lower-case them).
- Catalog partitions must match the S3 paths they describe.
- Video statistics and category data stay in separate tables, since their schemas are unrelated.

---

## 13. Configuration

### Lambda environment variables

**Ingestion** (`youtube_api_ingestion`)

| Variable | Purpose | Default |
|---|---|---|
| `YOUTUBE_API_KEY` | API key for YouTube Data API v3 | Required |
| `S3_BUCKET_BRONZE` | Bronze bucket to write to | Required |
| `YOUTUBE_REGIONS` | Comma-separated region codes | `US,GB,CA,DE,FR,IN,JP,KR,MX,RU` |
| `SNS_ALERT_TOPIC_ARN` | Topic for failure alerts | None (alerts off) |

**Category conversion** (`json_to_parquet`)

| Variable | Purpose | Default |
|---|---|---|
| `S3_BUCKET_SILVER` | Silver bucket to write to | Required |
| `GLUE_DB_SILVER` | Silver Glue database | `yt_pipeline_silver_dev` |
| `GLUE_TABLE_REFERENCE` | Category table name | `clean_reference_data` |
| `SNS_ALERT_TOPIC_ARN` | Topic for failure alerts | None (alerts off) |

**Data quality** (`dq_lambda`)

| Variable | Purpose | Default |
|---|---|---|
| `ATHENA_OUTPUT_S3` | S3 location for Athena query results | Falls back to the workgroup's setting |
| `ATHENA_WORKGROUP` | Athena workgroup | `primary` |
| `GLUE_DATABASE_SILVER` | Silver database to check | `yt-pipeline-silver` |
| `DQ_MIN_ROW_COUNT` | Minimum rows per table | `10` |
| `DQ_MAX_NULL_PERCENT` | Maximum null percentage per critical column | `5.0` |
| `SNS_ALERT_TOPIC_ARN` | Topic for failure alerts | None (alerts off) |

The category-conversion and data-quality functions use the AWS SDK for pandas (`awswrangler`), for example through a Lambda layer.

### Glue job parameters

| Job | Parameters |
|---|---|
| Bronze to Silver | `--bronze_database`, `--bronze_table`, `--silver_bucket`, `--silver_database`, `--silver_table` |
| Silver to Gold | `--silver_database`, `--gold_bucket`, `--gold_database` |

The Gold job expects the Silver tables to be named `clean_statistics` and `clean_reference_data`.

---

## 14. Setting Up and Running the Pipeline

### Set up

1. **Create the storage.** Five S3 buckets (Bronze, Silver, Gold, scripts and Athena results) and three Glue databases.
2. **Upload the Kaggle files.** From the `data/` folder, set your bucket name in `scripts/aws_copy.sh` and run it. Each file goes to its region's folder in Bronze.
3. **Catalogue the Bronze data**, for example with a Glue crawler, so the `raw_statistics` table exists for the Silver job to read.
4. **Deploy the three Lambda functions** with the environment variables in [Configuration](#13-configuration).
5. **Create the two Glue jobs** from the scripts in `glue_jobs/`.
6. **Create the state machine** from `step_functions/pipeline_orchestration.json`, replacing the region, account ID, function names, job names and bucket names with your own.
7. **Create IAM roles** for Lambda, Glue and Step Functions with only the access each needs.

### Run from the AWS Console

1. Open the AWS Console and choose the `ap-south-1` region.
2. Open **Step Functions** and select your state machine.
3. Choose **Start execution**, give it a unique name and use `{}` as the input.
4. Follow the execution graph. If a state fails, open it and read the error, its input and output, and the linked CloudWatch logs.

### Run from the AWS CLI

```bash
aws stepfunctions start-execution \
  --region ap-south-1 \
  --state-machine-arn <state-machine-arn> \
  --input '{}'
```

### Before a run

- The YouTube API key is valid and the API is enabled.
- Lambda environment variables are set.
- Bucket names and IAM permissions are correct.
- Glue databases, tables and job names exist and match the state machine.
- The Athena results location exists and is writable.
- The SNS topic exists and its email subscription is confirmed.

---

## 15. Querying the Data with Athena

Once a run finishes, the Gold tables can be queried in Athena. Adjust the database name to match your deployment.

**Most-featured categories by region**

```sql
SELECT region,
       category_name,
       SUM(video_count) AS trending_videos
FROM yt_pipeline_gold.category_analytics
GROUP BY region, category_name
ORDER BY trending_videos DESC
LIMIT 10;
```

**Top channels in each region by times trending**

```sql
SELECT region,
       channel_title,
       times_trending,
       rank_in_region
FROM yt_pipeline_gold.channel_analytics
WHERE rank_in_region <= 5
ORDER BY region, rank_in_region;
```

`rank_in_region` orders channels by total views, so sort by `times_trending` instead if appearances are the measure you want.

---

## 16. Monitoring and Troubleshooting

| Symptom | What to check |
|---|---|
| Ingestion Lambda fails | API key, API quota, region codes, Lambda logs, S3 write permission |
| No new Bronze files | Lambda output, bucket name, prefix, IAM permissions |
| Glue job fails | Job parameters, catalog schema, partition names, Spark logs, S3 access |
| Category conversion fails | Source JSON structure, `awswrangler` layer, Silver write permission |
| Athena query fails | Database and table names, catalog schema, workgroup, results location |
| Data-quality check fails | Row count, null rates, required columns, view values, data freshness |
| A Step Functions state fails | The state's input and output, its error, role permissions, retry settings |
| No SNS message | Topic ARN, `sns:Publish` permission, confirmed subscription |

Use the execution graph to find the first state that failed, then read that step's CloudWatch logs. Fix the cause before rerunning the whole workflow.

---

## 17. Security

- Keep the YouTube API key out of Git. Store it in AWS Secrets Manager rather than a plain Lambda environment variable where possible.
- Never commit AWS access keys, secret keys, session tokens or private keys.
- Give Lambda, Glue and Step Functions IAM roles only the access they need, scoped to the buckets and prefixes they use.
- Restrict access to raw data and to Athena query results.
- Replace account-specific values, such as AWS account IDs and SNS ARNs in the state machine and `scripts/information.md`, with placeholders before publishing a repository.
- Before each commit, review what is staged:

```bash
git status
git diff --cached
```

---

## 18. Validation and Testing

| Check | Result |
|---|---|
| Python syntax | All five Python files compile without errors |
| Automated tests | None included |
| AWS execution evidence | None recorded in this repository |

A syntax check cannot show that deployed resources, permissions and runtime behaviour are correct, so confirm a deployment by running the state machine in your own account. To repeat the local checks:

```bash
python -m py_compile $(find . -name "*.py")
python -m json.tool step_functions/pipeline_orchestration.json > /dev/null
```

The second command only checks JSON syntax. Step Functions validates the state machine's structure when it is created.

---

## 19. Current Implementation Notes

- **Category conversion in Step Functions.** The state machine invokes the category Lambda with only `{"triggered_by": "step_functions"}`. The function processes S3 event records, so this call has no records and converts nothing. The function is written to be triggered by S3 events for new category files in Bronze; any such trigger is configured in AWS, not in this repository.
- **Regions.** The Bronze layer holds 10 regions, but the Silver job filters to four: `ca`, `gb`, `us` and `in`.
- **Sampling.** Quality checks run on up to 10,000 rows per table.
- **Views are running totals.** A video's view count is captured on every day it trends, so the Gold `total_views` columns, which add these up, count the same views more than once. Engagement rate, like ratio and times trending are not affected.
- **Errors in the quality task.** A failed check sends an SNS notification, but an error inside the data-quality task itself (for example, Athena being unreachable) has retries and no catch branch, so the execution fails without a Step Functions notification.
- **Scheduling.** The ingestion code is written to run on a schedule (an EventBridge schedule is described in its comments), but no schedule resource is defined here.

---

## 20. Limitations and Future Enhancements

- Define the infrastructure, including IAM roles, with CloudFormation, Terraform, AWS SAM or CDK so the pipeline deploys in one step.
- Add a catch branch to the data-quality task so its errors also trigger a notification.
- Add a tested EventBridge schedule for regular ingestion.
- Extend the Silver job to all 10 regions.
- Use each video's latest view count in Gold instead of adding up daily totals.
- Make the category-conversion step run from Step Functions, for example by passing the Bronze keys to it.
- Add automated tests for the transformation logic and quality rules.
- Add data-quality checks for the Gold layer and track results over time.
- Move the API key to AWS Secrets Manager and replace hardcoded ARNs with parameters.
- Add CloudWatch metrics and a dashboard for row counts, run duration, failures and data freshness.
- Build a dashboard on the Gold tables, for example in Amazon QuickSight.
- Keep large raw files out of Git, using Git LFS or download instructions for the Kaggle data.
- Document expected cost and API quota for ingestion, Glue runs, Athena scans and S3 storage.

---

## 21. Skills Demonstrated

| Category | Skills |
|---|---|
| **AWS** | S3, Lambda, Glue (jobs and Data Catalog), Athena, Step Functions, SNS, EventBridge, IAM, CloudWatch |
| **Data engineering** | Layered data lake design, ETL, Parquet and partitioning, idempotent writes, handling two source formats |
| **Python and PySpark** | `boto3`, `awswrangler`, `pandas`, DataFrame transformations, window functions, broadcast joins |
| **Data quality** | Automated row count, null, schema, range and freshness checks with a pass/fail gate |
| **Orchestration and reliability** | Parallel states, retries with backoff, error handling, failure notifications |
| **Troubleshooting** | Reading execution histories and logs, diagnosing permission and configuration issues |

---

## Author

**Riffansari** · [GitHub](https://github.com/riffansari)

<!-- Add your LinkedIn or email here -->

*This project is for portfolio and learning purposes.*
