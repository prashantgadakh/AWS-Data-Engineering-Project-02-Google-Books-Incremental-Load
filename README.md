# Project 02 — Google Books automated incremental AWS data pipeline
**PrashantStudyHacks | AWS Data Engineering Zero to Hero**

Use the accompanying digital ebook as the complete build order. The source project
is a reconstructed reference implementation, not verbatim archived recordings.

## Quick start
1. Choose an authorized AWS account, ap-south-1 and your own globally unique
   private bucket. Replace YOUR_BUCKET_NAME and YOUR_ACCOUNT_ID in JSON files.
2. Read docs/handbook.md or the accompanying PDF. Follow sessions in sequence,
   proving Lambda, individual jobs and manual workflow before enabling events.
3. Lambda: scripts/lambda_function.py, handler lambda_function.lambda_handler,
   env variables in config/lambda_environment.example.json (private key only).
4. Glue: scripts/bronze_to_silver.py and scripts/silver_to_gold.py, Spark
   Python jobs, both with --BUCKET_NAME. Disable job bookmarks; use custom
   checkpoints; max concurrent runs 1. Glue 6.0 if available, or Glue 5.0.
5. Set up crawlers, Athena, manual workflow, event root, S3 delivery, event
   rule, day 2 one-time Scheduler test, SNS, day 3 one-time Scheduler test.
6. Run each SQL statement in Athena individually. If your recorded names
   differ, substitute actual names. Keep the recurring schedule disabled for
   accelerated three logical days. Disable automation after the lab.

## Test data and dates
The example logical dates are 2026-12-22 to 2026-12-24. Real scheduled execution
can happen minutes apart. For a new lab, consistently change start date and all
payloads before ingesting any data. The supplied fixtures contain synthetic
book metadata and are independent of live Google results. Use a **fresh bucket**
for fixture testing, do not replace live Bronze. Upload one books.json at a time
to the matching key under data/bronze/, wait for completion, then upload the next.

## Offline verification
```sh
python tests/check_project.py
```
Checks all Python syntax and JSON parsing, independently calculates expected fixture
counts and mocks Lambda API/S3 for three offsets and duplicate handling.
No AWS calls, real PySpark execution, real SQL execution or emails were performed.
The fixture results are 3, 5, 6 cumulative unique books; live results vary.

## Safety and limitations
Never commit API keys or expose account IDs/emails on video. All IAM templates use
placeholders. Managed policies AWSLambdaBasicExecutionRole and AWSGlueServiceRole
are attached in the console in addition to the custom policies. The Athena S3
policy is only a supplement; a querying identity needs Athena and Glue access
and any governed-data permissions. The first-seen append-only demo does not
implement updates/deletes/CDC or atomic multi-table transactions. Keep runs
sequential; on failure fix and rerun the unfinished batch. Do not modify
completed Bronze objects or checkpoints. Check costs and disable schedules/rules.

## Directory reference
- scripts: three complete source scripts
- iam: role trust and permission policy JSON
- config: job arguments, Lambda env, trigger list
- scheduler: five Lambda payload templates
- eventbridge: two patterns and workflow target
- sql: four files with validation and analysis
- data, expected, tests: deterministic fixture and offline checks
- diagrams, docs: visual and textual learning materials
