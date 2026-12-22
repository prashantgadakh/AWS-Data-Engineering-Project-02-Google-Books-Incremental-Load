# 01 | Project introduction and learning outcomes

## From full load to an automated pipeline
In Project 01, we manually extracted one Google Books snapshot, stored JSON in S3, transformed it with Glue, and queried the output with Athena. In Project 02, the same business problem becomes a repeatable daily pipeline. There is no need to run each crawler and job manually after the automation is connected.

The objective is to collect book metadata for three logical ingestion dates, retain the original responses, add previously unseen books to a cleaned analytical model, and regenerate cumulative statistics. The final workflow also sends an email when the Gold crawler succeeds.

| Project 01 | Project 02 |
| --- | --- |
| One-time full load | Three logical daily batches |
| Manual extraction | Lambda + EventBridge Scheduler |
| Single raw snapshot | Date-partitioned, immutable Bronze |
| Full Silver replacement | New book IDs only; date-scoped writes |
| Manual job ordering | Glue Workflow conditional triggers |
| One-time Gold analysis | Cumulative Gold refresh |
| Logs reviewed manually | CloudWatch and SNS success event |

## What you will learn
- REST API requests, pagination, nested JSON and the difference between API search totals and batch record counts.
- S3 object keys, partitions, Parquet, Medallion architecture and least-privilege IAM.
- Lambda scheduling, event-driven orchestration, Spark transformation and duplicate prevention.
- Glue Data Catalog metadata, crawlers, ETL job parameters, checkpoints, Athena SQL and operational validation.
- End-to-end test gates, replay safety, basic notifications and resource cleanup.

## Important scope and implementation note
This handbook reconstructs a complete reference implementation based on the completed recording. The exact historic Lambda and Glue source code was not available in the conversation; the scripts here are internally consistent replacements, not a verbatim archive. The screenshot's job names google_books_incremental_bronze_db and google_books_incremental_silver_db are likely the recorded Job 1 and Job 2 names; confirm by opening their scripts. The guide uses distinct descriptive job names to avoid confusing jobs with catalog databases.

The reference is a beginner-friendly append-only, first-seen-ID pipeline. It does not implement updates, deletes, CDC, an Iceberg MERGE, ACID transactions or guaranteed exactly-once delivery. Google Books search order can change between requests, so pagination demonstrates ingestion and deduplication, not a guaranteed set of newly published books. Think of an ingestion date as the date of the batch, not the publication date.

!note The dates 22, 23 and 24 December 2026 match the example recording. For a fresh live lab, select your own start date and change all three logical payloads consistently before the first batch. Do not reset the start date while continuing the same dataset.

# 02 | Complete architecture and service stack

!image 01_final_architecture.png
The horizontal architecture separates data movement (bottom) from execution order (top). The two ETL jobs appear in both lanes because they are the same processing actions, not four different jobs.

## Two forms of automation
Schedule-driven ingestion: EventBridge Scheduler invokes Lambda at a configured time. Lambda calls Google Books and puts one JSON object in S3 Bronze.

Event-driven transformation: S3 reports object creation to EventBridge. An event pattern matches only the Bronze book response. The EventBridge target notifies the Glue Workflow, whose start trigger launches the Bronze crawler. Each remaining action waits for its predecessor to succeed.

!diagram two
## Technology stack
| Service / tool | Responsibility |
| --- | --- |
| Google Books REST API | External source of book metadata |
| Python + AWS Lambda | API extraction, pagination, raw S3 ingestion |
| Amazon S3 | Bronze, Silver, Gold, checkpoints, scripts, logs and results |
| AWS IAM | Execution-role trust and permissions |
| EventBridge Scheduler | Timed Lambda invocation |
| Amazon EventBridge | Route specific S3 events and Glue success events |
| AWS Glue Crawlers | Infer metadata and discover partitions |
| Glue Data Catalog | Store database, table, schema, locations and partitions |
| AWS Glue ETL + PySpark | Parse, validate, deduplicate, normalize and aggregate |
| AWS Glue Workflow | Coordinate three crawlers and two ETL jobs |
| Amazon Athena + SQL | Query Parquet and business insights |
| Amazon CloudWatch | Logs, metrics and troubleshooting |
| Amazon SNS | Publish final crawler success email |

# 03 | Setup checklist and naming register

## Before the console
1. Use an authorized AWS learning account; check permissions with its administrator. Keep all regional resources in Asia Pacific (Mumbai), ap-south-1.
2. Have access to a Google Cloud project authorized for Books API use. Do not display secrets, tokens, account ID or email address in recordings.
3. Unzip the project folder. Keep the ebook open on a second screen and use the authoritative scripts from scripts/ and JSON from iam/, scheduler/, eventbridge/ and config/.
4. Decide on a unique S3 bucket name. The recording used google-books-incremental-data-lake-12345. The S3 namespace is global, so new learners need their own unique name.
5. In policy and target templates, replace YOUR_BUCKET_NAME and YOUR_ACCOUNT_ID with your actual authorized values; if using another region change all ARNs and regional resources consistently. Never paste placeholders into a live policy.
6. Set an appropriate spending alert/budget with the account administrator and stop schedules when finished. Glue compute, Athena scans, S3, logs and API requests can incur costs. This guide does not assume free usage.

## Resource register
| Resource | Exact reference name |
| --- | --- |
| Region | ap-south-1 |
| Bucket example | google-books-incremental-data-lake-12345 |
| Lambda | google-books-api-extraction |
| Lambda role | GoogleBooksLambdaRole |
| Glue role | AWSGlueServiceRole-GoogleBooks |
| Scheduler role | GoogleBooksSchedulerRole |
| EventBridge to Glue role | GoogleBooksEventBridgeGlueRole |
| Bronze database | google_books_incremental_bronze_db |
| Silver database | google_books_incremental_silver_db |
| Gold database | google_books_incremental_gold_db |
| Bronze crawler | google-books-incremental-bronze-crawler |
| Silver crawler | google-books-incremental-silver-crawler |
| Gold crawler | google-books-incremental-gold-crawler |
| Job 1 | google-books-bronze-to-silver-incremental |
| Job 2 | google-books-silver-to-gold-incremental |
| Scheduler recurring | google-books-daily-extraction |
| Workflow | google-books-incremental-workflow |
| Bronze event rule | google-books-bronze-file-arrival-rule |
| SNS topic | google-books-pipeline-notification |
| Success rule | google-books-pipeline-success-rule |

!note Do not create duplicate resources just to match the names in the handbook. If you continue the recorded project, substitute your existing resource names consistently in the workflow, rules and SQL. In particular the same name may have been used for both a job and a catalog database.

# 04 | Session 1: Create the S3 data lake

## Why S3 and why three layers?
Bronze is the raw data contract. It retains the complete API response before transformation. Silver is structured, cleaned and deduplicated; its three related Parquet datasets support analytical queries. Gold holds compact business-ready aggregations, refreshed from all completed Silver batches. Checkpoints are processing state, not business records.

!diagram lake

## AWS console steps
1. Search for S3 in the top console search bar. Open General purpose buckets > Create bucket.
2. Choose General purpose bucket, AWS Region Asia Pacific (Mumbai), and your unique bucket name. Keep Object Ownership = Bucket owner enforced; ACLs disabled.
3. Keep Block all public access enabled. Versioning is optional for this lab; disabled simplifies cleanup. If enabled, record that removing current objects does not remove old versions. Keep default encryption SSE-S3. Do not add a public bucket policy.
4. Choose Create bucket. Open the bucket > Objects > Create folder. Enter bronze, then silver, then gold, then checkpoints; create scripts, temp, spark-logs, rejected and athena-results.
5. Open bronze and create google_books. Open silver and optionally create books, book_authors and book_categories. Open checkpoints and optionally create bronze_to_silver. Do not manually create daily partitions; the code creates them.
6. Gold subfolders are created by Job 2. You may create the five folders listed below, but S3 folders are prefixes; they do not need pre-creation to store objects.
7. Keep EventBridge bucket notifications off until the manually tested workflow and matching rule are ready. This avoids intermediate job runs while setting up the demonstration.

!code s3://YOUR_BUCKET_NAME/
  bronze/google_books/ingestion_date=YYYY-MM-DD/books.json
  silver/books/ingestion_date=YYYY-MM-DD/*.parquet
  silver/book_authors/ingestion_date=YYYY-MM-DD/*.parquet
  silver/book_categories/ingestion_date=YYYY-MM-DD/*.parquet
  checkpoints/bronze_to_silver/ingestion_date=YYYY-MM-DD/done.json
  rejected/books/ingestion_date=YYYY-MM-DD/*.parquet
  gold/overall_book_summary/*.parquet
  gold/author_summary/*.parquet
  gold/category_summary/*.parquet
  gold/publisher_summary/*.parquet
  gold/daily_ingestion_summary/*.parquet
  scripts/
  temp/
  spark-logs/
  athena-results/
!endcode

## Verification gate 1
The S3 bucket is private, has the selected region and prefixes, and no actual data yet. Record this view for YouTube. Explain that the same lake supports all three days, not three separate buckets.

# 05 | Session 2: Configure Google Books API

## What is an API?
Google Books exposes an HTTPS endpoint. A GET request with a search query returns metadata in JSON. Each response has kind, totalItems and often items, an array of volume objects. volumeInfo contains title, authors, categories and other metadata; saleInfo may contain list price and currency. Optional fields can be missing.

!diagram api

## Google Cloud Console steps
1. Visit https://console.cloud.google.com/ in an authorized Google Cloud project. Select the appropriate project or have the administrator create a learning project.
2. Open APIs & Services > Library. Search for Books API, open it, and select Enable.
3. APIs & Services > Credentials > Create credentials > API key. Save the key privately. Edit the key, select API restrictions > Restrict key > Books API, then Save. Application restrictions depend on the deployment; a Lambda without a fixed egress IP is not compatible with a fixed-IP restriction.
4. Review API quotas and use a small maxResults. Check the enabled API and key in the console. Do not display the key in the video, ebook, a shared URL, screenshots, Git or ZIP.
5. The URL below is the request shape, not a URL containing credentials. The supplied Lambda constructs the URL with the private environment variable and URL-encodes values.

!code GET https://www.googleapis.com/books/v1/volumes
Parameters:
  q=python programming
  startIndex=0
  maxResults=20
  printType=books
  key=YOUR_PRIVATE_API_KEY
!endcode

| Logical batch | startIndex | maxResults |
| --- | --- | --- |
| Day 1 | 0 | 20 |
| Day 2 | 20 | 20 |
| Day 3 | 40 | 20 |

The search API may return fewer than 20 items, including zero, or overlapping IDs. totalItems is the search total, not the length of this batch. Only len(items) measures records extracted. API search is not a change log and metadata does not represent sales transactions.

## Verification gate 2
Books API is enabled, the key is stored privately, and the key is restricted to the intended API. Do not test using public screenshots or pasting the key into shared URLs. For deterministic testing, use the included original synthetic data in data/bronze/ instead of the live API.

# 06 | Session 3: Create Lambda and Glue IAM permissions

## Role versus policy
IAM permissions are checked every time a service reads an object, writes data or calls another service. A trust policy specifies who can assume a role; a permissions policy specifies what the assumed role can do. A role is not a bucket, and creating a bucket does not automatically grant an AWS service access.

!diagram iam

## Policy 1: Lambda writes only Bronze
1. IAM > Policies > Create policy. Choose the JSON editor. Paste iam/02_lambda_s3_policy.json with the actual bucket substituted. Resolve validation errors; select Next.
2. Policy name: GoogleBooksLambdaS3Policy. Description: write raw Google Books responses under bronze/google_books only. Create policy.
3. IAM > Roles > Create role. Trusted entity type AWS service. Use case Lambda. Next.
4. Search/select AWSLambdaBasicExecutionRole (AWS-managed; allows CloudWatch log creation and log writes). Search/select GoogleBooksLambdaS3Policy (custom). If not shown, create the role first and attach it afterward.
5. Role name GoogleBooksLambdaRole. Review trust and permissions, then Create role.
6. Open the role > Trust relationships. It should allow lambda.amazonaws.com to assume it, matching iam/01_lambda_trust.json. Permissions should include both policies.

!file iam/02_lambda_s3_policy.json
## Policy 2: Glue S3 and catalog permissions
1. IAM > Policies > Create policy > JSON. Paste iam/04_glue_s3_policy.json and replace the bucket placeholder. Next; name it GoogleBooksGlueS3Policy; Create.
2. IAM > Roles > Create role > AWS service > Glue use case. Next. Attach AWSGlueServiceRole (managed) and GoogleBooksGlueS3Policy (custom).
3. Name AWSGlueServiceRole-GoogleBooks > Create role. Inspect trust: glue.amazonaws.com. Verify permissions include the two policies.
4. The Glue role lists the bucket, reads raw and completed data, writes the target folders, writes checkpoints and overwrites Silver/Gold when needed. It does not grant write/delete access to Bronze. It is broad within the dedicated lab bucket; finer prefix restrictions and separate crawler/job roles are production improvements.
5. The managed policy handles Glue and supporting logs. If your account uses Lake Formation, KMS, organizational restrictions or other bucket policies, an administrator may need to grant the appropriate separate access; don't disable protections to bypass an access error.

## Role matrix
| Caller | Trust principal | Permission |
| --- | --- | --- |
| Lambda | lambda.amazonaws.com | s3:PutObject to Bronze; logs |
| Glue | glue.amazonaws.com | Catalog, logs and scoped S3 read/write |
| Scheduler | scheduler.amazonaws.com | lambda:InvokeFunction on one function |
| EventBridge arrival rule | events.amazonaws.com | glue:NotifyEvent on one workflow |
| EventBridge success rule | events.amazonaws.com | sns:Publish on one topic |

The last three roles are created later when their targets exist. The notebook's IAM appendix includes every trust/permission JSON. Console users also require their own administrative/deployment permissions (including authorized iam:PassRole), separate from these execution roles. Do not attach AdministratorAccess as a quick fix.

# 07 | Session 4: Build Lambda extraction

## Create the function
1. Open Lambda > Functions > Create function > Author from scratch.
2. Function name google-books-api-extraction. Runtime Python 3.12 (or an available compatible Python 3 runtime). Architecture x86_64. Expand Change default execution role; choose Use an existing role > GoogleBooksLambdaRole. Create function.
3. Code > lambda_function.py. Replace the starter code with scripts/lambda_function.py in the ZIP. Keep the handler name lambda_handler and the file name lambda_function.py. No extra layer is needed: urllib is included in Python and the runtime supplies boto3.
4. Click Deploy. Wait for successful deployment. A saved edit alone does not necessarily deploy the code.
5. Configuration > General configuration > Edit: memory 256 MB, timeout 60 seconds. Save. Runtime settings > Edit if necessary: Handler lambda_function.lambda_handler. Keep VPC unset for this public HTTPS API demo.
6. Configuration > Environment variables > Edit > Add environment variable. Add each of the following. Save. Do not display the key during recording.

| Key | Value |
| --- | --- |
| BUCKET_NAME | Actual bucket; no s3:// or slash |
| GOOGLE_BOOKS_API_KEY | Private API key |
| BOOK_QUERY | python programming |
| MAX_RESULTS | 20 |
| PIPELINE_START_DATE | 2026-12-22 (or chosen Day 1) |

7. Configuration > Permissions: under Execution role, check the actual role used by Lambda. It must have both log and S3 policies. The original error referenced an automatically created role, not necessarily GoogleBooksLambdaRole.
8. The Function overview does not need a Lambda destination for this design. S3 PutObject is in code; S3 event delivery starts the downstream workflow. A Scheduler target may not appear as a conventional Lambda trigger card because Scheduler uses a role to invoke it.

## Lambda code walkthrough
| Code responsibility | Explanation |
| --- | --- |
| logical_date(event) | Converts the scheduled ISO timestamp to IST, with current IST date fallback |
| PIPELINE_START_DATE | Determines which of three pages to request |
| batch * size | Page offsets 0, 20, 40 |
| urlopen and urlencode | HTTP GET with encoded search/key parameters |
| json.loads | Validate response format before storing |
| put_object | Persists original response bytes, not transformed data |
| IfNoneMatch="*" | Refuses overwrite when that daily object already exists |
| print(result) | Logs only key, count, date, status and offset; not the API key |

!note Conditional writes require a current boto3/botocore version that supports IfNoneMatch for PutObject. If an older runtime rejects that parameter, update the SDK/runtime rather than silently allowing overwrites.

## Test Day 1 before automation
1. Lambda > Test > Create new event. Name Day1ManualTest. Choose private event visibility if offered. Paste scheduler/01_day_1.json, or adapt the timestamp to your chosen Day 1. Save; click Test.
!file scheduler/01_day_1.json
2. Execution result should show status INGESTED, key, ingestion_date, start_index 0, records. If the response says ALREADY_EXISTS, the key is already present; do not delete it just to force a new event. If outside the demo window, confirm the start date and payload dates.
3. Open S3 > your bucket > bronze > google_books > ingestion_date=2026-12-22 > books.json. Inspect object size, Last modified, and download/view the JSON privately. Confirm items is an array and the response was not an API error.
4. Lambda > Monitor > View CloudWatch logs. Open latest stream (or CloudWatch > Log groups > /aws/lambda/google-books-api-extraction). Read START, status JSON, END and REPORT. Check duration and error messages. Logs can be delayed.
5. Delete the saved Lambda test event if desired. It removes only the test-event definition, not the Lambda, output object, or CloudWatch logs.

## Verification gate 3
One valid Bronze object exists in the expected date partition. Scheduler and Glue automation are not required for this first manual test. Record the result and the folder; hide credentials.

# 08 | Session 5: EventBridge Scheduler configuration

## Scheduler and EventBridge rules are different
Scheduler invokes a target using a timer. EventBridge rules match events that arrive on an event bus. We need a daily timed invocation for Lambda, and later a separate event-pattern rule for S3 arrivals. Do not create a second scheduling mechanism in Lambda for the same operation.

!diagram scheduler

## Scheduler execution role
1. IAM > Policies > Create policy > JSON; paste iam/06_scheduler_invoke_lambda.json with account ID and exact Lambda function name substituted. Create GoogleBooksSchedulerInvokeLambdaPolicy.
2. IAM > Roles > Create role > Custom trust policy (or EventBridge Scheduler use case if available). Paste iam/05_scheduler_trust.json with account ID and schedule group ARN. This role allows scheduler.amazonaws.com to assume it.
3. Attach GoogleBooksSchedulerInvokeLambdaPolicy. Name GoogleBooksSchedulerRole. Save. Open Trust relationships and verify that aws:SourceArn points to the schedule group, not an individual schedule or EventBridge bus.
4. If the console offers Create new role when creating a schedule, it may create an alternate role automatically. You can use that generated role; inspect permissions and trust. Do not choose the separate EventBridge-to-Glue role.

## Create daily schedule (keep disabled until ready)
1. Open Amazon EventBridge > Scheduler > Schedules > Create schedule.
2. Name google-books-daily-extraction. Schedule group default. Select Recurring schedule. Select Cron-based schedule.
3. Set timezone Asia/Kolkata (sometimes displayed Asia/Calcutta); enter 0 in Minutes, 9 in Hours, * for Day of month, * for Month, ? for Day of week, * for Year. This is cron(0 9 * * ? *) in the selected timezone, daily at 09:00 IST.
4. Flexible time window Off. For an actual live 3-day run, align the start/end dates with your chosen Day 1 and Day 3; ensure the next dates are in the future. For the accelerated tutorial, leave this recurring schedule disabled.
5. Next > Select target: templated AWS Lambda Invoke; function google-books-api-extraction. Payload input is scheduler/04_daily_recurring_payload.json:
!file scheduler/04_daily_recurring_payload.json
6. Next > Settings: Schedule state Disabled during setup; choose the existing GoogleBooksSchedulerRole. For demo, keep retries bounded (for example max event age 300s, retry attempts 1); no optional DLQ configured. Review and create.
7. Open the resulting schedule. Confirm ARN, target function, timezone, state, input and execution role. The target invocation is asynchronous at Scheduler's side; its success metric is not proof of Lambda's or Glue's success.

## Time terminology
A one-time execution time is the actual future clock time that causes an invocation. scheduled_time in the JSON is the logical date you ask the extraction script to process. For the recording, we accelerate the demonstration by scheduling the Day 2 and Day 3 payloads a few minutes apart. They represent separate logical dates, not actual days elapsed.

# 09 | Session 6: Bronze crawler and the Data Catalog

## Why do we crawl raw data?
A Glue crawler discovers schema and storage locations; the Data Catalog stores metadata. It does not copy or clean the file. The Bronze table shows the nested volumes schema before transformation. The ETL script still reads the raw S3 JSON using its explicit schema instead of depending on inference.

!diagram catalog

## Create the Bronze database
1. AWS Glue > Data Catalog > Databases > Add database (or Create database).
2. Name google_books_incremental_bronze_db. Location and description optional; type a description, not a leading space. Leave location unset. Create database.
3. Open the database; initially no tables exist.

## Create the Bronze crawler
1. AWS Glue > Crawlers/Classifiers > Crawlers > Create crawler. Name google-books-incremental-bronze-crawler. Next.
2. Choose data source S3. Is your data already mapped to Glue tables? No. Add data source. Include path s3://YOUR_BUCKET_NAME/bronze/google_books/. Browse if needed. Do not choose the entire bucket.
3. Recrawl behavior: crawl all subfolders; no custom classifier necessary for this JSON sample. Add data source; Next.
4. Choose existing IAM role AWSGlueServiceRole-GoogleBooks; Next.
5. Target database google_books_incremental_bronze_db. Table name prefix blank. Crawler schedule On demand.
6. Advanced options if present: create one schema/table per S3 path as appropriate, Table level = 2 (absolute depth from bucket root, bronze/google_books). Use update catalog behavior; do not configure table deletion on a transient missing prefix. Next, review and Create crawler.
7. Select crawler > Run crawler. Wait for state Ready and Last run Succeeded. Open run history for details.
8. Data Catalog > Databases > google_books_incremental_bronze_db > Tables. Expected google_books. Open table: verify Location, classification JSON, items array/struct, totalitems and partition key ingestion_date. Crawler may lowercase fields or infer types differently across sparse JSON; check stored metadata.
9. If crawler creates one table per date or a name differs, correct include path/table level and review catalog tables before removing unintended metadata. No need to move or delete Bronze files.

## Verification gate 4
A Bronze table points to the raw prefix and exposes metadata. No Athena test is required at this point. Teach the difference: crawler = discovery, catalog = metadata, ETL = processing.

# 10 | Session 7: Incremental Bronze to Silver ETL

## Job 1 logic
The pipeline discovers existing raw books.json files by listing the precise Bronze prefix, extracts the exact dates, reads SUCCESS checkpoint JSON files, and processes only dates with no checkpoint. It is not using Glue job bookmarks. First-seen IDs are retained; later sightings of the same ID are counted but not inserted.

!diagram checkpoint
## Transform nested JSON into an analytical model
1. Apply an explicit Spark schema and read a single multiline JSON response per date.
2. posexplode items to preserve the original item position for deterministic within-batch deduplication.
3. Flatten nested volumeInfo and saleInfo; trim strings; keep missing optional fields as NULL. Check book ID/title and nonnegative numeric ranges. Keep invalid rows in rejected/; do not fabricate missing values.
4. Use row_number over book_id ordered by source position; keep the first valid occurrence. Left anti join against the IDs already in successfully checkpointed Silver partitions.
5. Create books (one row per book ID), book_authors (one row per book ID and author), book_categories (one row per book ID and category). Explode arrays, trim values, remove blank elements and duplicate pairs.
6. Write Parquet to the same date folder for each table in overwrite mode. Do not overwrite the whole Silver layer. Only after data and rejected writes succeed, write the SUCCESS marker.
7. Read only completed dates when checking duplicates and when generating Gold. This makes retries of an unfinished date safe within the lab assumptions.

!diagram model

| Silver dataset | Grain / schema |
| --- | --- |
| books | book_id, title, subtitle, publisher, published_date, page_count, language, average_rating, ratings_count, saleability, list_price, currency_code |
| book_authors | book_id + author_name |
| book_categories | book_id + category |
| All three | ingestion_date from folder partition, not book publication date |

The three datasets use one-to-many relationships. Joining both bridges directly can multiply rows. Aggregate each bridge first for book-level reporting, or use separate summaries.

## Create Job 1 in AWS Glue
1. Open AWS Glue > ETL jobs > Script editor. Choose Spark script job (not Python shell or Ray). Choose Create a new script or upload scripts/bronze_to_silver.py if available.
2. In Script tab, paste the entire scripts/bronze_to_silver.py file, not just the example from a screenshot. Save.
3. Job details: Name google-books-bronze-to-silver-incremental; IAM role AWSGlueServiceRole-GoogleBooks; Type Spark; Glue version 6.0 if available as in the recording, otherwise supported Glue 5.0; Language Python.
4. Worker type G.1X, requested workers 2 for this small lab where supported; Standard execution; auto scaling optional/off; retries 0 while learning; timeout 30 minutes; maximum concurrent runs 1. Use no custom connection/VPC.
5. Under Advanced properties: Script filename default or bronze_to_silver.py; script path inside s3://YOUR_BUCKET_NAME/scripts/ (or approved Glue assets path with appropriate role access). Temporary path s3://YOUR_BUCKET_NAME/temp/. Enable CloudWatch logs/metrics. If Spark UI enabled, log path s3://YOUR_BUCKET_NAME/spark-logs/.
6. Job bookmark Disable. The custom checkpoint tracks processed dates; do not combine with bookmarks for this example.
7. Job parameters > Add new parameter. Key --BUCKET_NAME, Value YOUR_BUCKET_NAME (actual bucket, not URI). --TempDir may already be set by the temporary path, so do not add duplicate keys. Save. Do not leave leading/trailing whitespace.
8. Click Run. Open Runs tab. Wait until Succeeded. Open the run detail and CloudWatch output/error logs.
9. Verify S3 > silver > books, book_authors, book_categories: each contains ingestion_date=Day1 and Parquet part files. Verify rejected/books and checkpoints/bronze_to_silver/ingestion_date=Day1/done.json. The marker must report SUCCESS.
10. Run Job 1 again, without deleting or overwriting Bronze. Log should say Processed dates: [] and list completed dates. No new rows are written. This is the first checkpoint test.

## Checkpoint schema and reconciliation
!code {
  "status": "SUCCESS",
  "ingestion_date": "2026-12-22",
  "source_key": "bronze/google_books/ingestion_date=2026-12-22/books.json",
  "input_records": 5,
  "invalid_records": 1,
  "duplicates_within_batch": 1,
  "duplicates_against_silver": 0,
  "new_books": 3,
  "book_authors": 4,
  "book_categories": 4,
  "processed_at": "<UTC timestamp>"
}
!endcode
These numbers illustrate the synthetic fixture, not the live API run. Input = invalid + within-batch duplicates + previously seen duplicates + new books. Missing optional fields are not automatically invalid.

!note Checkpoint creation is the final write, not a database transaction. A failure before the marker may leave partially written date folders, which are safely overwritten by the next sequential Job 1 attempt. Keep concurrency one; do not manually run Job 1 while a workflow run is in progress. Dates are intended to arrive in chronological order. Do not delete markers or edit completed source files to replay. For a completely fresh lab, use a new isolated bucket.

# 11 | Session 8: Silver crawler and Athena validation

## Register three Silver tables
1. Glue > Databases > Add database > name google_books_incremental_silver_db > Create.
2. Glue > Crawlers > Create crawler > name google-books-incremental-silver-crawler.
3. Add three separate S3 data sources: s3://YOUR_BUCKET_NAME/silver/books/, s3://YOUR_BUCKET_NAME/silver/book_authors/, and s3://YOUR_BUCKET_NAME/silver/book_categories/. Choose data not already mapped to tables. Crawl all subfolders.
4. Existing role AWSGlueServiceRole-GoogleBooks. Output database google_books_incremental_silver_db, prefix blank, schedule On demand. Advanced Table level 2. Review; Create; Run.
5. Inspect run status Succeeded and Data Catalog > database > Tables. Expect books, book_authors and book_categories, classification parquet; each should have ingestion_date partition. Verify table locations and schemas against the model in Chapter 10.
6. If a crawler inferred combined tables or unexpected partition keys, verify data sources individually and table level, rerun. A crawler does not transform records.

## Athena connection and query result location
1. Open Amazon Athena > Query editor (same region). Select workgroup primary or an approved learning workgroup.
2. Query editor > Settings > Manage. If query results use an S3 result location, enter s3://YOUR_BUCKET_NAME/athena-results/ and save. If workgroup-managed results or workgroup-enforced result configuration is in use, view workgroup settings and follow the approved result location. Don't override a governed workgroup.
3. Select Data source AwsDataCatalog; Database google_books_incremental_silver_db. Refresh the table list.
4. Your own querying identity must allow Athena queries in the workgroup, Glue catalog reads and S3 read/write required for source/results (plus additional permissions if governed). The Glue role alone does not grant your interactive Athena permissions. iam/10_athena_data_access_example.json is an optional S3-only supplement, not a complete Athena identity policy.
5. Paste each statement separately from sql/01_catalog_and_silver_validation.sql; Run. View Results and query execution details.

!code SELECT ingestion_date, count(*) AS new_books
FROM google_books_incremental_silver_db.books
GROUP BY ingestion_date
ORDER BY ingestion_date;
!endcode
!code SELECT count(*) AS total_rows,
       count(DISTINCT book_id) AS unique_books
FROM google_books_incremental_silver_db.books;
!endcode

Verify total_rows = unique_books. Run null-required checks, repeated IDs, orphan authors/categories and duplicate pairs. Expect zero offending rows. With Day 1 sample fixtures only, expect 3 unique books, 4 author rows and 4 category rows. Live results vary.

## Verification gate 5
Job 1 Succeeded, checkpoint exists, Silver data exists, crawler discovered the tables, and Athena checks passed. Keep a screenshot of these five checkpoints for the video.

# 12 | Session 9: Silver to Gold ETL

## Why Gold is cumulative
Gold answers business questions efficiently using all fully processed Silver partitions. Only Silver is incremental in this design. Job 2 rebuilds five compact Gold summaries each run, not one Gold folder per date. daily_ingestion_summary preserves the historical batch dates as rows.

!diagram gold

## Gold output definitions
| Gold table | Meaning |
| --- | --- |
| overall_book_summary | One row: book count, publisher count, rated books, mean ratings/pages, total ratings count, author and category counts, completed batches |
| author_summary | One row per author; distinct title count, mean book rating, sum of ratings counts |
| category_summary | One row per category; distinct volume count, mean book rating, ratings count |
| publisher_summary | One row per publisher; count, mean rating and page count; missing publisher grouped as Unknown |
| daily_ingestion_summary | One row per processed date: input, invalid, two duplicate measures, new books, relationship rows, total duplicates, cumulative books |

Average book rating is the unweighted average of available book-average ratings, not a weighted customer satisfaction score. Total ratings count sums per-book counts; a book linked to multiple authors contributes to each relevant author group, so author/category totals must not be summed as overall counts. Google Books metadata is not sales, revenue, actual readership or download transactions.

## Create Job 2
1. Glue > ETL jobs > Script editor > Spark script job > create or upload scripts/silver_to_gold.py. Paste the complete script; Save.
2. Job details name google-books-silver-to-gold-incremental. Same role, supported Glue version, Python, G.1X 2 workers, Standard execution, retry 0, timeout 30 min, maximum concurrent runs 1, no connection/VPC.
3. Set script location s3://YOUR_BUCKET_NAME/scripts/ as appropriate, temporary directory s3://YOUR_BUCKET_NAME/temp/, optional Spark logs s3://YOUR_BUCKET_NAME/spark-logs/. Job bookmark disabled.
4. Advanced properties > Job parameters > Add --BUCKET_NAME = actual bucket name. Save.
5. Run job manually. Inspect Runs > Succeeded and CloudWatch output. It reads SUCCESS markers, validates per-date counts and key relationships, calculates cumulative metrics, and replaces only dedicated Gold summary directories.
6. S3 > gold. Expect five named directories and Parquet files. No date-wise physical folders in Gold by design; query daily_ingestion_summary to see batch progression.
7. If Job 1 has no finished markers, Job 2 fails instead of wiping Gold. If an output write fails part-way, correct the issue and rerun Job 2 once Job 1 is complete. Gold output is not atomic across tables; do not query midway through refresh.

# 13 | Session 10: Gold database, crawler and business SQL

## Register Gold tables
1. Glue > Data Catalog > Databases > Add database: google_books_incremental_gold_db. Ensure exact spelling and no leading spaces. Create.
2. Glue > Crawlers > Create crawler > name google-books-incremental-gold-crawler. Add five S3 data sources under gold: overall_book_summary/, author_summary/, category_summary/, publisher_summary/, daily_ingestion_summary/.
3. Existing IAM role AWSGlueServiceRole-GoogleBooks. Select database google_books_incremental_gold_db; no prefix; On demand; Table level 2. Crawl all subfolders; review and create.
4. Run manually and wait Succeeded. Check table schema and S3 location for each. Gold tables have no date partition by design; daily_ingestion_summary has a string ingestion_date column.
5. Athena > Query editor > AwsDataCatalog > refresh databases > select google_books_incremental_gold_db. Run SHOW TABLES. If SCHEMA_NOT_FOUND, use SHOW DATABASES and check region, catalog, database spelling and leading/trailing whitespace. Confirm crawler output database.

## Business insights queries
Execute sql/02_gold_insights.sql one statement at a time. The book also includes full SQL in the appendix. Save the following as named queries in Athena if desired.
!code SELECT *
FROM google_books_incremental_gold_db.overall_book_summary;
!endcode
!code SELECT author_name, total_books, average_book_rating
FROM google_books_incremental_gold_db.author_summary
ORDER BY total_books DESC, author_name LIMIT 10;
!endcode
!code SELECT ingestion_date, input_records, invalid_records,
       total_duplicates, new_books, cumulative_books
FROM google_books_incremental_gold_db.daily_ingestion_summary
ORDER BY ingestion_date;
!endcode

## Single consolidated executive report
Use sql/03_executive_summary.sql. It joins already aggregated one-row CTEs to produce one overall answer with total books, authors, categories, publishers, rated books, batch count, extracted and rejected records, duplicate records, accepted new books and the top author/category/publisher. Use sql/04_book_level_report.sql for book details with aggregated author and category lists.

!note Before automation, finish every manual test: Day 1 Lambda, Bronze crawler, Job 1, Silver crawler, Athena Silver validation, Job 2, Gold crawler, Athena Gold validation. This isolates errors instead of debugging the entire pipeline at once.

# 14 | Session 11: Glue Workflow manual orchestration

## The problem with manual execution
If we click jobs and crawlers one by one, a user must wait for each previous operation and might accidentally run Job 2 before Job 1. Glue Workflow links the operations in dependency order, tracks run history and starts the next action only after the watched predecessor succeeds.

!diagram workflow

## Create workflow and manual start trigger
1. Open Glue > left navigation Data Integration and ETL; scroll down past Triggers to Workflows. Choose Workflows > Add workflow/Create workflow.
2. Name google-books-incremental-workflow, description Google Books three-day incremental workflow. Maximum concurrent runs 1, where available. Add/Create.
3. Open workflow > Graph or Edit graph. Choose Add trigger. Add new (not Clone existing).
4. Name gb-start-manual; type On demand. Add. Select trigger in graph; choose Add node (job or crawler). Select Crawlers > google-books-incremental-bronze-crawler. Add and Save.
5. Select the Bronze crawler node > Add trigger. Add new. Type Event / Job or crawler event (Glue conditional trigger), trigger logic Start after ALL watched events, watched Bronze crawler status Succeeded. Enable on creation if checkbox visible. Name gb-bronze-crawler-success. Add; select trigger, Add node > Jobs > Job 1.
6. Repeat this action for each row in the following table. Select the predecessor node FIRST, then add its conditional trigger and the downstream action. Keep all triggers enabled. The conditional event type is not the EventBridge event start type.
7. Save graph if prompted. Inspect diagram: one root and no disconnected nodes. Where one watched action exists, ANY and ALL have the same practical result; choose ALL for clear teaching and future multi-dependency checks.

| Trigger name | Type | Watched success | Action |
| --- | --- | --- | --- |
| gb-start-manual | On demand | None | Bronze crawler |
| gb-bronze-crawler-success | Event / Conditional; ALL | Bronze crawler Succeeded | Job 1 |
| gb-bronze-silver-success | Event / Conditional; ALL | Job 1 Succeeded | Silver crawler |
| gb-silver-crawler-success | Event / Conditional; ALL | Silver crawler Succeeded | Job 2 |
| gb-silver-gold-success | Event / Conditional; ALL | Job 2 Succeeded | Gold crawler |

## Run the complete workflow manually
1. Workflow > Actions > Run (or Run workflow). Do not manually click individual jobs while it runs.
2. Open History > latest run > View run details. The graph should progress Bronze crawler > ETL Job 1 > Silver crawler > ETL Job 2 > Gold crawler.
3. Verify all five nodes Succeeded. For the already processed Day 1 batch, Job 1 should report no pending dates; Job 2 still refreshes Gold from Day 1. Athena should show no inflated counts.
4. If any node fails, open its job or crawler run log. Correct the error; after verifying no run remains active, rerun workflow. Do not manually start the downstream job before fixing the predecessor.

## Verification gate 6
Manual workflow has succeeded end-to-end. It proves orchestration before EventBridge is attached, with no second Bronze file needed.

# 15 | Session 12: Convert manual workflow to event-driven start

## Replace only the root
1. In Glue > Workflows > google-books-incremental-workflow, open Graph. Confirm no active run.
2. Select gb-start-manual. Delete/remove this trigger only (do not delete Bronze crawler, conditional triggers, jobs or data). If a dialog lists affected nodes, cancel and check which item is selected.
3. Choose Add trigger > Add new. Name gb-start-eventbridge. Trigger type EventBridge event. Batch size 1, batch window 60 seconds (batch size 1 starts on one matching event). Add.
4. Select that new trigger > Add node > Crawler > google-books-incremental-bronze-crawler; Add/Save. Verify the four existing conditional triggers still connect and are active. The start trigger is not On demand, Schedule, or Job or crawler event.
5. If standalone Glue > Triggers only shows On demand, Schedule, Job or crawler event, that screen does not expose the needed root option. Use Workflows graph. If the option is still missing, an authorized CLI user can create the EVENT trigger with the command below after removing the old root. Replace names with your actual resources.

!code aws glue create-trigger \
  --region ap-south-1 \
  --workflow-name google-books-incremental-workflow \
  --type EVENT \
  --name gb-start-eventbridge \
  --event-batching-condition BatchSize=1,BatchWindow=60 \
  --actions CrawlerName=google-books-incremental-bronze-crawler
!endcode
Do not add another start trigger if one exists. Check the graph after creating it. A batch size of 1 requires no three-file waiting period; each eligible batch can start a run. Glue may reject events when max concurrency is reached; do not schedule runs too close together.

## Enable S3 events
1. S3 > bucket > Properties > Event notifications > Amazon EventBridge > Edit.
2. Send notifications to Amazon EventBridge for all events in this bucket > On > Save changes.
3. Wait approximately 5 minutes for event delivery to take effect. It does not replay existing S3 objects automatically. Do not confuse the setting with a direct S3-to-Lambda notification.

# 16 | Session 13: S3 Bronze arrival EventBridge rule

## Create the EventBridge execution role
1. IAM > Policies > Create policy > JSON > iam/08_eventbridge_glue_policy.json; replace account/region/workflow ARN as needed. Name GoogleBooksEventBridgeGluePolicy; Create.
2. IAM > Roles > Create role > Custom trust policy > iam/07_eventbridge_trust.json (events.amazonaws.com). Attach GoogleBooksEventBridgeGluePolicy. Role name GoogleBooksEventBridgeGlueRole. Create and verify.
3. This role is not Scheduler's role: Scheduler invokes Lambda; this rule calls Glue NotifyEvent.

## Create event pattern rule
1. EventBridge > Rules (under Event buses, not Schedules or Scheduled rules legacy) > Create rule.
2. Name google-books-bronze-file-arrival-rule; event bus default; rule type Rule with an event pattern; Enabled. If the console asks for source, choose AWS events or EventBridge partner events.
3. In event pattern builder select Custom pattern / JSON editor (or switch to advanced pattern). Paste eventbridge/01_bronze_file_arrival_pattern.json. Replace YOUR_BUCKET_NAME with your actual bucket. 
!file eventbridge/01_bronze_file_arrival_pattern.json
4. Pattern matches aws.s3, Object Created, the exact bucket and the Bronze books.json path. The wildcard matches date folders, but excludes Silver, Gold, logs, checkpoints and query output. This avoids feedback loops.
5. Target types AWS service > Select a target Glue workflow (AWS Glue workflow). Choose google-books-incremental-workflow. Execution role Use existing role > GoogleBooksEventBridgeGlueRole. Keep matched event input; default retry policy is okay for learning (bounded retries/DLQ are production improvements).
6. Next > tags optional > Review. Verify pattern, bus, target ARN, role and Enabled status. Create rule.
7. If the Glue workflow target is not shown, create the rule pattern first and use an authorized CLI to attach eventbridge/03_workflow_event_target.json after substituting account ID and role ARN:
!code aws events put-targets --region ap-south-1 \
  --rule google-books-bronze-file-arrival-rule \
  --event-bus-name default \
  --targets file://eventbridge/03_workflow_event_target.json
!endcode
8. Rule detail > Targets and Monitoring. Check exact workflow and rule state. Do not invoke the scheduled rule wizard: here there is no cron expression.
9. Existing Day 1 file will not generate a fresh event simply because the rule was created. A new Day 2 Key is needed.

!diagram events
## Verification gate 7
Scheduler role, Lambda, S3 event delivery, EventBridge rule and Glue workflow root are different mechanisms and all are correctly configured. No manual processing actions should be needed for Day 2.

# 17 | Session 14: Automated Day 2 test

## Create a one-time accelerated test
Day 1 already exists and its checkpoint has been verified. Leave recurring schedule disabled. Do not change Lambda PIPELINE_START_DATE now.
1. EventBridge > Scheduler > Schedules > Create schedule. Name google-books-demo-day2, default group; select One-time schedule.
2. Select the actual date and time a few minutes in the future (current IST clock time, not necessarily December 23). Choose Asia/Kolkata, flexible time window Off. The console's selected time is when the physical invocation will happen; Scheduler has minute-level timing, not immediate second-level precision.
3. Next > AWS Lambda Invoke > google-books-api-extraction. Input scheduler/02_day_2.json. Its scheduled_time is a logical time on Day 2.
!file scheduler/02_day_2.json
4. Next > Enabled, execution role GoogleBooksSchedulerRole, action after completion Delete if available for one-time schedules. Bounded retry (for example 1 retry, 300s age) is enough for demo. Review and create.
5. Wait for the scheduled time, then check Lambda > Monitor > logs. Expect status INGESTED, start_index 20 and Day 2 path. An invocation of Lambda alone does not establish the downstream result.
6. S3 Bronze: a new ingestion_date=2026-12-23 folder with books.json. Day 1 remains unchanged.
7. EventBridge > Rules > bronze arrival rule > Monitoring: look at Invocations, TriggeredRules, FailedInvocations; zero metrics may be absent. Glue > workflow > History: a new run should appear. Open graph and confirm all five nodes Succeeded.
8. S3 > Silver three tables: new Day 2 partitions; checkpoint Day 2 done.json with status SUCCESS. Athena > refresh metadata if needed, then execute SQL counts. Compare against Day 1. Gold overall total should equal total unique accepted Silver books; daily summary has two rows.
9. Wait until the workflow is fully complete before moving to Day 3. If failed, fix and retry deliberately. Do not send another scheduled request for the same date while it is running.

## Why Gold has no Day 2 folder
The Silver path is append-only by logical date. Gold reports the sum across completed partitions, so the existing five summary prefixes are replaced. The daily summary has a date column. This is expected and is not a sign that incremental data was overwritten.

# 18 | Session 15: SNS notifications

## Create an SNS topic and confirmed subscription
1. Open Amazon SNS in Mumbai > Topics > Create topic. Type Standard. Name google-books-pipeline-notification. Display name optional; leave encryption at default lab setting unless your organization requires KMS. Create topic.
2. Topic detail > Create subscription. Protocol Email. Endpoint your authorized email address. Create subscription.
3. Open email confirmation message; click Confirm subscription. In SNS Subscriptions, confirm status Confirmed (not Pending confirmation).
4. Publish a test message from Topic > Publish message. Subject Google Books test; body Notification connection test. Publish and check email/spam. Do not display personal email on video.
5. A topic without a confirmed subscription may accept publishes but cannot deliver to that email recipient.

## Rule: success of final Gold crawler
1. EventBridge > Rules > Create rule. Name google-books-pipeline-success-rule; default bus; enabled; rule with event pattern.
2. AWS events or EventBridge partner events. Custom JSON pattern from eventbridge/02_gold_crawler_success_pattern.json:
!file eventbridge/02_gold_crawler_success_pattern.json
3. The Glue crawler State Change event uses state Succeeded (case-sensitive); a Job State Change uses SUCCEEDED. Choose the exact final crawler name in your workflow.
4. Select target AWS service > SNS topic. Topic google-books-pipeline-notification.
5. Permissions: Use execution role (recommended) > Create default role. The console generates a name like Amazon_EventBridge_Invoke_Sns_894319142. The exact suffix differs per account and rule. On creation, verify in IAM roles that the trust principal is events.amazonaws.com and permission permits sns:Publish on the exact topic (template iam/09_eventbridge_sns_policy.json).
6. If default role is generated, do not create a second one or search for it before you save the rule. If you select Use another role, use an existing role with the same trust and SNS Publish permission, never the Lambda/Glue/Scheduler role.
7. Target input: Matched event is the simplest and includes crawlerName, state and event metadata. Optionally select constant JSON and enter a valid JSON string: "Google Books Gold crawler succeeded. Verify workflow history and Athena." Review > Create rule.
8. Open rule Targets and verify topic and role. Wait for Day 3 to prove automatic notification.

!diagram notification
!note This is a final-crawler success alert, not proof of every possible pipeline guarantee. A manually run Gold crawler can also produce it, and AWS service events are best-effort. Always correlate the notification with the specific workflow run and SQL checks. A production pipeline should also alert on failures and missing expected runs.

# 19 | Session 16: Day 3 test and final verification

## Accelerated three-day demonstration
1. Confirm Day 2 workflow finished. Confirm SNS subscription is confirmed and success rule enabled.
2. EventBridge Scheduler > Schedules > Create schedule > google-books-demo-day3. One-time schedule on actual future clock time a few minutes ahead, Asia/Kolkata, flexible window Off. Target Lambda google-books-api-extraction. Paste scheduler/03_day_3.json:
!file scheduler/03_day_3.json
3. Enable schedule, use GoogleBooksSchedulerRole, auto-delete after completion if available, review > Create. Wait for invocation.
4. Lambda logs: record INGESTED, Day 3 path, start_index 40. S3 > Bronze: three expected date folders; verify unique objects and nonzero size.
5. Workflow History: open Day 3 run; all five nodes must succeed. Job 1 logs the Day 3 marker counts; Job 2 says it rebuilt from the three completed dates; review the CloudWatch error streams if any.
6. Silver: all three dataset roots have corresponding date prefixes; Athena row totals are unique by book ID. A day can legitimately have zero new books (all IDs repeated); daily summary still has that date.
7. Checkpoints: three done.json files, exactly one per completed date. Check input = invalid + duplicate counts + new books.
8. Gold: latest cumulative snapshot and daily summary with three rows. Execute all SQL validation. Check overall total equals sum of daily new_books and actual Silver count.
9. Check email. Correlate the SNS event time and crawler name with the completed workflow. A missing email is not necessarily ETL failure: check subscription, rule matching, invocation failures and SNS delivery.
10. Ensure the recurring schedule is disabled after this accelerated demo. Remove unused one-time schedules if not auto-deleted.

## Expected sample data test (offline or optional fresh lab)
The ZIP contains three original synthetic responses that model duplicates and rejected rows. Use a fresh isolated bucket for this separate test, not the live three-day recording bucket. You may manually upload the supplied books.json to its matching date prefix one at a time; wait for workflow completion after each upload. In a fresh setup, prove Day 1 manually before enabling the event rule. Never copy sample JSON over the existing real data.

| Date | Input | Invalid | Within | Seen prior | New | Cumulative |
| --- | --- | --- | --- | --- | --- | --- |
| 2026-12-22 | 5 | 1 | 1 | 0 | 3 | 3 |
| 2026-12-23 | 3 | 0 | 0 | 1 | 2 | 5 |
| 2026-12-24 | 3 | 0 | 0 | 2 | 1 | 6 |
| Total | 11 | 1 | 1 | 3 | 6 | 6 |

!diagram results
Final fixture results: 6 unique books, 7 book-author relationships, 8 book-category relationships, 3 distinct authors, 3 distinct categories, 1 publisher, 30 total ratings count. Real API results are not guaranteed to match these numbers. expected/fixture_results.json contains exact expected demo metrics.

## End-to-end acceptance checklist
| Check | Pass condition |
| --- | --- |
| Scheduler | Target and role correct; scheduled time reached |
| Lambda | INGESTED, correct date and offset, no errors |
| Bronze | 3 logical dates, 1 books.json each |
| EventBridge | Matching arrivals invoke correct workflow |
| Workflow | All 5 nodes Succeeded for each automated batch |
| Silver | Unique IDs, valid foreign keys, date partitions |
| Checkpoint | SUCCESS for each completed date; counts reconcile |
| Gold | 5 tables; daily summary has 3 rows |
| Athena | All validations pass; overall = Silver count |
| SNS | Confirmed email receives matched Gold-crawler event |
| Replay | Re-running Job 1 does not add completed dates again |

# 20 | Session 17: Monitoring and troubleshooting

## Where to check every service
| Service | Console location / what to inspect |
| --- | --- |
| Scheduler | EventBridge > Scheduler > Schedules > target, state, Monitor metrics |
| Lambda | Function > Monitor > View CloudWatch logs; /aws/lambda/google-books-api-extraction |
| S3 | Bronze raw keys, Silver partition files, checkpoints JSON, Gold objects |
| EventBridge | Default bus > Rules > rule > Monitoring and Targets |
| Glue Workflow | Workflows > workflow > History > selected run graph |
| Glue crawler | Crawlers > run history; crawler success and catalog changes |
| Glue ETL | ETL jobs > job > Runs > selected run; output/error logs; Glue log group links |
| Athena | Query editor > Recent queries > Status and execution details |
| SNS | Topic subscription confirmed; CloudWatch metrics and inbox |

## Error 1: Lambda AccessDenied when calling PutObject
Example recording error said the assumed role did not allow s3:PutObject on the Bronze books.json key.
1. Lambda > Configuration > Permissions > click actual execution role. Do not assume it is the custom role you intended.
2. IAM > role > Permissions > verify GoogleBooksLambdaS3Policy. Open JSON and confirm resource includes arn:aws:s3:::YOUR_BUCKET_NAME/bronze/google_books/* with exact bucket spelling (the recording used suffix 12345, not 1234).
3. If wrong, attach the correct scoped policy to the actual role or change Lambda's execution role to the intended one. Confirm trust lambda.amazonaws.com, allow time for propagation, retest. Do not use full admin permissions or make the bucket public.

## Error 2: GlueArgumentError: required --BUCKET_NAME
1. Open actual failing job > Job details > Advanced properties > Job parameters.
2. Add exact key --BUCKET_NAME, with two hyphens and underscore; value is only the bucket name, not s3://.
3. Save; Run again. Both jobs require this parameter. getResolvedOptions references BUCKET_NAME without hyphens.

## Error 3: Scheduler cannot assume execution role
Check IAM trust is scheduler.amazonaws.com and SourceAccount plus schedule-group/default ARN match the actual account and group. Permission is lambda:InvokeFunction to the exact function ARN. Do not select GoogleBooksEventBridgeGlueRole (it trusts events.amazonaws.com). If using a console-generated role, inspect its trust and policy.

## Error 4: Trigger not shown in Lambda diagram
A Scheduler schedule can be configured outside Lambda; the absence of a diagram connector by itself does not prove a failure. Check schedule target, role, payload, enabled state, timezone and invoke logs. Do not add a duplicate scheduled rule. Lambda destination is optional and not part of this project.

## Error 5: SCHEMA_NOT_FOUND or TABLE_NOT_FOUND
Check region, Athena data source AwsDataCatalog, database name (including no leading space), crawler target and table names. SHOW DATABASES and SHOW TABLES. Run the correct crawler after data exists, refresh Athena. If your recorded names differ, adjust SQL. Do not delete a database containing other projects.

## Error 6: Spark PATH_NOT_FOUND
Copy the S3 URI directly from the correct object or prefix. Check bucket and case, no whitespace around slashes, exact ingestion_date, and books.json. In Job 2 inspect the marker and all three Silver folders. Folder markers alone are not Parquet data. If partial files are present with no marker, rerun Job 1 sequentially; do not create a fake success marker.

## Error 7: Rule enabled but workflow did not start
Check S3 Properties EventBridge On (wait around 5 minutes), object-created event is new, pattern bucket/path exact, rule default bus, workflow target and role glue:NotifyEvent, event root type EVENT with batch size 1, no active overlapping run. Review EventBridge FailedInvocations and Glue history. Re-running Lambda for an already existing day returns ALREADY_EXISTS and emits no new PutObject event. For recovery use an authorized workflow Run action if supported, or manually run the five steps in order after fixing the issue; do not overwrite Bronze just to force an event.

## Error 8: Gold has no day folders or counts look wrong
Expected: Gold has a cumulative snapshot, not physical date partitions. Check daily_ingestion_summary and sum(new_books). Check date presence in checkpoint list. Use SELECT count(*) vs count(DISTINCT book_id); don't join both child tables unaggregated. If crawler hasn't registered latest files, rerun only after ETL completes.

## Error 9: SNS email missing
Check subscription confirmed; publish a manual test; ensure success rule matches crawlerName and state Succeeded and topic target, execution role trust and sns:Publish. Check event metrics and email spam. The SNS role suffix is generated at rule creation; no need to create multiple default roles.

## Error 10: Google Books API error, quota or empty results
Check Books API enabled and key restrictions, authorized quota usage, query and maxResults. Inspect HTTP status without exposing key. 403/429 can reflect key restrictions/quota; retry only after the cause is addressed. No item count is guaranteed. If no new books yet, the job can still create a completed zero-new batch. Invalid JSON fails before writing.

## Recovery boundaries
This implementation favors understandable batch checkpoints over a transactional table format. Never manually delete a marker while keeping its Silver data. An unfinished marker-free partition can be retried; a completed immutable date is intentionally skipped. An older late-arriving batch uses first-seen processing order, so the chronological cumulative chart should be interpreted as accepted counts by logical date, not a full historical snapshot. In production use transactional writes, stronger run locks, data quality rules, versioned manifests, failure notifications and durable retry/reconciliation.

# 21 | Session 18: Close the project safely

## What to show in your final YouTube conclusion
- Start with the final architecture: timed ingestion, date partitions, event-driven workflow, cumulative analytics and notifications.
- Show S3 Bronze three date folders; show Silver partitions and checkpoint JSON; show the five Gold datasets.
- Show the Glue Workflow history and five succeeded nodes, then Athena daily summary and the single executive report.
- Explain what you learned: raw vs cleaned vs business-ready data, IAM, job parameters, idempotence, metadata, orchestration and event routing.
- Open the SNS success message with personal details hidden. Summarize the difference from Project 01: a manual full load became automated incremental batch processing.

Suggested closing narration: "In this project we automated Google Books data ingestion, processed only new book IDs, orchestrated crawlers and PySpark jobs using an event-driven workflow, and produced cumulative insights in Athena with an SNS success notification."

## Stop recurring costs safely
1. EventBridge Scheduler > disable google-books-daily-extraction; delete completed temporary demo schedules if still present.
2. EventBridge > Rules > disable bronze-arrival and success-notification rules. Verify no workflow is running. If retaining the project, disabling automation is sufficient for now; storage and logs still incur charges.
3. Preserve ZIP, relevant screenshots and authorized S3 data before destructive actions. For teardown, delete only resources belonging to this exact lab: rule targets/rules, SNS subscription/topic, workflow/triggers, Glue jobs/crawlers, catalog tables/databases, Lambda function and finally IAM policies/roles no longer used.
4. Turn off EventBridge S3 delivery only if no other workloads depend on the bucket setting. Empty only a dedicated lab bucket when authorized. If versioning enabled, old versions and delete markers require separate removal. Then delete bucket if desired.
5. CloudWatch > Log groups: set retention (for example 7 days for lab) or delete only dedicated project log groups with permission. Check any Glue assets bucket created by the console; do not delete shared resources.
6. In Google Cloud, restrict/revoke an unused API key after recording if authorized. Review AWS Billing and active resources with administrator. No assumption of zero charges.

# 22 | Source package and reproducibility

## File map
| Folder | Purpose |
| --- | --- |
| scripts/ | Lambda function plus both complete PySpark ETL scripts |
| iam/ | Trust policies, service permissions, optional Athena S3-access supplement |
| config/ | Lambda environment, Glue job parameters, trigger register |
| scheduler/ | Empty manual event, explicit Day 1/2/3 payloads, recurring context payload |
| eventbridge/ | Bronze arrival pattern, Gold success pattern, CLI workflow target |
| sql/ | Catalog/Silver checks, Gold queries, consolidated report, book-level report |
| data/ | Three original synthetic raw JSON responses |
| expected/ | Exact fixture results and offline test log |
| tests/ | Offline syntax/JSON, mock Lambda and fixture reference checks |
| diagrams/ | Architecture and supporting diagrams |
| docs/ | Editable handbook content |

## Verification and limitations
The package includes Python source syntax, JSON templates, mock Lambda tests for all three offsets, conditional overwrite handling and outside-window behavior, and a deterministic reference fixture calculation. The tests run locally with Python standard library only. They do NOT run the actual Spark jobs, connect to AWS, run Athena SQL, verify account permissions or test real email delivery. The live project was reported successful by the presenter; the reconstructed scripts must be tested in an authorized fresh lab before relying on them or updating a recording.
 
Run offline checks from the extracted project root:
!code python tests/check_project.py
!endcode
The optional synthetic data is made up for teaching, not copied book content. Keep your private Google API key and account details out of the source folder. The code appendix is included for teaching and reference; paste files from the ZIP into the console to avoid copying line wraps, page headers or watermarks.

## Official technical references
- Google Books API, volumes list: https://developers.google.com/books/docs/v1/reference/volumes/list
- AWS S3 conditional object writes: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
- Glue workflow overview: https://docs.aws.amazon.com/glue/latest/dg/workflows_overview.html
- Glue EventBridge start trigger: https://docs.aws.amazon.com/glue/latest/dg/starting-workflow-eventbridge.html
- S3 EventBridge integration: https://docs.aws.amazon.com/AmazonS3/latest/userguide/enable-event-notifications-eventbridge.html
- Scheduler context attributes: https://docs.aws.amazon.com/scheduler/latest/UserGuide/managing-schedule-context-attributes.html
- Glue table-level configuration: https://docs.aws.amazon.com/glue/latest/dg/crawler-table-level.html
- Glue job parameters: https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-crawler-pyspark-extensions-get-resolved-options.html
- Athena query result locations: https://docs.aws.amazon.com/athena/latest/ug/querying-finding-output-files.html
- Glue state-change events: https://docs.aws.amazon.com/glue/latest/dg/automating-awsglue-with-cloudwatch-events.html
- EventBridge target IAM policies: https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-use-resource-based.html

