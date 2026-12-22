"""Glue Spark job 2: cumulative Gold from completed Silver dates only."""
import sys
import json
import re
from datetime import date

import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F, types as T, Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_NAME"])
gc = GlueContext(SparkContext.getOrCreate())
spark = gc.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(gc)
job.init(args["JOB_NAME"], args)
bucket = args["BUCKET_NAME"]
base = f"s3://{bucket}/"
s3 = boto3.client("s3")

markers = []
for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix="checkpoints/bronze_to_silver/"):
    for entry in page.get("Contents", []):
        key = entry["Key"]
        match = re.fullmatch(
            r"checkpoints/bronze_to_silver/ingestion_date=(\d{4}-\d{2}-\d{2})/done.json",
            key)
        if match:
            day = str(date.fromisoformat(match.group(1)))
            marker = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
            if marker["status"] != "SUCCESS" or marker["ingestion_date"] != day:
                raise ValueError("Invalid checkpoint: " + key)
            markers.append(marker)
markers.sort(key=lambda m: m["ingestion_date"])
if not markers:
    raise ValueError("No completed Silver batches; Gold remains unchanged")


def load(table):
    combined = None
    for m in markers:
        day = m["ingestion_date"]
        uri = f"{base}silver/{table}/ingestion_date={day}/"
        df = spark.read.parquet(uri).withColumn("ingestion_date", F.lit(day))
        expected = m[{"books": "new_books", "book_authors": "book_authors",
                      "book_categories": "book_categories"}[table]]
        if df.count() != expected:
            raise ValueError("Checkpoint count mismatch: " + uri)
        combined = df if combined is None else combined.unionByName(df)
    return combined.cache()


books = load("books")
authors = load("book_authors")
categories = load("book_categories")
if (books.filter("book_id IS NULL OR title IS NULL").count()
        or books.groupBy("book_id").count().filter("count > 1").count()):
    raise ValueError("Invalid books grain")
for child, key in [(authors, "author_name"), (categories, "category")]:
    if (child.filter(F.col(key).isNull()).count()
            or child.groupBy("book_id", key).count().filter("count > 1").count()
            or child.join(books.select("book_id"), "book_id", "left_anti").count()):
        raise ValueError("Invalid child grain: " + key)

overall = books.agg(
    F.count("*").alias("total_books"),
    F.countDistinct("publisher").alias("total_publishers"),
    F.count("average_rating").alias("rated_books"),
    F.round(F.avg("average_rating"), 2).alias("average_book_rating"),
    F.round(F.avg("page_count"), 2).alias("average_page_count"),
    F.coalesce(F.sum("ratings_count"), F.lit(0)).alias("total_ratings_count")
).withColumn("total_authors", F.lit(authors.select("author_name").distinct().count())
             .cast("long")).withColumn(
    "total_categories", F.lit(categories.select("category").distinct().count())
    .cast("long")).withColumn("completed_batches", F.lit(len(markers)).cast("long"))


def group_summary(df, key):
    return df.groupBy(key).agg(
        F.countDistinct("book_id").alias("total_books"),
        F.round(F.avg("average_rating"), 2).alias("average_book_rating"),
        F.coalesce(F.sum("ratings_count"), F.lit(0)).alias("total_ratings_count"))


measures = books.select("book_id", "average_rating", "ratings_count")
author_summary = group_summary(authors.join(measures, "book_id"), "author_name")
category_summary = group_summary(categories.join(measures, "book_id"), "category")
publisher_summary = (books.withColumn("publisher", F.coalesce("publisher", F.lit("Unknown")))
    .groupBy("publisher").agg(
        F.count("*").alias("total_books"),
        F.round(F.avg("average_rating"), 2).alias("average_book_rating"),
        F.round(F.avg("page_count"), 2).alias("average_page_count")))

fields = ["ingestion_date", "input_records", "invalid_records",
          "duplicates_within_batch", "duplicates_against_silver", "new_books",
          "book_authors", "book_categories"]
daily_schema = T.StructType([
    T.StructField(x, T.StringType() if x == "ingestion_date" else T.LongType(),
                  False) for x in fields])
daily = spark.createDataFrame(
    [tuple(m[x] for x in fields) for m in markers], daily_schema)
w = Window.orderBy("ingestion_date").rowsBetween(Window.unboundedPreceding, 0)
daily = (daily.withColumn("total_duplicates", F.col("duplicates_within_batch")
                         + F.col("duplicates_against_silver"))
         .withColumn("cumulative_books", F.sum("new_books").over(w)))

outputs = {"overall_book_summary": overall,
           "author_summary": author_summary, "category_summary": category_summary,
           "publisher_summary": publisher_summary, "daily_ingestion_summary": daily}
for name, df in outputs.items():
    df.coalesce(1).write.mode("overwrite").parquet(base + "gold/" + name + "/")
    print(name, "rows:", df.count())
print("Gold rebuilt from completed batches:", [m["ingestion_date"] for m in markers])
job.commit()
