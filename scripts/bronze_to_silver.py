"""Glue Spark job 1: process uncheckpointed dates, first-seen book IDs."""
import sys
import json
import re
from datetime import date, datetime, timezone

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
checkpoint_root = "checkpoints/bronze_to_silver/"


def keys(prefix):
    for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield obj["Key"]


def marker_path(day):
    return checkpoint_root + f"ingestion_date={day}/done.json"


def markers():
    done = {}
    for key in keys(checkpoint_root):
        m = re.fullmatch(
            r"checkpoints/bronze_to_silver/ingestion_date=(\d{4}-\d{2}-\d{2})/done.json",
            key)
        if m:
            day = str(date.fromisoformat(m.group(1)))
            obj = s3.get_object(Bucket=bucket, Key=key)
            item = json.loads(obj["Body"].read())
            if item["status"] != "SUCCESS" or item["ingestion_date"] != day:
                raise ValueError("Invalid checkpoint: " + key)
            done[day] = item
    return done


def path(table, day):
    return f"{base}silver/{table}/ingestion_date={day}/"


def struct(**fields):
    return T.StructType([T.StructField(k, v, True) for k, v in fields.items()])


S, I, D = T.StringType(), T.IntegerType(), T.DoubleType()
volume = struct(
    id=S,
    volumeInfo=struct(
        title=S, subtitle=S, publisher=S, publishedDate=S, pageCount=I,
        language=S, averageRating=D, ratingsCount=I,
        authors=T.ArrayType(S), categories=T.ArrayType(S)),
    saleInfo=struct(saleability=S, listPrice=struct(amount=D, currencyCode=S)))
schema = struct(kind=S, totalItems=T.LongType(), items=T.ArrayType(volume))


def clean(col):
    x = F.trim(F.col(col))
    return F.when(F.length(x) > 0, x)


def children(df, array_col, name):
    return (df.select("book_id", F.explode(array_col).alias(name))
            .withColumn(name, clean(name))
            .filter(F.col(name).isNotNull()).dropDuplicates())


def process(day, key, done):
    raw = (spark.read.schema(schema).option("multiLine", "true")
           .option("mode", "FAILFAST").json(base + key))
    if raw.count() != 1 or raw.filter(F.col("totalItems").isNull()).count():
        raise ValueError("Expected a single Books API response: " + key)
    flat = raw.select(F.posexplode("items").alias("pos", "v")).select(
        "pos", clean("v.id").alias("book_id"),
        clean("v.volumeInfo.title").alias("title"),
        clean("v.volumeInfo.subtitle").alias("subtitle"),
        clean("v.volumeInfo.publisher").alias("publisher"),
        clean("v.volumeInfo.publishedDate").alias("published_date"),
        F.col("v.volumeInfo.pageCount").alias("page_count"),
        clean("v.volumeInfo.language").alias("language"),
        F.col("v.volumeInfo.averageRating").alias("average_rating"),
        F.col("v.volumeInfo.ratingsCount").alias("ratings_count"),
        clean("v.saleInfo.saleability").alias("saleability"),
        F.col("v.saleInfo.listPrice.amount").alias("list_price"),
        clean("v.saleInfo.listPrice.currencyCode").alias("currency_code"),
        F.col("v.volumeInfo.authors").alias("authors"),
        F.col("v.volumeInfo.categories").alias("categories")).cache()

    input_count = flat.count()
    bad = (F.col("book_id").isNull() | F.col("title").isNull()
           | F.coalesce(F.col("page_count") < 0, F.lit(False))
           | F.coalesce(F.col("ratings_count") < 0, F.lit(False))
           | F.coalesce(~F.col("average_rating").between(0, 5), F.lit(False))
           | F.coalesce(F.col("list_price") < 0, F.lit(False)))
    invalid = flat.filter(bad).withColumn("reject_reason", F.lit("INVALID"))
    invalid_count = invalid.count()
    valid = flat.filter(~bad)
    order = Window.partitionBy("book_id").orderBy("pos")
    unique = (valid.withColumn("_rn", F.row_number().over(order))
              .filter("_rn = 1").drop("_rn", "pos").cache())
    within = input_count - invalid_count - unique.count()

    if done:
        old = spark.read.parquet(*[path("books", d) for d in sorted(done)])
        existing = old.select("book_id").distinct()
        fresh = unique.join(existing, "book_id", "left_anti").cache()
    else:
        fresh = unique.cache()
    new_count = fresh.count()
    against = unique.count() - new_count
    assert input_count == invalid_count + within + against + new_count

    books = fresh.drop("authors", "categories")
    authors = children(fresh, "authors", "author_name").cache()
    categories = children(fresh, "categories", "category").cache()
    author_count, category_count = authors.count(), categories.count()

    # Overwrite only this unfinished date; earlier completed dates are untouched.
    for table, df in [("books", books), ("book_authors", authors),
                      ("book_categories", categories)]:
        df.coalesce(1).write.mode("overwrite").parquet(path(table, day))
    invalid.coalesce(1).write.mode("overwrite").parquet(
        base + f"rejected/books/ingestion_date={day}/")

    # Publish completion only after ALL data writes succeed.
    marker = dict(
        status="SUCCESS", ingestion_date=day, source_key=key,
        input_records=input_count, invalid_records=invalid_count,
        duplicates_within_batch=within, duplicates_against_silver=against,
        new_books=new_count, book_authors=author_count,
        book_categories=category_count,
        processed_at=datetime.now(timezone.utc).isoformat())
    s3.put_object(Bucket=bucket, Key=marker_path(day),
                  Body=json.dumps(marker, indent=2).encode(),
                  ContentType="application/json")
    done[day] = marker
    print(json.dumps(marker))
    for df in (flat, unique, fresh, authors, categories):
        df.unpersist()


done = markers()
pending = []
for key in keys("bronze/google_books/"):
    match = re.fullmatch(
        r"bronze/google_books/ingestion_date=(\d{4}-\d{2}-\d{2})/books.json",
        key)
    if match:
        day = str(date.fromisoformat(match.group(1)))
        if day not in done:
            pending.append((day, key))
for day, key in sorted(pending):
    process(day, key, done)
print("Processed dates:", [d for d, _ in sorted(pending)])
print("Completed dates:", sorted(done))
job.commit()
