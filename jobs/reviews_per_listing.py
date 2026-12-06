"""AWS Glue Spark job: number of reviews per listing.

Reads the monthly Inside Airbnb listings and reviews snapshots from S3, joins
them and writes the review count per listing back to S3, partitioned by month.
Job arguments: see aws/glue/job-args.example.json.
"""

import argparse

import pyspark.sql.functions as F
from pyspark.sql import SparkSession

parser = argparse.ArgumentParser(description="Reviews per listing")
parser.add_argument("--listings", help="Path to the listings dataset")
parser.add_argument("--reviews", help="Path to the reviews dataset")
parser.add_argument("--output", help="Directory to save the output")
args, _ = parser.parse_known_args()  # Glue injects extra arguments (--JOB_NAME, ...)

spark = SparkSession.builder.appName("Reviews per listing").getOrCreate()

csv_opts = dict(
    header=True,
    inferSchema=True,
    sep=",",
    quote='"',
    escape='"',
    multiLine=True,
    mode="PERMISSIVE",
)

listings = spark.read.csv(args.listings, **csv_opts)
reviews = spark.read.csv(args.reviews, **csv_opts)

listings_reviews = listings.join(reviews, listings.id == reviews.listing_id, how="inner")

reviews_per_listing = (
    listings_reviews.groupBy(listings.id, listings.name)
    .agg(F.count(reviews.id).alias("num_reviews"))
    .orderBy("num_reviews", ascending=False)
)

# overwrite keeps the job idempotent: re-running a month replaces its partition
reviews_per_listing.write.mode("overwrite").csv(args.output, header=True)
