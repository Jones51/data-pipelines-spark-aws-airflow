import argparse
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

parser = argparse.ArgumentParser(description='Most popular listings parameters')
parser.add_argument('--listings', help='Path to the listings dataset')
parser.add_argument('--reviews', help='Path to the reviews dataset')
parser.add_argument('--output', help='Directory to save the output')
args, _ = parser.parse_known_args()   # (1) ignora os argumentos extras que o Glue injeta

spark = SparkSession.builder \
    .appName("Most popular listings") \
    .getOrCreate()

csv_opts = dict(header=True, inferSchema=True, sep=",", quote='"',
                escape='"', multiLine=True, mode="PERMISSIVE")

listings = spark.read.csv(args.listings, **csv_opts)
reviews = spark.read.csv(args.reviews, **csv_opts)

listings_reviews = listings.join(
    reviews, listings.id == reviews.listing_id, how='inner'
)

reviews_per_listing = listings_reviews \
    .groupBy(listings.id, listings.name) \
    .agg(F.count(reviews.id).alias('num_reviews')) \
    .orderBy('num_reviews', ascending=False)

reviews_per_listing \
    .write \
    .mode("overwrite") \
    .csv(args.output, header=True)   # (2) overwrite: permite rodar o job de novo sem erro