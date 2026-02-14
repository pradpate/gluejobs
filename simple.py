# AWS Glue 5.0 Job
# Upgraded from Glue 2.0 to Glue 5.0
# - Compatible with Apache Spark 3.5.4 (upgraded from Spark 2.4)
# - Compatible with Python 3.11

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Initialize SparkContext and GlueContext (Glue 5.0 compatible pattern)
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# Python 3.11 compatibility: Sequence moved from collections to collections.abc
# (collections.Sequence was deprecated in Python 3.3 and removed in Python 3.10)
from collections.abc import Sequence

# PySpark SQL types and functions (Spark 3.5 compatible)
from pyspark.sql.types import DecimalType
from pyspark.sql.functions import lit, to_timestamp, col


def is_data_type_sequence(coming_dict):
    return True if isinstance(coming_dict, Sequence) else False


def dataframe_to_dict_list(df):
    return [row.asDict() for row in df.collect()]


books_input_path = (
    "s3://aws-bigdata-blog/generated_synthetic_reviews/data/product_category=Books/"
)
view_name = "books_temp_view"
static_date = "2010-01-01"
books_source_df = (
    spark.read.option("header", "true")
    .option("recursiveFileLookup", "true")
    .option("path", books_input_path)
    .parquet(books_input_path)
)
books_source_df.createOrReplaceTempView(view_name)

# Spark 3.5 compatibility: DATE_ADD requires integer days argument
# (string arguments like "180.8" or "365" are not supported in Spark 3.0+)
books_with_new_review_dates_df = spark.sql(
    f"""
        SELECT 
        {view_name}.*,
            DATE_ADD(to_date(review_date), 181) AS next_review_date,
            CASE 
                WHEN DATE_ADD(to_date(review_date), 365) < to_date('{static_date}') THEN 'Yes' 
                ELSE 'No' 
            END AS Actionable
        FROM {view_name}
    """
)
books_with_new_review_dates_df.createOrReplaceTempView(view_name)

# Spark 3.5 compatible: Using count(*) instead of count(view_name.*)
aggregate_books_by_marketplace_df = spark.sql(
    f"SELECT marketplace, count(*) as total_count, avg(star_rating) as average_star_ratings, avg(helpful_votes) as average_helpful_votes, avg(total_votes) as average_total_votes FROM {view_name} GROUP BY marketplace"
)
aggregate_books_by_marketplace_df.show()
data = dataframe_to_dict_list(aggregate_books_by_marketplace_df)
if is_data_type_sequence(data):
    print("data is valid")
else:
    raise ValueError("Data is invalid")

# DecimalType casting (Spark 3.5 compatible)
aggregated_target_books_df = aggregate_books_by_marketplace_df.withColumn(
    "average_total_votes_decimal", col("average_total_votes").cast(DecimalType(3, -2))
)
aggregated_target_books_df.show()
