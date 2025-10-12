from pyspark.sql.functions import *
from pyspark.sql.types import IntegerType, DoubleType, StringType, DateType

def clean_top_terms(df):
    return (
        df.withColumn("term", col("term").cast(StringType()))
          .withColumn("rank", col("rank").cast(IntegerType()))
          .withColumn("refresh_date", col("refresh_date").cast(DateType()))
          .withColumn("week", col("week").cast(DateType()))        
          .withColumn("region_name", col("region_name").cast(StringType()))
          .withColumn("region_code", col("region_code").cast(StringType()))
          .withColumn("score", col("score").cast(IntegerType()))
          .drop("country_code", "country_name")
    )

def clean_top_rising_terms(df):
    return (
        df.withColumn("term", col("term").cast(StringType()))
          .withColumn("rank", col("rank").cast(IntegerType()))
          .withColumn("refresh_date", col("refresh_date").cast(DateType()))
          .withColumn("week", col("week").cast(DateType()))
          .withColumn("region_code", col("region_code").cast(StringType()))
          .withColumn("region_name", col("region_name").cast(StringType()))
          .withColumn("score", col("score").cast(IntegerType()))
          .withColumn("percent_gain", col("percent_gain").cast(IntegerType()))
          .drop("country_code", "country_name")
    )

def agg_top_terms(df):
    return (
        df.groupBy("term", "region_code")
            .agg(
                countDistinct("week").alias("longevity_weeks"),
                avg("score").alias("avg_score"),
                max("score").alias("max_score"),
                stddev("score").alias("volatility"),
                min("rank").alias("best_rank"),
                max("refresh_date").alias("last_refresh")
            )
    )

def agg_top_rising_terms(df):
    return (
        df.groupBy("term", "region_code")
        .agg(
            countDistinct("week").alias("longevity_weeks"),
            avg("score").alias("avg_score"),
            max("score").alias("max_score"),
            stddev("score").alias("volatility"),
            avg("percent_gain").alias("avg_gain"),
            max("percent_gain").alias("max_gain"),
            (avg("percent_gain") * log(countDistinct("week"))).alias("momentum_index"),
            min("rank").alias("best_rank"),
            max("refresh_date").alias("last_refresh")
        )
    )
