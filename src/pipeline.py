import dlt
import sys

sys.path.append(spark.conf.get("bundle.sourcePath", "."))
from utils.bg_connection import extract_from_bq

key_path = spark.conf.get("key_path")

@dlt.table(name="google_trend.bronze.raw_trends")
def google_trend_th():
    query = """
        SELECT * 
        FROM `bigquery-public-data.google_trends.international_top_terms` 
        WHERE refresh_date = "2025-09-20" AND country_code = "TH"
    """
    pandas_df = extract_from_bq(query, key_path)
    df = spark.createDataFrame(pandas_df)
    return df

@dlt.table(name="google_trend.bronze.raw_trends_rising")
def google_trend_th():
    query = """
        SELECT * 
        FROM `bigquery-public-data.google_trends.international_top_rising_terms` 
        WHERE refresh_date = "2025-09-20" AND country_code = "TH"
    """
    pandas_df = extract_from_bq(query, key_path)
    df = spark.createDataFrame(pandas_df)
    return df