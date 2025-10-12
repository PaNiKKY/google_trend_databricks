import dlt
import sys

sys.path.append(spark.conf.get("bundle.sourcePath", "."))
from utils.transform import clean_top_terms, clean_top_rising_terms, agg_top_terms, agg_top_rising_terms

bronze_schema = spark.conf.get("bronze_schema")
silver_schema = spark.conf.get("silver_schema")
gold_schema = spark.conf.get("gold_schema")

@dlt.table(
    name = f"{silver_schema}.cleaned_top_terms"
)
def clean_top_term():
    df = spark.readStream.table(f"{bronze_schema}.top_terms")
    df_clean = clean_top_terms(df)
    return df_clean


@dlt.table(
    name = f"{silver_schema}.cleaned_top_rising_terms"
)
def clean_top_rising_term():
    df = spark.readStream.table(f"{bronze_schema}.top_rising_terms")
    df_clean = clean_top_rising_terms(df)
    return df_clean

@dlt.table(
    name = f"{gold_schema}.agg_top_terms"
)
def transform_top_term():
    df = spark.read.table(f"{silver_schema}.cleaned_top_terms")
    df_agg = agg_top_terms(df)
    return df_agg

@dlt.table(
    name = f"{gold_schema}.agg_top_rising_terms"
)
def transform_top_rising_term():
    df = spark.read.table(f"{silver_schema}.cleaned_top_rising_terms")
    df_agg = agg_top_rising_terms(df)
    return df_agg
