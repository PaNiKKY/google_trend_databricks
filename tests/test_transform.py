import pytest
from pyspark.sql import SparkSession
from databricks.connect import DatabricksSession
from pyspark.sql.functions import col
from pyspark.sql.types import *
from math import log

# Import the functions to test
from utils.transform import clean_top_terms, clean_top_rising_terms, agg_top_terms, agg_top_rising_terms


@pytest.fixture(scope="session")
def spark():
    """Create a Spark session for testing."""
    # spark = SparkSession.builder.master("local[1]").appName("pytest").getOrCreate()
    spark = DatabricksSession.builder.serverless().getOrCreate()
        
    yield spark
    spark.stop()


@pytest.fixture
def sample_top_terms_df(spark):
    """Sample DataFrame for top terms."""
    data = [
        ("termA", "TH", "Thailand", "north", "N", 1, 100, "2025-10-01", "2025-09-28"),
        ("termA", "TH", "Thailand", "north", "N", 2, 80, "2025-10-02", "2025-09-28"),
        ("termB", "TH", "Thailand", "north", "N", 3, 60, "2025-10-01", "2025-09-28"),
    ]
    schema = [
        "term", "country_code", "country_name", "region_name", "region_code",
        "rank", "score", "refresh_date", "week"
    ]
    return spark.createDataFrame(data, schema=schema)


@pytest.fixture
def sample_top_rising_df(spark):
    """Sample DataFrame for top rising terms."""
    data = [
        ("termA", "TH", "Thailand", "north", "N", 1, 120, 30, "2025-10-01", "2025-09-28"),
        ("termA", "TH", "Thailand", "north", "N", 2, 90, 20, "2025-10-02", "2025-09-28"),
        ("termB", "TH", "Thailand", "north", "N", 3, 60, 10, "2025-10-01", "2025-09-28"),
    ]
    schema = [
        "term", "country_code", "country_name", "region_name", "region_code",
        "rank", "score", "percent_gain", "refresh_date", "week"
    ]
    return spark.createDataFrame(data, schema=schema)


def test_clean_top_terms(spark, sample_top_terms_df):
    cleaned = clean_top_terms(sample_top_terms_df)

    # Check that unwanted columns are dropped
    assert "country_code" not in cleaned.columns
    assert "country_name" not in cleaned.columns

    # Check column data types
    expected_types = {
        "term": StringType,
        "rank": IntegerType,
        "refresh_date": DateType,
        "week": DateType,
        "region_name": StringType,
        "region_code": StringType,
        "score": IntegerType
    }
    for col_name, expected_type in expected_types.items():
        assert isinstance(cleaned.schema[col_name].dataType, expected_type)


def test_clean_top_rising_terms(spark, sample_top_rising_df):
    cleaned = clean_top_rising_terms(sample_top_rising_df)

    # Check that unwanted columns are dropped
    assert "country_code" not in cleaned.columns
    assert "country_name" not in cleaned.columns

    # Check column data types
    expected_types = {
        "term": StringType,
        "rank": IntegerType,
        "refresh_date": DateType,
        "week": DateType,
        "region_code": StringType,
        "region_name": StringType,
        "score": IntegerType,
        "percent_gain": IntegerType,
    }
    for col_name, expected_type in expected_types.items():
        assert isinstance(cleaned.schema[col_name].dataType, expected_type)


def test_agg_top_terms(spark, sample_top_terms_df):
    cleaned = clean_top_terms(sample_top_terms_df)
    agg_df = agg_top_terms(cleaned)

    # Check expected output columns
    expected_cols = {
        "term", "region_code", "longevity_weeks", "avg_score",
        "max_score", "volatility", "best_rank", "last_refresh"
    }
    assert set(agg_df.columns) == expected_cols

    # Verify aggregation results
    result = {r["term"]: r.asDict() for r in agg_df.collect()}
    termA = result["termA"]
    assert termA["best_rank"] == 1
    assert termA["max_score"] == 100


def test_agg_top_rising_terms(spark, sample_top_rising_df):
    cleaned = clean_top_rising_terms(sample_top_rising_df)
    agg_df = agg_top_rising_terms(cleaned)

    # Check expected output columns
    expected_cols = {
        "term", "region_code", "longevity_weeks", "avg_score",
        "max_score", "volatility", "avg_gain", "max_gain",
        "momentum_index", "best_rank", "last_refresh"
    }
    assert set(agg_df.columns) == expected_cols

    # Verify calculation logic
    result = {r["term"]: r.asDict() for r in agg_df.collect()}
    termA = result["termA"]
    assert termA["max_gain"] == 30
    assert round(termA["avg_gain"], 1) == 25.0
    assert termA["best_rank"] == 1
