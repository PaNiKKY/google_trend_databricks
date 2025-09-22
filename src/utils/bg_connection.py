from databricks.sdk.runtime import spark
from pyspark.sql import DataFrame
from pyspark.sql.functions import *
from google.cloud import bigquery
from google.oauth2 import service_account


def set_bq_client(key_path):
    credentials = service_account.Credentials.from_service_account_file(
        key_path,
        scopes=["https://www.googleapis.com/auth/cloud-platform"],
    )
    bq_client = bigquery.Client(credentials=credentials)
    return bq_client

def extract_from_bq(query, key_path) -> DataFrame:
    credentials = service_account.Credentials.from_service_account_file(
        key_path,
        scopes=["https://www.googleapis.com/auth/cloud-platform"],
    )
    bq_client = set_bq_client(key_path)


    query_job = bq_client.query_and_wait(query)
    results_list = []
    for row in query_job:
        results_list.append(dict(row))
    # df = query_job.to_dataframe()
    return results_list
