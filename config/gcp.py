# Databricks notebook source
from google.cloud import storage
from google.oauth2 import service_account
from pyspark import SparkContext

SECRET_SCOPE = "gcp_scope-flying-delays"
BUCKET_NAME = "flying-delays"


def get_bucket() -> storage.Bucket:
    project_id = dbutils.secrets.get(scope=SECRET_SCOPE, key="project_id")
    private_key = dbutils.secrets.get(scope=SECRET_SCOPE, key="private_key")
    credentials = service_account.Credentials.from_service_account_info(
        {
            "type": "service_account",
            "project_id": project_id,
            "client_email": dbutils.secrets.get(scope=SECRET_SCOPE, key="client_email"),
            "private_key_id": dbutils.secrets.get(
                scope=SECRET_SCOPE, key="private_key_id"
            ),
            "private_key": private_key.replace("\\n", "\n"),
            "token_uri": "https://oauth2.googleapis.com/token",
        }
    )
    client = storage.Client(project=project_id, credentials=credentials)
    return client.bucket(BUCKET_NAME)


def retrieve_data_from_gcs(
    bucket: storage.Bucket, file_name_prefix: str, index_list: list[int]
) -> list[list[str]]:
    output = []
    # For every file in the bucket that starts with prefix
    for blob in bucket.list_blobs(prefix=file_name_prefix):
        # Download the data as a string and iterate through each row of data,
        # separated by \n
        for line in blob.download_as_text().splitlines():
            # For each row of data, turn it into a list
            fields = line.split(",")
            # Only get the columns of the indices we are interested in
            output.append([fields[i] for i in index_list])
    return output


def upload_to_gcs(
    bucket: storage.Bucket, file_name: str, data: str, content_type: str = "text/plain"
) -> str:
    bucket.blob(file_name).upload_from_string(data, content_type=content_type)
    return f"gs://{BUCKET_NAME}/{file_name}"


def set_spark_credentials(sc: SparkContext) -> None:
    hconf = sc._jsc.hadoopConfiguration()
    hconf.set("google.cloud.auth.service.account.enable", "true")
    hconf.set("fs.gs.project.id", dbutils.secrets.get(scope=SECRET_SCOPE, key="project_id"))
    hconf.set(
        "fs.gs.auth.service.account.email",
        dbutils.secrets.get(scope=SECRET_SCOPE, key="client_email"),
    )
    hconf.set(
        "fs.gs.auth.service.account.private.key",
        dbutils.secrets.get(scope=SECRET_SCOPE, key="private_key").replace("\\n", "\n"),
    )
    hconf.set(
        "fs.gs.auth.service.account.private.key.id",
        dbutils.secrets.get(scope=SECRET_SCOPE, key="private_key_id"),
    )
