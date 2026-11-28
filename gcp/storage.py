from config.settings import (
    gcp_client_email,
    gcp_private_key,
    gcp_private_key_id,
    gcp_project_id,
)
from google.cloud import storage
from google.oauth2 import service_account

BUCKET_NAME = "flying-delays"


def get_bucket() -> storage.Bucket:
    credentials = service_account.Credentials.from_service_account_info(
        {
            "type": "service_account",
            "project_id": gcp_project_id,
            "client_email": gcp_client_email,
            "private_key_id": gcp_private_key_id,
            "private_key": gcp_private_key.replace("\\n", "\n"),
            "token_uri": "https://oauth2.googleapis.com/token",
        }
    )
    client = storage.Client(project=gcp_project_id, credentials=credentials)
    return client.bucket(BUCKET_NAME)


def upload_text(path: str, text: str, content_type: str = "application/json") -> str:
    get_bucket().blob(path).upload_from_string(text, content_type=content_type)
    return f"gs://{BUCKET_NAME}/{path}"
