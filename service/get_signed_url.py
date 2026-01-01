from google.cloud import storage
from google.oauth2 import service_account
import datetime

def generate_signed_url(bucket_name, blob_name):
    key_path = "key.json"  # path to your downloaded key

    credentials = service_account.Credentials.from_service_account_file(key_path)
    client = storage.Client(credentials=credentials)
    # client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    url = blob.generate_signed_url(
        version="v4",
        expiration=datetime.timedelta(minutes=10),
        method="GET",
    )

    print("Generated GET signed URL:")
    return url


if __name__ == "__main__":
    bucket_name = "ai-catalyst-audio"
    blob_name = "p1_20251226_224551.mp3"

    url = generate_signed_url(bucket_name, blob_name)
    print(url)
