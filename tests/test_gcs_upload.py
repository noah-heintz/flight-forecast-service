
from google.cloud import storage
from pathlib import Path

PROJECT_ID = "flight-forecast-service-2026"
BUCKET_NAME = "flight-forecast-service-data-2026"

# Initialize client
client = storage.Client(project=PROJECT_ID)
bucket = client.bucket(BUCKET_NAME)

# Local file and destination object
local_file = Path("gcs_test.txt")
blob_name = "test/gcs_test.txt"

# Upload
blob = bucket.blob(blob_name)
blob.upload_from_filename(str(local_file))

print(f"Uploaded: {blob_name}")

# Download to a separate local file
download_path = Path("gcs_test_downloaded.txt")
blob.download_to_filename(str(download_path))

print(f"Downloaded: {download_path}")

# Verify contents
original = local_file.read_text()
downloaded = download_path.read_text()

assert original == downloaded

print("Upload/download verification successful!")
