from pathlib import Path
from google.cloud import storage

PROJECT_ID = "flight-forecast-service-2026"
BUCKET_NAME = "flight-forecast-service-data-2026"

client = storage.Client(project=PROJECT_ID)
bucket = client.bucket(BUCKET_NAME)

# Replace with the actual filename you selected.
local_file = Path("data/archive/OCT2025.csv")

blob_name = f"incoming/{local_file.name}"
blob = bucket.blob(blob_name)

blob.upload_from_filename(str(local_file))

print(f"Uploaded {local_file.name} to gs://{BUCKET_NAME}/{blob_name}")