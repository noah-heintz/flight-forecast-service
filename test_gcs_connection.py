
from google.cloud import storage

# Explicitly identify our Google Cloud project
client = storage.Client(
    project="flight-forecast-service-2026"
)

print(f"Connected to project: {client.project}")

# List buckets
for bucket in client.list_buckets():
    print(f"Bucket found: {bucket.name}")