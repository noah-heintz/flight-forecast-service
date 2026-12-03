
import argparse
import json
import os
from pathlib import Path
from datetime import datetime
import uuid
from sqlalchemy import text
from ingestion.load import get_engine

import pika
from dotenv import load_dotenv
from google.cloud import storage

# Load project environment variables
PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

INCOMING_DIR = PROJECT_ROOT / "data" / "incoming"
QUEUE_NAME = "flight_processing"

GCS_PROJECT_ID = os.getenv(
    "GCS_PROJECT_ID",
    "flight-forecast-service-2026"
)
GCS_BUCKET_NAME = os.getenv(
    "GCS_BUCKET_NAME",
    "flight-forecast-service-data-2026"
)
GCS_INCOMING_PREFIX = os.getenv(
    "GCS_INCOMING_PREFIX",
    "incoming/"
)


def get_rabbitmq_connection():
    """Connect to the RabbitMQ broker."""
    credentials = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER"),
        os.getenv("RABBITMQ_PASSWORD")
    )

    parameters = pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "localhost"),
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        credentials=credentials,
        heartbeat=600
    )

    return pika.Connection(parameters)


def publish_message(channel, message):
    """Publish a persistent, versioned processing event."""
    channel.basic_publish(
        exchange="",
        routing_key=QUEUE_NAME,
        body=json.dumps(message),
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json"
        )
    )


def get_reporting_month(filename):
    """Derive the first day of the reporting month from a BTS filename."""
    return (
        datetime.strptime(Path(filename).stem, "%b%Y")
        .date()
        .replace(day=1)
        .isoformat()
    )


def publish_local_file_jobs(channel):
    """Publish one processing job for each local incoming CSV file."""
    files = sorted(INCOMING_DIR.glob("*.csv"))
    print(f"Found {len(files)} local CSV file(s).")

    for file_path in files:
        message = {
            "schema_version": "1.0",
            "event_type": "flight_file.ready",
            "event_id": str(uuid.uuid4()),
            "source": {
                "provider": "local",
                "filename": file_path.name,
                "path": str(file_path.resolve()),
                "reporting_month": get_reporting_month(file_path.name)
            }
        }

        publish_message(channel, message)
        print(f"Published local job: {file_path.name}")



def publish_gcs_file_jobs(channel, engine):
    """Publish new GCS CSV jobs without duplicating existing jobs."""

    client = storage.Client(project=GCS_PROJECT_ID)
    bucket = client.bucket(GCS_BUCKET_NAME)

    blobs = sorted(
        bucket.list_blobs(prefix=GCS_INCOMING_PREFIX),
        key=lambda blob: blob.name
    )

    csv_blobs = [
        blob for blob in blobs
        if blob.name.lower().endswith(".csv")
    ]

    print(f"Found {len(csv_blobs)} GCS CSV file(s).")

    for blob in csv_blobs:
        filename = Path(blob.name).name

        # Check whether this exact GCS object generation is already tracked.
        with engine.begin() as db:
            result = db.execute(
                text("""
                    SELECT event_id, status
                    FROM pipeline_jobs
                    WHERE bucket_name = :bucket
                      AND object_name = :object
                      AND object_generation = :generation
                """),
                {
                    "bucket": GCS_BUCKET_NAME,
                    "object": blob.name,
                    "generation": str(blob.generation)
                }
            ).fetchone()

            if result and result.status != "discovered":
                print(
                    f"Skipping {filename}: "
                    f"already {result.status}."
                )
                continue

            if result:
                event_id = str(result.event_id)
            else:
                event_id = str(uuid.uuid4())

                db.execute(
                    text("""
                        INSERT INTO pipeline_jobs (
                            event_id,
                            bucket_name,
                            object_name,
                            object_generation,
                            source_filename,
                            status
                        )
                        VALUES (
                            :event_id,
                            :bucket,
                            :object,
                            :generation,
                            :filename,
                            'discovered'
                        )
                    """),
                    {
                        "event_id": event_id,
                        "bucket": GCS_BUCKET_NAME,
                        "object": blob.name,
                        "generation": str(blob.generation),
                        "filename": filename
                    }
                )

        # Build and publish the versioned message.
        message = {
            "schema_version": "1.0",
            "event_type": "flight_file.ready",
            "event_id": event_id,
            "source": {
                "provider": "gcs",
                "filename": filename,
                "reporting_month": get_reporting_month(filename),
                "bucket": GCS_BUCKET_NAME,
                "object": blob.name,
                "generation": str(blob.generation)
            }
        }

        publish_message(channel, message)

        # Record successful publication.
        with engine.begin() as db:
            db.execute(
                text("""
                    UPDATE pipeline_jobs
                    SET status = 'queued',
                        queued_at = CURRENT_TIMESTAMP,
                        error_message = NULL
                    WHERE event_id = :event_id
                """),
                {"event_id": event_id}
            )

        print(f"Published GCS job: {blob.name}")


def main():
    parser = argparse.ArgumentParser(
        description="Publish flight-file processing jobs."
    )

    parser.add_argument(
        "--source",
        choices=["local", "gcs", "both"],
        default="local",
        help="Which incoming location to scan (default: local)."
    )

    args = parser.parse_args()

    engine = get_engine() if args.source in ("gcs", "both") else None
    connection = get_rabbitmq_connection()

    try:
        channel = connection.channel()

        channel.queue_declare(
            queue=QUEUE_NAME,
            durable=True
        )

        if args.source in ("local", "both"):
            publish_local_file_jobs(channel)

        if args.source in ("gcs", "both"):
            publish_gcs_file_jobs(channel, engine)

    finally:
        connection.close()

        if engine is not None:
            engine.dispose()

if __name__ == "__main__":
    main()

