
import json
import os
from pathlib import Path
from datetime import datetime
import uuid

import pika
from dotenv import load_dotenv

# Load project environment variables
PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

INCOMING_DIR = PROJECT_ROOT / "data" / "incoming"
QUEUE_NAME = "flight_processing"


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


def publish_file_jobs():
    """Publish one processing job for each incoming CSV file."""

    connection = get_rabbitmq_connection()
    channel = connection.channel()

    # Create the queue if it does not already exist.
    channel.queue_declare(
        queue=QUEUE_NAME,
        durable=True
    )

    files = sorted(INCOMING_DIR.glob("*.csv"))
    print(f"Found {len(files)} CSV file(s).")

    for file_path in files:
        # Derive the reporting month from the filename.
        reporting_month = (
            datetime.strptime(file_path.stem, "%b%Y")
            .date()
            .replace(day=1)
            .isoformat()
        )

        # Build a versioned event
        message = {
            "schema_version": "1.0",
            "event_type": "flight_file.ready",
            "event_id": str(uuid.uuid4()),
            "source": {
                "provider": "local",
                "filename": file_path.name,
                "path": str(file_path.resolve()),
                "reporting_month": reporting_month
            }
        }


        channel.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=json.dumps(message),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json"
            )
        )

        print(f"Published job: {file_path.name}")

    connection.close()


if __name__ == "__main__":
    publish_file_jobs()
