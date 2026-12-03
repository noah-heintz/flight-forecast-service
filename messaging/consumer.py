
import json
import logging
import threading
from pathlib import Path
import tempfile
from google.cloud import storage
from sqlalchemy import text

from messaging.schema import validate_message
from ingestion.load import get_engine
from ingestion.run_etl import process_file
from messaging.producer import (
    get_rabbitmq_connection,
    QUEUE_NAME
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)

def update_pipeline_job(engine, event_id, status, error_message=None):
    """Update the lifecycle status of a GCS pipeline job."""

    query = text("""
        UPDATE pipeline_jobs
        SET
            status = CAST(:status AS VARCHAR(20)),
            processing_started_at = CASE
                WHEN CAST(:status AS VARCHAR(20)) = 'processing'
                THEN CURRENT_TIMESTAMP
                ELSE processing_started_at
            END,
            completed_at = CASE
                WHEN CAST(:status AS VARCHAR(20)) = 'completed'
                THEN CURRENT_TIMESTAMP
                ELSE completed_at
            END,
            error_message = :error_message
        WHERE event_id = CAST(:event_id AS UUID)
    """)

    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "event_id": event_id,
                "status": status,
                "error_message": error_message
            }
        )

GCS_PROJECT_ID = "flight-forecast-service-2026"
GCS_ARCHIVE_PREFIX = "archive/"

def process_gcs_file(engine, source):
    """Download a GCS object, run ETL, and archive it in GCS."""

    project_id = "flight-forecast-service-2026"
    archive_prefix = "archive/"

    client = storage.Client(project=project_id)

    bucket_name = source["bucket"]
    object_name = source["object"]
    generation = int(source["generation"])
    filename = source["filename"]

    bucket = client.bucket(bucket_name)

    # Reference the exact object generation from the event.
    source_blob = bucket.blob(
        object_name,
        generation=generation
    )

    with tempfile.TemporaryDirectory() as temp_dir:
        temp_file = Path(temp_dir) / filename

        logger.info("Downloading GCS object: gs://%s/%s", bucket_name, object_name)

        source_blob.download_to_filename(str(temp_file))

        # Run the existing ETL without moving the temporary file.
        success = process_file(
            engine,
            temp_file,
            archive_local=False
        )

        if not success:
            return False

    # Copy the successfully processed object to the archive prefix.
    archive_name = f"{archive_prefix}{filename}"
    archive_blob = bucket.blob(archive_name)

    logger.info(
        "Archiving GCS object: gs://%s/%s",
        bucket_name,
        archive_name
    )

    bucket.copy_blob(source_blob, bucket, archive_name)

    # Delete the incoming object only after the archive copy succeeds.
    source_blob.delete()

    logger.info("GCS archive completed: %s", archive_name)

    return True


def start_consumer():
    """Listen for file-processing jobs from RabbitMQ."""

    connection = get_rabbitmq_connection()
    channel = connection.channel()

    channel.queue_declare(
        queue=QUEUE_NAME,
        durable=True
    )

    # Give this worker one job at a time.
    channel.basic_qos(prefetch_count=1)

    engine = get_engine()

    def process_message(ch, method, properties, body):
        event_id = None
        provider = None

        try:
            # Decode and validate the RabbitMQ message.
            message = json.loads(body)
            validate_message(message)

            event_id = message["event_id"]
            source = message["source"]

            provider = source["provider"]
            filename = source["filename"]
            reporting_month = source["reporting_month"]

            logger.info(
                "Processing event %s: %s (%s) from %s",
                event_id,
                filename,
                reporting_month,
                provider
            )

            # Mark GCS jobs as processing.
            if provider == "gcs":
                update_pipeline_job(engine, event_id, "processing")

            # Process according to the source provider.
            if provider == "local":

                file_path = Path(source["path"])

                if not file_path.exists():
                    raise FileNotFoundError(
                        f"Source file not found: {file_path}"
                    )

                success = process_file(engine, file_path)

            elif provider == "gcs":

                success = process_gcs_file(engine, source)

            else:
                raise ValueError(
                    f"Unsupported source provider: {provider}"
                )

            if success:

                # Mark GCS job completed after ETL and archival succeed.
                if provider == "gcs":
                    update_pipeline_job(engine, event_id, "completed")

                ch.basic_ack(delivery_tag=method.delivery_tag)

                logger.info(
                    "Successfully processed event %s",
                    event_id
                )

            else:

                if provider == "gcs":
                    update_pipeline_job(
                        engine,
                        event_id,
                        "failed",
                        "ETL processing returned False"
                    )

                ch.basic_nack(
                    delivery_tag=method.delivery_tag,
                    requeue=False
                )

                logger.error(
                    "ETL processing failed for event %s",
                    event_id
                )

        except Exception as exc:

            logger.exception("Message processing failed")

            # Record the failure for GCS jobs.
            if provider == "gcs" and event_id is not None:
                try:
                    update_pipeline_job(
                        engine,
                        event_id,
                        "failed",
                        str(exc)[:4000]
                    )
                except Exception:
                    logger.exception(
                        "Could not update pipeline job status"
                    )

            ch.basic_nack(
                delivery_tag=method.delivery_tag,
                requeue=False
            )

    # Register the callback BEFORE waiting for messages.
    channel.basic_consume(
        queue=QUEUE_NAME,
        on_message_callback=process_message,
        auto_ack=False
    )

    logger.info("Worker listening on queue: %s", QUEUE_NAME)

    try:
        threading.Event().wait()

    except KeyboardInterrupt:
        logger.info("Worker stopping...")

    finally:
        connection.close()
        engine.dispose()


if __name__ == "__main__":
    start_consumer()
