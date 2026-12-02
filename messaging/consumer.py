
import json
import logging
import threading
from pathlib import Path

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
        try:
            # Decode the RabbitMQ message
            message = json.loads(body)

            # Validate the message against our JSON Schema
            validate_message(message)

            # Extract source information
            source = message["source"]

            file_path = Path(source["path"])
            filename = source["filename"]
            reporting_month = source["reporting_month"]

            # Confirm that the source file exists
            if not file_path.exists():
                raise FileNotFoundError(
                    f"Source file not found: {file_path}"
                )

            logger.info(
                "Processing event %s: %s (%s)",
                message["event_id"],
                filename,
                reporting_month
            )

            # Run the existing ETL process
            success = process_file(engine, file_path)

            if success:
                ch.basic_ack(delivery_tag=method.delivery_tag)

                logger.info(
                    "Successfully processed event %s",
                    message["event_id"]
                )

            else:
                ch.basic_nack(
                    delivery_tag=method.delivery_tag,
                    requeue=False
                )

                logger.error(
                    "ETL processing failed for event %s",
                    message["event_id"]
                )

        except Exception:
            logger.exception("Message processing failed")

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
