
import json
import pika
from dotenv import load_dotenv
import os

load_dotenv()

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

connection = pika.Connection(parameters)
channel = connection.channel()

channel.queue_declare(
    queue="flight_processing",
    durable=True
)

message = {
    "file_path": "/invalid/path/DOES_NOT_EXIST.csv",
    "filename": "DOES_NOT_EXIST.csv",
    "reporting_month": "2026-10-01"
}

channel.basic_publish(
    exchange="",
    routing_key="flight_processing",
    body=json.dumps(message),
    properties=pika.BasicProperties(
        delivery_mode=2,
        content_type="application/json"
    )
)

print("Published intentionally invalid test job.")

connection.close()
