
import json
from pathlib import Path

from jsonschema import Draft202012Validator


SCHEMA_PATH = (
    Path(__file__).resolve().parent
    / "schemas"
    / "flight_file_ready_v1.json"
)


with open(SCHEMA_PATH, "r", encoding="utf-8") as schema_file:
    FLIGHT_FILE_SCHEMA = json.load(schema_file)


VALIDATOR = Draft202012Validator(FLIGHT_FILE_SCHEMA)


def validate_message(message):
    """
    Validate a flight file event against schema version 1.0.

    Raises:
        jsonschema.ValidationError if the message is invalid.
    """
    VALIDATOR.validate(message)
