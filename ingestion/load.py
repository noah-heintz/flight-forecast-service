
from pathlib import Path
import hashlib
import os

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text


# ---------------------------------------------------------
# 1. Database connection
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


def get_engine():
    """
    Create a SQLAlchemy engine for PostgreSQL.
    The engine manages and reuses database connections.
    """

    database_url = (
        f"postgresql+psycopg://"
        f"{os.getenv('POSTGRES_USER')}:"
        f"{os.getenv('POSTGRES_PASSWORD')}@"
        f"{os.getenv('POSTGRES_HOST', 'localhost')}:"
        f"{os.getenv('POSTGRES_PORT', '5432')}/"
        f"{os.getenv('POSTGRES_DB')}"
    )

    return create_engine(
        database_url,
        pool_pre_ping=True
    )


# ---------------------------------------------------------
# 2. Source file identification
# ---------------------------------------------------------

def calculate_file_hash(file_path):
    """
    Calculate a SHA-256 hash of the source file.

    Reading in binary chunks avoids loading the entire
    source file into memory just to calculate its hash.
    """

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


# ---------------------------------------------------------
# 3. Register source file
# ---------------------------------------------------------


def register_file(engine, file_path, reporting_month):
    """
    Atomically claim a source file for processing.

    Returns:
        (file_id, should_process)

    Completed files are skipped.
    Files currently being processed are skipped.
    Failed or stale files can be retried.
    """

    file_hash = calculate_file_hash(file_path)
    file_size = Path(file_path).stat().st_size

    with engine.begin() as connection:

        # Attempt to create a new audit record.
        # The unique file_hash constraint prevents duplicate records.
        result = connection.execute(
            text("""
                INSERT INTO file_audit (
                    source_filename,
                    file_hash,
                    reporting_month,
                    file_size_bytes,
                    status,
                    records_received,
                    records_loaded,
                    processing_started_at
                )
                VALUES (
                    :filename,
                    :file_hash,
                    :reporting_month,
                    :file_size,
                    'processing',
                    0,
                    0,
                    CURRENT_TIMESTAMP
                )
                ON CONFLICT (file_hash) DO NOTHING
                RETURNING file_id
            """),
            {
                "filename": Path(file_path).name,
                "file_hash": file_hash,
                "reporting_month": reporting_month,
                "file_size": file_size
            }
        )

        file_id = result.scalar_one_or_none()

        # A returned ID means this worker successfully registered the file.
        if file_id is not None:
            print(f"Registered source file: {Path(file_path).name}")
            return file_id, True

        # The file already exists. Lock its audit record before
        # deciding whether it can be claimed.
        existing_file = connection.execute(
            text("""
                SELECT
                    file_id,
                    status,
                    (
                        processing_started_at >
                        CURRENT_TIMESTAMP - INTERVAL '30 minutes'
                    ) AS lease_active
                FROM file_audit
                WHERE file_hash = :file_hash
                FOR UPDATE
            """),
            {"file_hash": file_hash}
        ).fetchone()

        file_id = existing_file.file_id

        # Never process a completed file again.
        if existing_file.status == "completed":
            print(
                f"File already completed. "
                f"Skipping: {Path(file_path).name}"
            )
            return file_id, False

        # Another worker has recently claimed this file.
        if (
            existing_file.status == "processing"
            and existing_file.lease_active
        ):
            print(
                f"File currently being processed. "
                f"Skipping duplicate job: {Path(file_path).name}"
            )
            return file_id, False

        # Failed, pending, or stale processing records can be retried.
        # Remove previously committed chunks before restarting.
        connection.execute(
            text("""
                DELETE FROM raw_bts_flights
                WHERE file_id = :file_id
            """),
            {"file_id": file_id}
        )

        connection.execute(
            text("""
                UPDATE file_audit
                SET status = 'processing',
                    records_received = 0,
                    records_loaded = 0,
                    processing_started_at = CURRENT_TIMESTAMP,
                    processing_completed_at = NULL,
                    error_message = NULL
                WHERE file_id = :file_id
            """),
            {"file_id": file_id}
        )

        print(f"Retrying previously registered file: {Path(file_path).name}")

    return file_id, True



# ---------------------------------------------------------
# 4. Load one transformed chunk
# ---------------------------------------------------------

def load_chunk(engine, transformed_df, file_id):
    """
    Insert one transformed DataFrame chunk into PostgreSQL.

    Each chunk is committed in its own transaction.
    """

    if transformed_df.empty:
        return 0

    # Add the source file identifier to every flight.
    load_df = transformed_df.copy()
    load_df["file_id"] = file_id

    record_count = len(load_df)

    with engine.begin() as connection:

        # Insert flight records.
        # PostgreSQL automatically generates raw_flight_id
        # and loaded_at because we omit those columns.
        load_df.to_sql(
            name="raw_bts_flights",
            con=connection,
            if_exists="append",
            index=False,
            chunksize=5000,
            method=None
        )

        # Update audit counts in the same transaction.
        connection.execute(
            text("""
                UPDATE file_audit
                SET records_received = records_received + :count,
                    records_loaded = records_loaded + :count
                WHERE file_id = :file_id
            """),
            {
                "count": record_count,
                "file_id": file_id
            }
        )

    return record_count


# ---------------------------------------------------------
# 5. Update processing status
# ---------------------------------------------------------

def update_file_status(engine, file_id, status, error_message=None):
    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE file_audit
                SET status = CAST(:status AS VARCHAR(30)),
                    processing_completed_at =
                        CASE
                            WHEN CAST(:status AS VARCHAR(30))
                                IN ('completed', 'failed')
                            THEN CURRENT_TIMESTAMP
                            ELSE processing_completed_at
                        END,
                    error_message = :error_message
                WHERE file_id = :file_id
            """),
            {
                "status": status,
                "error_message": error_message,
                "file_id": file_id
            }
        )
