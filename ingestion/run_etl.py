
from pathlib import Path
import shutil
import traceback
import logging

from ingestion.extract import (
    discover_files,
    read_csv_in_chunks
)

from ingestion.transform import (
    validate_columns,
    transform_chunk
)

from ingestion.load import (
    get_engine,
    register_file,
    load_chunk,
    update_file_status
)


# ---------------------------------------------------------
# 1. Project directories
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

INCOMING_DIR = PROJECT_ROOT / "data" / "incoming"
ARCHIVE_DIR = PROJECT_ROOT / "data" / "archive"

LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(LOG_DIR / "etl.log")
    ]
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------
# 2. Process one source file
# ---------------------------------------------------------

def process_file(engine, file_path):

    print("\n" + "=" * 60)
    logger.info("Starting ETL")
    print("=" * 60)

    file_id = None

    try:

        # Determine reporting month from filename.
        # Expected filename format: SEP2026.csv
        reporting_month = (
            __import__("datetime")
            .datetime.strptime(file_path.stem, "%b%Y")
            .date()
            .replace(day=1)
        )

        # Register file and check whether it was already processed.
        file_id, should_process = register_file(
            engine,
            file_path,
            reporting_month
        )

        if not should_process:
            return

        total_received = 0
        total_loaded = 0

        # Extract, transform, and load one chunk at a time.
        for chunk_number, chunk in enumerate(
            read_csv_in_chunks(file_path),
            start=1
        ):

            # Validate source structure on the first chunk.
            if chunk_number == 1:
                validate_columns(chunk)

            # Transform the chunk.
            transformed = transform_chunk(chunk)

            # Load the transformed chunk.
            records_loaded = load_chunk(
                engine,
                transformed,
                file_id
            )

            total_received += len(chunk)
            total_loaded += records_loaded

            logger.info(
            "Chunk %s: %s received, %s loaded",
            chunk_number,
            f"{len(chunk):,}",
            f"{records_loaded:,}"
            )

        # Verify processing totals.
        if total_received != total_loaded:
            raise ValueError(
                f"Record count mismatch: "
                f"{total_received} received, "
                f"{total_loaded} loaded"
            )

        # Mark file as successfully processed.
        update_file_status(
            engine,
            file_id,
            "completed"
        )

        # Move successfully processed file to archive.
        ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)

        archive_path = ARCHIVE_DIR / file_path.name

        if archive_path.exists():
            raise FileExistsError(
                f"Archive file already exists: {archive_path}"
            )

        shutil.move(
            str(file_path),
            str(archive_path)
        )

        logger.info("ETL completed successfully.")
        print(f"Records received: {total_received:,}")
        print(f"Records loaded: {total_loaded:,}")
        print(f"Archived at: {archive_path}")

    except Exception as error:

        logger.exception("ETL processing failed")

        # If the file was registered, record the failure.
        if file_id is not None:
            try:
                update_file_status(
                    engine,
                    file_id,
                    "failed",
                    error_message=str(error)
                )
            except Exception as audit_error:
                print(f"Could not update audit record: {audit_error}")

        traceback.print_exc()


# ---------------------------------------------------------
# 3. Run the ETL pipeline
# ---------------------------------------------------------

def main():

    print("Flight Forecast Service - ETL Pipeline")
    print("---------------------------------------")

    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)

    files = discover_files(INCOMING_DIR)

    logger.info("Found %s CSV file(s).", len(files))

    if not files:
        logger.info("No files to process.")
        return

    engine = get_engine()

    try:

        for file_path in files:
            process_file(engine, file_path)

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
