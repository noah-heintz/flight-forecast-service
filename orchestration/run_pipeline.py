
import argparse
import logging
import subprocess
import sys
import time
from pathlib import Path

from sqlalchemy import text

from ingestion.load import get_engine


# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_WORKERS = 4
DEFAULT_POLL_SECONDS = 30

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------
# Start and monitor ETL workers
# ---------------------------------------------------------

def start_workers(worker_count):
    """Start the requested number of RabbitMQ consumer processes."""

    workers = []

    for worker_number in range(worker_count):
        process = subprocess.Popen(
            [sys.executable, "-m", "messaging.consumer"],
            cwd=PROJECT_ROOT
        )

        workers.append(process)

        logger.info(
            "Started ETL worker %s/%s (PID %s)",
            worker_number + 1,
            worker_count,
            process.pid
        )

    return workers

def start_dashboard():
    """Start the Flask dashboard."""

    process = subprocess.Popen(
        [sys.executable, "-m", "app.app"],
        cwd=PROJECT_ROOT
    )

    logger.info(
        "Started Flask dashboard (PID %s) at http://127.0.0.1:5000",
        process.pid
    )

    return process


def maintain_workers(workers):
    """Restart a worker if it exits unexpectedly."""

    for index, process in enumerate(workers):

        if process.poll() is not None:

            logger.warning(
                "Worker %s exited. Restarting...",
                index + 1
            )

            workers[index] = subprocess.Popen(
                [sys.executable, "-m", "messaging.consumer"],
                cwd=PROJECT_ROOT
            )


def stop_workers(workers):
    """Terminate all consumer processes."""

    logger.info("Stopping ETL workers...")

    for process in workers:
        if process.poll() is None:
            process.terminate()

    for process in workers:
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


# ---------------------------------------------------------
# Discover files in GCS and publish RabbitMQ jobs
# ---------------------------------------------------------

def discover_files():
    """Run the GCS producer once."""

    logger.info("Checking GCS for new CSV files...")

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "messaging.producer",
            "--source",
            "gcs"
        ],
        cwd=PROJECT_ROOT
    )

    if result.returncode != 0:
        logger.error(
            "GCS producer exited with code %s",
            result.returncode
        )
    else:
        logger.info("GCS discovery cycle finished.")


# ---------------------------------------------------------
# Check pipeline job status
# ---------------------------------------------------------

def get_pipeline_status(engine):
    """Return active, failed, and latest completed job information."""

    query = text("""
        SELECT
            COUNT(*) FILTER (
                WHERE status IN ('discovered', 'queued', 'processing')
            ) AS active_jobs,

            COUNT(*) FILTER (
                WHERE status = 'failed'
            ) AS failed_jobs,

            MAX(completed_at) FILTER (
                WHERE status = 'completed'
            ) AS latest_completed_at

        FROM pipeline_jobs
    """)

    with engine.connect() as connection:
        result = connection.execute(query).mappings().one()

    return result


def get_latest_forecast_time(engine):
    """Get the timestamp of the latest successful forecast."""

    query = text("""
        SELECT MAX(generated_at)
        FROM forecast_runs
        WHERE status = 'completed'
    """)

    with engine.connect() as connection:
        return connection.execute(query).scalar()


# ---------------------------------------------------------
# Refresh analytics and forecasts
# ---------------------------------------------------------

def refresh_analytics_and_forecasts():
    """Recalculate monthly metrics and generate new forecasts."""

    logger.info("Refreshing monthly analytics...")

    analytics_result = subprocess.run(
        [sys.executable, "-m", "analytics.aggregate"],
        cwd=PROJECT_ROOT
    )

    if analytics_result.returncode != 0:
        logger.error("Analytics refresh failed.")
        return False

    logger.info("Generating updated forecasts...")

    forecast_result = subprocess.run(
        [sys.executable, "-m", "forecasting.model"],
        cwd=PROJECT_ROOT
    )

    if forecast_result.returncode != 0:
        logger.error("Forecast generation failed.")
        return False

    logger.info("Analytics and forecast refresh completed.")

    return True


# ---------------------------------------------------------
# Main orchestration loop
# ---------------------------------------------------------

def run_pipeline(worker_count, poll_seconds):

    engine = get_engine()
    workers = []

    logger.info("Starting Flight Forecast Service.")
    logger.info("ETL workers: %s", worker_count)
    logger.info("GCS polling interval: %s seconds", poll_seconds)

    try:
        # Start RabbitMQ consumers.
        workers = start_workers(worker_count)
        dashboard = start_dashboard()

        # Main continuous processing loop.
        while True:

            maintain_workers(workers)
            if dashboard.poll() is not None:
                logger.warning("Dashboard exited. Restarting...")
                dashboard = start_dashboard()

            # Discover and publish newly uploaded GCS files.
            discover_files()

            # Check whether all jobs have finished.
            status = get_pipeline_status(engine)

            active_jobs = status["active_jobs"]
            failed_jobs = status["failed_jobs"]
            latest_completed_at = status["latest_completed_at"]

            logger.info(
                "Pipeline status: %s active, %s failed",
                active_jobs,
                failed_jobs
            )

            # Check whether completed jobs are newer than
            # the latest successful forecast.
            latest_forecast_at = get_latest_forecast_time(engine)

            new_completed_jobs = (
                latest_completed_at is not None
                and (
                    latest_forecast_at is None
                    or latest_completed_at > latest_forecast_at
                )
            )

            if active_jobs == 0 and new_completed_jobs:

                logger.info(
                    "All active jobs finished. Refreshing outputs."
                )

                refresh_success = refresh_analytics_and_forecasts()

                if not refresh_success:
                    logger.warning(
                        "Refresh failed. It will be retried "
                        "during a future polling cycle."
                    )

            if failed_jobs:
                logger.warning(
                    "%s pipeline job(s) are marked failed. "
                    "Inspect pipeline_jobs and the RabbitMQ DLQ.",
                    failed_jobs
                )

            logger.info(
                "Next GCS check in %s seconds.",
                poll_seconds
            )

            time.sleep(poll_seconds)

    except KeyboardInterrupt:
        logger.info("Shutdown requested.")

    finally:
        stop_workers(workers)

        if dashboard.poll() is None:
            dashboard.terminate()
            try:
                dashboard.wait(timeout=10)
            except subprocess.TimeoutExpired:
                dashboard.kill()
                dashboard.wait()

        engine.dispose()

        logger.info("Flight Forecast Service stopped.")


# ---------------------------------------------------------
# Command-line arguments
# ---------------------------------------------------------

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Run the Flight Forecast Service pipeline."
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help="Number of RabbitMQ ETL workers."
    )

    parser.add_argument(
        "--poll-seconds",
        type=int,
        default=DEFAULT_POLL_SECONDS,
        help="Seconds between GCS discovery cycles."
    )

    args = parser.parse_args()

    if args.workers < 1 or args.poll_seconds < 1:
        parser.error("Workers and polling interval must be positive.")

    run_pipeline(
        worker_count=args.workers,
        poll_seconds=args.poll_seconds
    )
