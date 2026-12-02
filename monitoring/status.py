
from sqlalchemy import text


def get_file_status(engine):
    """Return file ingestion counts and recent file activity."""

    with engine.connect() as connection:
        summary = connection.execute(text("""
            SELECT
                COUNT(*) AS total_files,
                COUNT(*) FILTER (
                    WHERE status = 'completed'
                ) AS completed_files,
                COUNT(*) FILTER (
                    WHERE status = 'processing'
                ) AS processing_files,
                COUNT(*) FILTER (
                    WHERE status = 'failed'
                ) AS failed_files,
                COUNT(*) FILTER (
                    WHERE status = 'pending'
                ) AS pending_files,
                MAX(processing_completed_at) AS last_completed_at
            FROM file_audit
        """)).mappings().one()

        recent_files = connection.execute(text("""
            SELECT
                source_filename,
                reporting_month,
                status,
                records_received,
                records_loaded,
                received_at,
                processing_completed_at,
                error_message
            FROM file_audit
            ORDER BY received_at DESC
            LIMIT 10
        """)).mappings().all()

    return {
        "summary": dict(summary),
        "recent_files": [dict(row) for row in recent_files]
    }


def get_analytics_status(engine):
    """Return information about available monthly analytics."""

    with engine.connect() as connection:
        result = connection.execute(text("""
            SELECT
                COUNT(DISTINCT reporting_month) AS months_available,
                MIN(reporting_month) AS earliest_month,
                MAX(reporting_month) AS latest_month,
                COUNT(*) FILTER (
                    WHERE region = 'National'
                ) AS national_months_available,
                MAX(calculated_at) AS last_calculated_at
            FROM monthly_delay_metrics
        """)).mappings().one()

    return dict(result)


def get_forecast_status(engine):
    """Return information about the most recent forecasting run."""

    with engine.connect() as connection:
        result = connection.execute(text("""
            SELECT
                fr.forecast_run_id,
                fr.model_name,
                fr.forecast_horizon,
                fr.training_start_month,
                fr.training_end_month,
                fr.generated_at,
                fr.status,
                COUNT(r.forecast_id) AS forecasts_generated,
                COUNT(DISTINCT r.region) AS regions_forecasted
            FROM forecast_runs fr
            LEFT JOIN forecast_results r
                ON fr.forecast_run_id = r.forecast_run_id
            WHERE fr.forecast_run_id = (
                SELECT MAX(forecast_run_id)
                FROM forecast_runs
            )
            GROUP BY fr.forecast_run_id
        """)).mappings().first()

    return dict(result) if result else None


def get_pipeline_status(engine):
    """Collect the complete database-backed pipeline status."""

    return {
        "ingestion": get_file_status(engine),
        "analytics": get_analytics_status(engine),
        "forecasting": get_forecast_status(engine)
    }


if __name__ == "__main__":
    from pprint import pprint
    from ingestion.load import get_engine

    engine = get_engine()

    try:
        status = get_pipeline_status(engine)
        pprint(status, sort_dicts=False)

    finally:
        engine.dispose()
