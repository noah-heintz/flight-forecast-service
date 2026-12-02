
from sqlalchemy import text

AGGREGATE_MONTHLY_METRICS = text("""
    WITH flight_outcomes AS (
        SELECT
            DATE_TRUNC('month', fl_date)::DATE AS reporting_month,
            CASE
                WHEN origin_state_abr IN (
                    'IL', 'IN', 'MI', 'OH', 'WI',
                    'IA', 'KS', 'MN', 'MO', 'NE', 'ND', 'SD'
                ) THEN 'Midwest'

                WHEN origin_state_abr IN (
                    'DE', 'FL', 'GA', 'MD', 'NC', 'SC',
                    'VA', 'WV', 'DC', 'AL', 'KY', 'MS',
                    'TN', 'AR', 'LA', 'OK', 'TX'
                ) THEN 'South'

                WHEN origin_state_abr IN (
                    'AZ', 'CO', 'ID', 'MT', 'NV', 'NM',
                    'UT', 'WY', 'AK', 'CA', 'HI', 'OR', 'WA'
                ) THEN 'West'

                WHEN origin_state_abr IN (
                    'CT', 'ME', 'MA', 'NH', 'RI', 'VT',
                    'NJ', 'NY', 'PA'
                ) THEN 'Northeast'

                ELSE NULL
            END AS region,
            arr_del15
        FROM raw_bts_flights
        WHERE arr_del15 IS NOT NULL
    ),

    national_metrics AS (
        SELECT
            reporting_month,
            'National' AS region,
            COUNT(*) AS total_flights,
            COUNT(*) FILTER (WHERE arr_del15 = 1) AS delayed_flights
        FROM flight_outcomes
        GROUP BY reporting_month
    ),

    regional_metrics AS (
        SELECT
            reporting_month,
            region,
            COUNT(*) AS total_flights,
            COUNT(*) FILTER (WHERE arr_del15 = 1) AS delayed_flights
        FROM flight_outcomes
        WHERE region IS NOT NULL
        GROUP BY reporting_month, region
    ),

    combined_metrics AS (
        SELECT * FROM national_metrics
        UNION ALL
        SELECT * FROM regional_metrics
    )

    INSERT INTO monthly_delay_metrics (
        reporting_month,
        region,
        total_flights,
        delayed_flights,
        delay_rate,
        calculated_at
    )
    SELECT
        reporting_month,
        region,
        total_flights,
        delayed_flights,
        delayed_flights::NUMERIC / NULLIF(total_flights, 0),
        CURRENT_TIMESTAMP
    FROM combined_metrics

    ON CONFLICT (reporting_month, region)
    DO UPDATE SET
        total_flights = EXCLUDED.total_flights,
        delayed_flights = EXCLUDED.delayed_flights,
        delay_rate = EXCLUDED.delay_rate,
        calculated_at = CURRENT_TIMESTAMP;
""")


def aggregate_monthly_metrics(engine):
    """Calculate and refresh national and regional monthly delay metrics."""

    with engine.begin() as connection:
        connection.execute(AGGREGATE_MONTHLY_METRICS)

    print("Monthly delay metrics successfully refreshed.")

if __name__ == "__main__":
    from ingestion.load import get_engine

    engine = get_engine()

    try:
        aggregate_monthly_metrics(engine)
    finally:
        engine.dispose()