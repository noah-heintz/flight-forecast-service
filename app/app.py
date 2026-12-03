
from flask import Flask, render_template
from sqlalchemy import text

from ingestion.load import get_engine
from monitoring.status import get_pipeline_status

app = Flask(__name__)


@app.route("/")
def home():
    engine = get_engine()

    try:
        pipeline_status = get_pipeline_status(engine)

        with engine.connect() as connection:
            # Latest national metrics for the KPI cards
            latest_metrics = connection.execute(
                text("""
                    SELECT
                        reporting_month,
                        total_flights,
                        delayed_flights,
                        delay_rate
                    FROM monthly_delay_metrics
                    WHERE region = 'National'
                    ORDER BY reporting_month DESC
                    LIMIT 1
                """)
            ).mappings().first()

            # Historical national delay rates
            historical_rows = connection.execute(
                text("""
                    SELECT reporting_month, delay_rate
                    FROM monthly_delay_metrics
                    WHERE region = 'National'
                    ORDER BY reporting_month
                """)
            ).mappings().all()

            # Forecasts from the latest completed forecast run
            forecast_rows = connection.execute(
                text("""
                    SELECT
                        forecast_month,
                        predicted_delay_rate,
                        lower_bound,
                        upper_bound
                    FROM forecast_results
                    WHERE region = 'National'
                      AND forecast_run_id = (
                          SELECT MAX(forecast_run_id)
                          FROM forecast_runs
                          WHERE status = 'completed'
                      )
                    ORDER BY forecast_month
                """)
            ).mappings().all()

        dashboard_metrics = (
            dict(latest_metrics) if latest_metrics else None
        )

        # Prepare historical data for Chart.js
        historical_labels = [
            row["reporting_month"].strftime("%b %Y")
            for row in historical_rows
        ]

        historical_values = [
            float(row["delay_rate"]) * 100
            for row in historical_rows
        ]

        # Prepare forecast data for the chart and table
        forecasts = [
            {
                "month": row["forecast_month"].strftime("%B %Y"),
                "label": row["forecast_month"].strftime("%b %Y"),
                "predicted": float(row["predicted_delay_rate"]) * 100,
                "lower": float(row["lower_bound"]) * 100,
                "upper": float(row["upper_bound"]) * 100
            }
            for row in forecast_rows
        ]

        # Combine labels for the historical and forecast chart
        chart_labels = historical_labels + [
            forecast["label"] for forecast in forecasts
        ]

        historical_chart = historical_values + [
            None
        ] * len(forecasts)

        # Start the forecast line at the last historical observation
        forecast_chart = (
            [None] * (len(historical_values) - 1)
            + ([historical_values[-1]] if historical_values else [])
            + [forecast["predicted"] for forecast in forecasts]
        )

    finally:
        engine.dispose()

    return render_template(
        "index.html",
        pipeline=pipeline_status,
        metrics=dashboard_metrics,
        forecasts=forecasts,
        chart_labels=chart_labels,
        historical_chart=historical_chart,
        forecast_chart=forecast_chart
    )


if __name__ == "__main__":
    app.run(
        debug=False,
        use_reloader=False,
        host="127.0.0.1",
        port=5000
    )
