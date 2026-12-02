
import pandas as pd
from sqlalchemy import text
from statsmodels.tsa.arima.model import ARIMA


def get_monthly_delay_rates(engine, region="National"):
    """
    Retrieve historical monthly delay rates for a region.

    Returns a pandas Series indexed by reporting month.
    """

    query = text("""
        SELECT
            reporting_month,
            delay_rate
        FROM monthly_delay_metrics
        WHERE region = :region
        ORDER BY reporting_month
    """)

    with engine.connect() as connection:
        df = pd.read_sql(
            query,
            connection,
            params={"region": region}
        )

    if df.empty:
        raise ValueError(f"No historical data found for region: {region}")

    series = pd.Series(
            data=df["delay_rate"].astype(float).values,
            index=pd.DatetimeIndex(df["reporting_month"]),
            name="delay_rate"
        )

    return series


def generate_forecast(series, forecast_periods=3):
    """
    Fit an ARIMA model and generate future delay-rate predictions.

    Returns a pandas DataFrame containing forecast dates and predictions.
    """

    if len(series) < 3:
        raise ValueError(
            "At least three observations are required for this demonstration."
        )

    # ARIMA(1, 0, 0): a simple autoregressive model.
    model = ARIMA(
        series,
        order=(1, 0, 0),
        enforce_stationarity=False,
        enforce_invertibility=False
    )

    fitted_model = model.fit()

    forecast_result = fitted_model.get_forecast(
        steps=forecast_periods
    )

    predictions = forecast_result.predicted_mean
    confidence_intervals = forecast_result.conf_int()

    forecast_dates = pd.date_range(
        start=series.index[-1] + pd.offsets.MonthBegin(1),
        periods=forecast_periods,
        freq="MS"
    )

    forecast_df = pd.DataFrame({
        "forecast_month": forecast_dates,
        "predicted_delay_rate": predictions.to_numpy(),
        "lower_bound": confidence_intervals.iloc[:, 0].to_numpy(),
        "upper_bound": confidence_intervals.iloc[:, 1].to_numpy()
    })

    # Delay rates must be between 0 and 1.
    for column in [
        "predicted_delay_rate",
        "lower_bound",
        "upper_bound"
    ]:
        forecast_df[column] = forecast_df[column].clip(0, 1)

    return forecast_df, fitted_model



def save_forecasts(
    engine,
    forecast_outputs,
    model_name,
    forecast_horizon,
    training_start_month,
    training_end_month
):
    """Save a forecast run and its regional predictions."""

    with engine.begin() as connection:
        # Create the parent record.
        result = connection.execute(
            text("""
                INSERT INTO forecast_runs (
                    model_name,
                    forecast_horizon,
                    training_start_month,
                    training_end_month,
                    status
                )
                VALUES (
                    :model_name,
                    :forecast_horizon,
                    :training_start,
                    :training_end,
                    'completed'
                )
                RETURNING forecast_run_id
            """),
            {
                "model_name": model_name,
                "forecast_horizon": forecast_horizon,
                "training_start": training_start_month,
                "training_end": training_end_month
            }
        )

        forecast_run_id = result.scalar_one()

        # Insert each region's predictions.
        for region, (forecast_df, _) in forecast_outputs.items():
            records = []

            for _, row in forecast_df.iterrows():
                records.append({
                    "forecast_run_id": forecast_run_id,
                    "region": region,
                    "forecast_month": row["forecast_month"].date(),
                    "predicted_delay_rate": float(
                        row["predicted_delay_rate"]
                    ),
                    "lower_bound": float(row["lower_bound"]),
                    "upper_bound": float(row["upper_bound"])
                })

            connection.execute(
                text("""
                    INSERT INTO forecast_results (
                        forecast_run_id,
                        region,
                        forecast_month,
                        predicted_delay_rate,
                        lower_bound,
                        upper_bound
                    )
                    VALUES (
                        :forecast_run_id,
                        :region,
                        :forecast_month,
                        :predicted_delay_rate,
                        :lower_bound,
                        :upper_bound
                    )
                """),
                records
            )

    print(f"Saved forecast run: {forecast_run_id}")

    return forecast_run_id


if __name__ == "__main__":
    from ingestion.load import get_engine

    engine = get_engine()

    regions = [
        "National",
        "Midwest",
        "South",
        "West",
        "Northeast"
    ]

    forecast_outputs = {}

    try:
        for region in regions:
            print(f"\nProcessing region: {region}")

            historical_data = get_monthly_delay_rates(
                engine,
                region=region
            )

            forecast_df, fitted_model = generate_forecast(
                historical_data,
                forecast_periods=3
            )

            forecast_outputs[region] = (
                forecast_df,
                fitted_model
            )

            print(forecast_df.to_string(index=False))

        # All regions should have the same training date range.
        national_series = get_monthly_delay_rates(
            engine,
            region="National"
        )

        forecast_run_id = save_forecasts(
            engine=engine,
            forecast_outputs=forecast_outputs,
            model_name="ARIMA(1,0,0)",
            forecast_horizon=3,
            training_start_month=national_series.index.min().date(),
            training_end_month=national_series.index.max().date()
        )

        print(f"\nForecast run {forecast_run_id} completed.")

    finally:
        engine.dispose()
