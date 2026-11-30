
import pandas as pd


# Expected columns from the BTS source file
EXPECTED_COLUMNS = {
    "FL_DATE",
    "OP_UNIQUE_CARRIER",
    "OP_CARRIER_FL_NUM",
    "ORIGIN_AIRPORT_ID",
    "ORIGIN_AIRPORT_SEQ_ID",
    "ORIGIN_CITY_MARKET_ID",
    "ORIGIN",
    "ORIGIN_CITY_NAME",
    "ORIGIN_STATE_ABR",
    "DEST_AIRPORT_ID",
    "DEST_AIRPORT_SEQ_ID",
    "DEST_CITY_MARKET_ID",
    "DEST",
    "DEST_CITY_NAME",
    "DEST_STATE_ABR",
    "CRS_DEP_TIME",
    "DEP_TIME",
    "DEP_DELAY",
    "DEP_DELAY_NEW",
    "DEP_DEL15",
    "ARR_DELAY",
    "ARR_DELAY_NEW",
    "ARR_DEL15",
    "CANCELLED",
    "DIVERTED",
    "DISTANCE",
}


# Rename BTS columns to match our PostgreSQL schema
COLUMN_RENAME_MAP = {
    column: column.lower()
    for column in EXPECTED_COLUMNS
}


INTEGER_COLUMNS = [
    "OP_CARRIER_FL_NUM",
    "ORIGIN_AIRPORT_ID",
    "ORIGIN_AIRPORT_SEQ_ID",
    "ORIGIN_CITY_MARKET_ID",
    "DEST_AIRPORT_ID",
    "DEST_AIRPORT_SEQ_ID",
    "DEST_CITY_MARKET_ID",
    "CRS_DEP_TIME",
    "DEP_TIME",
]

DELAY_COLUMNS = [
    "DEP_DELAY",
    "DEP_DELAY_NEW",
    "ARR_DELAY",
    "ARR_DELAY_NEW",
    "DISTANCE",
]

INDICATOR_COLUMNS = [
    "DEP_DEL15",
    "ARR_DEL15",
]

BOOLEAN_COLUMNS = [
    "CANCELLED",
    "DIVERTED",
]


def validate_columns(df):
    """Check that the source has the expected BTS columns."""

    actual_columns = set(df.columns)

    missing = EXPECTED_COLUMNS - actual_columns
    unexpected = actual_columns - EXPECTED_COLUMNS

    if missing or unexpected:
        raise ValueError(
            f"Unexpected CSV structure. "
            f"Missing columns: {missing}. "
            f"Unexpected columns: {unexpected}."
        )


def transform_chunk(df):
    """Clean and standardize one DataFrame chunk."""

    df = df.copy()

    # Convert flight date to a PostgreSQL-compatible date
    df["FL_DATE"] = pd.to_datetime(
        df["FL_DATE"],
        format="%m/%d/%Y %I:%M:%S %p",
        errors="raise"
    ).dt.date

    # Convert integer fields, preserving missing departure times
    for column in INTEGER_COLUMNS:
        df[column] = pd.to_numeric(
            df[column],
            errors="raise"
        ).astype("Int64")

    # Convert delay and distance fields to numeric values
    for column in DELAY_COLUMNS:
        df[column] = pd.to_numeric(
            df[column],
            errors="raise"
        )

    # Convert 0/1 delay indicators to nullable integers
    for column in INDICATOR_COLUMNS:
        df[column] = pd.to_numeric(
            df[column],
            errors="raise"
        ).astype("Int8")

        invalid_values = set(df[column].dropna().unique()) - {0, 1}

        if invalid_values:
            raise ValueError(
                f"Invalid values in {column}: {invalid_values}"
            )

    # Convert cancellation and diversion flags to booleans
    for column in BOOLEAN_COLUMNS:
        values = pd.to_numeric(df[column], errors="raise")

        invalid_values = set(values.dropna().unique()) - {0, 1}

        if values.isna().any() or invalid_values:
            raise ValueError(
                f"Invalid values in {column}: "
                f"missing={values.isna().sum()}, "
                f"unexpected={invalid_values}"
            )

        df[column] = values.astype(bool)

    # Standardize text fields
    text_columns = [
        "OP_UNIQUE_CARRIER",
        "ORIGIN",
        "ORIGIN_CITY_NAME",
        "ORIGIN_STATE_ABR",
        "DEST",
        "DEST_CITY_NAME",
        "DEST_STATE_ABR",
    ]

    for column in text_columns:
        df[column] = df[column].str.strip()

    # Rename columns to match PostgreSQL
    df = df.rename(columns=COLUMN_RENAME_MAP)

    return df


if __name__ == "__main__":
    from pathlib import Path
    import sys

    PROJECT_ROOT = Path(__file__).resolve().parents[1]
    INPUT_FILE = PROJECT_ROOT / "data" / "incoming" / "SEP2026.csv"

    sys.path.insert(0, str(PROJECT_ROOT))
    from ingestion.extract import read_csv_in_chunks

    total_records = 0
    missing_arrival_outcomes = 0
    cancelled_flights = 0
    diverted_flights = 0

    print(f"Validating and transforming: {INPUT_FILE.name}")

    for chunk in read_csv_in_chunks(INPUT_FILE):
        if total_records == 0:
            validate_columns(chunk)

        transformed = transform_chunk(chunk)

        total_records += len(transformed)
        missing_arrival_outcomes += transformed["arr_del15"].isna().sum()
        cancelled_flights += transformed["cancelled"].sum()
        diverted_flights += transformed["diverted"].sum()

    print("\nTransformation results")
    print("----------------------")
    print(f"Records transformed: {total_records:,}")
    print(f"Missing arrival outcomes: {missing_arrival_outcomes:,}")
    print(f"Cancelled flights: {cancelled_flights:,}")
    print(f"Diverted flights: {diverted_flights:,}")
    print("Transformation completed successfully.")
