from pathlib import Path
import pandas as pd

# Project directories
PROJECT_ROOT = Path(__file__).resolve().parents[1]
INCOMING_DIR = PROJECT_ROOT / "data" / "incoming"

def discover_files(input_dir=INCOMING_DIR):
    """
    Find CSV files waiting to be processed.
    Returns a list of file paths.
    """
    return sorted(input_dir.glob("*.csv"))

def read_csv_in_chunks(file_path, chunksize=50_000):
    """
    Read a CSV file in chunks rather than loading the entire file into memory at once.
    """
    return pd.read_csv(file_path, 
                       chunksize=chunksize,
                       low_memory=False
                       )

if __name__ == "__main__":

    files = discover_files()

    print(f"Found {len(files)} CSV file(s).")

    for file_path in files:
        print(f"\nProcessing file: {file_path.name}")

        total_records = 0

        for chunk in read_csv_in_chunks(file_path):
            total_records += len(chunk)

        print(f"Total records extracted: {total_records}")