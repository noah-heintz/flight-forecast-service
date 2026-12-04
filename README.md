# Flight Forecast Service

An automated flight-delay data pipeline using BTS flight data, Google Cloud Storage (GCS), RabbitMQ, PostgreSQL, and ARIMA forecasting. The service ingests monthly flight data, calculates historical delay metrics, generates forecasts, and displays results in a Flask dashboard.

Team: Noah Heintz

## Architecture

1. **GCS:** Stores incoming monthly BTS CSV files.
2. **Producer:** Polls GCS for new files and publishes processing messages to RabbitMQ.
3. **RabbitMQ:** Queues file-processing jobs.
4. **ETL workers:** Extract, transform, and load flight data into PostgreSQL.
5. **Analytics:** Calculates monthly arrival-delay rates nationally and across four U.S. regions.
6. **Forecasting:** Generates three-month ARIMA forecasts.
7. **Dashboard:** Displays pipeline status, historical metrics, and forecasts.

flight-forecast-service/
│
├── app/
│   ├── app.py                  # Flask dashboard application
│   ├── templates/
│   │   └── index.html          # Dashboard HTML
│   └── static/
│       ├── css/                # Compiled Tailwind CSS
│       ├── js/                 # Dashboard JavaScript
│       └── src/                # Tailwind source CSS
│
├── analytics/
│   └── aggregate.py            # Monthly delay metric calculations
│
├── config/                     # Application configuration
│
├── database/
│   └── schema.sql              # PostgreSQL table definitions
│
├── forecasting/
│   └── model.py                # ARIMA forecasting
│
├── ingestion/
│   ├── extract.py              # CSV extraction
│   ├── transform.py            # Data validation and transformation
│   ├── load.py                 # PostgreSQL loading and deduplication
│   └── run_etl.py              # ETL execution
│
├── messaging/
│   ├── producer.py             # GCS polling and RabbitMQ publishing
│   ├── consumer.py             # RabbitMQ message processing
│   ├── schema.py               # Message validation
│   └── schemas/                # Versioned message schemas
│
├── monitoring/
│   └── status.py               # Pipeline status monitoring
│
├── orchestration/
│   └── run_pipeline.py         # Starts and coordinates services
│
├── data/
│   ├── incoming/               # Local incoming files
│   └── archive/                # Local archived files
│
├── logs/                       # Application logs
├── tests/                      # Tests
│
├── .env                        # Environment variables (not committed)
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md

## Requirements

- Python 3.9+
- Docker Desktop
- PostgreSQL (provided through Docker)
- RabbitMQ (provided through Docker)
- Google Cloud Storage bucket and Google Cloud credentials
- Node.js/npm (for rebuilding Tailwind CSS, if needed)

## Setup

Clone the repository and navigate to the project directory:

```bash
git clone <repository-url>
cd flight-forecast-service
```

Create and activate a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

Configure the `.env` file with the required database and service credentials. Do not commit this file.

Start the PostgreSQL and RabbitMQ containers using Docker Compose:

```bash
docker compose up -d
```

Authenticate with Google Cloud:

```bash
gcloud auth application-default login
```

Ensure the configured GCS bucket exists and that the application has permission to read, write, and archive objects.

## Running the Application

Start the complete service from the project root:

```bash
python -m orchestration.run_pipeline
```

The orchestrator automatically:

- Starts the configured ETL workers.
- Starts the Flask dashboard.
- Polls GCS for incoming CSV files.
- Publishes discovered files to RabbitMQ.
- Monitors processing jobs.
- Refreshes analytics and forecasts after new jobs finish.

The default configuration uses four workers and a 30-second GCS polling interval.

Open the dashboard at:

[http://127.0.0.1:5000](http://127.0.0.1:5000)

Stop the service with `Ctrl+C`. The orchestrator shuts down its worker and dashboard processes.

## Submitting New Data

1. Download monthly BTS flight data in CSV format.
2. Upload the files to the GCS bucket's `incoming/` directory.
3. Wait for the next polling cycle.
4. Monitor the orchestrator logs and RabbitMQ queue.
5. Wait for all processing jobs to complete.
6. Refresh the dashboard to view updated metrics and forecasts.

Files should follow the expected monthly naming convention (for example, `OCT2026.csv`).

The ETL process uses file hashing to prevent duplicate ingestion. Re-uploading an identical file will not duplicate its records in PostgreSQL.

## Monitoring

Useful interfaces and database tables:

| Component | What to inspect |
|---|---|
| RabbitMQ Management | `http://localhost:15672` |
| Flask Dashboard | `http://127.0.0.1:5000` |
| `pipeline_jobs` | GCS file-processing lifecycle |
| `file_audit` | ETL ingestion history |
| `raw_bts_flights` | Raw flight records |
| `monthly_delay_metrics` | Aggregated monthly delay rates |
| `forecast_runs` | Forecast execution history |
| `forecast_results` | Generated forecast values |

## Important Notes

- The service uses GCS polling rather than event notifications.
- The dashboard displays the latest results available in PostgreSQL; refresh the browser after processing and forecasting finish.
- Forecasts use an ARIMA(1,0,0) model with a three-month forecast horizon.
- The project is designed as an end-to-end data engineering and forecasting demonstration.
