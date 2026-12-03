-- =========================================================
-- 1. File audit: one row per source CSV file
-- =========================================================

CREATE TABLE IF NOT EXISTS file_audit (
    file_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_filename VARCHAR(255) NOT NULL,
    file_hash VARCHAR(64) NOT NULL UNIQUE,
    reporting_month DATE NOT NULL,

    file_size_bytes BIGINT,
    status VARCHAR (30) NOT NULL DEFAULT 'pending',

    records_received BIGINT,
    records_loaded BIGINT,

    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processing_started_at TIMESTAMPTZ,
    processing_completed_at TIMESTAMPTZ,

    error_message TEXT,

    CONSTRAINT chk_file_status
        CHECK (status IN ('pending', 'processing', 'completed', 'failed'))

);

-- =========================================================
-- 2. Raw BTS flights: one row per flight record
-- =========================================================

CREATE TABLE IF NOT EXISTS raw_bts_flights (
    raw_flight_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    -- Link each flight to its source file
    file_id BIGINT NOT NULL REFERENCES file_audit(file_id),

    -- Flight identification
    fl_date DATE NOT NULL,
    op_unique_carrier VARCHAR(3) NOT NULL,
    op_carrier_fl_num INTEGER NOT NULL,

    -- Origin airport
    origin_airport_id INTEGER NOT NULL,
    origin_airport_seq_id INTEGER NOT NULL,
    origin_city_market_id INTEGER NOT NULL,
    origin VARCHAR(3) NOT NULL,
    origin_city_name VARCHAR(100) NOT NULL,
    origin_state_abr CHAR(2) NOT NULL,

    -- Destination airport
    dest_airport_id INTEGER NOT NULL,
    dest_airport_seq_id INTEGER NOT NULL,
    dest_city_market_id INTEGER NOT NULL,
    dest VARCHAR(3) NOT NULL,
    dest_city_name VARCHAR(100) NOT NULL,
    dest_state_abr CHAR(2) NOT NULL,

    -- Departure information
    crs_dep_time SMALLINT NOT NULL,
    dep_time SMALLINT,
    dep_delay NUMERIC(8,2),
    dep_delay_new NUMERIC(8,2),
    dep_del15 SMALLINT,

    -- Arrival information
    arr_delay NUMERIC(8,2),
    arr_delay_new NUMERIC(8,2),
    arr_del15 SMALLINT,

    -- Flight outcome
    cancelled BOOLEAN NOT NULL,
    diverted BOOLEAN NOT NULL,
    distance NUMERIC(8,2) NOT NULL,

    -- Pipeline metadata
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_dep_del15 CHECK (dep_del15 IN (0, 1) OR dep_del15 IS NULL),
    CONSTRAINT chk_arr_del15 CHECK (arr_del15 IN (0, 1) OR arr_del15 IS NULL)
);


CREATE TABLE IF NOT EXISTS monthly_delay_metrics (
    metric_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reporting_month DATE NOT NULL,
    region VARCHAR(20) NOT NULL,
    total_flights BIGINT NOT NULL,
    delayed_flights BIGINT NOT NULL,
    delay_rate NUMERIC(8,6) NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_monthly_region
        UNIQUE (reporting_month, region),

    CONSTRAINT chk_region
        CHECK (
            region IN (
                'National',
                'Midwest',
                'South',
                'West',
                'Northeast'
            )
        ),

    CONSTRAINT chk_flight_counts
        CHECK (
            total_flights >= 0
            AND delayed_flights >= 0
            AND delayed_flights <= total_flights
        ),

    CONSTRAINT chk_delay_rate
        CHECK (delay_rate >= 0 AND delay_rate <= 1)
);


CREATE TABLE IF NOT EXISTS forecast_runs (
    forecast_run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model_name VARCHAR(100) NOT NULL,
    forecast_horizon INTEGER NOT NULL,
    training_start_month DATE NOT NULL,
    training_end_month DATE NOT NULL,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) NOT NULL DEFAULT 'completed',

    CONSTRAINT chk_forecast_horizon
        CHECK (forecast_horizon > 0),

    CONSTRAINT chk_forecast_dates
        CHECK (training_end_month >= training_start_month),

    CONSTRAINT chk_forecast_status
        CHECK (status IN ('running', 'completed', 'failed'))
);


CREATE TABLE IF NOT EXISTS forecast_results (
    forecast_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    forecast_run_id BIGINT NOT NULL
        REFERENCES forecast_runs(forecast_run_id)
        ON DELETE CASCADE,

    region VARCHAR(20) NOT NULL,
    forecast_month DATE NOT NULL,
    predicted_delay_rate NUMERIC(8,6) NOT NULL,
    lower_bound NUMERIC(8,6),
    upper_bound NUMERIC(8,6),

    CONSTRAINT chk_forecast_region
        CHECK (
            region IN (
                'National',
                'Midwest',
                'South',
                'West',
                'Northeast'
            )
        ),

    CONSTRAINT chk_predicted_rate
        CHECK (
            predicted_delay_rate >= 0
            AND predicted_delay_rate <= 1
        ),

    CONSTRAINT chk_forecast_bounds
        CHECK (
            (lower_bound IS NULL OR lower_bound >= 0)
            AND (upper_bound IS NULL OR upper_bound <= 1)
            AND (
                lower_bound IS NULL
                OR upper_bound IS NULL
                OR lower_bound <= upper_bound
            )
        ),

    CONSTRAINT uq_forecast_run_region_month
        UNIQUE (forecast_run_id, region, forecast_month)
);

CREATE TABLE IF NOT EXISTS pipeline_jobs (
    event_id UUID PRIMARY KEY,
    bucket_name VARCHAR(255) NOT NULL,
    object_name TEXT NOT NULL,
    object_generation VARCHAR(100) NOT NULL,
    source_filename VARCHAR(255) NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'discovered'
        CHECK (
            status IN (
                'discovered',
                'queued',
                'processing',
                'completed',
                'failed'
            )
        ),

    discovered_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    queued_at TIMESTAMPTZ,
    processing_started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error_message TEXT,

    CONSTRAINT uq_pipeline_gcs_object
        UNIQUE (bucket_name, object_name, object_generation)
);

-- =========================================================
-- 3. Indexes to support common queries
-- =========================================================

CREATE INDEX IF NOT EXISTS idx_raw_flights_file_id
    ON raw_bts_flights(file_id);

CREATE INDEX IF NOT EXISTS idx_raw_flights_date
    ON raw_bts_flights(fl_date);

CREATE INDEX IF NOT EXISTS idx_raw_flights_origin_state
    ON raw_bts_flights(origin_state_abr);

CREATE INDEX IF NOT EXISTS idx_monthly_metrics_month
    ON monthly_delay_metrics(reporting_month);

CREATE INDEX IF NOT EXISTS idx_monthly_metrics_region
    ON monthly_delay_metrics(region);

CREATE INDEX IF NOT EXISTS idx_forecast_results_run
    ON forecast_results(forecast_run_id);

CREATE INDEX IF NOT EXISTS idx_forecast_results_month
    ON forecast_results(forecast_month);

CREATE INDEX IF NOT EXISTS idx_forecast_results_region
    ON forecast_results(region);

CREATE INDEX IF NOT EXISTS idx_pipeline_jobs_status
ON pipeline_jobs (status);