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


-- =========================================================
-- 3. Indexes to support common queries
-- =========================================================

CREATE INDEX IF NOT EXISTS idx_raw_flights_file_id
    ON raw_bts_flights(file_id);

CREATE INDEX IF NOT EXISTS idx_raw_flights_date
    ON raw_bts_flights(fl_date);

CREATE INDEX IF NOT EXISTS idx_raw_flights_origin_state
    ON raw_bts_flights(origin_state_abr);