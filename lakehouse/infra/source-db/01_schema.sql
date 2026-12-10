-- Source system: a small (synthetic) electronic health record (EHR) database.
-- Runs automatically the first time the source-db container starts.
-- All patients are fake; hospitals are real CMS facility ids (CCNs).

-- ---------------------------------------------------------------- clinical data
CREATE TABLE patients (
    patient_id   BIGSERIAL PRIMARY KEY,
    mrn          TEXT,               -- medical record number, as typed at registration
    first_name   TEXT,
    last_name    TEXT,
    birth_date   DATE,
    sex          TEXT,               -- free text: 'F', 'female', 'M ', 'U', ...
    zip_code     TEXT,               -- sometimes loses its leading zero
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE encounters (
    encounter_id          BIGSERIAL PRIMARY KEY,
    patient_id            BIGINT,            -- deliberately no FK: real sources are messy
    facility_id           TEXT,              -- CMS Certification Number, e.g. '010001'
    condition             TEXT,              -- reason for admission, free text
    primary_dx            TEXT,              -- ICD-10-CM code
    status                TEXT,              -- admitted | discharged | cancelled
    admit_ts              TIMESTAMPTZ,       -- clinical (simulated) time
    discharge_ts          TIMESTAMPTZ,
    discharge_disposition TEXT,              -- home | home_health | snf | transfer | ama | expired
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN  NEW;
END;
$$ LANGUAGE plpgsql;


CREATE TRIGGER  patients_touch BEFORE UPDATE ON patients FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER  encounters_touch BEFORE UPDATE ON encounters FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

-- REMINDER -> script only runs once so we dont have to worry about duplicate indexes

CREATE INDEX ON patients (updated_at);
CREATE INDEX ON encounters (updated_at);
CREATE INDEX ON encounters (status);

CREATE TABLE sim_clock(
    id INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    sim_date DATE NOT NULL
);

-- Real Hospitals the simulatr uses for its synthetic patients.  All patients are fake; hospitals are real CMS facility ids (CCNs).
CREATE TABLE sim_facilities (
    facility_id    TEXT PRIMARY KEY,
    facility_name  TEXT,
    state          TEXT,
    rate_ami       NUMERIC, rate_hf    NUMERIC, rate_pn       NUMERIC,
    rate_copd      NUMERIC, rate_cabg  NUMERIC, rate_hip_knee NUMERIC
);

-- Readmissions decided at discharge time, waiting for their simulated day
CREATE TABLE sim_readmission_queue (
    patient_id   BIGINT,
    facility_id  TEXT,
    condition    TEXT,
    due_date     DATE
);







