from datetime import date, datetime

from lakehouse.transform import cleaning

T1 = datetime(2026, 1, 1, 10, 0, 0)
T2 = datetime(2026, 1, 1, 11, 0, 0)
META = "created_at timestamp, updated_at timestamp, _ingested_at timestamp, _batch_id string, _source string"


def test_latest_per_key_keeps_newest_version(spark):
    df = spark.createDataFrame(
        [(1, "admitted", T1, T1), (1, "discharged", T2, T2), (2, "admitted", T1, T1)],
        "encounter_id long, status string, updated_at timestamp, _ingested_at timestamp",
    )
    result = {r.encounter_id: r.status for r in cleaning.latest_per_key(df, ["encounter_id"]).collect()}
    assert result == {1: "discharged", 2: "admitted"}


def test_clean_patients_repairs_and_rejects(spark):
    df = spark.createDataFrame(
        [
            (1, "  mrn123 ", "ana", "kim", date(1950, 5, 1), "Female", "2134", T1, T1, T1, "b", "s"),
            (2, "MRN456", "BEN", "LEE", date(2099, 5, 1), " male", "90210", T1, T1, T1, "b", "s"),
            (3, "MRN789", "chen", "wu", date(1960, 1, 1), "X", "12", T1, T1, T1, "b", "s"),
            (None, "MRN000", "dara", "ali", date(1970, 1, 1), "F", "10001", T1, T1, T1, "b", "s"),
        ],
        f"patient_id long, mrn string, first_name string, last_name string, birth_date date, "
        f"sex string, zip_code string, {META}",
    )
    valid, rejected = cleaning.clean_patients(df)
    rows = {r.patient_id: r for r in valid.collect()}

    assert rows[1].mrn == "MRN123" and rows[1].first_name == "Ana"
    assert rows[1].sex == "F" and rows[1].zip_code == "02134"        # leading zero restored
    assert rows[2].sex == "M" and rows[2].birth_date is None and not rows[2].birth_date_valid
    assert rows[3].sex == "U" and rows[3].zip_code is None
    assert [r._dq_reason for r in rejected.collect()] == ["missing_patient_id"]


def test_clean_encounters(spark):
    def enc(eid, pid, fid, cond, dx, status, admit, discharge):
        return (eid, pid, fid, cond, dx, status, admit, discharge, "home", T1, T1, T1, "b", "s")

    df = spark.createDataFrame(
        [
            enc(1, 10, "10001", "  CHF ", "i50.9", " Discharged", T1, T2),   # fixes: ccn, condition, status
            enc(2, 10, "010001", "", "J18.9", "admitted", T1, None),         # condition from ICD-10 code
            enc(3, 11, "010005", "Sepsis", "A41.9", "admitted", T1, None),   # not an HRRP condition
            enc(4, None, None, "HF", "I50.9", "lost", T2, T1),               # everything wrong
        ],
        f"encounter_id long, patient_id long, facility_id string, condition string, primary_dx string, "
        f"status string, admit_ts timestamp, discharge_ts timestamp, discharge_disposition string, {META}",
    )
    valid, rejected = cleaning.clean_encounters(df)
    rows = {r.encounter_id: r for r in valid.collect()}

    assert rows[1].facility_id == "010001" and rows[1].condition == "HF" and rows[1].status == "discharged"
    assert rows[1].condition_raw == "  CHF " and rows[1].primary_dx == "I50.9"
    assert rows[2].condition == "PN"
    assert rows[3].condition == "OTHER"
    assert rejected.first()._dq_reason == (
        "missing_patient_id;missing_facility_id;invalid_status;discharge_before_admit")