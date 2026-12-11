from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.jobs.ingest_cms import normalize_columns, read_snapshot
from lakehouse.transform.cms_cleaning import clean_hospitals, clean_hrrp

FIXTURES = Path(__file__).parent / "fixtures"


def _bronze(spark, name):
    """What ingest_cms puts in bronze: all strings, normalised names, a version."""
    df = normalize_columns(read_snapshot(spark, str(FIXTURES / name)))
    return df.withColumn("_source_version", F.lit("2026-10-26"))


def test_bronze_keeps_everything_as_text(spark):
    df = _bronze(spark, "hospitals_sample.csv")
    assert "city_town" in df.columns and "county_parish" in df.columns
    assert dict(df.dtypes)["facility_id"] == "string"
    assert df.where("facility_id = '010001'").count() == 1   # leading zero survived


def test_clean_hospitals(spark):
    rows = {r.facility_id: r for r in clean_hospitals(_bronze(spark, "hospitals_sample.csv")).collect()}
    assert rows["010001"].overall_rating == 4 and rows["010001"].city == "DOTHAN"
    assert rows["010001"].emergency_services is True
    assert rows["011300"].overall_rating is None          # 'Not Available'
    assert rows["024567"].emergency_services is False
    assert rows["024567"].address == "2 OAK AVE, SUITE 100"   # quoted comma parsed correctly
    assert rows["010001"].readm_measures_better == 2


def test_clean_hrrp(spark):
    df = clean_hrrp(_bronze(spark, "hrrp_sample.csv"))
    rows = {(r.facility_id, r.condition): r for r in df.collect()}

    hip = rows[("010001", "HIP_KNEE")]
    assert hip.cms_discharges is None                     # 'N/A'
    assert hip.cms_readmissions is None and hip.readmissions_too_few
    assert hip.predicted_rate == 4.5734

    hf = rows[("010001", "HF")]
    assert hf.cms_readmissions == 136 and not hf.readmissions_too_few
    assert hf.excess_readmission_ratio == 1.0233
    assert hf.period_start == date(2021, 7, 1) and hf.period_end == date(2024, 6, 30)

    assert rows[("010005", "CABG")].predicted_rate is None
    assert {c for (_, c) in rows} == {"AMI", "HF", "PN", "COPD", "CABG", "HIP_KNEE"}