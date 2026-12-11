from datetime import date, datetime, timedelta

from lakehouse.model import star

D0 = datetime(2026, 3, 1, 10, 0)


def day(n: int, hour: int = 10) -> datetime:
    return D0 + timedelta(days=n, hours=hour - 10)


ENC_SCHEMA = ("encounter_id long, patient_id long, facility_id string, condition string, "
              "primary_dx string, status string, discharge_disposition string, "
              "admit_ts timestamp, discharge_ts timestamp, updated_at timestamp")


def encounters(spark, rows):
    return spark.createDataFrame([(*r, D0) for r in rows], ENC_SCHEMA)


def patients(spark):
    return spark.createDataFrame([(p, date(1950, 1, 1)) for p in range(1, 6)],
                                 "patient_id long, birth_date date")


def test_readmission_flags(spark):
    rows = [
        # patient 1: HF stay, back 10 days after discharge at ANOTHER hospital -> readmission
        (1, 1, "010001", "HF", "I50.9", "discharged", "home", day(0), day(4)),
        (2, 1, "010005", "PN", "J18.9", "discharged", "home", day(14), day(18)),
        # patient 2: back after 31 days -> not a 30-day readmission
        (3, 2, "010001", "AMI", "I21.4", "discharged", "home", day(0), day(3)),
        (4, 2, "010001", "AMI", "I21.4", "admitted", None, day(34), None),
        # patient 3: died -> not an index stay; cancelled visit never counts as "next"
        (5, 3, "010001", "HF", "I50.9", "discharged", "expired", day(0), day(2)),
        (6, 4, "010001", "COPD", "J44.1", "discharged", "home", day(0), day(2)),
        (7, 4, "010001", "COPD", "J44.1", "cancelled", None, day(5), None),
        # patient 5: OTHER condition is never an index stay
        (8, 5, "010001", "OTHER", "A41.9", "discharged", "home", day(0), day(2)),
    ]
    fct = {r.encounter_id: r for r in star.fct_encounters(encounters(spark, rows), patients(spark)).collect()}

    assert fct[1].is_index_stay and fct[1].readmitted_30d
    assert fct[1].days_to_readmission == 10 and fct[1].readmission_encounter_id == 2
    assert fct[3].is_index_stay and not fct[3].readmitted_30d          # 31 days
    assert not fct[5].is_index_stay                                    # expired
    assert fct[6].is_index_stay and not fct[6].readmitted_30d          # cancelled visit ignored
    assert fct[7].status == "cancelled"                                # still in the fact
    assert not fct[8].is_index_stay
    assert fct[1].length_of_stay_days == 4 and fct[1].age_at_admit == 76


def test_mart_excludes_open_windows_and_joins_cms(spark):
    rows = [
        (1, 1, "010001", "HF", "I50.9", "discharged", "home", day(0), day(4)),
        (2, 1, "010001", "HF", "I50.9", "discharged", "home", day(10), day(12)),   # readmission
        (3, 2, "010001", "HF", "I50.9", "discharged", "home", day(1), day(5)),
        (4, 3, "010001", "HF", "I50.9", "discharged", "home", day(60), day(62)),   # window still open
    ]
    fct = star.fct_encounters(encounters(spark, rows), patients(spark))
    hospitals = spark.createDataFrame(
        [("010001", "SOUTHEAST HEALTH", "AL", "Proprietary", 4)],
        "facility_id string, facility_name string, state string, hospital_ownership string, "
        "overall_rating int")
    hrrp = spark.createDataFrame(
        [("010001", "HF", 20.57, 20.10, 1.0233, 653, 136, date(2021, 7, 1), date(2024, 6, 30))],
        "facility_id string, condition string, predicted_rate double, expected_rate double, "
        "excess_readmission_ratio double, cms_discharges int, cms_readmissions int, "
        "period_start date, period_end date")

    mart = star.mart_readmissions(fct, hospitals, hrrp, as_of="2026-05-05").collect()
    assert len(mart) == 1
    m = mart[0]
    # stays 1, 2, 3 are observable (stay 2 itself is an index stay too); stay 4 is too recent
    assert m.index_stays == 3 and m.readmissions_30d == 1 and m.observed_rate == 33.33
    assert m.cms_predicted_rate == 20.57 and m.facility_name == "SOUTHEAST HEALTH"
    assert m.discharge_month == date(2026, 3, 1)


def test_dim_date_and_condition(spark):
    d = star.dim_date(spark, "2026-01-01", "2026-01-07").collect()
    assert len(d) == 7 and d[0].date_key == 20260101 and d[0].day_name == "Thursday"
    conds = {r.condition: r for r in star.dim_condition(spark).collect()}
    assert conds["HIP_KNEE"].hrrp_measure == "READM-30-HIP-KNEE-HRRP" and not conds["OTHER"].is_hrrp