import random
from pathlib import Path

from lakehouse.source import simulation as sim

FIXTURES = Path(__file__).parent / "fixtures"


def test_header_and_measure_parsing():
    assert sim.normalize_header("City/Town") == "city_town"
    assert sim.normalize_header("Facility ID") == "facility_id"
    assert sim.measure_to_condition("READM-30-HIP-KNEE-HRRP") == "HIP_KNEE"
    assert sim.measure_to_condition("READM-30-HF-HRRP") == "HF"
    assert sim.measure_to_condition("something else") is None
    assert sim.parse_float("N/A") is None and sim.parse_float("20.5695") == 20.5695


def test_select_facilities_uses_real_ids_and_cms_rates():
    facilities = sim.select_facilities(FIXTURES / "hospitals_sample.csv", FIXTURES / "hrrp_sample.csv", n=10)
    ids = [f.facility_id for f in facilities]
    # leading zeros kept; non-acute hospitals and those with <4 known rates excluded
    assert ids == ["010001", "010005", "010006"]
    first = facilities[0]
    assert first.rates["HF"] == 20.5695 and first.rates["HIP_KNEE"] == 4.5734
    assert facilities[1].rates["CABG"] is None       # 'N/A' in the HRRP file


def test_readmission_probability_falls_back_to_default():
    assert sim.readmission_probability({"HF": 20.0}, "HF") == 0.20
    assert sim.readmission_probability({"HF": None}, "HF") == sim.CONDITIONS["HF"]["default_rate"] / 100


def test_readmission_delay_distribution():
    rng = random.Random(7)
    delays = [sim.readmission_delay(rng, 0.2) for _ in range(20_000)]
    within = sum(1 for d in delays if d is not None and d <= 30) / len(delays)
    later = [d for d in delays if d is not None and d > 30]
    assert 0.18 < within < 0.22
    assert later and all(31 <= d <= 90 for d in later)


def test_dirty_values_are_actually_dirty():
    rng = random.Random(1)
    patients = [sim.new_patient(rng, dirty_rate=1.0) for _ in range(200)]
    assert any(len(p["zip_code"]) < 5 for p in patients)
    assert any(p["birth_date"].year == 2099 for p in patients)
    assert sim.dirty_facility_id(random.Random(3), "010001", 1.0) in ("10001", None)