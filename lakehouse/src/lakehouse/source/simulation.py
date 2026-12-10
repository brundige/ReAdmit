"""Pure simulation logic for the synthetic EHR (no database access - easy to test).

The six HRRP conditions are the cohorts CMS uses to measure 30-day
readmissions. Each has the free-text names clinicians type, typical ICD-10
codes, a length-of-stay range and a fallback readmission rate (used when CMS
has no predicted rate for a hospital).
"""
import csv
import random
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

CONDITIONS = {
    "AMI": dict(weight=0.14, los=(3, 6), default_rate=14.0, dx=["I21.4", "I21.09", "I21.19"],
                names=["Acute myocardial infarction", "AMI", "Heart attack", "acute MI"]),
    "HF": dict(weight=0.24, los=(3, 7), default_rate=20.0, dx=["I50.9", "I50.23", "I11.0"],
               names=["Heart failure", "HF", "CHF", "congestive heart failure"]),
    "PN": dict(weight=0.20, los=(3, 6), default_rate=16.0, dx=["J18.9", "J18.1", "J15.9"],
               names=["Pneumonia", "PNA", "pneumonia", "Community acquired pneumonia"]),
    "COPD": dict(weight=0.14, los=(3, 5), default_rate=17.0, dx=["J44.1", "J44.0"],
                 names=["COPD", "COPD exacerbation", "Chronic obstructive pulmonary disease"]),
    "CABG": dict(weight=0.05, los=(5, 9), default_rate=11.0, dx=["I25.10", "I25.110"],
                 names=["CABG", "Coronary artery bypass graft", "bypass surgery"]),
    "HIP_KNEE": dict(weight=0.08, los=(1, 3), default_rate=4.5, dx=["M17.11", "M17.12", "M16.11"],
                     names=["Total knee replacement", "Total hip replacement", "THA/TKA",
                            "Hip/knee arthroplasty"]),
    "OTHER": dict(weight=0.15, los=(2, 6), default_rate=12.0, dx=["K35.80", "N39.0", "A41.9", "K80.20"],
                  names=["Appendicitis", "UTI", "Sepsis", "Gallstones", "Cellulitis"]),
}
HRRP_CONDITIONS = [c for c in CONDITIONS if c != "OTHER"]

DISPOSITIONS = {"home": 0.56, "home_health": 0.15, "snf": 0.16, "transfer": 0.03, "ama": 0.02,
                "expired": 0.03, "hospice": 0.05}

FIRST = ["Ana", "Ben", "Chen", "Dara", "Eli", "Fatima", "Gus", "Hana", "Ivan", "Jo", "Kai",
         "Lena", "Marco", "Nia", "Omar", "Priya", "Quinn", "Rosa", "Sam", "Tara", "Uma", "Victor"]
LAST = ["Smith", "Garcia", "Kim", "Okafor", "Novak", "Rossi", "Silva", "Tanaka", "Muller",
        "Dubois", "Patel", "Jones", "Lee", "Brown", "Haddad", "Nguyen", "Cohen", "Ali"]
SEX_VARIANTS = {"F": ["F", "F", "F", "Female", "f", "female "], "M": ["M", "M", "M", "Male", "m", " male"]}


def normalize_header(name: str) -> str:
    """'City/Town' -> 'city_town', 'Facility ID' -> 'facility_id'."""
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()


def measure_to_condition(measure_name: str) -> str | None:
    """'READM-30-HIP-KNEE-HRRP' -> 'HIP_KNEE'."""
    m = re.fullmatch(r"READM-30-(.+)-HRRP", (measure_name or "").strip())
    return m.group(1).replace("-", "_") if m else None


def parse_float(value: str) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None  # 'N/A', 'Too Few to Report', ''


def _read_csv(path: Path) -> list[dict]:
    with open(path, newline="", encoding="utf-8-sig") as f:
        return [{normalize_header(k): (v or "").strip() for k, v in row.items()}
                for row in csv.DictReader(f)]


@dataclass
class Facility:
    facility_id: str
    facility_name: str
    state: str
    rates: dict  # condition -> CMS predicted readmission rate (percent) or None


def select_facilities(hospitals_csv: Path, hrrp_csv: Path, n: int = 50, seed: int = 42) -> list[Facility]:
    """Pick n real acute-care hospitals with ER services and enough HRRP data."""
    rates: dict[str, dict] = {}
    for row in _read_csv(hrrp_csv):
        cond = measure_to_condition(row.get("measure_name", ""))
        if cond:
            rate = parse_float(row.get("predicted_readmission_rate"))
            rates.setdefault(row["facility_id"], {})[cond] = rate

    candidates = []
    for row in _read_csv(hospitals_csv):
        fid = row.get("facility_id", "")
        known = [r for r in rates.get(fid, {}).values() if r is not None]
        if (row.get("hospital_type") == "Acute Care Hospitals"
                and row.get("emergency_services") == "Yes" and len(known) >= 4):
            candidates.append(Facility(fid, row.get("facility_name", ""), row.get("state", ""), rates[fid]))
    if not candidates:
        raise RuntimeError("No eligible hospitals found - are these the right CMS files?")
    rng = random.Random(seed)
    return sorted(rng.sample(candidates, k=min(n, len(candidates))), key=lambda f: f.facility_id)


def readmission_probability(rates: dict, condition: str) -> float:
    """CMS predicted rate for this hospital/condition, else the condition default."""
    rate = rates.get(condition)
    return (rate if rate is not None else CONDITIONS[condition]["default_rate"]) / 100


# -------------------------------------------------------------- random draws --
def pick_condition(rng: random.Random) -> str:
    names = list(CONDITIONS)
    return rng.choices(names, weights=[CONDITIONS[c]["weight"] for c in names])[0]


def pick_disposition(rng: random.Random) -> str:
    return rng.choices(list(DISPOSITIONS), weights=list(DISPOSITIONS.values()))[0]


def length_of_stay(rng: random.Random, condition: str) -> int:
    lo, hi = CONDITIONS[condition]["los"]
    return rng.randint(lo, hi)


def readmission_delay(rng: random.Random, probability: float) -> int | None:
    """Days until the patient comes back, or None.

    Within 30 days with the given probability; some patients come back later
    (31-90 days) - those must NOT count as 30-day readmissions.
    """
    if rng.random() < probability:
        return rng.randint(1, 30)
    if rng.random() < 0.08:
        return rng.randint(31, 90)
    return None


def random_ts(rng: random.Random, day: date, start_hour: int = 0, end_hour: int = 23) -> datetime:
    t = time(rng.randint(start_hour, end_hour), rng.randint(0, 59), rng.randint(0, 59))
    return datetime.combine(day, t, tzinfo=timezone.utc)


# ---------------------------------------------------------------- records --
def new_patient(rng: random.Random, dirty_rate: float) -> dict:
    sex = rng.choice(["F", "M"])
    first, last = rng.choice(FIRST), rng.choice(LAST)
    birth = date(1935, 1, 1) + timedelta(days=rng.randint(0, 365 * 60))
    zip_code = f"{rng.randint(1000, 99999):05d}"
    mrn = f"MRN{rng.randint(10**7, 10**8 - 1)}"
    sex_value = rng.choice(SEX_VARIANTS[sex])
    if rng.random() < dirty_rate:
        problem = rng.choice(["zip", "birth", "mrn", "sex"])
        if problem == "zip":
            zip_code = str(int(zip_code))          # spreadsheet ate the leading zero
        elif problem == "birth":
            birth = date(2099, birth.month, min(birth.day, 28))  # typo'd year
        elif problem == "mrn":
            mrn = f"  {mrn.lower()} "
        else:
            sex_value = rng.choice(["", "X", "unknown"])
    return dict(mrn=mrn, first_name=first, last_name=last, birth_date=birth, sex=sex_value, zip_code=zip_code)


def condition_text(rng: random.Random, condition: str, dirty_rate: float) -> tuple[str, str]:
    """(free-text condition, ICD-10 code) as a clinician might enter them."""
    text = rng.choice(CONDITIONS[condition]["names"])
    if rng.random() < dirty_rate:
        text = rng.choice(["", f"  {text.upper()} ", text.lower()])
    return text, rng.choice(CONDITIONS[condition]["dx"])


def dirty_facility_id(rng: random.Random, facility_id: str, dirty_rate: float) -> str | None:
    if rng.random() < dirty_rate:
        return rng.choice([facility_id.lstrip("0"), None])  # lost leading zero / missing
    return facility_id