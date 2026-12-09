# 04 · The sources: real CMS data and a synthetic EHR

> **Goal:** set up the two sources the pipeline ingests: **real public hospital data**
> from the Centers for Medicare & Medicaid Services (CMS), and a **synthetic
> electronic health record (EHR)** database that keeps generating patients, hospital
> stays and readmissions at those real hospitals.

## The business question

Under the **Hospital Readmissions Reduction Program (HRRP)**, Medicare reduces
payments to hospitals whose patients come back too often within 30 days of discharge,
for six conditions:

| Code | Condition |
|---|---|
| `AMI` | Acute myocardial infarction (heart attack) |
| `HF` | Heart failure |
| `PN` | Pneumonia |
| `COPD` | Chronic obstructive pulmonary disease |
| `CABG` | Coronary artery bypass graft surgery |
| `HIP_KNEE` | Elective total hip/knee replacement |

Our platform answers: **"What is each hospital's 30-day readmission rate per
condition, from our own patient data, and how does it compare with what CMS
publishes?"** That needs both sources.

## Source 1 · CMS Provider Data (real, public)

| Dataset | Id | What's in it |
|---|---|---|
| **Hospital General Information** | `xubh-q36u` | One row per Medicare-approved hospital: name, address, type, ownership, emergency services, overall star rating (several thousand rows) |
| **Hospital Readmissions Reduction Program** | `9n3s-kdb3` | One row per hospital × condition: discharges, readmissions, predicted/expected rates, *excess readmission ratio* |

Things you'll handle in later chapters, all real quirks of these files:

- **Facility ID** (the CMS Certification Number, CCN) is text with **leading zeros**:
  `010001`. Read it as a number and you've corrupted the join key.
- Placeholders instead of NULLs: `Not Available`, `N/A`, and in the HRRP file
  `Too Few to Report` (privacy suppression for small counts).
- US-style dates (`07/01/2021`), headers with spaces and slashes (`City/Town`).
- **Full snapshots, published a few times a year.** No `updated_at`: each release is
  the complete current picture.

### How we fetch it: check metadata first, download only when new

Every CMS dataset has a metadata ("metastore") endpoint. Open this in your browser:

```text
https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items/9n3s-kdb3
```

Two fields matter: `modified` (when CMS last published) and
`distribution[].downloadURL` (the current CSV). The download URL **changes with
every release**, so never hard-code it. Our downloader reads the metadata on every
run and downloads only if it doesn't already have that `modified` version. Checking
daily costs one tiny HTTP request.

Downloaded files go to a **landing zone**, exactly as received:

```text
data/landing/cms/
├── hospitals/2026-10-26/Hospital_General_Information_2.csv
│                        _metadata.json
└── hrrp/2026-01-26/FY_2026_Hospital_Readmissions_Reduction_Program_Hospital.csv
                    _metadata.json
```

Why keep raw files when bronze will hold the same data? Because the landing zone is
your *evidence*: if CMS republishes or you find a parsing bug, you re-read the
original bytes. `_metadata.json` is written **last**, so a crashed half-download is
never mistaken for a complete snapshot.

### Steps

**`src/lakehouse/source/cms.py`**

```python
"""Download CMS Provider Data files into the landing zone - only when CMS publishes a new version.

Every CMS dataset has a metadata endpoint (the "metastore") that says when it
was last modified and where the current CSV lives:

    https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items/<id>

We check that first. If we already have the file for that `modified` date we
do nothing; otherwise we download it to

    <LANDING_DIR>/cms/<dataset>/<modified>/<original file name>.csv

plus a _metadata.json recording where it came from. Files in the landing zone
are never edited: they are the raw evidence of what CMS published.

Usage:
    python -m lakehouse.source.cms                      # check + download all datasets
    python -m lakehouse.source.cms --dataset hrrp       # just one
    python -m lakehouse.source.cms --dataset hrrp --file ~/Downloads/FY_2026_....csv
        # offline: register a CSV you downloaded in the browser
"""
import argparse
import json
import shutil
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from lakehouse.config import CMS_DATASETS, settings

METASTORE = "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items/{id}"
HEADERS = {"User-Agent": "lakehouse-tutorial/1.0 (learning project)"}


def fetch_metadata(dataset_id: str) -> dict:
    req = urllib.request.Request(METASTORE.format(id=dataset_id), headers=HEADERS)
    with urllib.request.urlopen(req, timeout=60) as resp:
        meta = json.load(resp)
    csvs = [d for d in meta.get("distribution", []) if str(d.get("downloadURL", "")).endswith(".csv")]
    if not csvs:
        raise RuntimeError(f"{dataset_id}: no CSV distribution in metastore response")
    return {
        "dataset_id": dataset_id,
        "title": meta.get("title"),
        "modified": meta["modified"][:10],  # 'YYYY-MM-DD'
        "download_url": csvs[0]["downloadURL"],
    }


def snapshot_dir(dataset: str, modified: str) -> Path:
    return Path(settings.landing_dir) / "cms" / dataset / modified


def landed_snapshots(dataset: str) -> list[str]:
    """Modified-dates already in the landing zone, oldest first."""
    root = Path(settings.landing_dir) / "cms" / dataset
    if not root.exists():
        return []
    return sorted(p.name for p in root.iterdir() if (p / "_metadata.json").exists())


def _write_metadata(target: Path, meta: dict) -> None:
    meta = {**meta, "downloaded_at": datetime.now(timezone.utc).isoformat()}
    (target / "_metadata.json").write_text(json.dumps(meta, indent=2))


def download(dataset: str) -> Path | None:
    meta = fetch_metadata(CMS_DATASETS[dataset])
    target = snapshot_dir(dataset, meta["modified"])
    if (target / "_metadata.json").exists():
        print(f"[cms] {dataset}: already have version {meta['modified']}, nothing to do")
        return None

    target.mkdir(parents=True, exist_ok=True)
    file_name = meta["download_url"].rsplit("/", 1)[-1]
    tmp = target / (file_name + ".part")
    print(f"[cms] {dataset}: new version {meta['modified']}, downloading {meta['download_url']}")
    req = urllib.request.Request(meta["download_url"], headers=HEADERS)
    with urllib.request.urlopen(req, timeout=300) as resp, open(tmp, "wb") as out:
        shutil.copyfileobj(resp, out)
    tmp.rename(target / file_name)          # only complete files get their real name
    _write_metadata(target, meta)           # written last = "this snapshot is complete"
    print(f"[cms] {dataset}: saved {target / file_name}")
    return target


def register_local_file(dataset: str, csv_path: str, modified: str | None = None) -> Path:
    """Offline alternative: put a manually downloaded CSV into the landing zone."""
    src = Path(csv_path).expanduser()
    modified = modified or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    target = snapshot_dir(dataset, modified)
    target.mkdir(parents=True, exist_ok=True)
    shutil.copy(src, target / src.name)
    _write_metadata(target, {"dataset_id": CMS_DATASETS[dataset], "modified": modified,
                             "download_url": f"file://{src}"})
    print(f"[cms] {dataset}: registered {src.name} as version {modified}")
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dataset", choices=sorted(CMS_DATASETS), default=None)
    parser.add_argument("--file", help="register a local CSV instead of downloading")
    parser.add_argument("--modified", help="version date for --file (default: today)")
    args = parser.parse_args()

    if args.file:
        if not args.dataset:
            parser.error("--file needs --dataset")
        register_local_file(args.dataset, args.file, args.modified)
        return
    for dataset in [args.dataset] if args.dataset else CMS_DATASETS:
        download(dataset)


if __name__ == "__main__":
    main()
```

Notes:

- Standard library only (`urllib`, `json`). No extra dependency for two HTTP calls.
- The file is written as `*.part` and renamed when complete: a classic pattern for
  "readers never see partial files".
- `--file` lets you register a CSV you downloaded in a browser, in case you're behind
  a proxy that blocks Python.

Create the landing folder and run it from the project root:

```bash
$ mkdir -p data/landing
$ python -m lakehouse.source.cms
[cms] hospitals: new version 2026-10-26, downloading https://data.cms.gov/...
[cms] hospitals: saved data/landing/cms/hospitals/2026-10-26/Hospital_General_Information_2.csv
[cms] hrrp: new version 2026-01-26, downloading https://data.cms.gov/...
```

Run it again: `already have version …, nothing to do`.

> Your version dates will differ: CMS will have published since this was written.
> That's the point of reading the metadata.

Open both CSVs in PyCharm (it has a CSV table viewer) and find: a `Too Few to
Report`, a `Not Available` star rating, and a Facility ID starting with `0`.

## Source 2 · A synthetic EHR (fake patients, real hospitals)

Patient-level data is protected health information (PHI), so we **simulate** it.
The simulation is grounded in the real files:

- It picks **50 real acute-care hospitals** (with emergency departments and enough
  HRRP data) from the CMS files.
- When a patient is discharged, the chance they're readmitted within 30 days is that
  hospital's **real CMS predicted readmission rate** for the condition. So when you
  compute rates in gold, they should land near CMS's numbers, which makes a built-in
  sanity check for your pipeline.
- Readmissions follow HRRP rules: back **for any reason, to any hospital**. Some
  patients return after 31–90 days, which must *not* count.

### Clinical time vs processing time

A hospital stay has *clinical* timestamps (`admit_ts`, `discharge_ts`) and
*processing* timestamps (`created_at`, `updated_at`: when the row was written).
They're different things, and pipelines need both:

- **Processing time** drives incremental ingestion ("what changed since last run?").
- **Clinical time** drives the analysis ("readmitted within 30 days of discharge?").

The simulator makes the difference obvious: it runs a **simulated clock**. Each tick
is one clinical day. Starting a year in the past, it catches up to today, then keeps
generating "today" slices. A year of clinical history is written in a minute of real
time.

### Schema

**`infra/source-db/01_schema.sql`**

```sql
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

-- Keep updated_at honest: any UPDATE bumps it automatically.
-- Incremental ingestion (chapter 05) depends on this column.
CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER patients_touch   BEFORE UPDATE ON patients   FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER encounters_touch BEFORE UPDATE ON encounters FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

CREATE INDEX ON patients   (updated_at);
CREATE INDEX ON encounters (updated_at);
CREATE INDEX ON encounters (status);

-- ---------------------------------------------------- simulator bookkeeping
-- Not part of the "real" EHR and never ingested: the generator's own state.
CREATE TABLE sim_clock (
    id        INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    sim_date  DATE NOT NULL
);

-- The real hospitals the simulation uses, with each one's CMS predicted
-- 30-day readmission rate per HRRP condition (copied from the HRRP file).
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
```

Notice what's *missing*: no foreign keys, free-text `condition`, `sex` and `status`,
`zip_code` as text that sometimes lost its leading zero. EHR exports look like this.
The `sim_*` tables are the simulator's private state: never ingested, like the
internal tables of a real application you wouldn't extract.

### Add the service

Add to `services:` in `docker-compose.yml`:

```yaml
  # ---------------------------------------------------------- source system
  source-db:
    image: postgres:17
    environment:
      POSTGRES_DB: ehr
      POSTGRES_USER: ${SOURCE_USER}
      POSTGRES_PASSWORD: ${SOURCE_PASSWORD}
    ports:
      - "5433:5432"
    volumes:
      - source-db-data:/var/lib/postgresql/data
      - ./infra/source-db:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${SOURCE_USER} -d ehr"]
      interval: 5s
      retries: 10
```

and add `source-db-data:` under the top-level `volumes:`.

- Port **5433** on your machine avoids clashing with any Postgres you already run.
- Files in `/docker-entrypoint-initdb.d` run **only when the data volume is empty**.
  To apply schema changes later:
  `docker compose rm -sf source-db && docker volume rm lakehouse_source-db-data`.

```bash
$ docker compose up -d source-db
$ docker compose exec source-db psql -U ehr -d ehr -c '\dt'
```

### The simulation logic (pure Python, tested)

**`src/lakehouse/source/simulation.py`**

```python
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
```

It's kept free of database code on purpose, so it can be unit-tested with small
fixture files shaped like the real CMS CSVs:

**`tests/test_simulation.py`**

```python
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
```

The fixtures live in `tests/fixtures/`. Create them with a handful of rows copied
from the real files (keep the header line exactly), or use these:

**`tests/fixtures/hospitals_sample.csv`**

```text
Facility ID,Facility Name,Address,City/Town,State,ZIP Code,County/Parish,Telephone Number,Hospital Type,Hospital Ownership,Emergency Services,Meets criteria for birthing friendly designation,Hospital overall rating,Hospital overall rating footnote,MORT Group Measure Count,Count of Facility MORT Measures,Count of MORT Measures Better,Count of MORT Measures No Different,Count of MORT Measures Worse,MORT Group Footnote,Safety Group Measure Count,Count of Facility Safety Measures,Count of Safety Measures Better,Count of Safety Measures No Different,Count of Safety Measures Worse,Safety Group Footnote,READM Group Measure Count,Count of Facility READM Measures,Count of READM Measures Better,Count of READM Measures No Different,Count of READM Measures Worse,READM Group Footnote,Pt Exp Group Measure Count,Count of Facility Pt Exp Measures,Pt Exp Group Footnote,TE Group Measure Count,Count of Facility TE Measures,TE Group Footnote
010001,SOUTHEAST HEALTH MEDICAL CENTER,1108 ROSS CLARK CIRCLE,DOTHAN,AL,36301,HOUSTON,(334) 793-8701,Acute Care Hospitals,Government - Hospital District or Authority,Yes,Y,4,,7,6,0,6,0,,8,7,1,6,0,,11,10,2,7,1,,8,8,,12,11,
010005,MARSHALL MEDICAL CENTERS,2505 U S HIGHWAY 431 NORTH,BOAZ,AL,35957,MARSHALL,(256) 593-8310,Acute Care Hospitals,Government - Hospital District or Authority,Yes,,3,,7,6,0,6,0,,8,6,0,6,0,,11,9,0,9,0,,8,8,,12,10,
010006,NORTH ALABAMA MEDICAL CENTER,1701 VETERANS DRIVE,FLORENCE,AL,35630,LAUDERDALE,(256) 768-8400,Acute Care Hospitals,Proprietary,Yes,,2,,7,5,0,5,0,,8,6,0,5,1,,11,9,0,8,1,,8,8,,12,9,
010007,MIZELL MEMORIAL HOSPITAL,702 N MAIN ST,OPP,AL,36467,COVINGTON,(334) 493-3541,Acute Care Hospitals,Voluntary non-profit - Private,Yes,,1,,7,3,0,3,0,,8,1,0,1,0,,11,5,0,5,0,,8,8,,12,8,
011300,SAMPLE CRITICAL ACCESS HOSPITAL,1 MAIN ST,TOWN,AL,36000,COUNTY,(334) 000-0000,Critical Access Hospitals,Government - Local,Yes,,Not Available,16,7,Not Available,Not Available,Not Available,Not Available,5,8,Not Available,Not Available,Not Available,Not Available,5,11,Not Available,Not Available,Not Available,Not Available,5,8,Not Available,5,12,4,
024567,SAMPLE PSYCHIATRIC HOSPITAL,"2 OAK AVE, SUITE 100",ANCHORAGE,AK,99501,ANCHORAGE,(907) 000-0000,Psychiatric,Proprietary,No,,Not Available,16,7,Not Available,Not Available,Not Available,Not Available,5,8,Not Available,Not Available,Not Available,Not Available,5,11,Not Available,Not Available,Not Available,Not Available,5,8,Not Available,5,12,Not Available,5
```

**`tests/fixtures/hrrp_sample.csv`**

```text
Facility Name,Facility ID,State,Measure Name,Number of Discharges,Footnote,Excess Readmission Ratio,Predicted Readmission Rate,Expected Readmission Rate,Number of Readmissions,Start Date,End Date
SOUTHEAST HEALTH MEDICAL CENTER,010001,AL,READM-30-HIP-KNEE-HRRP,N/A,,0.9875,4.5734,4.6311,Too Few to Report,07/01/2021,06/30/2024
SOUTHEAST HEALTH MEDICAL CENTER,010001,AL,READM-30-CABG-HRRP,137,,0.9531,10.3960,10.9078,13,07/01/2021,06/30/2024
SOUTHEAST HEALTH MEDICAL CENTER,010001,AL,READM-30-AMI-HRRP,273,,0.9370,13.2998,14.1948,33,07/01/2021,06/30/2024
SOUTHEAST HEALTH MEDICAL CENTER,010001,AL,READM-30-COPD-HRRP,122,,0.9823,16.6384,16.9389,19,07/01/2021,06/30/2024
SOUTHEAST HEALTH MEDICAL CENTER,010001,AL,READM-30-PN-HRRP,507,,0.9871,15.7529,15.9591,79,07/01/2021,06/30/2024
SOUTHEAST HEALTH MEDICAL CENTER,010001,AL,READM-30-HF-HRRP,653,,1.0233,20.5695,20.1010,136,07/01/2021,06/30/2024
MARSHALL MEDICAL CENTERS,010005,AL,READM-30-HIP-KNEE-HRRP,N/A,5,N/A,N/A,N/A,N/A,07/01/2021,06/30/2024
MARSHALL MEDICAL CENTERS,010005,AL,READM-30-CABG-HRRP,N/A,5,N/A,N/A,N/A,N/A,07/01/2021,06/30/2024
MARSHALL MEDICAL CENTERS,010005,AL,READM-30-AMI-HRRP,88,,1.0120,14.1000,13.9330,14,07/01/2021,06/30/2024
MARSHALL MEDICAL CENTERS,010005,AL,READM-30-COPD-HRRP,140,,1.0510,18.0100,17.1360,27,07/01/2021,06/30/2024
MARSHALL MEDICAL CENTERS,010005,AL,READM-30-PN-HRRP,301,,0.9950,16.1000,16.1810,48,07/01/2021,06/30/2024
MARSHALL MEDICAL CENTERS,010005,AL,READM-30-HF-HRRP,402,,1.0400,21.0300,20.2210,88,07/01/2021,06/30/2024
NORTH ALABAMA MEDICAL CENTER,010006,AL,READM-30-HIP-KNEE-HRRP,120,,1.1010,5.0100,4.5500,Too Few to Report,07/01/2021,06/30/2024
NORTH ALABAMA MEDICAL CENTER,010006,AL,READM-30-CABG-HRRP,N/A,5,N/A,N/A,N/A,N/A,07/01/2021,06/30/2024
NORTH ALABAMA MEDICAL CENTER,010006,AL,READM-30-AMI-HRRP,150,,0.9800,13.5000,13.7750,20,07/01/2021,06/30/2024
NORTH ALABAMA MEDICAL CENTER,010006,AL,READM-30-COPD-HRRP,95,,1.0000,17.0000,17.0000,16,07/01/2021,06/30/2024
NORTH ALABAMA MEDICAL CENTER,010006,AL,READM-30-PN-HRRP,210,,1.0200,16.5000,16.1760,35,07/01/2021,06/30/2024
NORTH ALABAMA MEDICAL CENTER,010006,AL,READM-30-HF-HRRP,310,,0.9700,19.5000,20.1030,60,07/01/2021,06/30/2024
MIZELL MEMORIAL HOSPITAL,010007,AL,READM-30-HIP-KNEE-HRRP,N/A,1,N/A,N/A,N/A,N/A,07/01/2021,06/30/2024
MIZELL MEMORIAL HOSPITAL,010007,AL,READM-30-CABG-HRRP,N/A,1,N/A,N/A,N/A,N/A,07/01/2021,06/30/2024
MIZELL MEMORIAL HOSPITAL,010007,AL,READM-30-AMI-HRRP,N/A,1,N/A,N/A,N/A,N/A,07/01/2021,06/30/2024
MIZELL MEMORIAL HOSPITAL,010007,AL,READM-30-COPD-HRRP,40,,1.0300,17.9000,17.3790,Too Few to Report,07/01/2021,06/30/2024
MIZELL MEMORIAL HOSPITAL,010007,AL,READM-30-PN-HRRP,60,,1.0100,16.4000,16.2380,10,07/01/2021,06/30/2024
MIZELL MEMORIAL HOSPITAL,010007,AL,READM-30-HF-HRRP,55,,1.0050,20.3000,20.1990,11,07/01/2021,06/30/2024
```

```bash
$ pytest -q tests/test_simulation.py
```

### The generator (database side)

**`src/lakehouse/source/generator.py`**

```python
"""Simulates a hospital network's EHR, one simulated day per tick.

Each tick:
  1. advances the simulation clock by one day (until it catches up with today;
     after that every tick is a slice of "today")
  2. admits patients (new and returning) to real CMS hospitals
  3. discharges patients whose stay is over and decides, using the hospital's
     real CMS predicted readmission rate, whether they'll be back within 30 days
  4. admits the readmissions that are due today
  5. cancels the occasional admission

About 4% of records are deliberately dirty (see simulation.py) so the silver
layer has real cleaning work to do.

First run needs the CMS files in the landing zone (python -m lakehouse.source.cms):
the hospitals are picked from them.

Usage:
    python -m lakehouse.source.generator --ticks 365   # backfill a year of history
    python -m lakehouse.source.generator               # one tick
    python -m lakehouse.source.generator --loop 10     # forever, every 10 s
"""
import argparse
import random
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import psycopg

from lakehouse.config import settings
from lakehouse.source import cms
from lakehouse.source import simulation as sim

DIRTY_RATE = 0.04
DAILY_ADMISSIONS = (60, 100)   # across all hospitals, per simulated day
LIVE_TICKS_PER_DAY = 24        # once caught up, each tick is ~1/24 of a day's activity
HISTORY_DAYS = 365

rng = random.Random()


# ----------------------------------------------------------------- setup --
def latest_landed_csv(dataset: str) -> Path:
    versions = cms.landed_snapshots(dataset)
    if not versions:
        raise SystemExit(f"No CMS '{dataset}' file in {settings.landing_dir}. "
                         "Run: python -m lakehouse.source.cms")
    return next(cms.snapshot_dir(dataset, versions[-1]).glob("*.csv"))


def ensure_setup(cur) -> None:
    cur.execute("SELECT count(*) FROM sim_facilities")
    if cur.fetchone()[0] == 0:
        facilities = sim.select_facilities(latest_landed_csv("hospitals"), latest_landed_csv("hrrp"))
        cur.executemany(
            "INSERT INTO sim_facilities VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [(f.facility_id, f.facility_name, f.state,
              *[f.rates.get(c) for c in ["AMI", "HF", "PN", "COPD", "CABG", "HIP_KNEE"]])
             for f in facilities],
        )
        print(f"seeded {len(facilities)} real hospitals, e.g. {facilities[0].facility_name}")
    cur.execute("SELECT count(*) FROM sim_clock")
    if cur.fetchone()[0] == 0:
        start = datetime.now(timezone.utc).date() - timedelta(days=HISTORY_DAYS)
        cur.execute("INSERT INTO sim_clock (sim_date) VALUES (%s)", (start,))


def load_facilities(cur) -> dict[str, dict]:
    cur.execute("SELECT facility_id, rate_ami, rate_hf, rate_pn, rate_copd, rate_cabg, rate_hip_knee "
                "FROM sim_facilities")
    out = {}
    for fid, *rates in cur.fetchall():
        out[fid] = dict(zip(["AMI", "HF", "PN", "COPD", "CABG", "HIP_KNEE"],
                            [float(r) if r is not None else None for r in rates]))
    return out


def advance_clock(cur) -> tuple[date, float]:
    """Returns (simulated day, share of a day's volume this tick represents)."""
    cur.execute("SELECT sim_date FROM sim_clock")
    sim_date = cur.fetchone()[0]
    today = datetime.now(timezone.utc).date()
    if sim_date < today:
        sim_date += timedelta(days=1)
        cur.execute("UPDATE sim_clock SET sim_date = %s", (sim_date,))
        return sim_date, 1.0
    return today, 1 / LIVE_TICKS_PER_DAY


# ------------------------------------------------------------ activities --
def admit(cur, patient_id, facility_id, condition, day: date) -> None:
    text, dx = sim.condition_text(rng, condition, DIRTY_RATE)
    cur.execute(
        "INSERT INTO encounters (patient_id, facility_id, condition, primary_dx, status, admit_ts) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (None if rng.random() < DIRTY_RATE / 4 else patient_id,
         sim.dirty_facility_id(rng, facility_id, DIRTY_RATE),
         text, dx,
         rng.choice(["admitted", "Admitted", " admitted"]) if rng.random() < DIRTY_RATE else "admitted",
         sim.random_ts(rng, day)),
    )


def admissions(cur, facilities: dict, day: date, share: float) -> int:
    n = round(rng.randint(*DAILY_ADMISSIONS) * share) or rng.randint(0, 1)
    cur.execute("SELECT patient_id FROM patients ORDER BY random() LIMIT %s", (n,))
    returning = [r[0] for r in cur.fetchall()]
    for _ in range(n):
        if returning and rng.random() < 0.3:
            patient_id = returning.pop()
        else:
            p = sim.new_patient(rng, DIRTY_RATE)
            cur.execute(
                "INSERT INTO patients (mrn, first_name, last_name, birth_date, sex, zip_code) "
                "VALUES (%(mrn)s, %(first_name)s, %(last_name)s, %(birth_date)s, %(sex)s, %(zip_code)s) "
                "RETURNING patient_id", p)
            patient_id = cur.fetchone()[0]
        admit(cur, patient_id, rng.choice(list(facilities)), sim.pick_condition(rng), day)
    return n


def discharges(cur, facilities: dict, day: date) -> int:
    """Discharge stays whose length of stay is up; schedule future readmissions."""
    cur.execute(
        "SELECT encounter_id, patient_id, facility_id, primary_dx, admit_ts FROM encounters "
        "WHERE lower(trim(status)) = 'admitted' AND admit_ts::date < %s", (day,))
    count = 0
    for encounter_id, patient_id, facility_id, dx, admit_ts in cur.fetchall():
        condition = next((c for c, v in sim.CONDITIONS.items() if dx in v["dx"]), "OTHER")
        los = sim.length_of_stay(random.Random(encounter_id), condition)  # same answer every tick
        if admit_ts.date() + timedelta(days=los) > day:
            continue
        disposition = sim.pick_disposition(rng)
        discharge_ts = sim.random_ts(rng, day, 9, 18)
        if rng.random() < DIRTY_RATE / 2:
            discharge_ts = admit_ts - timedelta(days=1)   # data-entry error
        cur.execute(
            "UPDATE encounters SET status = 'discharged', discharge_ts = %s, discharge_disposition = %s "
            "WHERE encounter_id = %s", (discharge_ts, disposition, encounter_id))
        count += 1

        if disposition == "expired" or patient_id is None:
            continue
        home = facility_id if facility_id in facilities else rng.choice(list(facilities))
        p = sim.readmission_probability(facilities[home], condition) if condition != "OTHER" \
            else sim.CONDITIONS["OTHER"]["default_rate"] / 100
        delay = sim.readmission_delay(rng, p)
        if delay:
            back_to = home if rng.random() < 0.8 else rng.choice(list(facilities))  # any hospital counts
            back_for = condition if rng.random() < 0.6 else sim.pick_condition(rng)  # all-cause
            cur.execute("INSERT INTO sim_readmission_queue VALUES (%s, %s, %s, %s)",
                        (patient_id, back_to, back_for, day + timedelta(days=delay)))
    return count


def due_readmissions(cur, day: date) -> int:
    cur.execute("DELETE FROM sim_readmission_queue WHERE due_date <= %s "
                "RETURNING patient_id, facility_id, condition", (day,))
    rows = cur.fetchall()
    for patient_id, facility_id, condition in rows:
        admit(cur, patient_id, facility_id, condition, day)
    return len(rows)


def cancellations(cur) -> None:
    if rng.random() < 0.3:
        cur.execute(
            "UPDATE encounters SET status = 'cancelled' WHERE encounter_id = ("
            "SELECT encounter_id FROM encounters WHERE status = 'admitted' "
            "ORDER BY encounter_id DESC LIMIT 1)")


def tick(conn) -> str:
    with conn.cursor() as cur:
        ensure_setup(cur)
        facilities = load_facilities(cur)
        day, share = advance_clock(cur)
        a = admissions(cur, facilities, day, share)
        d = discharges(cur, facilities, day)
        r = due_readmissions(cur, day)
        cancellations(cur)
    conn.commit()
    return f"{day}: +{a} admissions, {d} discharges, {r} readmissions"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ticks", type=int, default=1)
    parser.add_argument("--loop", type=float, default=None,
                        help="run forever, sleeping this many seconds between ticks")
    parser.add_argument("--seed", type=int, default=None, help="make the run reproducible")
    args = parser.parse_args()
    if args.seed is not None:
        rng.seed(args.seed)

    with psycopg.connect(settings.source_dsn) as conn:
        if args.loop:
            while True:
                print(tick(conn), flush=True)
                time.sleep(args.loop)
        for i in range(args.ticks):
            summary = tick(conn)
            if args.ticks <= 10 or i % 30 == 0 or i == args.ticks - 1:
                print(summary, flush=True)


if __name__ == "__main__":
    main()
```

Things to notice:

- **Seeding from real data:** on first run `ensure_setup` picks the hospitals from the
  newest CMS files in the landing zone and stores their predicted rates in
  `sim_facilities`.
- **Deterministic length of stay:** `random.Random(encounter_id)` gives the same
  answer for an encounter every tick, so a stay doesn't get a new length each day.
- **Changes, not just inserts:** an encounter is inserted as `admitted` and later
  *updated* to `discharged`. That's what makes incremental ingestion interesting.
- **Dirt (`DIRTY_RATE`)**: Facility IDs that lost their leading zero, missing
  patient ids, conditions typed as `"  CHF "` or left empty, discharge timestamps
  *before* admission, `" admitted"` status, impossible birth dates.

Backfill a year of history (PyCharm run config: module `lakehouse.source.generator`,
parameters `--ticks 365 --seed 42`):

```bash
$ python -m lakehouse.source.generator --ticks 365 --seed 42
seeded 50 real hospitals, e.g. ...
2025-12-10: +81 admissions, 0 discharges, 0 readmissions
...
2026-12-09: +77 admissions, 81 discharges, 12 readmissions
```

### Look at the data

```bash
$ docker compose exec source-db psql -U ehr -d ehr
```

```sql
SELECT count(*) FROM patients;
SELECT status, count(*) FROM encounters GROUP BY 1;
SELECT * FROM sim_facilities LIMIT 5;          -- real hospitals, real CMS rates

-- the mess you'll clean in silver
SELECT condition, count(*) FROM encounters GROUP BY 1 ORDER BY 2 DESC;
SELECT sex, count(*) FROM patients GROUP BY 1;
SELECT * FROM encounters WHERE length(facility_id) < 6 OR facility_id IS NULL LIMIT 5;
SELECT * FROM encounters WHERE discharge_ts < admit_ts LIMIT 5;

-- one patient's history: is there a readmission?
SELECT e.patient_id, e.facility_id, e.condition, e.admit_ts, e.discharge_ts, e.discharge_disposition
FROM encounters e
WHERE e.patient_id = (SELECT patient_id FROM encounters GROUP BY 1 HAVING count(*) > 2 LIMIT 1)
ORDER BY e.admit_ts;

-- clinical vs processing time
SELECT admit_ts, discharge_ts, created_at, updated_at FROM encounters LIMIT 5;
\q
```

> **PyCharm Professional:** the **Database** tool window can connect to
> `localhost:5433` (user/password `ehr`, database `ehr`) and browse tables with a GUI.

## Checkpoint

- Both CMS files are in `data/landing/cms/…` with a `_metadata.json` each.
- `sim_facilities` has 50 real hospitals; `encounters` has tens of thousands of rows.
- You can find each kind of dirty data.
- In the last query, `admit_ts` spans a year while `created_at` spans a minute or two.

## Exercises

1. In the HRRP CSV, find a hospital whose **excess readmission ratio** is above 1.
   What does that mean? (Above 1 = more readmissions than CMS expects for its
   patient mix. That's what triggers payment reductions.)
2. Change `DIRTY_RATE` to `0.3`, run 3 ticks, and look at the mess. Put it back.
3. Why must `sim_facilities` store the rates instead of reading the CSV every tick?
   (Think about what happens when CMS publishes a new file mid-simulation.)

```bash
$ git add -A && git commit -m "Sources: CMS files + synthetic EHR"
```

Next: [05 · Bronze: ingestion →](05-ingestion-bronze.md)
