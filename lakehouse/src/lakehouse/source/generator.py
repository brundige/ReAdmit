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