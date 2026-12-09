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
from datetime import datetime, timezone
from pathlib import Path

import requests

from lakehouse.config import CMS_DATASETS, settings

METASTORE = "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items/{id}"
HEADERS = {"User-Agent": "lakehouse-tutorial/1.0 (learning project)"}

# One session for all calls: reuses connections and sends HEADERS every time
_session = requests.Session()
_session.headers.update(HEADERS)


def fetch_metadata(dataset_id: str) -> dict:
    resp = _session.get(METASTORE.format(id=dataset_id), timeout=60)
    resp.raise_for_status()
    meta = resp.json()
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
    with _session.get(meta["download_url"], stream=True, timeout=300) as resp:
        resp.raise_for_status()
        with open(tmp, "wb") as out:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):  # 1 MB at a time
                out.write(chunk)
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
