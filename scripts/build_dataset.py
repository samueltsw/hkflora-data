#!/usr/bin/env python3
"""
Builds a compressed HK Herbarium flora dataset (flora_data.json.gz) and manifest.json
for the HKFlora Flutter app.

Output matches OnlineFloraData.readFromStoredJson() in lib/models/hkfloraonlinedata.dart.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BASE_URL = "https://www.herbarium.gov.hk"
SCIENTIFIC_NAMES_URL = f"{BASE_URL}/plantdb/src/UHDMS_prd/js/scientificNameSuggestion.json"
SPECIES_LIST_URL = f"{BASE_URL}/plantdb/GetSpeciesList.php"
SPECIES_DETAIL_URL = f"{BASE_URL}/plantdb/GetSpecies.php"
FLORA_OF_HK_URL = f"{BASE_URL}/plantdb/GetFloraOfHk.php"

USER_AGENT = "HKFloraDatasetBuilder/1.0 (+https://github.com/samueltsw/hkflora-data)"
DEFAULT_REPO = os.environ.get("GITHUB_REPOSITORY", "samueltsw/hkflora-data")
RELEASE_TAG = "latest-data"


def fetch_json(url: str, timeout: int = 20, retries: int = 3) -> Any:
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            req = Request(url, headers={"User-Agent": USER_AGENT})
            with urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
            text = raw.decode("utf-8-sig")  # Automatically strips UTF-8 BOM if present
            return json.loads(text)
        except Exception as err:
            last_err = err
            if attempt < retries:
                time.sleep(0.8 * attempt)
    raise RuntimeError(f"Failed to fetch {url} after {retries} attempts: {last_err}")


def to_nullable_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    if isinstance(val, int):
        return val
    try:
        return int(str(val).strip())
    except ValueError:
        return None


def to_nullable_str(val: Any) -> str | None:
    if val is None:
        return None
    text = str(val)
    return text if text != "" else None


def fetch_species_id_for_name(name: str) -> int | None:
    url = f"{SPECIES_LIST_URL}?{urlencode({'quick_search': name})}"
    try:
        data = fetch_json(url)
        records = data.get("records") if isinstance(data, dict) else None
        if not records:
            return None
        for rec in records:
            sid = to_nullable_int(rec.get("species_id"))
            if sid is not None:
                return sid
        return None
    except Exception as err:
        print(f"[warn] fetch_species_id failed for {name!r}: {err}", file=sys.stderr)
        return None


def fetch_plant_record(sid: int) -> dict[str, Any] | None:
    detail_url = f"{SPECIES_DETAIL_URL}?{urlencode({'id': sid})}"
    flora_url = f"{FLORA_OF_HK_URL}?{urlencode({'id': sid, 'parent_type': 'species'})}"
    try:
        data = fetch_json(detail_url)
        if not isinstance(data, dict) or data.get("id") is None:
            return None

        try:
            flora = fetch_json(flora_url)
        except Exception:
            flora = {"eng": []}

        sci_names = data.get("scientific_name") or []
        chi_names = data.get("chinese_name") or []
        flower_periods = data.get("flower_period") or []
        fruit_periods = data.get("fruit_period") or []
        eng_contents = (flora.get("eng") if isinstance(flora, dict) else None) or []

        scientific_name = str(sci_names[0]) if len(sci_names) > 0 else ""
        if not scientific_name:
            return None

        return {
            "speciesId": to_nullable_int(data.get("id")),
            "familyId": to_nullable_int(data.get("family_id")) or 0,
            "familyNo": str(data.get("family_no") or ""),
            "familyName": str(data.get("family_name") or ""),
            "chineseFamilyName": str(data.get("family_name_chi") or ""),
            "scientificName": scientific_name,
            "authority": to_nullable_str(data.get("species_authority")),
            "chineseName1": to_nullable_str(chi_names[0]) if len(chi_names) > 0 else None,
            "chineseName2": to_nullable_str(chi_names[1]) if len(chi_names) > 1 else None,
            "chineseName3": to_nullable_str(chi_names[2]) if len(chi_names) > 2 else None,
            "synonym1": to_nullable_str(sci_names[1]) if len(sci_names) > 1 else None,
            "synonym2": to_nullable_str(sci_names[2]) if len(sci_names) > 2 else None,
            "nativeToHk": str(data.get("native") or ""),
            "typeSpecimenCollectedInHk": str(data.get("type_specimen_in_hk") or ""),
            "cap96": str(data.get("cap96") or ""),
            "cap586": str(data.get("cap586") or ""),
            "chinaPlantRedDataBook": to_nullable_str(data.get("china_plant_red_data")),
            "rareAndPreciousPlantsOfHk": to_nullable_str(data.get("rare_plant_china")),
            "locality": to_nullable_str(data.get("locality_eng")),
            "plantType": str(data.get("plant_type_eng") or ""),
            "flowerFromValue": (
                to_nullable_int(flower_periods[0].get("from_value"))
                if len(flower_periods) > 0 and isinstance(flower_periods[0], dict)
                else None
            ),
            "flowerToValue": (
                to_nullable_int(flower_periods[0].get("to_value"))
                if len(flower_periods) > 0 and isinstance(flower_periods[0], dict)
                else None
            ),
            "fruitFromValue": (
                to_nullable_int(fruit_periods[0].get("from_value"))
                if len(fruit_periods) > 0 and isinstance(fruit_periods[0], dict)
                else None
            ),
            "fruitToValue": (
                to_nullable_int(fruit_periods[0].get("to_value"))
                if len(fruit_periods) > 0 and isinstance(fruit_periods[0], dict)
                else None
            ),
            "floraOfHKContent": (
                to_nullable_str(eng_contents[0].get("content"))
                if len(eng_contents) > 0 and isinstance(eng_contents[0], dict)
                else None
            ),
        }
    except Exception as err:
        print(f"[warn] fetch_plant_record failed for sid={sid}: {err}", file=sys.stderr)
        return None


def fetch_existing_sha256(repo: str) -> str | None:
    manifest_url = f"https://github.com/{repo}/releases/download/{RELEASE_TAG}/manifest.json"
    try:
        existing = fetch_json(manifest_url, timeout=15, retries=1)
        if isinstance(existing, dict):
            return existing.get("sha256")
    except Exception:
        return None
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description="Build HK Herbarium JSON snapshot.")
    parser.add_argument("--out-dir", default="dist", help="Output directory (default: dist)")
    parser.add_argument("--workers", type=int, default=8, help="Concurrent HTTP workers")
    parser.add_argument("--limit", type=int, default=None, help="Limit scientific names (for testing)")
    parser.add_argument("--repo", default=DEFAULT_REPO, help="GitHub repo (owner/name)")
    parser.add_argument("--force", action="store_true", help="Publish even if SHA-256 is unchanged")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    print("1/3 Fetching scientific name list...")
    names = fetch_json(SCIENTIFIC_NAMES_URL)
    if not isinstance(names, list) or not names:
        raise RuntimeError("Scientific name list is empty or invalid.")
    if args.limit:
        names = names[: args.limit]
    print(f"    Loaded {len(names)} scientific names.")

    print("2/3 Resolving unique species IDs...")
    sid_set: set[int] = set()
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(fetch_species_id_for_name, name): name for name in names}
        for idx, fut in enumerate(as_completed(futures), start=1):
            sid = fut.result()
            if sid is not None:
                sid_set.add(sid)
            if idx % 500 == 0 or idx == len(names):
                print(f"    Processed {idx}/{len(names)} names -> {len(sid_set)} unique species IDs")

    sids = sorted(sid_set)
    if not sids:
        raise RuntimeError("No species IDs resolved.")

    print(f"3/3 Fetching details for {len(sids)} species...")
    records: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(fetch_plant_record, sid): sid for sid in sids}
        for idx, fut in enumerate(as_completed(futures), start=1):
            rec = fut.result()
            if rec is not None:
                records.append(rec)
            if idx % 500 == 0 or idx == len(sids):
                print(f"    Fetched {idx}/{len(sids)} species ({len(records)} valid)")

    if not records:
        raise RuntimeError("No plant records downloaded.")

    # Deterministic ordering so unchanged data produces an identical SHA-256
    records.sort(key=lambda r: (r["scientificName"].lower(), r["speciesId"] or 0))

    raw_json_bytes = json.dumps(records, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    new_sha256 = hashlib.sha256(raw_json_bytes).hexdigest()

    if not args.force and not args.limit:
        existing_sha256 = fetch_existing_sha256(args.repo)
        if existing_sha256 == new_sha256:
            print(f"No data changes detected (sha256={new_sha256[:12]}...). Skipping output.")
            return 0

    gz_path = out_dir / "flora_data.json.gz"
    with gzip.open(gz_path, "wb", compresslevel=9) as gz_file:
        gz_file.write(raw_json_bytes)

    now_utc = datetime.now(timezone.utc)
    manifest = {
        "version": now_utc.strftime("%Y-%m-%d"),
        "updatedAt": now_utc.isoformat(),
        "speciesCount": len(records),
        "sha256": new_sha256,
        "sizeBytes": gz_path.stat().st_size,
        "url": f"https://github.com/{args.repo}/releases/download/{RELEASE_TAG}/flora_data.json.gz",
    }

    manifest_path = out_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    print(
        f"Done! Wrote {len(records)} species "
        f"({len(raw_json_bytes) / 1024 / 1024:.2f} MB raw -> "
        f"{gz_path.stat().st_size / 1024 / 1024:.2f} MB gzipped, sha256={new_sha256[:12]}...)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
