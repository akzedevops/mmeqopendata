#!/usr/bin/env python3
"""Build a deterministic CSV of cross-network catalog events paired with USGS FDSN.

Preserves raw catalog magnitudes without altering ``quake_exports/``.
Use ``--offline`` to validate an existing ``data/usgs_paired_magnitudes.csv``.
"""

import argparse
import json
import logging
import math
import os
import sys
import urllib.parse
import urllib.request

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from mmeq.analysis.seismology import infer_event_network
from mmeq.config import COMBINED_CSV

FDSN_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
WINDOWS = [
    ("1970-01-01", "1985-01-01"),
    ("1985-01-01", "2000-01-01"),
    ("2000-01-01", "2010-01-01"),
    ("2010-01-01", "2020-01-01"),
    ("2020-01-01", "2026-12-01"),
]
OUTPUT_COLUMNS = [
    "cat_id",
    "cat_net",
    "cat_time_utc",
    "cat_mag",
    "cat_mag_type",
    "usgs_id",
    "usgs_mag",
    "usgs_mag_type",
    "dt_s",
    "dist_km",
]

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_paired_magnitudes")


def fetch_usgs_window(start: str, end: str, minmag: float, box: tuple[float, float, float, float]) -> list[dict]:
    params = {
        "format": "geojson",
        "starttime": start,
        "endtime": end,
        "minmagnitude": minmag,
        "minlatitude": box[0],
        "maxlatitude": box[1],
        "minlongitude": box[2],
        "maxlongitude": box[3],
        "orderby": "time-asc",
        "limit": 20000,
    }
    url = FDSN_URL + "?" + urllib.parse.urlencode(params)
    log.info("Fetching USGS FDSN %s..%s (M>=%.1f)", start, end, minmag)
    req = urllib.request.Request(url, headers={"User-Agent": "mmeq-opendata-audit/2.1"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp).get("features", [])


def build_pairs(
    catalog_path: str,
    features: list[dict],
    window_s: float = 35.0,
    dup_km: float = 250.0,
) -> pd.DataFrame:
    cat = pd.read_csv(catalog_path, low_memory=False)
    cat["net_inf"] = [infer_event_network(i, n) for i, n in zip(cat["id"], cat["net"])]
    cat = cat[cat["net_inf"] != "us"].reset_index(drop=True)
    if cat.empty:
        return pd.DataFrame(columns=OUTPUT_COLUMNS)
    t_utc = pd.to_datetime(cat["time_utc"], utc=True)
    ct = (t_utc - pd.Timestamp("1970-01-01", tz="UTC")).dt.total_seconds().to_numpy(dtype=float)
    clat = pd.to_numeric(cat["latitude"], errors="coerce").to_numpy(dtype=float)
    clon = pd.to_numeric(cat["longitude"], errors="coerce").to_numpy(dtype=float)

    rows = []
    seen_pairs = set()
    for feat in features:
        uid = str(feat.get("id") or "")
        if not uid:
            continue
        props = feat.get("properties") or {}
        if props.get("time") is None or props.get("mag") is None:
            continue
        coords = (feat.get("geometry") or {}).get("coordinates") or []
        if len(coords) < 2:
            continue
        ut = float(props["time"]) / 1000.0
        ulon, ulat = float(coords[0]), float(coords[1])
        dt = np.abs(ct - ut)
        cand = np.flatnonzero(np.isfinite(dt) & (dt <= window_s))
        if len(cand) == 0:
            continue
        cos_lat = math.cos(math.radians(ulat))
        dists = np.hypot(clat[cand] - ulat, (clon[cand] - ulon) * cos_lat) * 111.0
        ok = cand[np.isfinite(dists) & (dists <= dup_km)]
        if len(ok) == 0:
            continue
        best = int(ok[np.argmin(dt[ok])])
        crow = cat.iloc[best]
        cat_mag = pd.to_numeric(crow["mag"], errors="coerce")
        if not np.isfinite(cat_mag):
            continue
        cid = str(crow["id"])
        pair_key = (cid, uid)
        if pair_key in seen_pairs:
            continue
        seen_pairs.add(pair_key)
        cat_mt = str(crow["magType"]).strip().lower() if pd.notna(crow["magType"]) else "unknown"
        usgs_mt = str(props.get("magType") or "unknown").strip().lower()
        dist_km = float(math.hypot(clat[best] - ulat, (clon[best] - ulon) * cos_lat) * 111.0)
        rows.append({
            "cat_id": cid,
            "cat_net": str(crow["net_inf"]),
            "cat_time_utc": t_utc.iloc[best].strftime("%Y-%m-%dT%H:%M:%SZ"),
            "cat_mag": round(float(cat_mag), 2),
            "cat_mag_type": cat_mt or "unknown",
            "usgs_id": uid,
            "usgs_mag": round(float(props["mag"]), 2),
            "usgs_mag_type": usgs_mt or "unknown",
            "dt_s": round(float(abs(ct[best] - ut)), 2),
            "dist_km": round(dist_km, 2),
        })

    df = pd.DataFrame(rows, columns=OUTPUT_COLUMNS)
    if not df.empty:
        df = df.sort_values(["cat_time_utc", "cat_id", "usgs_id"]).reset_index(drop=True)
    return df


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--catalog", default=COMBINED_CSV)
    ap.add_argument("--output", default=os.path.join("data", "usgs_paired_magnitudes.csv"))
    ap.add_argument("--minmag", type=float, default=2.5)
    ap.add_argument("--window-s", type=float, default=35.0)
    ap.add_argument("--dup-km", type=float, default=250.0)
    ap.add_argument("--offline", action="store_true", help="Validate existing paired CSV without network")
    args = ap.parse_args()

    if args.offline:
        if not os.path.exists(args.output):
            log.error("Missing offline paired magnitudes CSV: %s", args.output)
            return 1
        df = pd.read_csv(args.output)
        missing = [c for c in OUTPUT_COLUMNS if c not in df.columns]
        if missing:
            log.error("Missing columns in %s: %s", args.output, missing)
            return 1
        log.info("Validated %s (%d rows, %d networks)", args.output, len(df), df["cat_net"].nunique())
        return 0

    box = (9.0, 29.0, 92.0, 102.0)
    all_features: list[dict] = []
    for start, end in WINDOWS:
        all_features.extend(fetch_usgs_window(start, end, args.minmag, box))
    log.info("Fetched %d USGS features total", len(all_features))

    df = build_pairs(args.catalog, all_features, window_s=args.window_s, dup_km=args.dup_km)
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    df.to_csv(args.output, index=False)
    log.info("Wrote %s (%d paired rows)", args.output, len(df))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
