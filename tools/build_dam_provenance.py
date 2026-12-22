#!/usr/bin/env python3
"""Fetch/snapshot the MIMU 2025 hydropower layer and build the dam provenance CSV.

Leaves ``myanmar_dams.geojson`` untouched. Use ``--offline`` to rebuild
``data/dams/dam_provenance_audit.csv`` from the archived GeoJSON snapshot.
"""

import argparse
import json
import logging
import os
import sys
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from mmeq.analysis.dam_provenance import MIMU_FILENAME, audit_dam_provenance, load_mimu_hydropower
from mmeq.analysis.dam_risk import load_dams_df

MIMU_WFS_URL = (
    "https://geonode.themimu.info/geoserver/ows"
    "?service=WFS&version=1.0.0&request=GetFeature"
    "&typeName=geonode:mm_hydropowerdam_pt_v20250812"
    "&outputFormat=application/json"
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_dam_provenance")


def fetch_mimu_geojson(url: str = MIMU_WFS_URL) -> dict:
    """Download and deterministically sort the MIMU/CDE 2025 hydropower layer."""
    req = urllib.request.Request(url, headers={"User-Agent": "mmeq-opendata-audit/2.1"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    features = sorted(
        data.get("features", []),
        key=lambda f: str((f.get("properties") or {}).get("codeEI", "")),
    )
    return {
        "type": "FeatureCollection",
        "name": "mm_hydropowerdam_pt_v20250812",
        "source": url,
        "features": features,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--output-dir", default=os.path.join("data", "dams"))
    ap.add_argument("--offline", action="store_true", help="Reuse archived MIMU GeoJSON without network")
    args = ap.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    mimu_path = os.path.join(args.output_dir, MIMU_FILENAME)
    csv_path = os.path.join(args.output_dir, "dam_provenance_audit.csv")

    if args.offline:
        mimu_features = load_mimu_hydropower(mimu_path)
        if not mimu_features:
            log.error("Missing offline MIMU snapshot: %s", mimu_path)
            return 1
        log.info("Loaded %d MIMU features from %s", len(mimu_features), mimu_path)
    else:
        payload = fetch_mimu_geojson()
        with open(mimu_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
            f.write("\n")
        mimu_features = payload["features"]
        log.info("Saved %d sorted MIMU features -> %s", len(mimu_features), mimu_path)

    dams_df = load_dams_df()
    if dams_df is None or dams_df.empty:
        log.error("Could not load myanmar_dams.geojson")
        return 1

    audit_df, summary = audit_dam_provenance(dams_df=dams_df, mimu_features=mimu_features)
    audit_df.to_csv(csv_path, index=False)
    log.info("Wrote %s (%d rows)", csv_path, len(audit_df))
    log.info("Summary: %s", json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
