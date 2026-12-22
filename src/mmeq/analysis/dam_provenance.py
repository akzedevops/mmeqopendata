"""Non-destructive provenance and MIMU 2025 spatial audit for the 254-dam inventory.

Preserves ``myanmar_dams.geojson`` untouched while documenting fragility
dispositions, size missingness, nearest MIMU/CDE hydropower matches, and cited
engineering references (JICA, MOEP, IFC, NLM).
"""

import json
import math
import os
from collections import Counter
from typing import Optional

import pandas as pd

from mmeq import config
from mmeq.analysis.dam_risk import _exposure_score_bounds, load_dams_df
from mmeq.analysis.fragility import _WITHHELD_DAM_NAMES, classify_dam_type

MIMU_FILENAME = "mimu_hydropower_v20250812.geojson"

_CONFLICT_REFERENCES: dict[str, tuple[str, str]] = {
    "paung laung (lower)": (
        "Raw label RCC conflicts with JICA site report describing rockfill; "
        "Upper Paung Laung is a separate project (MOEP). Withheld.",
        "https://openjicareport.jica.go.jp/pdf/12261814_01.pdf#page=183; "
        "https://www.moep.gov.mm/en/index.php/ignite/contentView/597",
    ),
    "thauk ye khat 2": (
        "Raw label Earth conflicts with construction report and hydropower review "
        "describing concrete-faced rockfill (CFRD). Withheld.",
        "https://www.burmalibrary.org/docs11/NLM2011-08-28.pdf#page=8; "
        "https://doi.org/10.1007/s13201-019-0984-y",
    ),
}

_ASSIGNED_CODE_REFERENCES: dict[str, tuple[str, str]] = {
    "cg": (
        "Explicit construction code CG (concrete gravity) mapped to illustrative concrete curve.",
        "https://www.ifc.org/content/dam/ifc/doc/mgrt/chapter-2-sea-baseline-assessment-hydropower.pdf",
    ),
    "rcc": (
        "Explicit construction code RCC (roller-compacted concrete) mapped to illustrative concrete curve.",
        "https://openjicareport.jica.go.jp/pdf/12024881_02.pdf#page=118",
    ),
    "cfrd": (
        "Explicit construction code CFRD (concrete-faced rockfill dam) mapped to illustrative rockfill curve.",
        "https://www.ifc.org/content/dam/ifc/doc/mgrt/chapter-2-sea-baseline-assessment-hydropower.pdf",
    ),
}


def _mimu_path(path: Optional[str] = None) -> str:
    if path:
        return os.path.normpath(path)
    return os.path.normpath(os.path.join(config.DATA_DIR, "dams", MIMU_FILENAME))


def load_mimu_hydropower(path: Optional[str] = None) -> list[dict]:
    """Load the archived MIMU/CDE 2025 hydropower GeoJSON features, or ``[]`` if absent."""
    target = _mimu_path(path)
    if not os.path.exists(target):
        return []
    with open(target, encoding="utf-8") as f:
        data = json.load(f)
    return list(data.get("features", []))


def _metric_dist_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    cos_m = math.cos(math.radians(0.5 * (lat1 + lat2)))
    return math.hypot((lat2 - lat1) * 111.0, (lon2 - lon1) * 111.0 * cos_m)


def _clean_text(val) -> str:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return ""
    if pd.isna(val):
        return ""
    return str(val).strip()


def audit_dam_provenance(
    dams_df: Optional[pd.DataFrame] = None,
    mimu_features: Optional[list[dict]] = None,
    match_radius_km: float = 1.0,
) -> tuple[pd.DataFrame, dict]:
    """Audit dam fragility dispositions, size missingness, and MIMU 2025 alignment.

    Does not mutate ``myanmar_dams.geojson`` or input DataFrames. Returns
    ``(audit_df, summary_dict)``.
    """
    if dams_df is None:
        dams_df = load_dams_df()
    if dams_df is None or dams_df.empty:
        return pd.DataFrame(), {
            "total_entries": 0,
            "disposition_counts": {},
            "size_missingness": {},
            "mimu_match_counts": {},
            "mimu_feature_count": 0,
            "mimu_features_within_1km": 0,
        }

    if mimu_features is None:
        mimu_features = load_mimu_hydropower()

    mimu_points = []
    for feat in mimu_features:
        geom = feat.get("geometry") or {}
        coords = geom.get("coordinates") or []
        if geom.get("type") != "Point" or len(coords) < 2:
            continue
        props = feat.get("properties") or {}
        mimu_points.append({
            "lon": float(coords[0]),
            "lat": float(coords[1]),
            "code": _clean_text(props.get("codeEI")),
            "name": _clean_text(props.get("cl_nmEng")),
            "status": _clean_text(props.get("statOperat")),
            "facility_type": _clean_text(props.get("cl_tyFacil")),
        })

    n_dams = len(dams_df)
    n_mimu = len(mimu_points)
    dist_matrix: list[list[float]] = []
    mimu_inv_hits = [0] * n_mimu

    for _, row in dams_df.iterrows():
        dlat = float(row["latitude"])
        dlon = float(row["longitude"])
        row_dists = []
        for j, mp in enumerate(mimu_points):
            d_km = _metric_dist_km(dlat, dlon, mp["lat"], mp["lon"])
            row_dists.append(d_km)
            if d_km <= match_radius_km:
                mimu_inv_hits[j] += 1
        dist_matrix.append(row_dists)

    audit_rows = []
    for i, (_, row) in enumerate(dams_df.iterrows()):
        props = row.to_dict() if hasattr(row, "to_dict") else dict(row)
        name = _clean_text(props.get("name")) or "Unnamed Dam"
        name_key = name.casefold()
        status = _clean_text(props.get("status"))
        raw_dam_type = _clean_text(props.get("dam_type"))
        frag_class = classify_dam_type(props)

        if frag_class != "unknown":
            disposition = "assigned_illustrative"
        elif name_key in _WITHHELD_DAM_NAMES:
            disposition = "withheld_source_conflict"
        elif raw_dam_type:
            disposition = "withheld_ambiguous_type"
        else:
            disposition = "withheld_missing_type"

        _, _, missing_fields = _exposure_score_bounds(props)
        known_size_count = 3 - len(missing_fields)

        note, ref_url = "", ""
        if name_key in _CONFLICT_REFERENCES:
            note, ref_url = _CONFLICT_REFERENCES[name_key]
        elif disposition == "assigned_illustrative":
            type_key = raw_dam_type.casefold()
            if type_key in _ASSIGNED_CODE_REFERENCES:
                note, ref_url = _ASSIGNED_CODE_REFERENCES[type_key]
            else:
                note = f"Explicit raw label '{raw_dam_type}' mapped to illustrative {frag_class} curve."
                ref_url = "https://www.ifc.org/content/dam/ifc/doc/mgrt/chapter-2-sea-baseline-assessment-hydropower.pdf"
        elif disposition == "withheld_ambiguous_type":
            note = f"Ambiguous or non-structural label '{raw_dam_type}'; fragility estimate withheld."
        else:
            note = "No dam_type reported in 2018 ODM snapshot; fragility estimate withheld."

        if n_mimu == 0:
            mimu_code = mimu_name = mimu_status = mimu_fac = ""
            mimu_dist = None
            mimu_within = 0
            match_flag = "mimu_unavailable"
        else:
            row_dists = dist_matrix[i]
            best_j = min(range(n_mimu), key=row_dists.__getitem__)
            best_d = row_dists[best_j]
            mp = mimu_points[best_j]
            mimu_within = sum(1 for d in row_dists if d <= match_radius_km)
            mimu_code = mp["code"]
            mimu_name = mp["name"]
            mimu_status = mp["status"]
            mimu_fac = mp["facility_type"]
            mimu_dist = round(best_d, 4)
            if best_d > match_radius_km:
                match_flag = "unmatched_gt_1km"
            elif mimu_within > 1 or mimu_inv_hits[best_j] > 1:
                match_flag = "within_1km_ambiguous"
            else:
                match_flag = "within_1km_unique"

        audit_rows.append({
            "name": name,
            "latitude": round(float(props["latitude"]), 6),
            "longitude": round(float(props["longitude"]), 6),
            "status": status,
            "function": _clean_text(props.get("function")),
            "raw_dam_type": raw_dam_type,
            "fragility_class": frag_class,
            "fragility_disposition": disposition,
            "known_size_count": known_size_count,
            "missing_size_fields": ",".join(missing_fields),
            "mimu_nearest_code": mimu_code,
            "mimu_nearest_name": mimu_name,
            "mimu_nearest_status": mimu_status,
            "mimu_nearest_facility_type": mimu_fac,
            "mimu_dist_km": mimu_dist,
            "mimu_features_within_1km": mimu_within,
            "mimu_match_flag": match_flag,
            "literature_audit_note": note,
            "literature_reference_url": ref_url,
        })

    audit_df = pd.DataFrame(audit_rows)
    disp_counts = Counter(audit_df["fragility_disposition"])
    match_counts = Counter(audit_df["mimu_match_flag"])
    mimu_within_1km_reverse = sum(1 for hits in mimu_inv_hits if hits > 0)

    summary = {
        "total_entries": n_dams,
        "disposition_counts": {
            "assigned_illustrative": int(disp_counts.get("assigned_illustrative", 0)),
            "withheld_source_conflict": int(disp_counts.get("withheld_source_conflict", 0)),
            "withheld_ambiguous_type": int(disp_counts.get("withheld_ambiguous_type", 0)),
            "withheld_missing_type": int(disp_counts.get("withheld_missing_type", 0)),
        },
        "size_missingness": {
            "complete_all_3": int((audit_df["known_size_count"] == 3).sum()),
            "missing_at_least_1": int((audit_df["known_size_count"] < 3).sum()),
            "missing_all_3": int((audit_df["known_size_count"] == 0).sum()),
        },
        "mimu_feature_count": n_mimu,
        "mimu_features_within_1km": int(mimu_within_1km_reverse),
        "mimu_match_radius_km": float(match_radius_km),
        "mimu_match_counts": {
            key: int(match_counts.get(key, 0))
            for key in ("within_1km_unique", "within_1km_ambiguous", "unmatched_gt_1km", "mimu_unavailable")
            if match_counts.get(key, 0) > 0
        },
    }
    return audit_df, summary
