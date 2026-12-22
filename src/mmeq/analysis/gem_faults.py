import json
import math
import os
import re
from typing import Optional

import numpy as np

_CANDIDATES = [
    os.path.join(os.getcwd(), "data", "gem_faults", "gem_myanmar_faults.geojson"),
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "data", "gem_faults", "gem_myanmar_faults.geojson"),
]

_SAGAING_CACHE: dict[tuple[str, float], dict] = {}


def _geojson_path() -> str:
    for p in _CANDIDATES:
        p = os.path.normpath(p)
        if os.path.exists(p):
            return p
    raise FileNotFoundError("gem_myanmar_faults.geojson not found; checked: " + str(_CANDIDATES))


def load_gem_faults_geojson() -> dict:
    """Load the raw GEM faults GeoJSON dict."""
    with open(_geojson_path(), encoding="utf-8") as f:
        return json.load(f)


def load_gem_fault_segments() -> list:
    """Load GEM fault segments. Returns list of ((lon1,lat1),(lon2,lat2)) tuples."""
    data = load_gem_faults_geojson()
    segments = []
    for feat in data.get("features", []):
        geom = feat.get("geometry", {})
        if geom.get("type") == "LineString":
            coords = geom["coordinates"]
            for i in range(len(coords) - 1):
                segments.append((tuple(coords[i][:2]), tuple(coords[i + 1][:2])))
        elif geom.get("type") == "MultiLineString":
            for line in geom["coordinates"]:
                for i in range(len(line) - 1):
                    segments.append((tuple(line[i][:2]), tuple(line[i + 1][:2])))
    return segments


def parse_gem_slip_rate(raw_value) -> Optional[tuple[Optional[float], Optional[float], Optional[float]]]:
    """Parse a GEM tuple slip-rate string such as ``"(15,10,21)"`` or ``"(40.6,,)"``.

    Returns ``(preferred, min_val, max_val)`` as floats (or ``None`` for missing slots),
    or ``None`` when the input is blank or unparseable.
    """
    if raw_value is None:
        return None
    text = str(raw_value).strip()
    if not text or text.lower() in ("none", "nan"):
        return None
    match = re.fullmatch(r"\(\s*([^,]*)\s*,\s*([^,]*)\s*,\s*([^)]*)\s*\)", text)
    if not match:
        return None

    parsed = []
    for slot in match.groups():
        s = slot.strip()
        if not s:
            parsed.append(None)
        else:
            try:
                val = float(s)
            except ValueError:
                return None
            if not math.isfinite(val):
                return None
            parsed.append(val)
    if all(v is None for v in parsed):
        return None
    return (parsed[0], parsed[1], parsed[2])


def load_sagaing_fault_trace(step_km: float = 5.0) -> dict:
    """Load GEM feature ``GAF_127`` (Sagaing Fault) subdivided into ~``step_km`` segments.

    Caches results by ``(normpath, step_km)``. Metric leg lengths use
    ``cos(mid_lat) * 111.0`` km per degree.
    """
    if not math.isfinite(step_km) or step_km <= 0:
        raise ValueError("step_km must be positive and finite")
    path = os.path.normpath(_geojson_path())
    cache_key = (path, float(step_km))
    cached = _SAGAING_CACHE.get(cache_key)
    if cached is not None:
        return cached

    with open(path, encoding="utf-8") as f:
        data = json.load(f)

    sagaing = None
    for feat in data.get("features", []):
        props = feat.get("properties", {}) or {}
        if props.get("catalog_id") == "GAF_127" or props.get("fs_name") == "Sagaing Fault":
            sagaing = feat
            break
    if sagaing is None:
        raise ValueError(f"Sagaing Fault (GAF_127) not found in {path}")

    geom = sagaing.get("geometry", {}) or {}
    if geom.get("type") != "LineString":
        raise ValueError(f"Expected LineString geometry for GAF_127, got {geom.get('type')}")
    coords = geom.get("coordinates", [])
    if len(coords) < 2:
        raise ValueError("GAF_127 must contain at least two vertices")

    elem_segs = []
    total_len_km = 0.0
    for p0, p1 in zip(coords[:-1], coords[1:]):
        lon0, lat0 = float(p0[0]), float(p0[1])
        lon1, lat1 = float(p1[0]), float(p1[1])
        cos_m = math.cos(math.radians(0.5 * (lat0 + lat1)))
        seg_km = math.hypot((lat1 - lat0) * 111.0, (lon1 - lon0) * 111.0 * cos_m)
        if seg_km <= 0:
            continue
        n_sub = max(1, int(round(seg_km / step_km)))
        for k in range(n_sub):
            f0 = k / n_sub
            f1 = (k + 1) / n_sub
            elem_segs.append((
                (lon0 + f0 * (lon1 - lon0), lat0 + f0 * (lat1 - lat0)),
                (lon0 + f1 * (lon1 - lon0), lat0 + f1 * (lat1 - lat0)),
            ))
        total_len_km += seg_km

    if not elem_segs:
        raise ValueError("GAF_127 produced no nonzero-length segments")

    props = sagaing.get("properties", {}) or {}
    result = {
        "catalog_id": str(props.get("catalog_id", "GAF_127")),
        "name": str(props.get("fs_name", "Sagaing Fault")),
        "segments": elem_segs,
        "segment_array": np.asarray(elem_segs, dtype=float),
        "total_length_km": float(total_len_km),
        "step_km": float(total_len_km / len(elem_segs)),
        "dip": 90.0,
        "rake": 180.0,
        "reference": str(props.get("reference", "")),
    }
    _SAGAING_CACHE[cache_key] = result
    return result


def summarize_gem_slip_rates() -> dict:
    """Summarize GEM slip-rate attribute coverage and catalog/slip-type breakdown."""
    data = load_gem_faults_geojson()
    feats = data.get("features", [])
    with_rate = 0
    breakdown: dict[str, dict[str, int]] = {}
    rated_features = []

    for feat in feats:
        props = feat.get("properties", {}) or {}
        cat_name = str(props.get("catalog_name") or "unknown")
        slip_type = str(props.get("slip_type") or "unknown")
        parsed = parse_gem_slip_rate(props.get("net_slip_rate"))
        key = f"{cat_name}|{slip_type}"
        entry = breakdown.setdefault(key, {"catalog_name": cat_name, "slip_type": slip_type, "total": 0, "with_net_slip_rate": 0})
        entry["total"] += 1
        if parsed is not None:
            with_rate += 1
            entry["with_net_slip_rate"] += 1
            rated_features.append({
                "catalog_id": props.get("catalog_id"),
                "catalog_name": cat_name,
                "fs_name": props.get("fs_name"),
                "slip_type": slip_type,
                "net_slip_rate_mm_yr": parsed[0],
            })

    return {
        "total_features": len(feats),
        "with_net_slip_rate": with_rate,
        "without_net_slip_rate": len(feats) - with_rate,
        "breakdown": sorted(
            breakdown.values(),
            key=lambda item: (item["catalog_name"], item["slip_type"]),
        ),
        "rated_features": rated_features,
        "modeling_note": (
            "Only vertical crustal strike-slip Sagaing Fault (GAF_127, 18 mm/yr cited from "
            "Vigny et al. 2003 / Maurin et al. 2010 / Wang et al. 2014 / Yang et al. 2023) is "
            "active in the OpenQuake-verified vertical strike-slip AS08 kernel; dipping thrusts "
            "(e.g., Main Frontal Thrust) and offshore spreading/subduction features (Bird 2003) "
            "are excluded."
        ),
    }
