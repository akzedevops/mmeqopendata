import json
import math
import os
import re
from typing import Optional

from mmeq.config import DATA_DIR as _DATA_DIR

_SEG_HEADER_RE = re.compile(
    r"^%\s*SEGMENT\s*#\s*(\d+)\s*:\s*STRIKE\s*=\s*([-+]?\d+(?:\.\d+)?)\s*deg"
    r"\s*DIP\s*=\s*([-+]?\d+(?:\.\d+)?)\s*deg",
    re.IGNORECASE,
)
_SEG_SIZE_RE = re.compile(
    r"^%\s*Dx\s*=\s*([-+]?\d+(?:\.\d+)?)\s*km\s*Dz\s*=\s*([-+]?\d+(?:\.\d+)?)\s*km",
    re.IGNORECASE,
)


def load_finite_fault_patches() -> list[dict]:
    """Load USGS finite fault patches. Returns list of dicts with:
    center_lat, center_lon, slip_m, rake, moment_nm, depth_km (estimated from polygon z-coords).
    The polygon coordinates have [lon, lat, depth_km] vertices."""
    path = os.path.join(_DATA_DIR, "finite_fault", "FFM.geojson")
    with open(path) as f:
        gj = json.load(f)

    patches = []
    for feat in gj["features"]:
        coords = feat["geometry"]["coordinates"][0]  # outer ring
        lons = [c[0] for c in coords]
        lats = [c[1] for c in coords]
        depths = [c[2] for c in coords if len(c) > 2]
        p = feat["properties"]
        patches.append({
            "center_lon": sum(lons) / len(lons),
            "center_lat": sum(lats) / len(lats),
            "slip_m": p.get("slip"),
            "rake": p.get("rake"),
            "moment_nm": p.get("sf_moment"),
            "depth_km": sum(depths) / len(depths) if depths else None,
        })
    return patches


def load_rupture_trace() -> list[tuple]:
    """Load the actual surface rupture trace from data/shakemap/rupture.json.
    Returns list of (lon, lat) coordinate pairs forming the rupture trace."""
    path = os.path.join(_DATA_DIR, "shakemap", "rupture.json")
    with open(path) as f:
        data = json.load(f)

    trace = []
    features = data.get("features", [data])
    for feat in features:
        geom = feat.get("geometry") or feat
        coords = geom.get("coordinates", [])
        gtype = geom.get("type", "")
        if gtype == "MultiPolygon":
            for polygon in coords:
                for c in polygon[0]:
                    if len(c) >= 2:
                        trace.append((c[0], c[1]))
        elif gtype == "Polygon":
            for c in coords[0]:
                if len(c) >= 2:
                    trace.append((c[0], c[1]))
    return trace


def load_fsp_subfaults(path: Optional[str] = None) -> list[dict]:
    """Load multi-segment subfaults from a USGS finite-fault ``.fsp`` file.

    In the USGS ``complete_inversion.fsp`` format, ``(LAT, LON, Z)`` are the
    **center** coordinates of each subfault (matching the polygon centers in
    ``data/finite_fault/FFM.geojson``). ``center_depth_km`` preserves column 5
    verbatim, and ``z_top_km`` is the buried top-edge depth clamped at the free
    surface (``0.0 km``) for surface-intersecting shallow subfaults.
    """
    if path is None:
        path = os.path.join(_DATA_DIR, "finite_fault", "complete_inversion.fsp")

    subfaults: list[dict] = []
    seg_id: Optional[int] = None
    strike_deg: Optional[float] = None
    dip_deg: Optional[float] = None
    dx_km: Optional[float] = None
    dz_km: Optional[float] = None

    with open(path) as f:
        for line_no, raw in enumerate(f, start=1):
            line = raw.strip()
            if not line:
                continue
            if line.startswith("%"):
                m_seg = _SEG_HEADER_RE.match(line)
                if m_seg:
                    seg_id = int(m_seg.group(1))
                    strike_deg = float(m_seg.group(2))
                    dip_deg = float(m_seg.group(3))
                    dx_km = None
                    dz_km = None
                    continue
                m_size = _SEG_SIZE_RE.match(line)
                if m_size:
                    dx_km = float(m_size.group(1))
                    dz_km = float(m_size.group(2))
                continue

            if None in (seg_id, strike_deg, dip_deg, dx_km, dz_km):
                raise ValueError(
                    f"Data row on line {line_no} of {path} precedes a complete segment header."
                )

            parts = line.split()
            if len(parts) < 10:
                raise ValueError(
                    f"Expected at least 10 columns on line {line_no} of {path}, got {len(parts)}."
                )
            vals = [float(v) for v in parts[:10]]
            lat, lon, _x_ew, _y_ns, z_col_km, slip_m, rake_deg, trup_s, rise_s, moment_nm = vals
            center_depth_km = z_col_km
            z_top_km = max(0.0, center_depth_km - 0.5 * dz_km * math.sin(math.radians(dip_deg)))

            subfaults.append({
                "segment": seg_id,
                "center_lat": lat,
                "center_lon": lon,
                "z_top_km": z_top_km,
                "center_depth_km": center_depth_km,
                "length_km": dx_km,
                "width_km": dz_km,
                "strike_deg": strike_deg,
                "dip_deg": dip_deg,
                "rake_deg": rake_deg,
                "slip_m": slip_m,
                "trup_s": trup_s,
                "rise_s": rise_s,
                "moment_nm": moment_nm,
            })

    return subfaults

