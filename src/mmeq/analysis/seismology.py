import logging
import math
import re
import numpy as np
import pandas as pd
from typing import Tuple, Optional, Dict, List

logger = logging.getLogger(__name__)


def b_value(
    magnitudes: pd.Series,
    min_mag: Optional[float] = None,
) -> Tuple[float, float, float]:
    """
    Calculate b-value using the maximum likelihood method (Aki, 1965).
    Returns (b_value, a_value, min_mag_used).

    Caveat: the input magnitudes are taken as-is. The catalog pools magnitude
    types (~74% ml, ~22% mb, ~2% Mw) without converting to a common Mw scale,
    so the FMD slope carries some inter-scale bias (mb saturates near 6;
    ml-Mw offsets of 0.2-0.5 are typical). Documented, not corrected — the
    paper states this alongside the completeness caveat (2026-07-06 audit).
    """
    magnitudes = magnitudes.dropna()
    if min_mag is None:
        min_mag = magnitude_of_completeness(magnitudes)
    mags = magnitudes[magnitudes >= min_mag]
    if len(mags) < 10:
        logger.warning("Too few events for reliable b-value estimation")
        return 0.0, 0.0, min_mag

    mean_mag = mags.mean()
    delta_m = 0.1
    b = np.log10(np.e) / (mean_mag - (min_mag - delta_m / 2))
    n = len(mags)
    a = np.log10(n) + b * min_mag

    logger.info(f"b-value: {b:.3f}, a-value: {a:.3f}, Mc: {min_mag:.1f}, N={n}")
    return b, a, min_mag


def magnitude_of_completeness(
    magnitudes: pd.Series,
    bin_width: float = 0.1,
) -> float:
    """
    Estimate magnitude of completeness (Mc) using the maximum curvature method
    with a stability correction.
    The raw max-curvature method tends to underestimate Mc by 0.1-0.2 units
    (Woessner & Wiemer 2005), so we apply a correction of +0.2.
    """
    magnitudes = magnitudes.dropna()
    if magnitudes.empty:
        return 0.0

    bins = np.arange(magnitudes.min(), magnitudes.max() + bin_width, bin_width)
    hist, bin_edges = np.histogram(magnitudes, bins=bins)
    max_idx = np.argmax(hist)
    mc = bin_edges[max_idx] + 0.2
    return round(mc, 1)


def select_scenario_event(df: pd.DataFrame) -> pd.Series:
    """
    Select the scenario ("major") event for hazard analyses: the
    maximum-magnitude event, breaking magnitude ties by recency.

    The catalog contains two M7.7 events (1988-11-06 Lancang-Gengma on the
    China border and the 2025-03-28 Sagaing mainshock); a bare
    ``nlargest``/``idxmax`` tie-breaks to the earlier row and silently
    selects the wrong earthquake. Set MMEQ_SCENARIO_EVENT_ID to pin an
    explicit catalog id instead.
    """
    from mmeq import config

    if config.SCENARIO_EVENT_ID and "id" in df.columns:
        pinned = df[df["id"].astype(str) == config.SCENARIO_EVENT_ID]
        if not pinned.empty:
            return pinned.iloc[0]
        logger.warning(
            "MMEQ_SCENARIO_EVENT_ID=%s not found in catalog; "
            "falling back to max-magnitude selection",
            config.SCENARIO_EVENT_ID,
        )
    top = df[df["mag"] == df["mag"].max()]
    times = pd.to_datetime(top["time_utc"], errors="coerce")
    if times.notna().any():
        return top.loc[times.idxmax()]
    return top.iloc[-1]


def b_value_stability(
    magnitudes: pd.Series,
    mc_range: np.ndarray = None,
    bin_width: float = 0.1,
) -> List[Dict]:
    """
    Compute b-value at multiple Mc thresholds to assess stability.
    Returns list of dicts with mc, b, a, n for each threshold.
    """
    magnitudes = magnitudes.dropna()
    if mc_range is None:
        mc_range = np.arange(2.0, 6.1, 0.5)
    results = []
    for mc in mc_range:
        mags = magnitudes[magnitudes >= mc]
        if len(mags) < 20:
            continue
        mean_mag = mags.mean()
        b = np.log10(np.e) / (mean_mag - (mc - bin_width / 2))
        a = np.log10(len(mags)) + b * mc
        results.append({"mc": round(mc, 1), "b": round(b, 3), "a": round(a, 3), "n": len(mags)})
    return results


def multi_period_b_value(
    df: pd.DataFrame,
    periods: List[Tuple[int, int]] = None,
    mc: float = None,
) -> List[Dict]:
    """
    Compute b-value for different time periods to assess catalog homogeneity.
    """
    if periods is None:
        periods = [
            (1970, 1999), (2000, 2009), (2010, 2019), (2020, 2026),
        ]
    results = []
    for start, end in periods:
        sub = df[(df["time_utc"].dt.year >= start) & (df["time_utc"].dt.year <= end)]
        if len(sub) < 50:
            continue
        mc_used = mc if mc is not None else magnitude_of_completeness(sub["mag"])
        b, a, mc_actual = b_value(sub["mag"], min_mag=mc_used)
        results.append({
            "period": f"{start}-{end}",
            "n_total": len(sub),
            "n_above_mc": len(sub[sub["mag"] >= mc_actual]),
            "mc": mc_actual,
            "b": round(b, 3),
            "a": round(a, 3),
        })
    return results


def gardner_knopoff_window(mag: float) -> Tuple[float, float]:
    """Gardner & Knopoff (1974) magnitude-dependent space-time window.

    Returns (distance_km, time_days):
        distance = 10^(0.1238*M + 0.983) km
        time     = 10^(0.032*M + 2.7389) days  for M >= 6.5
                   10^(0.5409*M - 0.547) days  otherwise
    e.g. M5.0 -> ~40 km / ~145 days; M7.7 -> ~86 km / ~967 days.
    """
    dist_km = 10 ** (0.1238 * mag + 0.983)
    if mag >= 6.5:
        time_days = 10 ** (0.032 * mag + 2.7389)
    else:
        time_days = 10 ** (0.5409 * mag - 0.547)
    return dist_km, time_days


def decluster_catalog(
    df: pd.DataFrame,
    window_days: Optional[float] = None,
    distance_km: Optional[float] = None,
) -> pd.DataFrame:
    """
    Gardner-Knopoff (1974) window declustering.

    Events are processed in order of decreasing magnitude; each mainshock removes
    all smaller-magnitude events that lie within its magnitude-dependent
    space-time window (the time window extends forward from the mainshock, i.e.
    aftershock removal). Pass BOTH window_days and distance_km to override with a
    fixed window instead of the magnitude-dependent one.
    """
    if "time_utc" not in df.columns:
        raise ValueError("DataFrame must have 'time_utc' column")

    fixed_window = window_days is not None and distance_km is not None

    df = df.copy()
    df["time_utc"] = pd.to_datetime(df["time_utc"])
    # Largest magnitude first so the biggest event of every cluster is the one
    # that survives; ties broken by earlier origin time.
    df = df.sort_values(["mag", "time_utc"], ascending=[False, True]).reset_index(drop=True)

    t_utc = pd.to_datetime(df["time_utc"], utc=True)
    lats = df["latitude"].values
    lons = df["longitude"].values
    mags = df["mag"].values
    n = len(df)

    is_mainshock = np.ones(n, dtype=bool)
    if n > 0 and t_utc.notna().any():
        t0 = t_utc.iloc[0] if pd.notna(t_utc.iloc[0]) else t_utc.dropna().iloc[0]
        times_days = (t_utc - t0).dt.total_seconds().to_numpy(dtype=float) / 86400.0
    else:
        times_days = np.full(n, np.nan, dtype=float)

    for i in range(n):
        if not is_mainshock[i] or not np.isfinite(times_days[i]):
            continue
        mag_i = mags[i]

        if fixed_window:
            win_km, win_days = distance_km, window_days
        else:
            win_km, win_days = gardner_knopoff_window(mag_i)

        dt_days = times_days - times_days[i]
        time_mask = (dt_days > 0) & (dt_days <= win_days)
        mag_mask = mags < mag_i
        candidates = np.where(time_mask & mag_mask & is_mainshock)[0]

        if len(candidates) == 0:
            continue

        dlat = lats[candidates] - lats[i]
        dlon = (lons[candidates] - lons[i]) * math.cos(math.radians(lats[i]))
        dists = np.sqrt(dlat**2 + dlon**2) * 111.0
        close = candidates[dists <= win_km]
        is_mainshock[close] = False

    df["is_mainshock"] = is_mainshock
    mainshocks = df[df["is_mainshock"]].drop(columns=["is_mainshock"])
    mainshocks = mainshocks.sort_values("time_utc").reset_index(drop=True)
    logger.info(
        f"Declustered ({'fixed' if fixed_window else 'Gardner-Knopoff'} window): "
        f"{len(df)} total -> {len(mainshocks)} main shocks "
        f"({len(df) - len(mainshocks)} removed)"
    )
    return mainshocks


def seismic_gap_analysis(df: pd.DataFrame, lon_range=(94, 98), lat_range=(16, 28), bin_size=0.5) -> pd.DataFrame:
    """Compute cumulative seismic moment release by latitude along the Sagaing Fault.

    Returns DataFrame with lat_bin, moment_nm, equivalent_mw, event_count.
    Low-moment bins indicate potential seismic gaps.
    """
    corridor = df[
        (df["longitude"].between(*lon_range)) & (df["latitude"].between(*lat_range))
    ].copy()
    corridor["moment"] = 10 ** (1.5 * corridor["mag"] + 9.05)
    corridor["lat_bin"] = (corridor["latitude"] / bin_size).round() * bin_size

    result = corridor.groupby("lat_bin").agg(
        moment_nm=("moment", "sum"),
        event_count=("mag", "count"),
        max_mag=("mag", "max"),
    ).reindex(np.arange(lat_range[0], lat_range[1], bin_size), fill_value=0)
    result.index.name = "lat_bin"
    result["equivalent_mw"] = np.where(
        result["moment_nm"] > 0,
        (np.log10(result["moment_nm"]) - 9.05) / 1.5,
        0,
    )
    return result.reset_index()


def infer_event_network(event_id: str, net: Optional[str] = None) -> str:
    """Infer the reporting seismic network from ``net`` or an event ID prefix.

    Uses a non-empty ``net`` value first (lowercased and stripped); otherwise
    classifies ``event_id`` by known catalog prefixes. Eight-digit date-prefixed
    IDs (``YYYYMMDD_...``, e.g. ``20150308_0000025``) are labeled ``"regional"``
    because they carry no explicit ``net`` field in the combined export and
    reflect legacy regional/EMSC-style feed entries (rows with explicit
    ``net="us"`` are classified as ``"us"`` via the ``net`` check above).
    """
    if net is not None and not pd.isna(net):
        cleaned = str(net).strip().lower()
        if cleaned and cleaned != "nan":
            return cleaned

    eid = "" if event_id is None or pd.isna(event_id) else str(event_id).strip().lower()
    if eid.startswith("th_"):
        return "th"
    if eid.startswith("in_"):
        return "in"
    if eid.startswith("ems"):
        return "ems"
    if eid.startswith("gfz"):
        return "gfz"
    if eid.startswith("gcmt"):
        return "gcmt"
    if eid.startswith("iscgem"):
        return "iscgem"
    if eid.startswith("us"):
        return "us"
    if re.match(r"^\d{8}_", eid):
        return "regional"
    return "unknown"


def find_cross_network_duplicates(
    df: pd.DataFrame,
    window_s: float = 35.0,
    dup_km: float = 250.0,
) -> list[dict]:
    """Find spatio-temporal candidate duplicate pairs without mutating ``df``.

    Pairs events within ``window_s`` seconds and ``dup_km`` km (using a local
    ``cos(lat) * 111.0`` approximation). Both same-network and cross-network
    pairs are returned, flagged by ``cross_network``.
    """
    if df.empty or len(df) < 2:
        return []

    t_utc = pd.to_datetime(df["time_utc"], utc=True)
    t_sec = (t_utc - pd.Timestamp("1970-01-01", tz="UTC")).dt.total_seconds().to_numpy(dtype=float)
    lats = pd.to_numeric(df["latitude"], errors="coerce").to_numpy(dtype=float)
    lons = pd.to_numeric(df["longitude"], errors="coerce").to_numpy(dtype=float)
    mags = (
        pd.to_numeric(df["mag"], errors="coerce").to_numpy(dtype=float)
        if "mag" in df.columns
        else np.full(len(df), np.nan)
    )
    ids = df["id"].to_numpy() if "id" in df.columns else np.full(len(df), "", dtype=object)
    nets = df["net"].to_numpy() if "net" in df.columns else np.full(len(df), None, dtype=object)

    valid_idx = np.flatnonzero(np.isfinite(t_sec) & np.isfinite(lats) & np.isfinite(lons))
    if len(valid_idx) < 2:
        return []

    order = valid_idx[np.argsort(t_sec[valid_idx], kind="mergesort")]
    n = len(order)
    t_s = t_sec[order]
    lat_s = lats[order]
    lon_s = lons[order]
    mag_s = mags[order]
    id_s = ids[order]
    net_s = nets[order]

    inferred_nets = [infer_event_network(id_s[k], net_s[k]) for k in range(n)]
    pairs: list[dict] = []

    for i in range(n):
        ti = t_s[i]
        lati = lat_s[i]
        loni = lon_s[i]
        cos_lat = math.cos(math.radians(lati))
        for j in range(i + 1, n):
            dt_s = float(t_s[j] - ti)
            if dt_s > window_s:
                break
            dlat = lat_s[j] - lati
            dlon = (lon_s[j] - loni) * cos_lat
            dist_km = math.hypot(dlat, dlon) * 111.0
            if dist_km <= dup_km:
                net_p = inferred_nets[i]
                net_s_pair = inferred_nets[j]
                pairs.append({
                    "id_primary": str(id_s[i]),
                    "id_secondary": str(id_s[j]),
                    "net_primary": net_p,
                    "net_secondary": net_s_pair,
                    "cross_network": bool(net_p != net_s_pair),
                    "dt_s": dt_s,
                    "dist_km": float(dist_km),
                    "mag_primary": float(mag_s[i]) if np.isfinite(mag_s[i]) else None,
                    "mag_secondary": float(mag_s[j]) if np.isfinite(mag_s[j]) else None,
                    "time_utc": t_utc.iloc[order[i]].isoformat(),
                })
    return pairs


PAIRED_MAGNITUDE_COLUMNS = [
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
_MW_TYPES = frozenset({"mw", "mww", "mwc", "mwb", "mwr", "mwp"})


def load_paired_magnitudes(path: Optional[str] = None) -> pd.DataFrame:
    """Load the archived USGS-paired cross-network magnitude CSV, or an empty DataFrame."""
    import os

    from mmeq import config

    target = os.path.normpath(path) if path else os.path.normpath(os.path.join(config.DATA_DIR, "usgs_paired_magnitudes.csv"))
    if not os.path.exists(target):
        return pd.DataFrame(columns=PAIRED_MAGNITUDE_COLUMNS)
    df = pd.read_csv(target)
    for col in PAIRED_MAGNITUDE_COLUMNS:
        if col not in df.columns:
            df[col] = np.nan
    return df[PAIRED_MAGNITUDE_COLUMNS]


def evaluate_paired_magnitude_offsets(
    pairs_df: pd.DataFrame,
    min_pairs: int = 10,
    holdout_fraction: float = 0.25,
) -> dict:
    """Evaluate cross-network magnitude offsets with chronological holdout validation.

    Preserves raw catalog magnitudes. Fits mean offset (``cat - usgs``) and OLS
    (``usgs = alpha + beta * cat``) on the earliest ``1 - holdout_fraction`` rows of
    each ``(cat_net, cat_mag_type, usgs_mag_type)`` stratum with at least ``min_pairs``
    records, then evaluates RMSE/MAE/bias on the chronologically withheld tail.
    """
    if not (0.0 < holdout_fraction < 1.0):
        raise ValueError("holdout_fraction must lie strictly between 0 and 1")
    if pairs_df is None or pairs_df.empty:
        return {
            "total_pairs": 0,
            "network_summary": {},
            "strata": [],
            "epoch_comparison": {},
            "modeling_note": "No paired cross-network magnitude observations available.",
        }

    df = pairs_df.copy()
    df["cat_mag"] = pd.to_numeric(df["cat_mag"], errors="coerce")
    df["usgs_mag"] = pd.to_numeric(df["usgs_mag"], errors="coerce")
    df["cat_time_utc"] = pd.to_datetime(df["cat_time_utc"], utc=True, errors="coerce")
    df = df.dropna(subset=["cat_mag", "usgs_mag", "cat_time_utc"])
    df["cat_net"] = df["cat_net"].fillna("unknown").astype(str).str.lower()
    df["cat_mag_type"] = df["cat_mag_type"].fillna("unknown").astype(str).str.lower()
    df["usgs_mag_type"] = df["usgs_mag_type"].fillna("unknown").astype(str).str.lower()

    network_summary = {}
    for net, grp in df.groupby("cat_net"):
        network_summary[str(net)] = {
            "total_pairs": int(len(grp)),
            "usgs_mw_family_pairs": int(grp["usgs_mag_type"].isin(_MW_TYPES).sum()),
            "usgs_mb_pairs": int((grp["usgs_mag_type"] == "mb").sum()),
        }

    strata = []
    for (net, cmt, umt), grp in df.groupby(["cat_net", "cat_mag_type", "usgs_mag_type"]):
        if len(grp) < min_pairs:
            continue
        g = grp.sort_values("cat_time_utc").reset_index(drop=True)
        n_total = len(g)
        n_train = max(1, min(n_total - 1, int(round(n_total * (1.0 - holdout_fraction)))))
        train = g.iloc[:n_train]
        test = g.iloc[n_train:]

        diff_train = (train["cat_mag"] - train["usgs_mag"]).to_numpy(dtype=float)
        mean_off = float(np.mean(diff_train))
        std_off = float(np.std(diff_train, ddof=1)) if len(diff_train) > 1 else 0.0
        med_off = float(np.median(diff_train))

        x_tr = train["cat_mag"].to_numpy(dtype=float)
        y_tr = train["usgs_mag"].to_numpy(dtype=float)
        if np.std(x_tr) > 1e-12:
            slope, intercept = np.polyfit(x_tr, y_tr, 1)
            slope, intercept = float(slope), float(intercept)
        else:
            slope, intercept = 0.0, float(np.mean(y_tr))

        x_te = test["cat_mag"].to_numpy(dtype=float)
        y_te = test["usgs_mag"].to_numpy(dtype=float)
        err_raw = x_te - y_te
        err_off = (x_te - mean_off) - y_te
        err_ols = (intercept + slope * x_te) - y_te

        strata.append({
            "cat_net": str(net),
            "cat_mag_type": str(cmt),
            "usgs_mag_type": str(umt),
            "n_total": int(n_total),
            "n_train": int(n_train),
            "n_holdout": int(len(test)),
            "mean_offset_cat_minus_usgs": round(mean_off, 4),
            "std_offset": round(std_off, 4),
            "median_offset": round(med_off, 4),
            "ols_intercept": round(intercept, 4),
            "ols_slope": round(slope, 4),
            "rmse_uncorrected": round(float(np.sqrt(np.mean(err_raw ** 2))), 4),
            "rmse_offset_corrected": round(float(np.sqrt(np.mean(err_off ** 2))), 4),
            "rmse_ols": round(float(np.sqrt(np.mean(err_ols ** 2))), 4),
            "mae_offset_corrected": round(float(np.mean(np.abs(err_off))), 4),
            "bias_uncorrected": round(float(np.mean(err_raw)), 4),
            "bias_offset_corrected": round(float(np.mean(err_off)), 4),
            "train_end_utc": train["cat_time_utc"].max().strftime("%Y-%m-%dT%H:%M:%SZ"),
            "holdout_start_utc": test["cat_time_utc"].min().strftime("%Y-%m-%dT%H:%M:%SZ"),
        })

    epoch_comparison = {}
    for label, mask in (
        ("pre_2020", df["cat_time_utc"].dt.year < 2020),
        ("2020_plus", df["cat_time_utc"].dt.year >= 2020),
    ):
        sub = df.loc[mask]
        ml_mb = sub[(sub["cat_mag_type"] == "ml") & (sub["usgs_mag_type"] == "mb")]
        mb_mb = sub[(sub["cat_mag_type"] == "mb") & (sub["usgs_mag_type"] == "mb")]
        epoch_comparison[label] = {
            "total_pairs": int(len(sub)),
            "ml_minus_usgs_mb_n": int(len(ml_mb)),
            "ml_minus_usgs_mb_mean": round(float((ml_mb["cat_mag"] - ml_mb["usgs_mag"]).mean()), 4) if len(ml_mb) else None,
            "mb_minus_usgs_mb_n": int(len(mb_mb)),
            "mb_minus_usgs_mb_mean": round(float((mb_mb["cat_mag"] - mb_mb["usgs_mag"]).mean()), 4) if len(mb_mb) else None,
        }

    return {
        "total_pairs": int(len(df)),
        "min_pairs": int(min_pairs),
        "holdout_fraction": float(holdout_fraction),
        "network_summary": network_summary,
        "strata": sorted(strata, key=lambda s: -s["n_total"]),
        "epoch_comparison": epoch_comparison,
        "modeling_note": (
            "Raw catalog magnitudes are preserved unchanged; direct Mw-family pairs for "
            "regional ml feeds are too sparse to justify an empirical ml->Mw conversion."
        ),
    }


def weichert_b_value(
    df: pd.DataFrame,
    completeness_table: Optional[list[tuple[float, float]]] = None,
    max_mag: float = 8.0,
    delta_m: float = 0.1,
    end_year: Optional[float] = None,
) -> dict:
    """Estimate Gutenberg-Richter ``b`` and annual rates under unequal observation windows.

    Implements Weichert (1980, BSSA 70(4):1337-1346) maximum-likelihood estimation
    across magnitude bins ``[m_lo, m_hi)`` using ``scipy.optimize.brentq`` on
    Eq. (5), asymptotic ``sigma_b`` from Eq. (8), and annual rate ``lambda(M>=m_min)``
    from Eq. (6).

    By default, ``completeness_table = [(3.0, 2020), (4.0, 1970), (5.0, 1965), (6.0, 1950)]``
    and ``end_epoch_year`` is computed as the fractional UTC year
    ``year + (dayofyear - 1) / 365.25`` of the latest catalog timestamp unless
    ``end_year`` is explicitly supplied.
    """
    from scipy.optimize import brentq

    if delta_m <= 0 or not math.isfinite(delta_m):
        raise ValueError("delta_m must be positive and finite")
    if completeness_table is None:
        table = [(3.0, 2020.0), (4.0, 1970.0), (5.0, 1965.0), (6.0, 1950.0)]
    else:
        if not completeness_table:
            raise ValueError("completeness_table must not be empty")
        table = sorted(((float(m), float(y)) for m, y in completeness_table), key=lambda x: x[0])

    m_min = table[0][0]
    if max_mag <= m_min:
        raise ValueError("max_mag must exceed minimum completeness magnitude")
    if df is None or df.empty:
        raise ValueError("Input catalog must not be empty")

    t_utc = pd.to_datetime(df["time_utc"], utc=True, errors="coerce")
    mags = pd.to_numeric(df["mag"], errors="coerce")
    valid = t_utc.notna() & np.isfinite(mags)
    if not valid.any():
        raise ValueError("No events with valid timestamps and magnitudes")

    t_valid = t_utc.loc[valid]
    m_valid = mags.loc[valid].to_numpy(dtype=float)
    ev_years = (t_valid.dt.year + (t_valid.dt.dayofyear - 1.0) / 365.25).to_numpy(dtype=float)
    end_epoch = float(end_year) if end_year is not None else float(ev_years.max())

    edges = np.arange(m_min, max_mag, delta_m)
    edges = np.append(edges[edges < max_mag - 1e-12], max_mag)
    m_centers = 0.5 * (edges[:-1] + edges[1:])

    n_k = np.zeros(len(m_centers), dtype=float)
    t_k = np.zeros(len(m_centers), dtype=float)
    bins_out = []
    for k, (m_lo, m_hi, m_c) in enumerate(zip(edges[:-1], edges[1:], m_centers)):
        start_yr = table[0][1]
        for thr_m, thr_yr in table:
            if thr_m <= m_lo + 1e-12:
                start_yr = thr_yr
        dur = end_epoch - start_yr
        if dur <= 0:
            raise ValueError(f"Non-positive observation duration for bin [{m_lo:.2f}, {m_hi:.2f}): {dur}")
        t_k[k] = dur
        if k == len(m_centers) - 1:
            mask = (
                (m_valid >= m_lo - 1e-12)
                & (m_valid <= m_hi + 1e-12)
                & (ev_years >= start_yr - 1e-9)
                & (ev_years <= end_epoch + 1e-9)
            )
        else:
            mask = (
                (m_valid >= m_lo - 1e-12)
                & (m_valid < m_hi - 1e-12)
                & (ev_years >= start_yr - 1e-9)
                & (ev_years <= end_epoch + 1e-9)
            )
        cnt = float(mask.sum())
        n_k[k] = cnt
        bins_out.append({
            "m_lo": round(float(m_lo), 3),
            "m_hi": round(float(m_hi), 3),
            "m_mid": round(float(m_c), 3),
            "start_year": float(start_yr),
            "duration_yr": round(float(dur), 3),
            "count": int(cnt),
        })

    n_total = float(n_k.sum())
    if n_total < 10:
        raise ValueError(f"Too few events ({int(n_total)}) inside completeness windows for Weichert MLE")

    m_bar = float(np.sum(n_k * m_centers) / n_total)
    dm = m_centers - m_min

    def _score(beta: float) -> float:
        w = t_k * np.exp(-beta * dm)
        return float(np.sum(w * m_centers) / np.sum(w) - m_bar)

    beta_hat = float(brentq(_score, -5.0, 15.0, xtol=1e-12))
    w_hat = t_k * np.exp(-beta_hat * dm)
    w_sum = float(np.sum(w_hat))
    mean_hat = float(np.sum(w_hat * m_centers) / w_sum)
    var_hat = float(np.sum(w_hat * (m_centers - mean_hat) ** 2) / w_sum)

    ln10 = math.log(10.0)
    b_hat = beta_hat / ln10
    sigma_beta = 1.0 / math.sqrt(n_total * var_hat) if var_hat > 0 else float("inf")
    sigma_b = sigma_beta / ln10
    lam_min = float(n_total * np.sum(np.exp(-beta_hat * dm)) / w_sum)

    return {
        "b_value": float(b_hat),
        "sigma_b": float(sigma_b),
        "beta": float(beta_hat),
        "n_events": int(n_total),
        "m_min": float(m_min),
        "max_mag": float(max_mag),
        "delta_m": float(delta_m),
        "end_epoch_year": round(float(end_epoch), 4),
        "annual_rate_m_ge_min": lam_min,
        "annual_rate_m_ge_4_5": float(lam_min * math.exp(-beta_hat * (4.5 - m_min))) if m_min <= 4.5 else None,
        "annual_rate_m_ge_5_0": float(lam_min * math.exp(-beta_hat * (5.0 - m_min))) if m_min <= 5.0 else None,
        "completeness_table": [[float(m), float(y)] for m, y in table],
        "bins": bins_out,
    }
