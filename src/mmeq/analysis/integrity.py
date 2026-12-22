"""Reproducible sensitivity diagnostics for the published Sagaing case study."""

import csv
import hashlib
import math
from collections import Counter
import json
from pathlib import Path

import numpy as np
import pandas as pd

from mmeq import config
from mmeq.analysis.aftershock import expected_count, omori_params
from mmeq.analysis.dam_risk import _load_rupture_trace, distance_to_nearest_fault, compute_hazard_curve
from mmeq.analysis.seismology import b_value, decluster_catalog, select_scenario_event


CATALOG_FIELDS = frozenset(
    "latitude longitude depth mag magType nst gap dmin rms net id updated location place country "
    "continent type timeAdded timestamp locationInferred state initialPosition time_utc time_mmt "
    "state_region district township nearest_city place_type distance_km shakemapURL shakemapLastUpdated".split()
)


def check_catalog_stores(catalog_path):
    """Compare named core fields across the paired monthly, annual and combined archives."""

    def key(row):
        values = tuple(float(row[k]) for k in ("latitude", "longitude", "depth", "mag"))
        if not row["id"] or not row["time_utc"] or not all(map(math.isfinite, values)):
            raise ValueError("Missing identifier, time or nonfinite earthquake measurement")
        return row["id"], row["time_utc"], *values

    def read_csv(path):
        with path.open(encoding="utf-8-sig", newline="") as stream:
            return Counter(key(r) for r in csv.DictReader(stream))

    expected = read_csv(catalog_path)
    if not expected or len({row[0] for row in expected}) != sum(expected.values()):
        raise ValueError("Expected a nonempty catalog of unique earthquake IDs")
    root = catalog_path.parents[2]
    pairs = 0
    for group in ("monthly", "yearly", "combined"):
        files = {p.stem: p for p in (root / "csv" / group).glob("*.csv")}
        mirrors = {p.stem: p for p in (root / "json" / group).glob("*.json")}
        if files.keys() != mirrors.keys():
            raise ValueError(f"Missing {group} catalog mirror")
        total = Counter()
        for stem, path in files.items():
            rows = read_csv(path)
            # Legacy archives contain NaN in optional fields. Measurements must be finite.
            records = json.loads(mirrors[stem].read_bytes())["earthquakes"]
            if rows != Counter(key(r) for r in records):
                raise ValueError(f"CSV and JSON disagree on core fields in {path}")
            total.update(rows)
            pairs += 1
        if total != expected:
            raise ValueError(f"{group} event records differ from the combined catalog")
    return pairs


def digest(path):
    """Hash LF-normalized text so Windows and CI identify the same Git snapshot."""
    return hashlib.sha256(Path(path).read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def check_scenario(catalog, rupture):
    """Reject accidental reuse of the 2025 rupture for another earthquake."""
    event = select_scenario_event(catalog)
    meta = json.loads(Path(rupture).read_text(encoding="utf8"))["metadata"]
    if (
        meta["id"] != "us7000pn9s"
        or str(event["id"]) not in {"gfz2025gbpv", "us7000pn9s"}
        or (config.SCENARIO_EVENT_ID and config.SCENARIO_EVENT_ID != event["id"])
        or abs(
            (
                pd.to_datetime(event["time_utc"], utc=True) - pd.to_datetime(meta["time"], utc=True)
            ).total_seconds()
        )
        > 5
        or float(event["mag"]) != 7.7
        or float(meta["mag"]) != 7.7
        or not abs(float(event["latitude"]) - float(meta["lat"])) < 0.1
        or not abs(float(event["longitude"]) - float(meta["lon"])) < 0.1
    ):
        raise ValueError("Published scenario must match the March 2025 Sagaing rupture")
    return event


def pga_at_475(curve):
    """Validate sampled curves and interpolate only within supported rates."""
    pga, rate = (curve[key].to_numpy(float) for key in ("pga_g", "annual_rate"))
    if (
        len(rate) < 2
        or not np.isfinite([pga, rate]).all()
        or np.any(pga <= 0)
        or np.any(np.diff(pga) <= 0)
        or np.any(rate < 0)
        or np.any(np.diff(rate) > 0)
        or not rate[-1] <= 1 / 475 <= rate[0]
        or rate[0] == rate[-1]
    ):
        raise ValueError("Invalid hazard curve or unsupported 475-year level")
    for key, years in (("annual_prob", 1), ("prob_50yr", 50)):
        if not np.allclose(curve[key], -np.expm1(-rate * years), atol=1e-12, rtol=1e-9):
            raise ValueError(f"Inconsistent {key}")
    periods = np.divide(1, rate, out=np.full_like(rate, np.inf), where=rate > 0)
    if not np.allclose(curve["return_period_yr"], periods, rtol=1e-8):
        raise ValueError("Inconsistent return period")
    return float(np.interp(1 / 475, rate[::-1], pga[::-1]))


def sequence_checks(catalog, mainshock, segments):
    """Retrospective day-30 hindcasts with final geometry and revised records."""
    times = pd.to_datetime(catalog.time_utc, utc=True)
    start = pd.to_datetime(mainshock, utc=True)
    if not segments or (times.max() - start).total_seconds() < 120.0 * 86400.0:
        raise ValueError("Need the rupture and catalog coverage through day 120")
    hours = (times - start).dt.total_seconds() / 3600
    sample = catalog.loc[(hours > 0) & (hours <= 120 * 24) & (catalog.mag >= 3)].copy()
    sample["hours"] = hours.loc[sample.index]
    sample["time_utc"] = times.loc[sample.index]
    sample["distance"] = [
        distance_to_nearest_fault(r.latitude, r.longitude, segments) for r in sample.itertuples()
    ]
    results = []
    for km, threshold, burn in [
        (None, 3, 0),
        (50, 3, 0),
        (100, 3, 0),
        (200, 3, 0),
        (100, 4, 0),
        (100, 4.5, 0),
        (100, 3, 24),
    ]:
        selected = sample[sample.mag >= threshold]
        if km is not None:
            selected = selected[selected.distance <= km]
        train = selected[(selected.hours > burn) & (selected.hours <= 720)]
        k, c, p = omori_params(start, train, window_days=30, min_mag=threshold, start_hours=burn)
        row = dict(
            radius_km=km,
            threshold=threshold,
            exclude_first_hours=burn,
            count=len(train),
            p=p if k else None,
            c_hours=c if k else None,
            K=k if k else None,
        )
        for days in (7, 30, 90):
            end = 720 + days * 24
            row[f"observed_{days}d"] = int(((selected.hours > 720) & (selected.hours <= end)).sum())
            row[f"expected_{days}d"] = expected_count(k, c, p, 720, end) if k else None
        results.append(row)
    return results


def magnitude_checks(frame):
    """Compare epochs at common thresholds. Intervals condition on the selected rows."""
    rng = np.random.default_rng(42)
    years = frame.time_utc.dt.year
    results = []
    for lo, hi in [(1970, 1999), (2000, 2009), (2010, 2019), (2020, int(years.max()))]:
        mags = frame.mag[years.between(lo, hi)].dropna()
        if len(mags) < 10:
            continue
        _, _, auto = b_value(mags)
        for threshold in (4.0, 4.5, 5.0):
            sample = mags[mags >= threshold].to_numpy()
            if len(sample) < 10:
                continue
            b, _, _ = b_value(mags, min_mag=threshold)
            means = rng.choice(sample, size=(1000, len(sample))).mean(axis=1)
            low, high = np.quantile(np.log10(np.e) / (means - threshold + 0.05), [0.025, 0.975])
            results.append(
                dict(
                    years=[lo, hi],
                    auto_mc=auto,
                    threshold=threshold,
                    n=len(sample),
                    b=float(b),
                    bootstrap_percentiles=[float(low), float(high)],
                )
            )
    return results


def write_diagnostics(catalog, risk, output):
    """Compare data and model choices without replacing the production inputs."""
    rupture = Path(config.DATA_DIR) / "shakemap/rupture.json"
    event = check_scenario(catalog, rupture)
    dec = decluster_catalog(catalog)
    b, _, mc = b_value(dec.mag)
    years = (catalog.time_utc.max() - catalog.time_utc.min()).days / 365.25
    shallow = dec[dec.depth < 70]
    # Hold b and Mc fixed to isolate differences in the source sample.
    comparisons = []
    for name in ("Meikhtila", "Kun Chaung", "Ta Nai Hka"):
        site = risk.loc[risk.name == name].iloc[0]
        row = {"name": name}
        for key, sources, vs, sigma, stratified, fault_on in (
            ("baseline", dec, site.vs30, config.GMPE_SIGMA_LN, True, False),
            ("legacy_single_crustal_gmpe", dec, site.vs30, config.GMPE_SIGMA_LN, False, False),
            ("hybrid_sagaing_fault_18mmyr", dec, site.vs30, config.GMPE_SIGMA_LN, True, True),
            ("omit_depth_ge_70km", shallow, site.vs30, config.GMPE_SIGMA_LN, True, False),
            ("rock_760", dec, 760, config.GMPE_SIGMA_LN, True, False),
            ("sigma_minus_20pct", dec, site.vs30, config.GMPE_SIGMA_LN * 0.8, True, False),
            ("sigma_plus_20pct", dec, site.vs30, config.GMPE_SIGMA_LN * 1.2, True, False),
        ):
            curve = compute_hazard_curve(
                site.latitude,
                site.longitude,
                vs,
                sources,
                b,
                mc,
                years,
                sigma_ln=sigma,
                depth_stratified=stratified,
                include_fault_sources=fault_on,
            )
            row[key] = pga_at_475(curve)
        comparisons.append(row)

    from mmeq.analysis.coulomb import compute_coulomb_at_dams
    from mmeq.analysis.dam_provenance import MIMU_FILENAME, audit_dam_provenance
    from mmeq.analysis.dam_risk import (
        fault_moment_rate_nm_per_yr,
        filter_off_fault_shallow_catalog,
        vectorized_distance_to_segments,
    )
    from mmeq.analysis.gem_faults import load_sagaing_fault_trace, summarize_gem_slip_rates
    from mmeq.analysis.seismology import (
        evaluate_paired_magnitude_offsets,
        find_cross_network_duplicates,
        load_paired_magnitudes,
        weichert_b_value,
    )

    sagaing = load_sagaing_fault_trace(step_km=5.0)
    carve_min_mag = min(float(mc), 5.0)
    _, n_carved = filter_off_fault_shallow_catalog(
        dec,
        sagaing["segment_array"],
        buffer_km=config.FAULT_BUFFER_KM,
        min_mag=carve_min_mag,
        depth_split_km=config.INTRASLAB_DEPTH_KM,
    )
    mo_dot = fault_moment_rate_nm_per_yr(
        length_km=sagaing["total_length_km"],
        width_km=config.FAULT_SEISMOGENIC_WIDTH_KM,
        slip_rate_mm_yr=config.SAGAING_SLIP_RATE_MM_YR,
        shear_modulus_pa=config.FAULT_SHEAR_MODULUS_PA,
    )
    hyb_vals = []
    near_sagaing = []
    for r in risk.itertuples():
        d_sag = float(vectorized_distance_to_segments(r.latitude, r.longitude, sagaing["segment_array"]).min())
        hyb_18 = pga_at_475(compute_hazard_curve(
            r.latitude, r.longitude, r.vs30, dec, b, mc, years,
            depth_stratified=True, include_fault_sources=True,
            fault_slip_rate_mm_yr=config.SAGAING_SLIP_RATE_MM_YR,
        ))
        hyb_vals.append(hyb_18)
        if d_sag <= 15.0:
            base_val = pga_at_475(compute_hazard_curve(
                r.latitude, r.longitude, r.vs30, dec, b, mc, years,
                depth_stratified=True, include_fault_sources=False,
            ))
            hyb_16 = pga_at_475(compute_hazard_curve(
                r.latitude, r.longitude, r.vs30, dec, b, mc, years,
                depth_stratified=True, include_fault_sources=True,
                fault_slip_rate_mm_yr=16.0,
            ))
            hyb_20 = pga_at_475(compute_hazard_curve(
                r.latitude, r.longitude, r.vs30, dec, b, mc, years,
                depth_stratified=True, include_fault_sources=True,
                fault_slip_rate_mm_yr=20.0,
            ))
            near_sagaing.append({
                "name": str(r.name),
                "dist_to_sagaing_km": round(d_sag, 2),
                "vs30": float(r.vs30),
                "catalog_only_475_g": round(base_val, 4),
                "hybrid_16mmyr_475_g": round(hyb_16, 4),
                "hybrid_18mmyr_475_g": round(hyb_18, 4),
                "hybrid_20mmyr_475_g": round(hyb_20, 4),
            })
    near_sagaing.sort(key=lambda item: item["dist_to_sagaing_km"])
    hyb_arr = np.asarray(hyb_vals, dtype=float)
    hybrid_fault_psha = {
        "fault_id": sagaing["catalog_id"],
        "fault_name": sagaing["name"],
        "length_km": round(sagaing["total_length_km"], 2),
        "width_km": float(config.FAULT_SEISMOGENIC_WIDTH_KM),
        "slip_rate_mm_yr": float(config.SAGAING_SLIP_RATE_MM_YR),
        "slip_rate_bounds_mm_yr": [16.0, 20.0],
        "buffer_km": float(config.FAULT_BUFFER_KM),
        "fault_b_value": float(config.FAULT_B_VALUE),
        "moment_rate_nm_per_yr": float(mo_dot),
        "carve_threshold_mag": round(carve_min_mag, 2),
        "carved_shallow_events_m_ge_mc": int(n_carved),
        "portfolio_475yr_g": {
            "min": round(float(hyb_arr.min()), 4),
            "max": round(float(hyb_arr.max()), 4),
            "mean": round(float(hyb_arr.mean()), 4),
            "above_0_1g": int((hyb_arr > 0.1).sum()),
            "above_0_2g": int((hyb_arr > 0.2).sum()),
            "above_0_5g": int((hyb_arr > 0.5).sum()),
            "above_1_0g": int((hyb_arr > 1.0).sum()),
        },
        "near_sagaing_dams_le_15km": near_sagaing,
        "gem_slip_rate_coverage": summarize_gem_slip_rates(),
    }

    _, dam_prov_summary = audit_dam_provenance()
    mimu_file = Path(config.DATA_DIR) / "dams" / MIMU_FILENAME
    if mimu_file.is_file():
        dam_prov_summary["mimu_sha256"] = digest(mimu_file)

    paired_file = Path(config.DATA_DIR) / "usgs_paired_magnitudes.csv"
    paired_offsets = evaluate_paired_magnitude_offsets(load_paired_magnitudes(str(paired_file)))
    if paired_file.is_file():
        paired_offsets["paired_csv_sha256"] = digest(paired_file)

    weichert_summary = weichert_b_value(dec)
    weichert_summary["aki_declustered_b_at_4_0"] = float(b_value(dec.mag, 4.0)[0])
    weichert_summary["aki_declustered_b_at_4_5"] = float(b_value(dec.mag, 4.5)[0])

    dup_pairs = find_cross_network_duplicates(catalog)
    coulomb_models = {}
    for model_name in ("okada_fsp", "point_source"):
        model_rows = compute_coulomb_at_dams(method=model_name)
        counts = Counter(r["stress_regime"] for r in model_rows)
        coulomb_models[model_name] = {
            "triggered": int(counts.get("Triggered", 0)),
            "shadow": int(counts.get("Shadow", 0)),
            "neutral": int(counts.get("Neutral", 0)),
        }
    fixed = decluster_catalog(catalog, window_days=30, distance_km=100)
    checks = {
        "method": "Retrospective day-30 fit, nested evaluation windows, final rupture and revised data",
        "scenario_id": str(event.id),
        "rupture_id": "us7000pn9s",
        "sequence": sequence_checks(catalog, event.time_utc, _load_rupture_trace()),
        "magnitude_types": catalog.magType.fillna("unknown").value_counts().to_dict(),
        "zero_without_type": int(((catalog.mag == 0) & catalog.magType.isna()).sum()),
        "declustered_epochs": magnitude_checks(dec),
        "declustering": {
            name: {"n": len(frame), "b_at_4_5": float(b_value(frame.mag, 4.5)[0])}
            for name, frame in [("raw", catalog), ("GK_forward", dec), ("fixed_100km_30d", fixed)]
        },
        "sources_above_mc": int((dec.mag >= mc).sum()),
        "sources_depth_ge_50km": int(((dec.mag >= mc) & (dec.depth >= config.INTRASLAB_DEPTH_KM)).sum()),
        "sources_depth_ge_70km": int(((dec.mag >= mc) & (dec.depth >= 70)).sum()),
        "sensitivity_pga_475_g": comparisons,
        "hybrid_fault_psha": hybrid_fault_psha,
        "dam_provenance": dam_prov_summary,
        "paired_magnitude_offsets": paired_offsets,
        "weichert_recurrence": weichert_summary,
        "cross_network_duplicates": {
            "count": len(dup_pairs),
            "cross_network_count": sum(1 for p in dup_pairs if p["cross_network"]),
            "pairs": dup_pairs,
        },
        "coulomb_models": coulomb_models,
    }
    Path(output).write_text(json.dumps(checks, indent=2, allow_nan=False) + "\n", encoding="utf8")
    return checks
