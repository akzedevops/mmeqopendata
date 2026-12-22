"""Tests for paired cross-network magnitude offsets and Weichert (1980) recurrence MLE."""

import math

import numpy as np
import pandas as pd
import pytest

from mmeq.analysis.seismology import (
    b_value,
    evaluate_paired_magnitude_offsets,
    load_paired_magnitudes,
    weichert_b_value,
)


def _sample_gr_magnitudes(rng, n: int, m_min: float, b: float, delta_m: float = 0.1) -> np.ndarray:
    u = rng.uniform(0.0, 1.0, n)
    raw = m_min - np.log10(1.0 - u) / b
    return np.floor(raw / delta_m) * delta_m


def test_weichert_matches_aki_under_uniform_duration():
    rng = np.random.default_rng(42)
    mags = _sample_gr_magnitudes(rng, 2500, m_min=4.0, b=1.0, delta_m=0.1)
    mags = mags[mags < 7.95]
    years = rng.uniform(1970.0, 2020.0, len(mags))
    times = pd.to_datetime([f"{int(y)}-{(int((y % 1) * 365) % 365) + 1:03d}" for y in years], format="%Y-%j", utc=True)
    df = pd.DataFrame({"time_utc": times, "mag": mags})

    res = weichert_b_value(df, completeness_table=[(4.0, 1970)], max_mag=8.0, delta_m=0.1, end_year=2020.0)
    aki_b, _, _ = b_value(df["mag"], min_mag=4.0)
    assert res["b_value"] == pytest.approx(aki_b, abs=0.025)
    assert res["b_value"] == pytest.approx(1.0, abs=3.0 * res["sigma_b"])
    assert res["n_events"] == len(df)
    assert res["annual_rate_m_ge_4_5"] < res["annual_rate_m_ge_min"]


def test_weichert_recovers_b_under_unequal_completeness_windows():
    rng = np.random.default_rng(123)
    b_true = 1.0
    mags_recent = _sample_gr_magnitudes(rng, 2000, m_min=3.0, b=b_true)
    mags_recent = mags_recent[mags_recent < 7.95]
    t_recent = pd.to_datetime(
        [f"{2020 + int(y)}-06-15" for y in rng.integers(0, 5, len(mags_recent))],
        utc=True,
    )

    # Older 50-year window only complete for M >= 5.0 (rate = 10^(-2 * b_true) * recent M>=3 rate).
    n_old = int(round(len(mags_recent) * (50.0 / 5.0) * (10.0 ** (-2.0 * b_true))))
    mags_old = _sample_gr_magnitudes(rng, n_old, m_min=5.0, b=b_true)
    mags_old = mags_old[mags_old < 7.95]
    t_old = pd.to_datetime(
        [f"{1970 + int(y)}-06-15" for y in rng.integers(0, 50, len(mags_old))],
        utc=True,
    )

    df = pd.DataFrame({
        "time_utc": pd.concat([pd.Series(t_old), pd.Series(t_recent)], ignore_index=True),
        "mag": np.concatenate([mags_old, mags_recent]),
    })

    pooled_b, _, _ = b_value(df["mag"], min_mag=3.0)
    res = weichert_b_value(df, completeness_table=[(3.0, 2020), (5.0, 1970)], max_mag=8.0, delta_m=0.1, end_year=2025.0)
    assert abs(res["b_value"] - b_true) <= 2.5 * res["sigma_b"]
    assert abs(res["b_value"] - b_true) < abs(pooled_b - b_true)
    assert math.isfinite(res["sigma_b"]) and res["sigma_b"] > 0


def test_weichert_input_validation():
    df = pd.DataFrame({"time_utc": pd.date_range("2020-01-01", periods=20, freq="30D", tz="UTC"), "mag": [4.5] * 20})
    with pytest.raises(ValueError):
        weichert_b_value(df, completeness_table=[])
    with pytest.raises(ValueError):
        weichert_b_value(df, completeness_table=[(5.0, 2020)], max_mag=4.0)
    with pytest.raises(ValueError):
        weichert_b_value(pd.DataFrame(columns=["time_utc", "mag"]))


def test_evaluate_paired_magnitude_offsets_archived_and_synthetic():
    pairs = load_paired_magnitudes()
    assert len(pairs) >= 400
    summary = evaluate_paired_magnitude_offsets(pairs, min_pairs=10, holdout_fraction=0.25)
    assert summary["total_pairs"] == len(pairs)
    assert len(summary["strata"]) >= 4

    by_key = {(s["cat_net"], s["cat_mag_type"], s["usgs_mag_type"]): s for s in summary["strata"]}
    for s in summary["strata"]:
        assert s["n_train"] + s["n_holdout"] == s["n_total"]
        assert s["train_end_utc"] <= s["holdout_start_utc"]

    assert by_key[("th", "ml", "mb")]["mean_offset_cat_minus_usgs"] < -0.15
    assert by_key[("in", "ml", "mb")]["mean_offset_cat_minus_usgs"] < -0.15
    assert abs(by_key[("ems", "mb", "mb")]["mean_offset_cat_minus_usgs"]) < 0.08
    assert abs(by_key[("in", "mb", "mb")]["mean_offset_cat_minus_usgs"]) < 0.08

    # Synthetic holdout leakage guard & invalid fraction check.
    syn = pd.DataFrame({
        "cat_id": [f"c{i}" for i in range(20)],
        "cat_net": ["th"] * 20,
        "cat_time_utc": [f"2020-01-{i+1:02d}T00:00:00Z" for i in range(20)],
        "cat_mag": [4.0 + 0.05 * i for i in range(20)],
        "cat_mag_type": ["ml"] * 20,
        "usgs_id": [f"u{i}" for i in range(20)],
        "usgs_mag": [4.3 + 0.05 * i for i in range(20)],
        "usgs_mag_type": ["mb"] * 20,
        "dt_s": [1.0] * 20,
        "dist_km": [10.0] * 20,
    })
    res = evaluate_paired_magnitude_offsets(syn, min_pairs=10, holdout_fraction=0.25)
    st = res["strata"][0]
    assert st["mean_offset_cat_minus_usgs"] == pytest.approx(-0.3, abs=1e-4)
    assert st["rmse_offset_corrected"] == pytest.approx(0.0, abs=1e-4)
    with pytest.raises(ValueError):
        evaluate_paired_magnitude_offsets(syn, holdout_fraction=1.0)


def test_weichert_excludes_events_after_end_year():
    rng = np.random.default_rng(7)
    mags_pre = _sample_gr_magnitudes(rng, 1000, m_min=4.0, b=1.0, delta_m=0.1)
    mags_pre = mags_pre[mags_pre < 7.95]
    t_pre = pd.to_datetime(
        [f"{1970 + int(y)}-06-15" for y in rng.integers(0, 50, len(mags_pre))],
        utc=True,
    )
    df_pre = pd.DataFrame({"time_utc": t_pre, "mag": mags_pre})

    mags_post = _sample_gr_magnitudes(rng, 1000, m_min=4.0, b=1.0, delta_m=0.1)
    mags_post = mags_post[mags_post < 7.95]
    t_post = pd.to_datetime(["2025-06-15"] * len(mags_post), utc=True)
    df_both = pd.concat([df_pre, pd.DataFrame({"time_utc": t_post, "mag": mags_post})], ignore_index=True)

    res_pre = weichert_b_value(df_pre, completeness_table=[(4.0, 1970)], max_mag=8.0, delta_m=0.1, end_year=2020.0)
    res_both = weichert_b_value(df_both, completeness_table=[(4.0, 1970)], max_mag=8.0, delta_m=0.1, end_year=2020.0)
    assert res_both["n_events"] == res_pre["n_events"]
    assert res_both["b_value"] == pytest.approx(res_pre["b_value"], abs=1e-12)
    assert res_both["annual_rate_m_ge_min"] == pytest.approx(res_pre["annual_rate_m_ge_min"], abs=1e-12)


def test_build_pairs_retains_existing_usgs_reference_for_regional_match(tmp_path):
    import sys

    tools_dir = str((__import__("pathlib").Path(__file__).resolve().parents[1] / "tools"))
    if tools_dir not in sys.path:
        sys.path.insert(0, tools_dir)
    from build_paired_magnitudes import build_pairs

    cat_csv = tmp_path / "cat.csv"
    pd.DataFrame([
        {
            "id": "us123",
            "net": "us",
            "time_utc": "2024-05-01T10:00:00Z",
            "latitude": 21.0,
            "longitude": 96.0,
            "mag": 4.8,
            "magType": "mb",
        },
        {
            "id": "th_123",
            "net": None,
            "time_utc": "2024-05-01T10:00:02Z",
            "latitude": 21.02,
            "longitude": 96.01,
            "mag": 4.5,
            "magType": "ml",
        },
    ]).to_csv(cat_csv, index=False)

    t_ms = int(pd.Timestamp("2024-05-01T10:00:00Z").timestamp() * 1000)
    features = [{
        "id": "us123",
        "properties": {"time": t_ms, "mag": 4.8, "magType": "mb"},
        "geometry": {"coordinates": [96.0, 21.0, 10.0]},
    }]
    paired = build_pairs(str(cat_csv), features, window_s=35.0, dup_km=250.0)
    assert len(paired) == 1
    assert paired.loc[0, "cat_id"] == "th_123"
    assert paired.loc[0, "cat_net"] == "th"
    assert paired.loc[0, "usgs_id"] == "us123"

