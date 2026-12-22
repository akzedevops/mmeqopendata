"""Tests for Spec 020 opt-in hybrid Sagaing active-fault + residual-background PSHA."""

import math

import numpy as np
import pandas as pd
import pytest
from scipy.special import ndtr
from scipy.stats import norm

from mmeq import config
from mmeq.analysis.dam_risk import (
    compute_hazard_curve,
    distance_to_nearest_fault,
    fault_moment_rate_nm_per_yr,
    filter_off_fault_shallow_catalog,
    magnitude_bins,
    vectorized_distance_to_segments,
)
from mmeq.analysis.gem_faults import (
    load_sagaing_fault_trace,
    parse_gem_slip_rate,
    summarize_gem_slip_rates,
)
from mmeq.analysis.integrity import pga_at_475


def test_parse_gem_slip_rate_variants():
    assert parse_gem_slip_rate("(15,10,21)") == (15.0, 10.0, 21.0)
    assert parse_gem_slip_rate("(40.6,,)") == (40.6, None, None)
    assert parse_gem_slip_rate("(,5,10)") == (None, 5.0, 10.0)
    assert parse_gem_slip_rate("(,,)") is None
    assert parse_gem_slip_rate("") is None
    assert parse_gem_slip_rate(None) is None
    assert parse_gem_slip_rate("bad") is None


def test_load_sagaing_fault_trace_and_slip_rate_summary():
    trace = load_sagaing_fault_trace(step_km=5.0)
    assert trace["catalog_id"] == "GAF_127"
    assert trace["name"] == "Sagaing Fault"
    assert 900.0 < trace["total_length_km"] < 1000.0
    assert trace["segment_array"].shape == (len(trace["segments"]), 2, 2)
    assert trace["dip"] == 90.0 and trace["rake"] == 180.0
    assert load_sagaing_fault_trace(step_km=5.0) is trace

    summary = summarize_gem_slip_rates()
    assert summary["total_features"] == 395
    assert summary["with_net_slip_rate"] == 13
    assert summary["without_net_slip_rate"] == 382
    assert len(summary["breakdown"]) > 0


def test_vectorized_distance_matches_scalar_helper():
    trace = load_sagaing_fault_trace(step_km=5.0)
    for lat, lon in [(21.0, 96.0), (19.5, 96.2), (24.0, 94.5)]:
        d_vec = float(vectorized_distance_to_segments(lat, lon, trace["segment_array"]).min())
        d_ref = distance_to_nearest_fault(lat, lon, trace["segments"])
        assert d_vec == pytest.approx(d_ref, rel=1e-12, abs=1e-12)


def test_fault_moment_rate_conservation():
    trace = load_sagaing_fault_trace(step_km=5.0)
    mo_dot = fault_moment_rate_nm_per_yr(
        length_km=trace["total_length_km"],
        width_km=config.FAULT_SEISMOGENIC_WIDTH_KM,
        slip_rate_mm_yr=config.SAGAING_SLIP_RATE_MM_YR,
        shear_modulus_pa=config.FAULT_SHEAR_MODULUS_PA,
    )
    mags, weights = magnitude_bins(5.0, 5.0, 8.0, 0.1, config.FAULT_B_VALUE)
    pmf = weights / weights.sum()
    m0_bins = 10.0 ** (1.5 * mags + 9.05)
    lam_total = mo_dot / float(np.sum(pmf * m0_bins))
    reconstructed = float(np.sum((lam_total * pmf) * m0_bins))
    assert reconstructed == pytest.approx(mo_dot, rel=1e-12)


def test_filter_off_fault_shallow_catalog_preserves_intraslab():
    trace = load_sagaing_fault_trace(step_km=5.0)
    seg0 = trace["segments"][len(trace["segments"]) // 2]
    lat_on, lon_on = seg0[0][1], seg0[0][0]
    df = pd.DataFrame({
        "latitude": [lat_on, lat_on, lat_on, lat_on, lat_on],
        "longitude": [lon_on, lon_on, lon_on, lon_on + 0.5, lon_on],
        "depth": [10.0, np.nan, 75.0, 10.0, 10.0],
        "mag": [5.5, 5.2, 6.0, 5.8, 4.5],
    })
    kept, removed = filter_off_fault_shallow_catalog(
        df, trace["segment_array"], buffer_km=15.0, min_mag=5.0, depth_split_km=50.0
    )
    assert removed == 2
    assert len(kept) == 3
    assert 75.0 in kept["depth"].to_numpy()
    assert 4.5 in kept["mag"].to_numpy()


def test_ndtr_matches_norm_sf_exactly():
    x = np.linspace(-7.0, 7.0, 500)
    assert float(np.max(np.abs(ndtr(-x) - norm.sf(x)))) == 0.0


def test_hybrid_psha_behavior_near_and_far_field():
    trace = load_sagaing_fault_trace(step_km=5.0)
    mid_seg = trace["segments"][len(trace["segments"]) // 2]
    near_lat, near_lon = mid_seg[0][1], mid_seg[0][0] + 0.02

    cat = pd.DataFrame({
        "latitude": [21.5, 22.0, 23.0, 25.0, 26.2],
        "longitude": [94.8, 94.9, 95.0, 96.5, 96.6],
        "depth": [15.0, 80.0, 20.0, 90.0, 15.0],
        "mag": [5.2, 5.5, 5.0, 5.4, 5.1],
    })

    base_near = compute_hazard_curve(near_lat, near_lon, 316.0, cat, 0.9, 4.7, 50.0, include_fault_sources=False)
    hyb_near = compute_hazard_curve(near_lat, near_lon, 316.0, cat, 0.9, 4.7, 50.0, include_fault_sources=True)
    assert len(base_near) == 50
    assert len(hyb_near) == 60
    assert hyb_near["pga_g"].max() == pytest.approx(10.0 ** 0.5, rel=1e-12)
    pga_hyb_near = pga_at_475(hyb_near)
    pga_base_near = pga_at_475(base_near)
    assert pga_hyb_near > 0.8
    assert pga_hyb_near > pga_base_near

    # Far-field (> 180 km from GAF_127) with active local background changes by < 0.005 g.
    far_lat, far_lon = 26.5, 95.5
    assert float(vectorized_distance_to_segments(far_lat, far_lon, trace["segment_array"]).min()) > 180.0
    far_bg = pd.DataFrame({
        "latitude": [far_lat + 0.05 * ((i % 5) - 2) for i in range(40)],
        "longitude": [far_lon + 0.05 * ((i // 5) - 4) for i in range(40)],
        "depth": [80.0 if i % 2 else 20.0 for i in range(40)],
        "mag": [5.0 + 0.1 * (i % 6) for i in range(40)],
    })
    far_cat = pd.concat([cat, far_bg], ignore_index=True)
    base_far = compute_hazard_curve(far_lat, far_lon, 279.0, far_cat, 0.9, 4.7, 50.0, include_fault_sources=False)
    hyb_far = compute_hazard_curve(far_lat, far_lon, 279.0, far_cat, 0.9, 4.7, 50.0, include_fault_sources=True)
    assert pga_at_475(base_far) > 0.15
    assert abs(pga_at_475(hyb_far) - pga_at_475(base_far)) < 0.005

    # Zero slip rate reduces strictly to the carved residual background (at min(mc, min_mag)).
    zero_slip = compute_hazard_curve(
        near_lat, near_lon, 316.0, cat, 0.9, 4.7, 50.0,
        pga_levels=base_near["pga_g"].to_numpy(),
        include_fault_sources=True,
        fault_slip_rate_mm_yr=0.0,
    )
    carved, _ = filter_off_fault_shallow_catalog(cat, trace["segment_array"], buffer_km=15.0, min_mag=4.7)
    res_only = compute_hazard_curve(
        near_lat, near_lon, 316.0, carved, 0.9, 4.7, 50.0,
        pga_levels=base_near["pga_g"].to_numpy(),
        include_fault_sources=False,
    )
    np.testing.assert_allclose(zero_slip["annual_rate"], res_only["annual_rate"], rtol=0.0, atol=1e-15)
    assert math.isfinite(pga_hyb_near)


def test_hybrid_psha_carves_between_mc_and_min_mag():
    trace = load_sagaing_fault_trace(step_km=5.0)
    mid_seg = trace["segments"][len(trace["segments"]) // 2]
    on_lat, on_lon = mid_seg[0][1], mid_seg[0][0]
    cat = pd.DataFrame({
        "latitude": [on_lat],
        "longitude": [on_lon],
        "depth": [10.0],
        "mag": [4.8],
    })
    # With mc=4.7 and min_mag=5.0, a shallow on-fault M4.8 must be carved when fault sources are enabled.
    hc = compute_hazard_curve(
        on_lat, on_lon, 316.0, cat, 0.9, 4.7, 50.0,
        include_fault_sources=True,
        fault_slip_rate_mm_yr=0.0,
    )
    assert float(hc["annual_rate"].max()) == 0.0
