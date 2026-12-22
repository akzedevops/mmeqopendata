"""Tests for AB03 intraslab GMPE, depth-stratified PSHA, timedelta deprecation fix,
and cross-network duplicate diagnostics (spec 019)."""

import math
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from mmeq.analysis.dam_risk import (
    compute_hazard_curve,
    estimate_pga_ab03_intraslab,
    magnitude_bins,
)
from mmeq.analysis.integrity import pga_at_475
from mmeq.analysis.seismology import (
    decluster_catalog,
    find_cross_network_duplicates,
    infer_event_network,
)
from mmeq.config import AB03_SLAB_SIGMA_LN, INTRASLAB_DEPTH_KM

REPO_ROOT = Path(__file__).resolve().parents[1]
COMBINED_CSV = REPO_ROOT / "quake_exports" / "csv" / "combined" / "earthquakes_combined.csv"


def _oq_ab03_sslab_pga_g(mag: float, rrup_km: float, depth_km: float, vs30: float) -> float:
    """Independent OpenQuake AtkinsonBoore2003SSlab reference calculation (in g)."""
    m_eff = min(mag, 8.0)
    h_eff = min(depth_km, 100.0)
    delta = 0.00724 * 10.0 ** (0.507 * m_eff)
    r = math.sqrt(rrup_km ** 2 + delta ** 2)
    g_geom = 10.0 ** (0.301 - 0.01 * m_eff)
    mean_rock = -0.04713 + 0.69090 * m_eff + 0.01130 * h_eff - 0.00202 * r - g_geom * math.log10(r)
    pga_rx = 10.0 ** mean_rock
    if pga_rx <= 100.0:
        sl = 1.0
    elif pga_rx >= 500.0:
        sl = 0.0
    else:
        sl = 1.0 - (pga_rx - 100.0) / 400.0

    sc = 1.0 if 360.0 < vs30 <= 760.0 else 0.0
    sd = 1.0 if 180.0 <= vs30 <= 360.0 else 0.0
    se = 1.0 if vs30 < 180.0 else 0.0
    mean_log10 = mean_rock + sl * (0.19 * sc + 0.24 * sd + 0.29 * se)
    return math.exp(mean_log10 * math.log(10.0) + math.log(0.01 / 9.80665))


class TestAB03IntraslabGMPE:
    def test_config_constants(self):
        assert INTRASLAB_DEPTH_KM == pytest.approx(50.0)
        assert AB03_SLAB_SIGMA_LN == pytest.approx(0.27 * math.log(10.0), abs=1e-6)

    @pytest.mark.parametrize("vs30", [900.0, 760.0, 500.0, 360.0, 250.0, 180.0, 150.0])
    def test_matches_openquake_across_nehrp_classes(self, vs30):
        # Moderate shaking (pga_rock < 100 cm/s^2 -> full linear amplification sl = 1).
        actual = estimate_pga_ab03_intraslab(mag=6.5, rrup_km=100.0, depth_km=75.0, vs30=vs30)
        expected = _oq_ab03_sslab_pga_g(mag=6.5, rrup_km=100.0, depth_km=75.0, vs30=vs30)
        assert actual == pytest.approx(expected, rel=1e-12)

    def test_magnitude_and_depth_saturation_caps(self):
        assert estimate_pga_ab03_intraslab(8.5, 80.0, 70.0, vs30=760.0) == pytest.approx(
            estimate_pga_ab03_intraslab(8.0, 80.0, 70.0, vs30=760.0), rel=1e-15
        )
        assert estimate_pga_ab03_intraslab(7.0, 120.0, 150.0, vs30=500.0) == pytest.approx(
            estimate_pga_ab03_intraslab(7.0, 120.0, 100.0, vs30=500.0), rel=1e-15
        )

    def test_nonlinear_soil_transition_and_high_pga_saturation(self):
        # Choose (M, R, h) placing pga_rock_cms2 inside (100, 500) cm/s^2.
        mid_rock_g = estimate_pga_ab03_intraslab(7.5, 70.0, 80.0, vs30=900.0)
        mid_rock_cms2 = mid_rock_g * 980.665
        assert 100.0 < mid_rock_cms2 < 500.0
        mid_soil_d = estimate_pga_ab03_intraslab(7.5, 70.0, 80.0, vs30=250.0)
        assert mid_soil_d == pytest.approx(_oq_ab03_sslab_pga_g(7.5, 70.0, 80.0, 250.0), rel=1e-12)
        # Soil amplification is strictly damped relative to the linear factor 10^0.24.
        assert 1.0 < mid_soil_d / mid_rock_g < 10.0 ** 0.24

        # Choose (M, R, h) placing pga_rock_cms2 >= 500 cm/s^2 (sl = 0).
        high_rock_g = estimate_pga_ab03_intraslab(7.9, 10.0, 80.0, vs30=900.0)
        assert high_rock_g * 980.665 >= 500.0
        assert estimate_pga_ab03_intraslab(7.9, 10.0, 80.0, vs30=250.0) == pytest.approx(
            high_rock_g, rel=1e-12
        )
        assert estimate_pga_ab03_intraslab(7.9, 10.0, 80.0, vs30=150.0) == pytest.approx(
            high_rock_g, rel=1e-12
        )


class TestDepthStratifiedPSHA:
    @pytest.mark.parametrize("with_nan_depth", [False, True])
    def test_total_rate_conservation_mixed_catalog(self, with_nan_depth):
        mc = 4.7
        _, weights = magnitude_bins(mc, 5.0, 8.0, 0.1, 1.0)
        mass = weights.sum()
        depths = [10.0, 25.0, 75.0, 110.0]
        if with_nan_depth:
            depths[1] = np.nan
        cat = pd.DataFrame({
            "mag": [5.0, 5.2, 5.4, 5.8],
            "latitude": [22.0, 22.1, 22.2, 22.3],
            "longitude": [95.0, 95.1, 95.0, 95.2],
            "depth": depths,
        })
        curve = compute_hazard_curve(
            22.1, 95.05, 760.0, cat, b_val=1.0, mc=mc, catalog_years=float(len(cat)),
            pga_levels=np.array([1e-20]),
        )
        assert curve["annual_rate"].iloc[0] == pytest.approx(mass, rel=1e-9)

    def test_deep_cluster_attenuates_on_rock_and_beyond_depth_cap(self):
        rng = np.random.default_rng(11)
        n = 300
        base = pd.DataFrame({
            "latitude": 23.0 + rng.normal(0, 0.25, n),
            "longitude": 94.5 + rng.normal(0, 0.25, n),
            "mag": 4.7 + rng.exponential(0.5, n),
        })
        shallow = base.assign(depth=10.0)
        deep_110 = base.assign(depth=110.0)
        deep_160 = base.assign(depth=160.0)
        pga_grid = np.logspace(-3, 0.5, 100)

        # Directly above a tight cluster on NEHRP B rock (Vs30 > 760), 110 km
        # slab slant distance yields lower 475-yr PGA than 10 km crustal AS08.
        tight_kw = dict(site_lat=23.0, site_lon=94.5, vs30=900.0, b_val=1.0, mc=4.7,
                        catalog_years=25.0, pga_levels=pga_grid,
                        cell_deg=0.1, smooth_sigma_km=5.0)
        pga_shallow_tight = pga_at_475(compute_hazard_curve(declustered_df=shallow, **tight_kw))
        pga_deep_tight = pga_at_475(compute_hazard_curve(declustered_df=deep_110, **tight_kw))
        pga_legacy_tight = pga_at_475(
            compute_hazard_curve(declustered_df=deep_110, depth_stratified=False, **tight_kw)
        )
        assert pga_deep_tight < pga_shallow_tight
        assert pga_deep_tight < pga_legacy_tight

        # Under default smoothing (sigma = 50 km, Vs30 = 760), AB03 global in-slab
        # exceeds AS08 at R ~ 110-180 km because of its +0.01130*h term (capped
        # at 100 km) and NEHRP C boundary (vs30 <= 760). Beyond 100 km, depth
        # increases slant distance only, so 160 km strictly attenuates below 110 km.
        broad_kw = dict(site_lat=23.0, site_lon=94.5, vs30=760.0, b_val=1.0, mc=4.7,
                        catalog_years=25.0, pga_levels=pga_grid)
        pga_deep_110 = pga_at_475(compute_hazard_curve(declustered_df=deep_110, **broad_kw))
        pga_deep_160 = pga_at_475(compute_hazard_curve(declustered_df=deep_160, **broad_kw))
        assert pga_deep_160 < pga_deep_110

    def test_depth_stratified_false_matches_dropped_depth(self):
        rng = np.random.default_rng(21)
        n = 120
        cat = pd.DataFrame({
            "latitude": 21.5 + rng.normal(0, 0.4, n),
            "longitude": 95.8 + rng.normal(0, 0.4, n),
            "mag": 4.7 + rng.exponential(0.4, n),
            "depth": rng.uniform(5.0, 140.0, n),
        })
        pga_grid = np.logspace(-3, 0.3, 40)
        kw = dict(site_lat=21.5, site_lon=95.8, vs30=500.0, b_val=1.0, mc=4.7,
                  catalog_years=20.0, pga_levels=pga_grid)

        with_flag_false = compute_hazard_curve(declustered_df=cat, depth_stratified=False, **kw)
        without_depth_col = compute_hazard_curve(declustered_df=cat.drop(columns=["depth"]), **kw)
        pd.testing.assert_frame_equal(with_flag_false, without_depth_col)

    def test_slab_only_and_zero_sigma_and_empty(self):
        pga_grid = np.array([1e-20, 0.05, 0.5])
        slab_only = pd.DataFrame({
            "latitude": [23.0, 23.2],
            "longitude": [94.5, 94.6],
            "depth": [90.0, 110.0],
            "mag": [5.0, 5.5],
        })
        hc = compute_hazard_curve(
            23.1, 94.55, 760.0, slab_only, b_val=1.0, mc=4.7, catalog_years=2.0,
            pga_levels=pga_grid, sigma_ln=0.0,
        )
        _, weights = magnitude_bins(4.7, 5.0, 8.0, 0.1, 1.0)
        assert hc["annual_rate"].iloc[0] == pytest.approx(weights.sum(), rel=1e-9)

        hc_empty = compute_hazard_curve(
            23.1, 94.55, 760.0, slab_only.iloc[0:0], b_val=1.0, mc=4.7, catalog_years=2.0,
            pga_levels=pga_grid,
        )
        assert (hc_empty["annual_rate"] == 0).all()

    @pytest.mark.skipif(not COMBINED_CSV.exists(), reason="combined catalog not available")
    def test_real_catalog_sample_dams_pass_pga_at_475(self):
        from mmeq.analysis.seismology import b_value

        df = pd.read_csv(COMBINED_CSV)
        df["time_utc"] = pd.to_datetime(df["time_utc"], utc=True)
        df_dec = decluster_catalog(df)
        mc = 4.7
        b_val, _, _ = b_value(df_dec["mag"], min_mag=mc)
        span_yr = max((df_dec["time_utc"].max() - df_dec["time_utc"].min()).days / 365.25, 1.0)
        pga_grid = np.logspace(-3, 0.5, 60)

        sample_dams = [
            ("Meikhtila", 20.875818, 95.865057),
            ("Kun Chaung", 18.420367, 96.363854),
            ("Ta Nai Hka", 26.294175, 96.950080),
        ]
        for name, lat, lon in sample_dams:
            hc = compute_hazard_curve(
                site_lat=lat, site_lon=lon, vs30=760.0, declustered_df=df_dec,
                b_val=b_val, mc=mc, catalog_years=span_yr, pga_levels=pga_grid,
            )
            pga475 = pga_at_475(hc)
            assert math.isfinite(pga475) and pga475 > 0.0, f"Invalid 475-yr PGA for {name}"
            rates = hc["annual_rate"].to_numpy()
            assert (np.diff(rates) <= 1e-15).all()
            assert rates.max() > 1 / 475 > rates.min()


class TestDeclusterNoTimedeltaWarning:
    def test_tz_aware_utc_emits_zero_timedelta_deprecation_warnings(self):
        df = pd.DataFrame({
            "time_utc": pd.to_datetime([
                "2025-03-28T06:20:52Z",
                "2025-03-28T07:10:00Z",
                "2025-04-15T12:00:00Z",
                "2020-01-01T00:00:00Z",
            ], utc=True),
            "latitude": [22.0, 22.05, 22.1, 18.0],
            "longitude": [96.0, 96.02, 96.05, 97.0],
            "depth": [10.0, 12.0, 15.0, 30.0],
            "mag": [7.7, 5.2, 4.5, 5.0],
        })
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out = decluster_catalog(df)
        td_warnings = [
            w for w in caught
            if issubclass(w.category, DeprecationWarning) and "timedelta" in str(w.message).lower()
        ]
        assert td_warnings == []
        assert len(out) == 2
        assert set(out["mag"]) == {7.7, 5.0}


class TestNetworkInferenceAndDuplicates:
    @pytest.mark.parametrize(
        "event_id,net,expected",
        [
            ("20150721_0000001", " US ", "us"),
            ("gcmt200509", "gc", "gc"),
            ("th_12345", None, "th"),
            ("th_12345", np.nan, "th"),
            ("th_12345", "   ", "th"),
            ("in_9876", "", "in"),
            ("ems_20250101", None, "ems"),
            ("ems20250101", None, "ems"),
            ("gfz2025gbpv", None, "gfz"),
            ("gcmt20250328", None, "gcmt"),
            ("iscgem797747", None, "iscgem"),
            ("usp00000fw", None, "us"),
            ("20150308_0000025", None, "regional"),
            ("2016-02-01_194837_3.8", None, "unknown"),
        ],
    )
    def test_infer_event_network(self, event_id, net, expected):
        assert infer_event_network(event_id, net) == expected

    def test_find_cross_network_duplicates_and_no_mutation(self):
        df = pd.DataFrame({
            "id": ["th_1", "us2025a", "th_2", "in_far_time", "gfz_far_dist"],
            "net": [None, "us", None, None, None],
            "time_utc": [
                "2025-03-28T06:20:52Z",
                "2025-03-28T06:21:02Z",  # +10 s, ~11 km -> cross-network dup with th_1
                "2025-03-28T06:21:12Z",  # +20 s from th_1, +10 s from us2025a -> same & cross
                "2025-03-28T06:22:00Z",  # +68 s -> outside 35 s window
                "2025-03-28T06:21:00Z",  # +8 s, >300 km away -> outside 250 km window
            ],
            "latitude": [22.0, 22.1, 22.05, 22.0, 26.0],
            "longitude": [96.0, 96.0, 96.05, 96.0, 96.0],
            "mag": [5.1, 5.2, 5.0, 5.1, 5.3],
        })
        snapshot = df.copy(deep=True)
        pairs = find_cross_network_duplicates(df, window_s=35.0, dup_km=250.0)
        pd.testing.assert_frame_equal(df, snapshot)

        expected_keys = {
            "id_primary", "id_secondary", "net_primary", "net_secondary",
            "cross_network", "dt_s", "dist_km", "mag_primary", "mag_secondary", "time_utc",
        }
        assert len(pairs) == 3
        for p in pairs:
            assert set(p.keys()) == expected_keys

        by_ids = {(p["id_primary"], p["id_secondary"]): p for p in pairs}
        cross = by_ids[("th_1", "us2025a")]
        assert cross["net_primary"] == "th"
        assert cross["net_secondary"] == "us"
        assert cross["cross_network"] is True
        assert cross["dt_s"] == pytest.approx(10.0)
        assert cross["dist_km"] == pytest.approx(11.1, rel=1e-3)
        assert cross["mag_primary"] == pytest.approx(5.1)
        assert cross["mag_secondary"] == pytest.approx(5.2)
        assert cross["time_utc"].startswith("2025-03-28T06:20:52")

        same = by_ids[("th_1", "th_2")]
        assert same["cross_network"] is False
        assert ("us2025a", "th_2") in by_ids
        assert find_cross_network_duplicates(df.iloc[:1]) == []
        assert find_cross_network_duplicates(df.iloc[:0]) == []
