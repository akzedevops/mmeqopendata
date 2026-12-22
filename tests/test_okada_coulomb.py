"""Tests for USGS FSP subfault parsing, Okada (1992) DC3D, and Coulomb dCFS."""

import json
import math
import os
import time
import warnings

import numpy as np
import pytest

from mmeq.analysis.coulomb import (
    RECEIVER_DEPTH_KM,
    build_rupture_segments,
    compute_coulomb_at_dams,
    compute_coulomb_at_points,
    compute_coulomb_grid,
)
from mmeq.analysis.finite_fault import load_fsp_subfaults
from mmeq.analysis.okada import (
    compute_okada_coulomb_dcfs,
    dc3d,
    okada_dc3d_stress,
)
from mmeq.config import DATA_DIR

EXPECTED_FSP_KEYS = {
    "segment",
    "center_lat",
    "center_lon",
    "z_top_km",
    "center_depth_km",
    "length_km",
    "width_km",
    "strike_deg",
    "dip_deg",
    "rake_deg",
    "slip_m",
    "trup_s",
    "rise_s",
    "moment_nm",
}


def test_load_fsp_subfaults_default_model():
    subfaults = load_fsp_subfaults()
    with open(os.path.join(DATA_DIR, "finite_fault", "FFM.geojson")) as f:
        geojson_features = json.load(f)["features"]
    assert len(subfaults) == 530
    assert len(geojson_features) == 530

    segments = sorted({sf["segment"] for sf in subfaults})
    assert segments == [1, 2, 3, 4]

    shallow_count = 0
    buried_count = 0
    for sf, feat in zip(subfaults, geojson_features):
        assert set(sf.keys()) == EXPECTED_FSP_KEYS
        zs = [c[2] for c in feat["geometry"]["coordinates"][0]]
        expected_mid_km = 0.5 * (min(zs) + max(zs)) / 1000.0
        assert sf["center_depth_km"] == pytest.approx(expected_mid_km, abs=1e-3)
        raw_top = sf["center_depth_km"] - 0.5 * sf["width_km"] * math.sin(
            math.radians(sf["dip_deg"])
        )
        assert sf["z_top_km"] >= 0.0
        if raw_top <= 0.0:
            shallow_count += 1
            assert sf["center_depth_km"] == pytest.approx(0.5438, abs=1e-4)
            assert sf["z_top_km"] == 0.0
        else:
            buried_count += 1
            assert sf["z_top_km"] == pytest.approx(raw_top, rel=1e-12)
        assert sf["length_km"] > 0
        assert sf["width_km"] > 0

    assert shallow_count == 106
    assert buried_count == 424

    total_moment = sum(sf["moment_nm"] for sf in subfaults)
    assert 5.0e20 < total_moment < 6.5e20
    mw = (math.log10(total_moment) - 9.1) / 1.5
    assert mw == pytest.approx(7.77, abs=0.01)


def test_load_fsp_subfaults_synthetic(tmp_path):
    fsp_file = tmp_path / "synthetic.fsp"
    fsp_file.write_text(
        "\n".join([
            "% Synthetic test",
            "% SEGMENT # 1: STRIKE = 355 deg DIP = 60 deg",
            "% Dx = 4 km  Dz = 6 km",
            "  21.0  96.0  0.0  0.0  1.0  2.5  175.0  1.2  3.4  1.8e+18",
            "% SEGMENT # 2: STRIKE = 10 deg DIP = 80 deg",
            "% Dx = 5 km  Dz = 4.5 km",
            "  21.5  96.1  1.0  2.0  2.0  1.5  180.0  2.5  4.0  1.0e+18",
        ])
    )
    rows = load_fsp_subfaults(str(fsp_file))
    assert len(rows) == 2
    assert rows[0]["segment"] == 1
    assert rows[0]["center_depth_km"] == pytest.approx(1.0)
    assert rows[0]["z_top_km"] == 0.0
    assert rows[1]["segment"] == 2
    assert rows[1]["strike_deg"] == 10.0
    assert rows[1]["center_depth_km"] == pytest.approx(2.0)
    assert rows[1]["z_top_km"] == 0.0


def test_surface_intersecting_patch_matches_explicit_clipped_subfault():
    strike_deg = 358.0
    dip_deg = 82.0
    center_depth_m = 543.8
    width_m = 4500.0
    half_w = 0.5 * width_m

    sd = math.sin(math.radians(dip_deg))
    cd = math.cos(math.radians(dip_deg))
    ss = math.sin(math.radians(strike_deg))
    cs = math.cos(math.radians(strike_deg))

    max_updip = center_depth_m / sd
    w_clip = half_w + max_updip
    eta_c = -0.5 * (half_w - max_updip)
    depth_clip = center_depth_m - eta_c * sd
    d_e_clip = -eta_c * cd * cs
    d_n_clip = eta_c * cd * ss

    patch_raw = [{
        "x_e_m": 0.0,
        "y_n_m": 0.0,
        "center_depth_m": center_depth_m,
        "length_m": 5000.0,
        "width_m": width_m,
        "strike_deg": strike_deg,
        "dip_deg": dip_deg,
        "rake_deg": 175.0,
        "slip_m": 3.5,
    }]
    patch_clipped = [{
        "x_e_m": d_e_clip,
        "y_n_m": d_n_clip,
        "center_depth_m": depth_clip,
        "length_m": 5000.0,
        "width_m": w_clip,
        "strike_deg": strike_deg,
        "dip_deg": dip_deg,
        "rake_deg": 175.0,
        "slip_m": 3.5,
    }]
    obs_e = np.array([10000.0, -15000.0, 2500.0, -8000.0])
    obs_n = np.array([12000.0, -9000.0, -20000.0, 18000.0])
    sig_raw = okada_dc3d_stress(obs_e, obs_n, 7500.0, patch_raw)
    sig_clipped = okada_dc3d_stress(obs_e, obs_n, 7500.0, patch_clipped)
    np.testing.assert_allclose(sig_raw, sig_clipped, rtol=1e-11, atol=1e-6)


def test_load_fsp_subfaults_rejects_data_before_header(tmp_path):
    bad = tmp_path / "bad.fsp"
    bad.write_text("  21.0  96.0  0.0  0.0  1.0  2.5  175.0  1.2  3.4  1.8e+18\n")
    with pytest.raises(ValueError, match="segment header"):
        load_fsp_subfaults(str(bad))


@pytest.mark.parametrize(
    "dip_deg,d1,d2,d3",
    [
        (90.0, -2.5, 0.0, 0.0),
        (82.0, -2.5, 0.4, 0.0),
        (45.0, 1.3, -2.1, 0.8),
    ],
)
@pytest.mark.parametrize("z_obs", [0.0, -7500.0])
def test_dc3d_derivatives_match_finite_differences(dip_deg, d1, d2, d3, z_obs):
    alpha = 2.0 / 3.0
    depth = 10000.0
    al1, al2 = -2500.0, 2500.0
    aw1, aw2 = -2250.0, 2250.0
    h = 1.0

    # Multiple off-fault observation points covering all quadrants
    xs = np.array([3200.0, -4100.0, 1500.0, -2200.0, 7800.0])
    ys = np.array([4500.0, 3100.0, -5200.0, -6100.0, 2400.0])

    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        out = dc3d(alpha, xs, ys, z_obs, depth, dip_deg, al1, al2, aw1, aw2, d1, d2, d3)

    assert all(np.all(np.isfinite(arr)) for arr in out)
    uxx, uyx, uzx, uxy, uyy, uzy, uxz, uyz, uzz = out[3:]

    def disp(x, y, z):
        res = dc3d(alpha, x, y, z, depth, dip_deg, al1, al2, aw1, aw2, d1, d2, d3)
        return res[0], res[1], res[2]

    # Central finite difference in x and y
    xp, xm = disp(xs + h, ys, z_obs), disp(xs - h, ys, z_obs)
    fd_x = [(xp[i] - xm[i]) / (2.0 * h) for i in range(3)]
    yp, ym = disp(xs, ys + h, z_obs), disp(xs, ys - h, z_obs)
    fd_y = [(yp[i] - ym[i]) / (2.0 * h) for i in range(3)]

    # Central in z at depth; 3rd-order backward one-sided at z == 0 (stays in z <= 0)
    if z_obs == 0.0:
        z0 = disp(xs, ys, 0.0)
        z1 = disp(xs, ys, -h)
        z2 = disp(xs, ys, -2.0 * h)
        z3 = disp(xs, ys, -3.0 * h)
        fd_z = [(11.0 * z0[i] - 18.0 * z1[i] + 9.0 * z2[i] - 2.0 * z3[i]) / (6.0 * h) for i in range(3)]
    else:
        zp, zm = disp(xs, ys, z_obs + h), disp(xs, ys, z_obs - h)
        fd_z = [(zp[i] - zm[i]) / (2.0 * h) for i in range(3)]

    analytic = [uxx, uyx, uzx, uxy, uyy, uzy, uxz, uyz, uzz]
    numeric = fd_x + fd_y + fd_z

    max_rel_err = 0.0
    for a, n in zip(analytic, numeric):
        scale = np.maximum(np.abs(a), 1e-10)
        rel = np.max(np.abs(a - n) / scale)
        max_rel_err = max(max_rel_err, float(rel))
    assert max_rel_err < 1e-6, f"Max relative FD error {max_rel_err:.3e} exceeded 1e-6"


@pytest.mark.parametrize(
    "strike_deg,dip_deg,rake_deg,disl3_m",
    [
        (0.0, 90.0, 180.0, 0.0),
        (355.0, 82.0, 172.0, 0.0),
        (30.0, 45.0, 90.0, 0.0),
        (125.0, 45.0, 35.0, 0.7),
    ],
)
def test_free_surface_traction_free_bc(strike_deg, dip_deg, rake_deg, disl3_m):
    patches = [{
        "x_e_m": 0.0,
        "y_n_m": 0.0,
        "center_depth_m": 8000.0,
        "length_m": 6000.0,
        "width_m": 5000.0,
        "strike_deg": strike_deg,
        "dip_deg": dip_deg,
        "rake_deg": rake_deg,
        "slip_m": 2.0,
        "disl3_m": disl3_m,
    }]
    rng = np.random.default_rng(7)
    obs_e = rng.uniform(-25000.0, 25000.0, 20)
    obs_n = rng.uniform(-25000.0, 25000.0, 20)

    sigma_mpa = okada_dc3d_stress(obs_e, obs_n, 0.0, patches) / 1e6
    assert np.all(np.isfinite(sigma_mpa))
    assert np.max(np.abs(sigma_mpa[:, 0, 2])) < 1e-10
    assert np.max(np.abs(sigma_mpa[:, 1, 2])) < 1e-10
    assert np.max(np.abs(sigma_mpa[:, 2, 2])) < 1e-10


def test_dc3d_degenerate_geometry_no_warnings():
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        # Near-vertical dip clamped to 90 deg, q == 0, and negative extension points
        out_nv = dc3d(2.0 / 3.0, -5000.0, 0.0, -2000.0, 10000.0, 89.999999, -1000.0, 1000.0, -1000.0, 1000.0, -1.0, 0.5, 0.2)
        out_q0 = dc3d(2.0 / 3.0, 0.0, 0.0, 0.0, 10000.0, 90.0, -1000.0, 1000.0, -1000.0, 1000.0, -1.0, 0.0, 0.0)
        # Directly along negative extension of fault edge (r + xi == 0 and r + eta == 0)
        out_ext = dc3d(2.0 / 3.0, -5000.0, 0.0, -11000.0, 10000.0, 90.0, -1000.0, 1000.0, -1000.0, 1000.0, -1.0, 0.0, 0.0)
        out_eta = dc3d(2.0 / 3.0, -1000.0, 0.0, -15000.0, 10000.0, 90.0, -1000.0, 1000.0, -1000.0, 1000.0, -1.0, 0.0, 0.0)

    for out in (out_nv, out_q0, out_ext, out_eta):
        assert all(np.all(np.isfinite(a)) for a in out)


def test_dc3d_rejects_positive_z():
    with pytest.raises(ValueError, match="z <= 0"):
        dc3d(2.0 / 3.0, 1000.0, 1000.0, 10.0, 5000.0, 90.0, -1000.0, 1000.0, -1000.0, 1000.0, -1.0, 0.0, 0.0)


def test_physical_signs_right_lateral_reverse_and_tensile():
    alpha = 2.0 / 3.0
    # 1. N-S vertical right-lateral fault (strike=0, dip=90, rake=180 -> disl1=-1)
    # In Okada frame for strike=0: +X=North, +Y=West, +Z=Up.
    ux_w, uy_w, _ = dc3d(alpha, 0.0, 1000.0, -5000.0, 5000.0, 90.0, -5000.0, 5000.0, -3000.0, 3000.0, -1.0, 0.0)[:3]
    ux_e, uy_e, _ = dc3d(alpha, 0.0, -1000.0, -5000.0, 5000.0, 90.0, -5000.0, 5000.0, -3000.0, 3000.0, -1.0, 0.0)[:3]
    assert ux_w > 0.2, "West side (E < 0, Y > 0) must move North (+X) for right-lateral fault"
    assert ux_e < -0.2, "East side (E > 0, Y < 0) must move South (-X) for right-lateral fault"
    assert abs(uy_w) < 0.05 and abs(uy_e) < 0.05

    # Stress shadow beside fault center, loading beyond fault tips
    rl_patch = [{
        "x_e_m": 0.0,
        "y_n_m": 0.0,
        "center_depth_m": 5000.0,
        "length_m": 10000.0,
        "width_m": 6000.0,
        "strike_deg": 0.0,
        "dip_deg": 90.0,
        "rake_deg": 180.0,
        "slip_m": 1.0,
    }]
    # Points: East side center, West side center, North tip extension, South tip extension
    obs_e = np.array([3000.0, -3000.0, 0.0, 0.0])
    obs_n = np.array([0.0, 0.0, 8000.0, -8000.0])
    dcfs = compute_okada_coulomb_dcfs(
        obs_e, obs_n, 5000.0, rl_patch,
        receiver_strike_deg=0.0, receiver_dip_deg=90.0, receiver_rake_deg=180.0,
    )
    assert dcfs[0] < 0 and dcfs[1] < 0, "Sides of fault center should be in stress shadow"
    assert dcfs[2] > 0 and dcfs[3] > 0, "Beyond fault tips should be positively loaded"

    # 2. Reverse/thrust (dip=45, rake=90 -> disl2=+1): hanging wall (q<0, y<0) moves up (+Z) and West (+Y)
    _ux_hw, uy_hw, uz_hw = dc3d(alpha, 0.0, -500.0, -4500.0, 5000.0, 45.0, -5000.0, 5000.0, -3000.0, 3000.0, 0.0, 1.0)[:3]
    _ux_fw, uy_fw, uz_fw = dc3d(alpha, 0.0, 500.0, -5500.0, 5000.0, 45.0, -5000.0, 5000.0, -3000.0, 3000.0, 0.0, 1.0)[:3]
    assert uz_hw > 0.1 and uy_hw > 0.1
    assert uz_fw < -0.1 and uy_fw < -0.1

    # 3. Tensile opening (dip=90, disl3=+1): walls move apart (Y>0 moves +Y, Y<0 moves -Y)
    _, uy_pos, _ = dc3d(alpha, 0.0, 500.0, -5000.0, 5000.0, 90.0, -5000.0, 5000.0, -3000.0, 3000.0, 0.0, 0.0, 1.0)[:3]
    _, uy_neg, _ = dc3d(alpha, 0.0, -500.0, -5000.0, 5000.0, 90.0, -5000.0, 5000.0, -3000.0, 3000.0, 0.0, 0.0, 1.0)[:3]
    assert uy_pos > 0.2 and uy_neg < -0.2


def test_okada_four_lobe_far_field_and_kelvin_double_couple():
    length_m, width_m, slip_m, mu_pa = 2000.0, 2000.0, 1.0, 30e9
    patch = [{
        "x_e_m": 0.0,
        "y_n_m": 0.0,
        "center_depth_m": 10000.0,
        "length_m": length_m,
        "width_m": width_m,
        "strike_deg": 0.0,
        "dip_deg": 90.0,
        "rake_deg": 180.0,
        "slip_m": slip_m,
    }]

    # Check 8 azimuths at r = 50 km around vertical N-S right-lateral patch:
    # True elastic stress on parallel right-lateral planes has positive shear
    # lobes at 0/90/180/270 deg and negative shear lobes at 45/135/225/315 deg,
    # while normal stress unclamps NE/SW (45/225) and clamps SE/NW (135/315).
    r = 50e3
    angs = np.array([0, 45, 90, 135, 180, 225, 270, 315], dtype=float)
    obs_e = r * np.sin(np.deg2rad(angs))
    obs_n = r * np.cos(np.deg2rad(angs))

    sig = okada_dc3d_stress(obs_e, obs_n, 10000.0, patch, mu_pa=mu_pa, lam_pa=mu_pa)
    dcfs_ok = compute_okada_coulomb_dcfs(
        obs_e, obs_n, 10000.0, patch,
        receiver_strike_deg=0.0, receiver_dip_deg=90.0, receiver_rake_deg=180.0,
        mu_pa=mu_pa, lam_pa=mu_pa, friction=0.4,
    )
    tau = -sig[:, 0, 1]
    sigma_n = sig[:, 0, 0]

    # Exact parity symmetry: dCFS(-r) == dCFS(+r)
    for idx in range(4):
        assert dcfs_ok[idx] == pytest.approx(dcfs_ok[idx + 4], rel=1e-12)

    # Four positive shear lobes (axes) alternating with four negative lobes (diagonals).
    # In the shallow half-space (depth=10 km, r=50 km), the image source shifts
    # tau(45)/tau(0) slightly from the full-space value (-2.0) to ~ -1.70.
    assert np.all(tau[[0, 2, 4, 6]] > 0)
    assert np.all(tau[[1, 3, 5, 7]] < 0)
    assert tau[1] < -tau[0]

    # Normal stress unclamps NE/SW (45/225) and clamps SE/NW (135/315)
    assert sigma_n[1] > 0 and sigma_n[5] > 0
    assert sigma_n[3] < 0 and sigma_n[7] < 0
    assert dcfs_ok[1] > dcfs_ok[3]

    # Full-space limit (depth=200 km, r=20 km): shear ratio tau(45)/tau(0) == -2.0
    deep_patch = [{**patch[0], "center_depth_m": 200e3}]
    sig_deep = okada_dc3d_stress(
        np.array([0.0, 20e3 / math.sqrt(2.0)]),
        np.array([20e3, 20e3 / math.sqrt(2.0)]),
        200e3,
        deep_patch,
        mu_pa=mu_pa,
        lam_pa=mu_pa,
    )
    tau_deep = -sig_deep[:, 0, 1]
    assert tau_deep[1] / tau_deep[0] == pytest.approx(-2.0, rel=1e-2)

    # Compare deep Okada dc3d displacements against analytical 3D Kelvin double-couple
    # for M_EN = M_NE = -M0 (nu = 0.25, alpha = 2/3).
    nu = 0.25
    m0 = mu_pa * 1.0 * 100.0 * 100.0

    def u_kelvin(x1, x2, x3):
        def green(x, y, z):
            dist = math.sqrt(x * x + y * y + z * z)
            v = (x, y, z)
            c = 1.0 / (16.0 * math.pi * mu_pa * (1.0 - nu) * dist)
            return np.array([
                [c * ((3.0 - 4.0 * nu) * (i == j) + v[i] * v[j] / (dist * dist)) for j in range(3)]
                for i in range(3)
            ])

        eps = 1e-3
        dg_dx1 = (green(x1 + eps, x2, x3) - green(x1 - eps, x2, x3)) / (2.0 * eps)
        dg_dx2 = (green(x1, x2 + eps, x3) - green(x1, x2 - eps, x3)) / (2.0 * eps)
        return m0 * (dg_dx2[:, 0] + dg_dx1[:, 1])

    for e, n, u_up in [(5000.0, 3000.0, 2000.0), (-4000.0, 6000.0, -1000.0), (8000.0, -2000.0, 0.0)]:
        u_ref = u_kelvin(e, n, u_up)
        ox, oy, oz = dc3d(
            2.0 / 3.0, n, -e, -500e3 + u_up, 500e3, 90.0, -50.0, 50.0, -50.0, 50.0, -1.0, 0.0
        )[:3]
        u_ok = np.array([-oy, ox, oz])
        rel = np.linalg.norm(u_ok - u_ref) / np.linalg.norm(u_ref)
        assert rel < 5e-4, f"Kelvin double-couple mismatch {rel:.3e} at ({e}, {n}, {u_up})"


def test_coulomb_api_models_and_fallback(monkeypatch):
    # Default uses okada_fsp
    dam_ok = compute_coulomb_at_dams()
    assert len(dam_ok) == 254
    assert all(np.isfinite(r["dcfs_mpa"]) for r in dam_ok)
    assert {r["model"] for r in dam_ok} == {"okada_fsp"}
    assert {r["receiver_depth_km"] for r in dam_ok} == {RECEIVER_DEPTH_KM}
    assert {r["stress_regime"] for r in dam_ok}.issubset({"Triggered", "Shadow", "Neutral"})

    # Explicit method="point_source" preserves legacy model
    dam_ps = compute_coulomb_at_dams(method="point_source")
    assert len(dam_ps) == 254
    assert {r["model"] for r in dam_ps} == {"point_source"}

    # Passing explicit segments defaults to point_source
    segs = build_rupture_segments()
    dam_segs = compute_coulomb_at_dams(segments=segs)
    assert len(dam_segs) == 254
    assert {r["model"] for r in dam_segs} == {"point_source"}
    assert [r["dcfs_mpa"] for r in dam_segs] == [r["dcfs_mpa"] for r in dam_ps]

    # Grid works with both methods
    lats, lons, grid = compute_coulomb_grid(
        lat_min=20.0, lat_max=22.0, lon_min=95.0, lon_max=97.0, resolution=1.0, method="okada_fsp"
    )
    assert grid.shape == lats.shape == lons.shape
    assert np.all(np.isfinite(grid))

    # Unknown method raises ValueError
    with pytest.raises(ValueError, match="Unknown Coulomb method"):
        compute_coulomb_at_points([21.0], [96.0], method="bogus")

    # Missing FSP file falls back cleanly to point_source
    import mmeq.analysis.coulomb as coulomb_mod

    def raise_missing():
        raise FileNotFoundError("missing.fsp")

    monkeypatch.setattr(coulomb_mod, "load_fsp_subfaults", raise_missing)
    dam_fb = compute_coulomb_at_dams()
    assert len(dam_fb) == 254
    assert {r["model"] for r in dam_fb} == {"point_source"}
    assert [r["dcfs_mpa"] for r in dam_fb] == [r["dcfs_mpa"] for r in dam_ps]


def test_okada_530_by_254_performance():
    subfaults = load_fsp_subfaults()
    origin_lat = float(np.mean([sf["center_lat"] for sf in subfaults]))
    origin_lon = float(np.mean([sf["center_lon"] for sf in subfaults]))
    cos_lat = math.cos(math.radians(origin_lat)) * 111000.0
    patches = [
        {
            "x_e_m": (sf["center_lon"] - origin_lon) * cos_lat,
            "y_n_m": (sf["center_lat"] - origin_lat) * 111000.0,
            "center_depth_m": sf["center_depth_km"] * 1000.0,
            "length_m": sf["length_km"] * 1000.0,
            "width_m": sf["width_km"] * 1000.0,
            "strike_deg": sf["strike_deg"],
            "dip_deg": sf["dip_deg"],
            "rake_deg": sf["rake_deg"],
            "slip_m": sf["slip_m"],
        }
        for sf in subfaults
    ]
    rng = np.random.default_rng(42)
    obs_e = rng.uniform(-200e3, 200e3, 254)
    obs_n = rng.uniform(-300e3, 300e3, 254)

    t0 = time.perf_counter()
    dcfs = compute_okada_coulomb_dcfs(obs_e, obs_n, 7500.0, patches)
    elapsed = time.perf_counter() - t0

    assert dcfs.shape == (254,)
    assert np.all(np.isfinite(dcfs))
    assert elapsed < 2.0, f"530 x 254 Okada evaluation took {elapsed:.3f}s (> 2.0s)"
