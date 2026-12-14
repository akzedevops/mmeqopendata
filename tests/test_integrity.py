"""Scientific publication regression checks independent of network services."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from mmeq.analysis.aftershock import expected_count, modified_omori_forecast
from mmeq.analysis.dam_risk import magnitude_bins, compute_hazard_curve
from mmeq.analysis.integrity import check_scenario, pga_at_475, sequence_checks, magnitude_checks, digest


def test_digest_is_line_ending_independent(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    a.write_bytes(b"x\r\n")
    b.write_bytes(b"x\n")
    assert digest(a) == digest(b)


@pytest.mark.parametrize("p", [1, 1 - 1e-11, 1 + 1e-11, 0.8, 1.2])
def test_exact_counts(p):
    from scipy.integrate import quad

    exact = quad(lambda x: 10 / (x + 0.7) ** p, 0, 168)[0]
    assert expected_count(10, 0.7, p, 0, 168) == pytest.approx(exact, rel=1e-10)


def test_holdout_and_distance_selection():
    t = pd.Timestamp("2025-03-28", tz="UTC")
    offsets = [0, 1, 2, 5, 10, 12, 17, 22, 29, 30, 31, 120]
    cat = pd.DataFrame(
        {
            "time_utc": t + pd.to_timedelta(offsets, unit="D"),
            "mag": [7.7] + [4.1] * 11,
            "latitude": 22.0,
            "longitude": 96.0,
        }
    )
    cat.loc[3, "latitude"] = 28
    seg = [((96.0, 21.0), (96.0, 23.0))]
    rows = sequence_checks(cat, t, seg)
    assert rows[0]["count"] == 9 and rows[2]["count"] == 8
    assert rows[2]["observed_7d"] == 1
    assert rows[2]["observed_90d"] == 2
    _, before = modified_omori_forecast(cat, as_of=cat.time_utc[9])
    cat.loc[10, "mag"] = 9.1
    _, after = modified_omori_forecast(cat, as_of=cat.time_utc[9])
    assert before == after and before["mainshock_mag"] == 7.7
    assert before["expected_aftershocks_7d"] == pytest.approx(rows[0]["expected_7d"])


def test_epoch_reproducibility():
    frame = pd.DataFrame({"time_utc": pd.date_range("2005-01-01", periods=80), "mag": np.linspace(3, 6, 80)})
    checks = magnitude_checks(frame)
    assert checks == magnitude_checks(frame)
    assert checks[1]["n"] == 40
    assert checks[1]["bootstrap_percentiles"][0] < checks[1]["b"] < checks[1]["bootstrap_percentiles"][1]


def test_scenario_guard(monkeypatch):
    from mmeq import config

    monkeypatch.setattr(config, "SCENARIO_EVENT_ID", "")
    path = Path(config.DATA_DIR) / "shakemap/rupture.json"
    cat = pd.DataFrame(
        [
            dict(
                id="gfz2025gbpv",
                mag=7.7,
                time_utc="2025-03-28T06:20:52Z",
                latitude=21.9963,
                longitude=95.9258,
            )
        ]
    )
    assert check_scenario(cat, path).id == "gfz2025gbpv"
    cat.loc[0, "time_utc"] = "1988-11-06T13:03:19Z"
    with pytest.raises(ValueError):
        check_scenario(cat, path)


@pytest.mark.parametrize("step", [0.1, 0.3, 0.7, 4])
def test_bounded_magnitude_mass(step):
    mags, weights = magnitude_bins(4.7, 5.0, 8.0, step, 1.0)
    assert (mags < 8.0).all() and (mags > 5).all() and (weights > 0).all()
    mass = 10 ** (-0.3) - 10 ** (-3.3)
    assert weights.sum() == pytest.approx(mass)
    cat = pd.DataFrame({"mag": [5.0, 5.5], "latitude": [22.0, 22.1], "longitude": [96.0, 96.0]})
    curve = compute_hazard_curve(
        22.0, 96.0, 760, cat, 1.0, 4.7, 2.0, pga_levels=np.array([1e-20]), delta_m=step
    )
    assert curve.annual_rate[0] == pytest.approx(mass)


@pytest.mark.parametrize(
    "col,bad",
    [
        ("annual_rate", np.nan),
        ("annual_rate", 0.5),
        ("pga_g", -1),
        ("annual_prob", 0.5),
        ("prob_50yr", 2),
        ("return_period_yr", 0),
    ],
)
def test_corrupted_curves_fail(col, bad):
    rate = np.array([0.1, 1 / 475, 0.0001])
    curve = pd.DataFrame(
        dict(
            pga_g=[0.01, 0.2, 1],
            annual_rate=rate,
            annual_prob=-np.expm1(-rate),
            prob_50yr=-np.expm1(-50 * rate),
            return_period_yr=1 / rate,
        )
    )
    assert pga_at_475(curve) == pytest.approx(0.2)
    curve.loc[1, col] = bad
    with pytest.raises(ValueError):
        pga_at_475(curve)


def test_unknown_material_has_no_loss_distribution():
    from mmeq.analysis.fragility import (
        damage_state_probabilities,
        expected_loss_ratio,
        most_likely_damage_state,
    )

    assert all(np.isnan(x) for x in damage_state_probabilities(0.25, "unknown").values())
    assert np.isnan(expected_loss_ratio(0.25, "unknown"))
    assert most_likely_damage_state(0.25, "unknown") is None
    with pytest.raises(ValueError):
        damage_state_probabilities(np.nan, "earthfill")


def test_publication_checks_catalog_mirrors(tmp_path):
    import json
    from mmeq.analysis.integrity import check_catalog_stores

    row = dict(
        id="test", time_utc="2026-05-26 16:30:57", mag=4.5, depth=99.6, latitude=23.1726, longitude=94.5331
    )
    for group in ("combined", "yearly", "monthly"):
        path = tmp_path / "csv" / group / "events.csv"
        mirror = tmp_path / "json" / group / "events.json"
        path.parent.mkdir(parents=True)
        mirror.parent.mkdir(parents=True)
        pd.DataFrame([row]).to_csv(path, index=False)
        mirror.write_text(json.dumps({"earthquakes": [row]}))
    catalog = tmp_path / "csv" / "combined" / "events.csv"
    assert check_catalog_stores(catalog) == 3
    mirror.write_text(json.dumps({"earthquakes": [dict(row, depth=102.7)]}))
    with pytest.raises(ValueError, match="core fields"):
        check_catalog_stores(catalog)
    mirror.unlink()
    with pytest.raises(ValueError, match="mirror"):
        check_catalog_stores(catalog)
