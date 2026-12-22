"""Offline unit tests for geocoder, population, temporal plots, PDF report, and GEM faults."""

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
import pytest

from mmeq.analysis import gem_faults, geocoder, population, temporal
from mmeq.visualization import report


PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def _sample_events() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "time_utc": "2025-01-15T03:00:00Z",
                "latitude": 21.975,
                "longitude": 96.084,
                "mag": 4.2,
                "depth": 12.0,
            },
            {
                "time_utc": "2025-02-10T06:30:00Z",
                "latitude": 16.866,
                "longitude": 96.195,
                "mag": 3.8,
                "depth": 25.0,
            },
            {
                "time_utc": "2025-03-28T06:20:52Z",
                "latitude": 21.979,
                "longitude": 95.979,
                "mag": 7.7,
                "depth": 10.0,
            },
            {
                "time_utc": "2025-04-05T12:15:00Z",
                "latitude": 12.0,
                "longitude": 90.0,
                "mag": 5.1,
                "depth": 35.0,
            },
        ]
    )


class TestGeocoder:
    def test_normalize_admin_name_fixes_typos(self):
        assert geocoder._normalize_admin_name("Saigang") == "Sagaing"
        assert geocoder._normalize_admin_name("Tanitharyi") == "Tanintharyi"
        assert geocoder._normalize_admin_name("Mandalay") == "Mandalay"
        assert geocoder._normalize_admin_name("") == ""

    @pytest.mark.parametrize(
        ("lat", "lon", "expected_state", "expected_district", "expected_township"),
        [
            (21.975, 96.084, "Mandalay", "Mandalay", "Chanayethazan"),
            (16.866, 96.195, "Yangon", "Yangon (East)", "Dagon Myothit (North)"),
            (21.979, 95.979, "Sagaing", "Sagaing", "Sagaing"),
            (12.0, 90.0, "", "", ""),
        ],
    )
    def test_admin_lookups(self, lat, lon, expected_state, expected_district, expected_township):
        assert geocoder.get_state(lat, lon) == expected_state
        assert geocoder.get_district(lat, lon) == expected_district
        assert geocoder.get_township(lat, lon) == expected_township

    def test_get_nearest_place(self):
        name, place_type, dist_km = geocoder.get_nearest_place(21.975, 96.084)
        assert name == "Mandalay"
        assert place_type == "city"
        assert 0.0 <= dist_km < 10.0

        off_name, off_type, off_dist = geocoder.get_nearest_place(12.0, 90.0)
        assert isinstance(off_name, str) and off_name != ""
        assert isinstance(off_type, str)
        assert off_dist > 100.0

    def test_enrich_dataframe(self):
        df = pd.DataFrame(
            [
                {"latitude": 21.975, "longitude": 96.084},
                {"latitude": 16.866, "longitude": 96.195},
                {"latitude": 21.979, "longitude": 95.979},
                {"latitude": 12.0, "longitude": 90.0},
            ]
        )
        enriched = geocoder.enrich_dataframe(df.copy())

        expected_cols = {
            "state_region",
            "district",
            "township",
            "nearest_city",
            "place_type",
            "distance_km",
        }
        assert expected_cols.issubset(enriched.columns)
        assert enriched["state_region"].tolist() == ["Mandalay", "Yangon", "Sagaing", ""]
        assert enriched.loc[0, "district"] == "Mandalay"
        assert enriched.loc[0, "township"] == "Chanayethazan"
        assert enriched.loc[0, "nearest_city"] == "Mandalay"
        assert enriched.loc[1, "district"] == "Yangon (East)"
        assert enriched.loc[2, "district"] == "Sagaing"
        assert enriched.loc[3, "district"] == ""
        assert enriched.loc[3, "township"] == ""
        assert (enriched["distance_km"] >= 0.0).all()


class TestPopulation:
    def test_estimate_population_exposure_explicit_dams(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        eq_df = _sample_events()
        dams_df = pd.DataFrame(
            [
                {"name": "Yangon Test Dam", "latitude": 16.866, "longitude": 96.195},
                {"name": "Offshore Point", "latitude": 12.0, "longitude": 90.0},
            ]
        )

        out = population.estimate_population_exposure(eq_df, dams_df=dams_df, radius_km=50)
        assert list(out.columns) == ["name", "latitude", "longitude", "population_within_50km"]
        assert len(out) == 2
        assert out.loc[0, "name"] == "Yangon Test Dam"
        assert out.loc[0, "population_within_50km"] >= 5_350_000
        assert out.loc[1, "name"] == "Offshore Point"
        assert out.loc[1, "population_within_50km"] == 0

    def test_estimate_population_exposure_dams_none_fallback(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        rows = [
            {
                "latitude": 16.866 if i == 0 else 12.0,
                "longitude": 96.195 if i == 0 else 90.0,
                "mag": round(3.0 + i * 0.2, 1),
            }
            for i in range(25)
        ]
        eq_df = pd.DataFrame(rows)
        # Ensure one event sits near Yangon with high magnitude so it appears in top 20.
        eq_df.loc[eq_df.index[-1], ["latitude", "longitude", "mag"]] = [16.866, 96.195, 7.2]

        out = population.estimate_population_exposure(eq_df, dams_df=None, radius_km=50)
        assert len(out) == 20
        assert out.loc[0, "name"] == "M7.2"
        assert out.loc[0, "population_within_50km"] >= 5_350_000
        assert out["population_within_50km"].is_monotonic_decreasing
        assert all(name.startswith("M") for name in out["name"])


class TestTemporal:
    def test_monthly_frequency_writes_png_and_returns_series(self, tmp_path):
        df = _sample_events()
        out_path = tmp_path / "monthly.png"
        series = temporal.monthly_frequency(df, output_path=str(out_path))
        plt.close("all")

        assert isinstance(series, pd.Series)
        assert int(series.sum()) == len(df)
        assert out_path.is_file()
        data = out_path.read_bytes()
        assert len(data) > 0
        assert data.startswith(PNG_SIGNATURE)

    def test_monthly_frequency_missing_column_raises(self, tmp_path):
        df = pd.DataFrame({"mag": [4.0, 5.0]})
        with pytest.raises(ValueError, match="time_utc"):
            temporal.monthly_frequency(df, output_path=str(tmp_path / "bad.png"))

    def test_magnitude_distribution_writes_png(self, tmp_path):
        df = _sample_events()
        out_path = tmp_path / "mag_dist.png"
        temporal.magnitude_distribution(df, output_path=str(out_path))
        plt.close("all")

        assert out_path.is_file()
        data = out_path.read_bytes()
        assert len(data) > 0
        assert data.startswith(PNG_SIGNATURE)

    def test_magnitude_distribution_missing_column_raises(self, tmp_path):
        df = pd.DataFrame({"depth": [10.0, 20.0]})
        with pytest.raises(ValueError, match="mag"):
            temporal.magnitude_distribution(df, output_path=str(tmp_path / "bad.png"))

    def test_magnitude_vs_depth_writes_png(self, tmp_path):
        df = _sample_events()
        out_path = tmp_path / "mag_depth.png"
        temporal.magnitude_vs_depth(df, output_path=str(out_path))
        plt.close("all")

        assert out_path.is_file()
        data = out_path.read_bytes()
        assert len(data) > 0
        assert data.startswith(PNG_SIGNATURE)

    @pytest.mark.parametrize(
        "df",
        [
            pd.DataFrame({"mag": [4.5]}),
            pd.DataFrame({"depth": [12.0]}),
        ],
    )
    def test_magnitude_vs_depth_missing_column_raises(self, df, tmp_path):
        with pytest.raises(ValueError, match="mag.*depth"):
            temporal.magnitude_vs_depth(df, output_path=str(tmp_path / "bad.png"))


class TestReport:
    def test_generate_pdf_report_full(self, tmp_path):
        assert report.HAS_FPDF
        eq_df = _sample_events()
        risk_df = pd.DataFrame(
            [
                {
                    "name": "Yeywa Dam",
                    "status": "Complete",
                    "pga_g": 0.3125,
                    "dist_to_fault_km": 18.4,
                    "composite_risk": 7.4,
                    "risk_grade": "Critical",
                    "risk_grade_upper": "Critical",
                },
                {
                    "name": "Sample Dam",
                    "status": "Unknown",
                    "pga_g": 0.1420,
                    "dist_to_fault_km": 42.1,
                    "composite_risk": 4.2,
                    "risk_grade": "Moderate",
                    "risk_grade_upper": "High",
                },
            ]
        )
        forecast_params = {
            "as_of_utc": "2025-04-27T06:20:52Z",
            "K": 12.5,
            "c_hours": 1.25,
            "p": 1.08,
            "expected_aftershocks_7d": 14.0,
            "expected_aftershocks_30d": 38.0,
            "expected_aftershocks_90d": 72.0,
        }
        out_path = tmp_path / "full_report.pdf"
        returned = report.generate_pdf_report(
            eq_df,
            risk_df=risk_df,
            forecast_params=forecast_params,
            b_value=0.95,
            a_value=5.2,
            mc=4.0,
            output_path=str(out_path),
        )

        assert returned == str(out_path)
        assert out_path.is_file()
        data = out_path.read_bytes()
        assert len(data) > 0
        assert data.startswith(b"%PDF-")

    def test_generate_pdf_report_without_optional_sections(self, tmp_path):
        assert report.HAS_FPDF
        eq_df = _sample_events()
        out_path = tmp_path / "minimal_report.pdf"
        returned = report.generate_pdf_report(
            eq_df,
            risk_df=None,
            forecast_params=None,
            b_value=0.95,
            a_value=5.2,
            mc=4.0,
            output_path=str(out_path),
        )

        assert returned == str(out_path)
        assert out_path.is_file()
        data = out_path.read_bytes()
        assert len(data) > 0
        assert data.startswith(b"%PDF-")


class TestGemFaults:
    def test_load_gem_faults_geojson(self):
        path = gem_faults._geojson_path()
        assert path.endswith("gem_myanmar_faults.geojson")

        data = gem_faults.load_gem_faults_geojson()
        assert data.get("type") == "FeatureCollection"
        features = data.get("features")
        assert isinstance(features, list) and len(features) > 0
        geom_types = {feat.get("geometry", {}).get("type") for feat in features}
        assert geom_types.issubset({"LineString", "MultiLineString"})

    def test_load_gem_fault_segments(self):
        segments = gem_faults.load_gem_fault_segments()
        assert isinstance(segments, list) and len(segments) > 0
        for p1, p2 in segments[:200]:
            assert len(p1) == 2 and len(p2) == 2
            lon1, lat1 = p1
            lon2, lat2 = p2
            assert -180.0 <= lon1 <= 180.0 and -90.0 <= lat1 <= 90.0
            assert -180.0 <= lon2 <= 180.0 and -90.0 <= lat2 <= 90.0


class TestBackfillDryRun:
    def test_backfill_dry_run_preserves_existing_manifest(self, tmp_path, monkeypatch):
        import importlib.util
        from pathlib import Path

        tool_path = Path(__file__).resolve().parents[1] / "tools" / "backfill_usgs.py"
        spec = importlib.util.spec_from_file_location("backfill_usgs_tool", tool_path)
        backfill_usgs = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(backfill_usgs)

        manifest = tmp_path / "manifest.csv"
        original = "id,time_utc,latitude,longitude,depth,mag,magType,state_region,place\nkeep_me,2020-01-01 00:00:00,21.0,96.0,10.0,4.5,mb,Mandalay,test\n"
        manifest.write_text(original, encoding="utf-8")

        # Case 1: USGS returns no features at all
        monkeypatch.setattr(backfill_usgs, "fetch_usgs", lambda *args, **kwargs: [])
        monkeypatch.setattr(
            backfill_usgs,
            "validate_quake_data",
            lambda df, end_date=None: pd.DataFrame(columns=["state_region"]),
        )
        res_empty = backfill_usgs.backfill(
            "2020-01-01", "2020-02-01", 4.0, (9, 29, 92, 102),
            dry_run=True, manifest_path=str(manifest),
        )
        assert res_empty.empty
        assert manifest.read_text(encoding="utf-8") == original

        # Case 2: USGS returns 1 event that is dropped by dedup leaving kept empty
        fake_feature = {
            "id": "existing_id",
            "geometry": {"coordinates": [96.0, 21.0, 10.0]},
            "properties": {"time": 1577836800000, "mag": 4.5, "magType": "mb", "net": "us", "place": "test"},
        }
        monkeypatch.setattr(backfill_usgs, "fetch_usgs", lambda *args, **kwargs: [fake_feature])
        monkeypatch.setattr(
            backfill_usgs,
            "validate_quake_data",
            lambda df, end_date=None: pd.DataFrame([{
                "id": "existing_id", "time_utc": "2020-01-01 00:00:00",
                "latitude": 21.0, "longitude": 96.0, "depth": 10.0, "mag": 4.5,
                "magType": "mb", "state_region": "Mandalay", "place": "test",
            }]),
        )
        monkeypatch.setattr(
            backfill_usgs,
            "_drop_crossnetwork_dups",
            lambda kept, window_s, dup_km: kept.iloc[:0].copy(),
        )
        res_dedup = backfill_usgs.backfill(
            "2020-01-01", "2020-02-01", 4.0, (9, 29, 92, 102),
            dry_run=True, manifest_path=str(manifest),
        )
        assert res_dedup.empty
        assert manifest.read_text(encoding="utf-8") == original
