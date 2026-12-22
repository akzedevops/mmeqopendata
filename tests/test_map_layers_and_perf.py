"""Tests for compact map marker serialization, overlays, popup bounds, and XSS."""
import json
import shutil
import subprocess
from html.parser import HTMLParser

import numpy as np
import pandas as pd
import pytest

from mmeq.visualization.map import build_earthquake_map

HTML_PAYLOAD = "<img src=x onerror=alert(1)>"
TPL_PAYLOAD = "${alert(1)}"
BT_PAYLOAD = "`backtick`"


def _sample_events(n: int = 3) -> pd.DataFrame:
    return pd.DataFrame({
        "time_utc": pd.date_range("2024-01-01", periods=n, freq="D", tz="UTC"),
        "time_mmt": [f"2024-01-{i + 1:02d} 06:30:00" for i in range(n)],
        "latitude": np.linspace(19.0, 23.0, n),
        "longitude": np.linspace(95.0, 97.0, n),
        "depth": np.full(n, 10.0),
        "mag": np.linspace(3.0, 6.0, n),
    })


def _write_single_dam(tmp_path, name: str = "Test Dam", lat: float = 21.5, lon: float = 96.0) -> str:
    dams = {
        "type": "FeatureCollection",
        "features": [{
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [lon, lat]},
            "properties": {
                "name": name,
                "status": "Complete",
                "function": "Irrigation",
                "river": "Ayeyarwady",
            },
        }],
    }
    dams_path = tmp_path / "dams.geojson"
    dams_path.write_text(json.dumps(dams), encoding="utf-8")
    return str(dams_path)


def test_rupture_and_gem_overlays_present(tmp_path, monkeypatch):
    monkeypatch.setattr("mmeq.analysis.osm_exposure.load_osm_infrastructure", lambda: pd.DataFrame())
    output = tmp_path / "map.html"
    build_earthquake_map(_sample_events(), output_path=str(output), show_dams=False)
    rendered = output.read_text(encoding="utf-8")
    assert "2025 M7.7 Rupture Trace" in rendered
    assert "GEM Active Faults" in rendered


def test_compact_markers_precede_year_filter_script(tmp_path, monkeypatch):
    monkeypatch.setattr("mmeq.analysis.osm_exposure.load_osm_infrastructure", lambda: pd.DataFrame())
    output = tmp_path / "map.html"
    build_earthquake_map(_sample_events(), output_path=str(output), show_dams=False)
    rendered = output.read_text(encoding="utf-8")
    eq_idx = rendered.index("const eqCanvas = L.canvas")
    filter_idx = rendered.index("const allMarkers = markerTarget.getLayers().slice();")
    assert eq_idx < filter_idx


def test_dam_popup_includes_screening_bounds_passed_and_autoloaded(tmp_path, monkeypatch):
    monkeypatch.setattr("mmeq.analysis.osm_exposure.load_osm_infrastructure", lambda: pd.DataFrame())
    dams_path = _write_single_dam(tmp_path)
    risk_df = pd.DataFrame([{
        "name": "Test Dam",
        "latitude": 21.5002,
        "longitude": 96.0001,
        "pga_g": 0.2718,
        "vs30": 259.4,
        "dist_to_fault_km": 7.4,
        "composite_risk": 6.2,
        "risk_grade": "High",
        "composite_risk_upper": 8.5,
        "risk_grade_upper": "Critical",
    }])

    # Explicit risk_df argument
    explicit_out = tmp_path / "explicit" / "map.html"
    explicit_out.parent.mkdir()
    build_earthquake_map(
        _sample_events(), output_path=str(explicit_out), dams_path=dams_path, risk_df=risk_df
    )
    rendered = explicit_out.read_text(encoding="utf-8")
    assert "Scenario PGA:</b> 0.272 g" in rendered
    assert "Vs30:</b> 259 m/s" in rendered
    assert "Fault Dist:</b> 7.4 km" in rendered
    assert "Screening Score (Lower–Upper):</b> 6.2 (High) – 8.5 (Critical)" in rendered

    # Auto-loaded dam_risk_scores.csv next to output_path
    auto_dir = tmp_path / "auto"
    auto_dir.mkdir()
    risk_df.drop(columns=["composite_risk_upper", "risk_grade_upper"]).to_csv(
        auto_dir / "dam_risk_scores.csv", index=False
    )
    auto_out = auto_dir / "map.html"
    build_earthquake_map(_sample_events(), output_path=str(auto_out), dams_path=dams_path)
    auto_rendered = auto_out.read_text(encoding="utf-8")
    assert "Scenario PGA:</b> 0.272 g" in auto_rendered
    assert "Screening Score (Lower–Upper):</b> 6.2 (High) – 6.2 (High)" in auto_rendered


def test_xss_payloads_neutralized_in_eq_osm_and_dam_risk_fields(tmp_path, monkeypatch):
    combined = f"{HTML_PAYLOAD}{BT_PAYLOAD}{TPL_PAYLOAD}</script>"
    osm_df = pd.DataFrame([{
        "lat": 21.5,
        "lon": 96.0,
        "category": f"school{combined}",
        "name": f"Academy{combined}",
    }])
    monkeypatch.setattr("mmeq.analysis.osm_exposure.load_osm_infrastructure", lambda: osm_df)
    dams_path = _write_single_dam(tmp_path)
    events = _sample_events(1)
    events["time_mmt"] = [f"2024-01-01{combined}"]
    risk_df = pd.DataFrame([{
        "name": "Test Dam",
        "latitude": 21.5,
        "longitude": 96.0,
        "pga_g": 0.3,
        "vs30": 300.0,
        "dist_to_fault_km": 5.0,
        "composite_risk": 7.5,
        "risk_grade": f"Critical{combined}",
        "composite_risk_upper": 9.0,
        "risk_grade_upper": f"Severe{combined}",
    }])

    output = tmp_path / "xss_map.html"
    build_earthquake_map(
        events,
        output_path=str(output),
        dams_path=dams_path,
        risk_df=risk_df,
        show_heatmap=False,
        cluster_markers=False,
    )
    rendered = output.read_text(encoding="utf-8")
    assert HTML_PAYLOAD not in rendered
    assert TPL_PAYLOAD not in rendered
    assert BT_PAYLOAD not in rendered
    assert "school<" not in rendered
    assert "Academy<" not in rendered
    assert "Critical<" not in rendered
    assert "Severe<" not in rendered
    assert "&lt;img src=x onerror=alert(1)&gt;" in rendered
    assert "&#96;backtick&#96;" in rendered
    assert "&#36;{alert(1)}" in rendered
    assert "&lt;/script&gt;" in rendered


def test_full_scale_map_stays_under_5mb_and_lazy_loads_osm(tmp_path, monkeypatch):
    n_eq = 10_000
    n_osm = 34_000
    rng = np.random.default_rng(42)
    eq_df = pd.DataFrame({
        "time_utc": pd.date_range("1970-01-01", periods=n_eq, freq="12h", tz="UTC"),
        "time_mmt": ["2025-03-28 12:50:52"] * n_eq,
        "latitude": rng.uniform(15.0, 26.0, n_eq),
        "longitude": rng.uniform(93.0, 99.0, n_eq),
        "depth": rng.uniform(5.0, 120.0, n_eq),
        "mag": rng.uniform(2.5, 7.7, n_eq),
    })
    cats = np.array(["school", "hospital", "clinic", "place_of_worship"])
    osm_df = pd.DataFrame({
        "lat": rng.uniform(15.0, 26.0, n_osm),
        "lon": rng.uniform(93.0, 99.0, n_osm),
        "category": cats[rng.integers(0, len(cats), n_osm)],
        "name": ["" if i % 3 == 0 else f"Site {i}" for i in range(n_osm)],
    })
    monkeypatch.setattr("mmeq.analysis.osm_exposure.load_osm_infrastructure", lambda: osm_df)

    output = tmp_path / "full_scale_map.html"
    build_earthquake_map(eq_df, output_path=str(output), show_dams=False)

    size_bytes = output.stat().st_size
    assert size_bytes < 5_000_000, f"map HTML too large: {size_bytes} bytes"

    rendered = output.read_text(encoding="utf-8")
    assert "L.canvas" in rendered
    assert "overlayadd" in rendered
    assert "hydrated = true" in rendered
    assert "OSM Buildings (34K)" in rendered


class _InlineScriptParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self._in_inline_script = False
        self._chunks: list[str] = []
        self.scripts: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag == "script" and "src" not in dict(attrs):
            self._in_inline_script = True
            self._chunks = []

    def handle_data(self, data):
        if self._in_inline_script:
            self._chunks.append(data)

    def handle_endtag(self, tag):
        if tag == "script" and self._in_inline_script:
            body = "".join(self._chunks)
            if body.strip():
                self.scripts.append(body)
            self._in_inline_script = False
            self._chunks = []


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js validates generated inline JS")
def test_rendered_map_inline_scripts_parse_cleanly(tmp_path, monkeypatch):
    monkeypatch.setattr("mmeq.analysis.osm_exposure.load_osm_infrastructure", lambda: pd.DataFrame())
    output = tmp_path / "map.html"
    build_earthquake_map(_sample_events(), output_path=str(output), show_dams=False)
    rendered = output.read_text(encoding="utf-8")
    parser = _InlineScriptParser()
    parser.feed(rendered)
    scripts = parser.scripts
    assert scripts
    js_file = tmp_path / "inline_check.js"
    for script in scripts:
        js_file.write_text(script, encoding="utf-8")
        subprocess.run(["node", "--check", str(js_file)], check=True)
