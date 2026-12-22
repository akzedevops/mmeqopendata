import html
import json
import logging
import math
import os
import re
from typing import Optional

import pandas as pd
import folium
from branca.element import MacroElement, Template
from folium.plugins import HeatMap, MarkerCluster

from mmeq.analysis.dam_risk import _dam_size, load_dams_df
from mmeq.visualization.assets import copy_vendor, use_local_assets
from mmeq.visualization.map_controls import MapYearFilter, prepare_map_events
from mmeq.config import (
    DATA_DIR,
    MAP_CENTER,
    MAP_ZOOM,
    MAG_THRESHOLDS,
    MAG_COLORS,
    FAULT_LINES_PATH,
    OUTPUT_DIR,
)

logger = logging.getLogger(__name__)


def _esc(value) -> str:
    """HTML-escape a data-derived string before popup interpolation.

    folium renders string popups verbatim inside a jQuery template literal in
    the published page, so unescaped OSM names / dam CSV fields / API strings
    are a stored-XSS vector on the public map (2026-07-06 audit, finding C7).
    Backticks are escaped too — a literal one would terminate the template
    literal and blank the map — and so is "$": inside a template literal
    ${expr} is EVALUATED as JavaScript, so an unescaped dollar sign is its own
    execution vector (Kilo review of PR #36). HTML entities are not decoded by
    the JS parser, so "&#36;" can never form "${" in the literal, while jQuery
    renders it back as a visible "$".
    """
    return html.escape(str(value)).replace("`", "&#96;").replace("$", "&#36;")


def _finite_float(value) -> Optional[float]:
    """Return a finite float for numeric values, else None."""
    if value is None or pd.isna(value):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _mag_color(mag: float) -> str:
    if mag < MAG_THRESHOLDS["low"]:
        return MAG_COLORS["low"]
    elif mag < MAG_THRESHOLDS["medium"]:
        return MAG_COLORS["medium"]
    return MAG_COLORS["high"]


def _mag_radius(mag: float) -> float:
    return max(2, min(12, mag * 1.5))


class _CompactEarthquakeMarkers(MacroElement):
    """Serialize earthquake rows as compact JSON and hydrate canvas CircleMarkers.

    Must be added after its target layer group and strictly before
    ``MapYearFilter`` so ``markerTarget.getLayers()`` sees all markers.
    """

    _template = Template("""
    {% macro script(this, kwargs) %}
    (function () {
        const target = {{this.target.get_name()}};
        const rows = {{this.rows_json}};
        const eqCanvas = L.canvas({ padding: 0.5 });
        const markers = new Array(rows.length);
        for (let i = 0; i < rows.length; i++) {
            const r = rows[i];
            markers[i] = L.circleMarker([r[0], r[1]], {
                radius: r[6],
                color: r[5],
                fill: true,
                fillColor: r[5],
                fillOpacity: 0.7,
                renderer: eqCanvas,
                eventYear: r[7].eventYear
            }).bindPopup(
                "<b>Magnitude:</b> " + r[2] +
                "<br><b>Depth:</b> " + r[3] + " km" +
                "<br><b>Time (MMT):</b> " + r[4]
            );
        }
        if (target.addLayers) target.addLayers(markers);
        else markers.forEach(function (m) { target.addLayer(m); });
    })();
    {% endmacro %}
    """)

    def __init__(self, events: pd.DataFrame, target):
        super().__init__()
        self._name = "CompactEarthquakeMarkers"
        self.target = target
        time_mmt_col = events["time_mmt"] if "time_mmt" in events.columns else ["N/A"] * len(events)
        rows = []
        for lat, lon, mag, depth, time_mmt, time_utc in zip(
            events["latitude"],
            events["longitude"],
            events["mag"],
            events["depth"],
            time_mmt_col,
            events["time_utc"],
        ):
            mag_f = float(mag)
            depth_f = _finite_float(depth)
            time_label = "N/A" if pd.isna(time_mmt) else _esc(time_mmt)
            rows.append([
                round(float(lat), 5),
                round(float(lon), 5),
                round(mag_f, 2),
                round(depth_f, 2) if depth_f is not None else "N/A",
                time_label,
                _mag_color(mag_f),
                round(_mag_radius(mag_f), 2),
                {"eventYear": int(time_utc.year)},
            ])
        # Keep default json.dumps separators so '"eventYear": 2024' stays verbatim.
        self.rows_json = json.dumps(rows).replace("</", "<\\/")


class _LazyOsmMarkers(MacroElement):
    """Serialize OSM infrastructure rows compactly and hydrate on overlayadd."""

    _template = Template("""
    {% macro script(this, kwargs) %}
    (function () {
        const map = {{this._parent.get_name()}};
        const osmLayer = {{this.target.get_name()}};
        const rows = {{this.rows_json}};
        const cats = {{this.cats_json}};
        const colors = {{this.colors_json}};
        let hydrated = false;
        map.on('overlayadd', function (e) {
            if (e.layer === osmLayer && !hydrated) {
                hydrated = true;
                const osmCanvas = L.canvas({ padding: 0.5 });
                for (let i = 0; i < rows.length; i++) {
                    const r = rows[i];
                    const cat = cats[r[2]];
                    const color = colors[r[2]];
                    const popup = r[3] ? (cat + ": " + r[3]) : cat;
                    L.circleMarker([r[0], r[1]], {
                        radius: 2,
                        color: color,
                        fill: true,
                        fillColor: color,
                        fillOpacity: 0.6,
                        weight: 0,
                        renderer: osmCanvas
                    }).bindPopup(popup).addTo(osmLayer);
                }
            }
        });
    })();
    {% endmacro %}
    """)

    def __init__(self, osm_df: pd.DataFrame, target, color_map: dict):
        super().__init__()
        self._name = "LazyOsmMarkers"
        self.target = target
        cat_to_idx: dict[str, int] = {}
        cats: list[str] = []
        colors: list[str] = []
        rows = []
        if osm_df is not None and not osm_df.empty:
            names = osm_df["name"] if "name" in osm_df.columns else [""] * len(osm_df)
            for lat, lon, raw_cat, raw_name in zip(
                osm_df["lat"], osm_df["lon"], osm_df["category"], names
            ):
                cat_key = "" if pd.isna(raw_cat) else str(raw_cat)
                idx = cat_to_idx.get(cat_key)
                if idx is None:
                    idx = len(cats)
                    cat_to_idx[cat_key] = idx
                    cats.append(_esc(cat_key))
                    colors.append(color_map.get(cat_key, "#888"))
                esc_name = "" if pd.isna(raw_name) or not str(raw_name) else _esc(raw_name)
                rows.append([round(float(lat), 4), round(float(lon), 4), idx, esc_name])
        self.rows_json = json.dumps(rows).replace("</", "<\\/")
        self.cats_json = json.dumps(cats).replace("</", "<\\/")
        self.colors_json = json.dumps(colors).replace("</", "<\\/")


def build_earthquake_map(
    df: pd.DataFrame,
    output_path: Optional[str] = None,
    fault_lines_path: Optional[str] = None,
    dams_path: Optional[str] = None,
    min_mag: float = 0.0,
    show_heatmap: bool = True,
    show_markers: bool = True,
    cluster_markers: bool = True,
    show_dams: bool = True,
    risk_df: Optional[pd.DataFrame] = None,
) -> str:
    if "time_utc" not in df.columns or "mag" not in df.columns:
        raise ValueError("DataFrame must have 'time_utc' and 'mag' columns")

    if output_path is None:
        output_path = os.path.join(OUTPUT_DIR, "enhanced_earthquake_map.html")
    if fault_lines_path is None:
        fault_lines_path = FAULT_LINES_PATH

    if risk_df is None and output_path:
        risk_csv = os.path.join(os.path.dirname(os.path.abspath(output_path)), "dam_risk_scores.csv")
        if os.path.exists(risk_csv):
            try:
                risk_df = pd.read_csv(risk_csv)
                logger.info("Loaded dam risk scores from %s", risk_csv)
            except Exception as e:
                logger.warning("Failed to load dam risk scores from %s: %s", risk_csv, e)

    df = prepare_map_events(df, min_mag)

    quake_map = folium.Map(
        location=MAP_CENTER,
        zoom_start=MAP_ZOOM,
        tiles="OpenStreetMap",
    )

    # folium JSCSSMixin instances whose default CDN links we rewrite to local
    # vendored assets at save time (see use_local_assets).
    asset_objects = [quake_map]
    target = None
    hm = None

    if show_markers:
        marker_layer = folium.FeatureGroup(name="Earthquake Markers")
        if cluster_markers:
            cluster = MarkerCluster(name="Earthquake Clusters").add_to(marker_layer)
            asset_objects.append(cluster)
            target = cluster
        else:
            target = marker_layer

        marker_layer.add_to(quake_map)
        _CompactEarthquakeMarkers(df, target=target).add_to(quake_map)

    if os.path.exists(fault_lines_path):
        fault_lines_layer = folium.FeatureGroup(name="Fault Lines")
        folium.GeoJson(
            fault_lines_path,
            style_function=lambda x: {
                "color": "purple",
                "weight": 2,
                "opacity": 0.7,
            },
        ).add_to(fault_lines_layer)
        fault_lines_layer.add_to(quake_map)
    else:
        logger.warning(f"Fault lines file not found: {fault_lines_path}")

    rupture_path = os.path.join(DATA_DIR, "shakemap", "rupture.json")
    if os.path.exists(rupture_path):
        try:
            with open(rupture_path, encoding="utf-8") as f:
                rupture_data = json.load(f)
            for feat in rupture_data.get("features", []):
                props = feat.get("properties")
                if isinstance(props, dict):
                    clean_props = {}
                    for key, value in props.items():
                        safe_key = re.sub(r"[^A-Za-z0-9_]", "_", str(key))
                        if safe_key and safe_key[0].isdigit():
                            safe_key = "_" + safe_key
                        clean_props[safe_key] = value
                    feat["properties"] = clean_props
            rupture_layer = folium.FeatureGroup(name="2025 M7.7 Rupture Trace", show=True)
            folium.GeoJson(
                rupture_data,
                style_function=lambda _: {
                    "color": "#d62728",
                    "weight": 3.5,
                    "opacity": 0.9,
                    "fillOpacity": 0.15,
                },
            ).add_to(rupture_layer)
            rupture_layer.add_to(quake_map)
            logger.info("Added 2025 M7.7 rupture trace overlay from %s", rupture_path)
        except Exception as e:
            logger.warning("Rupture trace overlay skipped: %s", e)

    gem_path = os.path.join(DATA_DIR, "gem_faults", "gem_myanmar_faults.geojson")
    if os.path.exists(gem_path):
        try:
            gem_layer = folium.FeatureGroup(name="GEM Active Faults", show=False)
            folium.GeoJson(
                gem_path,
                style_function=lambda _: {
                    "color": "#8c2d04",
                    "weight": 1.8,
                    "opacity": 0.75,
                },
            ).add_to(gem_layer)
            gem_layer.add_to(quake_map)
            logger.info("Added GEM active faults overlay from %s", gem_path)
        except Exception as e:
            logger.warning("GEM active faults overlay skipped: %s", e)

    risk_by_key = {}
    risk_by_name = {}
    if risk_df is not None and not risk_df.empty and "name" in risk_df.columns:
        for _, r_row in risk_df.iterrows():
            r_name = str(r_row["name"])
            risk_by_name.setdefault(r_name, r_row)
            r_lat = _finite_float(r_row.get("latitude"))
            r_lon = _finite_float(r_row.get("longitude"))
            if r_lat is not None and r_lon is not None:
                risk_by_key[(r_name, round(r_lat, 3), round(r_lon, 3))] = r_row

    dams_df = load_dams_df(dams_path) if show_dams else None
    if show_dams and dams_df is not None and not dams_df.empty:
        dams_layer = folium.FeatureGroup(name="Dam inventory (all project statuses)")
        for _, row in dams_df.iterrows():
            name = row["name"]
            status = row["status"]
            func = row["function"]
            height, capacity, _ = _dam_size(row)
            river = row["river"]
            popup_html = f"<b>Dam:</b> {_esc(name)}"
            if status:
                popup_html += f"<br><b>Status:</b> {_esc(status)}"
            if func:
                popup_html += f"<br><b>Function:</b> {_esc(func)}"
            capacity_label = f"{capacity:g} MW" if pd.notna(capacity) else "Unknown"
            height_label = f"{height:g} m" if pd.notna(height) else "Unknown"
            popup_html += f"<br><b>Capacity:</b> {capacity_label}"
            popup_html += f"<br><b>Height:</b> {height_label}"
            if river:
                popup_html += f"<br><b>River:</b> {_esc(river)}"

            risk_row = None
            if risk_by_name:
                dam_name = str(name)
                dam_lat = _finite_float(row["latitude"])
                dam_lon = _finite_float(row["longitude"])
                if dam_lat is not None and dam_lon is not None:
                    risk_row = risk_by_key.get((dam_name, round(dam_lat, 3), round(dam_lon, 3)))
                if risk_row is None:
                    risk_row = risk_by_name.get(dam_name)
            if risk_row is not None:
                pga_g = _finite_float(risk_row.get("pga_g"))
                if pga_g is not None:
                    popup_html += f"<br><b>Scenario PGA:</b> {pga_g:.3f} g"
                vs30 = _finite_float(risk_row.get("vs30"))
                if vs30 is not None:
                    popup_html += f"<br><b>Vs30:</b> {vs30:.0f} m/s"
                fault_dist = _finite_float(risk_row.get("dist_to_fault_km"))
                if fault_dist is not None:
                    popup_html += f"<br><b>Fault Dist:</b> {fault_dist:.1f} km"
                lo_score = _finite_float(risk_row.get("composite_risk"))
                lo_grade = risk_row.get("risk_grade")
                if lo_score is not None and pd.notna(lo_grade):
                    hi_score = _finite_float(risk_row.get("composite_risk_upper"))
                    hi_grade = risk_row.get("risk_grade_upper")
                    if hi_score is None:
                        hi_score = lo_score
                    if pd.isna(hi_grade) or hi_grade is None or str(hi_grade) == "":
                        hi_grade = lo_grade
                    popup_html += (
                        f"<br><b>Screening Score (Lower–Upper):</b> "
                        f"{lo_score:.1f} ({_esc(lo_grade)}) – {hi_score:.1f} ({_esc(hi_grade)})"
                    )

            icon_color = "blue"
            if status == "Complete":
                icon_color = "blue"
            elif status in ("Proposed", "Planned", "Identified Sites"):
                icon_color = "lightblue"
            elif status == "Under Construction":
                icon_color = "orange"
            elif status == "Suspended":
                icon_color = "red"
            folium.Marker(
                location=[row["latitude"], row["longitude"]],
                icon=folium.Icon(icon="tint", color=icon_color, prefix="fa"),
                popup=folium.Popup(popup_html, max_width=300),
            ).add_to(dams_layer)
        dams_layer.add_to(quake_map)
        logger.info(f"Added {len(dams_df)} dams to map")
    elif show_dams:
        logger.warning("Dams file not found (see config.DAMS_PATH_CANDIDATES)")

    if show_heatmap:
        heatmap_layer = folium.FeatureGroup(name="Earthquake Heatmap")
        heat_data = df[["latitude", "longitude"]].values.tolist()
        hm = HeatMap(heat_data, radius=10, blur=15, max_zoom=10)
        asset_objects.append(hm)
        hm.add_to(heatmap_layer)
        heatmap_layer.add_to(quake_map)

    # OSM critical infrastructure overlay
    try:
        from mmeq.analysis.osm_exposure import load_osm_infrastructure
        osm_df = load_osm_infrastructure()
        osm_colors = {"school": "#1565c0", "hospital": "#d32f2f", "clinic": "#e91e63",
                       "police": "#333", "fire_station": "#ff6f00", "university": "#6a1b9a",
                       "place_of_worship": "#78909c"}
        osm_layer = folium.FeatureGroup(name="OSM Buildings (34K)", show=False)
        osm_layer.add_to(quake_map)
        _LazyOsmMarkers(osm_df, target=osm_layer, color_map=osm_colors).add_to(quake_map)
        logger.info("Added %d OSM buildings (lazy-loaded) to map", len(osm_df))
    except Exception as e:
        logger.warning("OSM overlay skipped: %s", e)

    folium.LayerControl().add_to(quake_map)

    MapYearFilter(df, marker_target=target, heat_layer=hm).add_to(quake_map)

    use_local_assets(*asset_objects)
    copy_vendor(os.path.dirname(os.path.abspath(output_path)))
    quake_map.save(output_path)
    logger.info(f"Saved earthquake map -> {output_path}")
    return output_path
