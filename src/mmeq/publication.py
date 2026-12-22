"""Generate publication values from report artifacts and validate site downloads."""
from mmeq import config
from mmeq.analysis.integrity import CATALOG_FIELDS, check_catalog_stores, digest, pga_at_475, write_diagnostics
import json
import re
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit

import numpy as np
import pandas as pd

from mmeq.analysis.seismology import b_value, decluster_catalog


class _Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.paths = []

    def handle_starttag(self, tag, attrs):
        for name, value in attrs:
            if value and ((tag == "a" and name == "href") or (tag == "img" and name == "src")):
                self.paths.append(value)


def check_site_links(site: Path) -> None:
    """Fail on missing local homepage and hazard-index downloads, without network."""
    for page in (site / "index.html", site / "report/hazard_curves/index.html"):
        parser = _Links()
        parser.feed(page.read_text(encoding="utf-8"))
        for link in parser.paths:
            parts = urlsplit(link)
            if parts.scheme or parts.netloc or not parts.path:
                continue
            target = (page.parent / unquote(parts.path)).resolve()
            if site.resolve() not in target.parents and target != site.resolve():
                raise ValueError(f"Link escapes site: {page}: {link}")
            if target.is_dir():
                target /= "index.html"
            if not target.is_file():
                raise ValueError(f"Missing published file: {page}: {link}")


def _replace_block(text: str, name: str, replacement: str) -> str:
    pattern = rf"(<!-- BEGIN {name} -->).*?(<!-- END {name} -->)"
    text, count = re.subn(pattern, lambda match: f"{match[1]}\n{replacement}\n{match[2]}", text, flags=re.S)
    if count != 1:
        raise ValueError(f"Expected exactly one {name} publication block")
    return text


def publish(catalog_path: Path, site: Path, paper: Path, readme: Path, report_input: Path) -> dict:
    catalog = pd.read_csv(catalog_path, low_memory=False)
    report = site / "report"
    # Keep original per-column text and nulls in a standards-compliant alternate download.
    raw = pd.read_csv(catalog_path, dtype=str, keep_default_na=False).replace("", None)
    if set(raw.columns) != CATALOG_FIELDS or catalog.id.isna().any() or not catalog.id.is_unique:
        raise ValueError("Expected a complete, uniquely keyed 32-column catalog")
    if catalog_path.parent.name == "combined" and catalog_path.parent.parent.name == "csv":
        check_catalog_stores(catalog_path)
    for key in ("latitude", "longitude", "depth", "mag", "distance_km"):
        if key in raw:
            raw[key] = pd.to_numeric(raw[key], errors="raise")
    records = raw.to_json(orient="records", double_precision=15, force_ascii=False)
    (report / "catalog.json").write_text('{"earthquakes":' + records + '}\n', encoding="utf8")
    catalog["time_utc"] = pd.to_datetime(catalog["time_utc"], errors="raise")
    if catalog.time_utc.isna().any() or not np.isfinite(raw[["latitude","longitude","depth","mag"]].to_numpy(float)).all():
        raise ValueError("Missing event time or nonfinite earthquake measurement")
    risk = pd.read_csv(report / "dam_risk_scores.csv")
    buildings = pd.read_csv(report / "building_exposure.csv")
    stations = pd.read_csv(report / "shakemap_validation.csv")
    if stations.empty or (stations["station_code"] == "DAM").any():
        raise ValueError("Publication requires independent station-only validation")
    sensitivity = pd.read_csv(report_input / "sensitivity_analysis.csv")
    sensitivity.to_csv(report / "sensitivity_analysis.csv", index=False)
    vs30 = risk["vs30"]
    grades = risk["risk_grade"].value_counts()
    declustered = decluster_catalog(catalog)
    raw_b, _, raw_mc = b_value(catalog["mag"])
    fixed_b, _, _ = b_value(catalog["mag"], min_mag=4.0)
    dec_b, _, dec_mc = b_value(declustered["mag"])
    hazard = []
    for path in sorted((report / "hazard_curves").glob("*.csv")):
        curve = pd.read_csv(path)
        hazard.append(pga_at_475(curve))
    if len(hazard) != len(risk):
        raise ValueError("Hazard curve count must match dam inventory")
    high_count = int(grades.get("Critical", 0) + grades.get("High", 0))
    upper = risk.risk_grade_upper.value_counts()
    upper_count = int(upper.get("Critical", 0) + upper.get("High", 0))
    complete = risk[risk.status == "Complete"]
    high = ["Critical", "High"]
    if not risk.risk_grade.isin(high + ["Moderate", "Low"]).all() or not risk.risk_grade_upper.isin(
            high + ["Moderate", "Low"]).all():
        raise ValueError("Missing or invalid grade")
    if (risk.risk_grade.isin(high) & ~risk.risk_grade_upper.isin(high)).any():
        raise ValueError("Reversed grade bounds")
    fractions = (sensitivity.critical + sensitivity.high) / len(risk)
    upper_fractions = (sensitivity.critical_upper + sensitivity.high_upper) / len(risk)
    if sensitivity.empty or (fractions > upper_fractions).any():
        raise ValueError("Invalid weight sensitivity")
    values = {
        "HighUpper": str(upper_count),
        "HighRange": f"{high_count}–{upper_count}",
        "HighUpperPercent": f"{100 * upper_count / len(risk):.1f}",
        "CompleteCount": str(len(complete)),
        "CompleteLow": str(int(complete.risk_grade.isin(high).sum())),
        "CompleteHigh": str(int(complete.risk_grade_upper.isin(high).sum())),
        "MissingSize": str(int(risk.missing_size_fields.notna().sum())),
        "SensitivityLow": f"{100 * fractions.median():.1f}",
        "SensitivityHigh": f"{100 * upper_fractions.median():.1f}",
        "DrawCount": str(len(fractions)),
        "CatalogCount": f"{len(catalog):,}",
        "CatalogLatest": catalog["time_utc"].max().strftime("%Y-%m-%d"),
        "MeanMagnitude": f"{catalog['mag'].mean():.2f}",
        "LargeFive": str(int((catalog["mag"] >= 5).sum())),
        "LargeSeven": str(int((catalog["mag"] >= 7).sum())),
        "ShallowPercent": f"{100 * (catalog['depth'] < 30).mean():.1f}",
        "RawB": f"{raw_b:.2f}", "RawMc": f"{raw_mc:.1f}",
        "FixedB": f"{fixed_b:.2f}", "FixedCount": f"{int((catalog['mag'] >= 4).sum()):,}",
        "DeclusteredB": f"{dec_b:.2f}", "DeclusteredMc": f"{dec_mc:.1f}",
        "DamCount": str(len(risk)), "HighCount": str(high_count),
        "HighPercent": f"{100 * high_count / len(risk):.1f}",
        "VsMin": f"{vs30.min():.0f}", "VsMax": f"{vs30.max():.0f}", "VsMean": f"{vs30.mean():.0f}",
        "HazardMin": f"{min(hazard):.3f}", "HazardMax": f"{max(hazard):.3f}",
        "HazardMean": f"{np.mean(hazard):.3f}",
        "HazardAboveOne": str(sum(value > 0.1 for value in hazard)),
        "HazardAboveTwo": str(sum(value > 0.2 for value in hazard)),
        "BuildingCount": f"{len(buildings):,}",
        "BuildingSevere": f"{int((buildings['mmi_label'] == 'Severe (VIII)').sum()):,}",
        "BuildingVeryStrong": f"{int((buildings['mmi_label'] == 'Very Strong (VII)').sum()):,}",
        "BuildingStrong": f"{int((buildings['mmi_label'] == 'Strong (VI)').sum()):,}",
        "SchoolCount": f"{int(((buildings['category'] == 'school') & (buildings['pga_g'] > 0.1)).sum()):,}",
        "HospitalCount": f"{int(((buildings['category'] == 'hospital') & (buildings['pga_g'] > 0.1)).sum()):,}",
        "StationCount": str(len(stations)),
        "InRangeStations": str(int(stations["within_distance_range"].sum())),
    }
    checks = write_diagnostics(catalog, risk, report / "scientific_checks.json")
    inventory = Path(config.DAMS_PATH or config._REPO_ROOT + "/myanmar_dams.geojson")
    rupture = Path(config.DATA_DIR) / "shakemap/rupture.json"
    frag = json.loads((report / "dam_fragility.json").read_text(encoding="utf8"))
    if len(frag) != len(risk):
        raise ValueError("Missing fragility rows")
    values["TypedCount"] = str(int(risk.dam_type.notna().sum()))
    values["ClassifiedCount"] = str(sum(row["fragility_class"] != "unknown" for row in frag))
    values["DeepSources"] = str(checks["sources_depth_ge_70km"])
    values["SourceCount"] = str(checks["sources_above_mc"])
    regional, _, local = checks["sequence"][:3]
    values["RegionalSample"] = str(regional["count"])
    values["LocalSample"] = str(local["count"])
    values["LocalExpected"] = f"{local['expected_30d']:.1f}"
    values["LocalObserved"] = str(local["observed_30d"])
    coulomb_path = report / "coulomb_stress_dams.json"
    coulomb_counts = {"Triggered": 0, "Shadow": 0, "Neutral": 0}
    if coulomb_path.is_file():
        coulomb_rows = json.loads(coulomb_path.read_text(encoding="utf8"))
        for row in coulomb_rows:
            reg = row.get("stress_regime")
            if reg in coulomb_counts:
                coulomb_counts[reg] += 1
    values["CoulombTriggered"] = str(coulomb_counts["Triggered"])
    values["CoulombShadow"] = str(coulomb_counts["Shadow"])
    values["CoulombNeutral"] = str(coulomb_counts["Neutral"])
    provenance = {"inventory_sha256": digest(inventory), "rupture_sha256": digest(rupture),
                  "scenario_id": checks["scenario_id"], "rupture_id": checks["rupture_id"],
                  "risk_weights": config.RISK_WEIGHTS, "thresholds": config.RISK_GRADE_THRESHOLDS,
                  "sigma_ln": config.GMPE_SIGMA_LN, "grade_basis": "lower exposure endpoint",
                  "hash_basis": "UTF-8 file bytes with LF line endings",
                  "risk_sha256": digest(report / "dam_risk_scores.csv")}
    generated = paper / "generated"
    generated.mkdir(parents=True, exist_ok=True)
    (generated / "stats.tex").write_text(
        "".join(f"\\newcommand{{\\{name}}}{{{value}}}\n" for name, value in values.items()), encoding="utf-8",
    )
    risk_rows = [f"{grade} & {grades.get(grade, 0)} & {upper.get(grade, 0)} \\\\"
                 for grade in ("Critical", "High", "Moderate", "Low")]
    risk_table = ("\\begin{tabular}{@{}lrr@{}}\n\\toprule\n"
                  "Grade & Lower exposure & Upper exposure \\\\\n\\midrule\n" + "\n".join(risk_rows)
                  + "\n\\bottomrule\n\\end{tabular}\n")
    (generated / "risk_table.tex").write_text(risk_table, encoding="utf-8")
    station_rows = []
    for row in stations.sort_values("rrup_km").itertuples():
        if not re.fullmatch(r"[A-Za-z0-9.-]+", row.station_code):
            raise ValueError("Unsafe station code in LaTeX output")
        station_rows.append(
            f"{row.station_code} & {row.rrup_km:.1f} & {row.vs30:.0f} & "
            f"{row.pga_observed_g:.3f} & {row.pga_predicted_g:.3f} & {row.ratio:.2f} \\\\"
        )
    station_table = ("\\begin{tabular}{@{}lrrrrr@{}}\n\\toprule\n"
                     "Station & $R_{rup}$ (km) & $V_{S30}$ (m/s) & Obs. ($g$) & Pred. ($g$) & Ratio \\\\\n"
                     "\\midrule\n" + "\n".join(station_rows) + "\n\\bottomrule\n\\end{tabular}\n")
    (generated / "station_table.tex").write_text(station_table, encoding="utf-8")
    critical = risk[risk["risk_grade"] == "Critical"].sort_values("composite_risk", ascending=False).head(10)
    fields = ["name", "pga_g", "dist_to_fault_km", "composite_risk"]
    from mmeq.analysis.dam_provenance import audit_dam_provenance

    hazard_slug_map = {}
    inv_dams = None
    try:
        from mmeq.analysis.dam_risk import load_dams_df
        inv_dams = load_dams_df()
        if inv_dams is not None and not inv_dams.empty:
            seen_names = set()
            for _, drow in inv_dams.iterrows():
                slug = re.sub(r"[^A-Za-z0-9_-]+", "_", str(drow["name"])).strip("_") or "dam"
                base_slug, suffix = slug, 1
                while slug.casefold() in seen_names:
                    suffix += 1
                    slug = f"{base_slug}_{suffix}"
                seen_names.add(slug.casefold())
                fname = f"{slug}.csv"
                if (report / "hazard_curves" / fname).is_file():
                    hazard_slug_map[(str(drow["name"]), round(float(drow["latitude"]), 4),
                                     round(float(drow["longitude"]), 4))] = fname
    except Exception:
        inv_dams = None

    prov_source = inv_dams if (inv_dams is not None and len(inv_dams) == len(risk)) else (
        risk if {"latitude", "longitude"}.issubset(risk.columns) else None
    )
    prov_by_key = {}
    prov_by_name = {}
    if prov_source is not None and not prov_source.empty:
        prov_df, _ = audit_dam_provenance(dams_df=prov_source)
        prov_csv = report / "dam_provenance_audit.csv"
        prov_df.to_csv(prov_csv, index=False)
        provenance["dam_provenance_sha256"] = digest(prov_csv)
        for _, prow in prov_df.iterrows():
            pname = str(prow["name"])
            info = (str(prow["fragility_disposition"]), str(prow["mimu_match_flag"]))
            prov_by_key[(pname, round(float(prow["latitude"]), 4), round(float(prow["longitude"]), 4))] = info
            prov_by_name.setdefault(pname, info)

    dam_screening = []
    for _, r in risk.sort_values("composite_risk", ascending=False).iterrows():
        name = str(r["name"])
        fname = None
        prov_info = None
        if "latitude" in r and "longitude" in r and pd.notna(r["latitude"]) and pd.notna(r["longitude"]):
            key = (name, round(float(r["latitude"]), 4), round(float(r["longitude"]), 4))
            fname = hazard_slug_map.get(key)
            prov_info = prov_by_key.get(key)
        if prov_info is None:
            prov_info = prov_by_name.get(name)
        if fname is None:
            cand = (re.sub(r"[^A-Za-z0-9_-]+", "_", name).strip("_") or "dam") + ".csv"
            if (report / "hazard_curves" / cand).is_file():
                fname = cand
        lo_score = float(r["composite_risk"])
        hi_score = float(r["composite_risk_upper"]) if "composite_risk_upper" in risk.columns and pd.notna(r["composite_risk_upper"]) else lo_score
        dam_screening.append({
            "name": name,
            "status": str(r["status"]) if "status" in risk.columns and pd.notna(r["status"]) else "",
            "pga_g": float(r["pga_g"]),
            "vs30": float(r["vs30"]) if "vs30" in risk.columns and pd.notna(r["vs30"]) else None,
            "dist_to_fault_km": float(r["dist_to_fault_km"]),
            "composite_risk": lo_score,
            "risk_grade": str(r["risk_grade"]),
            "composite_risk_upper": hi_score,
            "risk_grade_upper": str(r["risk_grade_upper"]),
            "hazard_curve_csv": fname,
            "fragility_disposition": prov_info[0] if prov_info else None,
            "mimu_match_flag": prov_info[1] if prov_info else None,
        })
    metadata = {"catalog_sha256": digest(catalog_path), "provenance": provenance, "values": values,
                "critical_dams": critical[fields].to_dict(orient="records"),
                "dam_screening": dam_screening}
    (report / "publication.json").write_text(json.dumps(metadata, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    homepage = site / "index.html"
    html = homepage.read_text(encoding="utf-8")
    html = re.sub(r'(data-stat="([A-Za-z]+)">)[^<]*',
                  lambda match: match[1] + values[match[2]], html)
    years = {str(year): int(count) for year, count in catalog.groupby(catalog["time_utc"].dt.year).size().items()}
    html, replacements = re.subn(r"const YEARS = .*?;", "const YEARS = " + json.dumps(years) + ";", html)
    if replacements != 1:
        raise ValueError("Expected one yearly download manifest")
    homepage.write_text(html, encoding="utf-8")
    summary = (
        f"Catalog through **{values['CatalogLatest']}**: **{values['CatalogCount']} events**, "
        f"mean M {values['MeanMagnitude']}; {values['LargeFive']} M≥5 and {values['LargeSeven']} M≥7.\n\n"
        f"**Inventory screening** places **{high_count}–{upper_count} of {len(risk)} records** in High or Critical "
        f"under the two missing-exposure assumptions. Of {len(complete)} entries marked Complete in the source, "
        f"{values['CompleteLow']}–{values['CompleteHigh']} meet that threshold. "
        "These are sensitivity bounds for a heuristic score. They do not measure failure probability.\n\n"
        f"Depth-stratified catalog-only 475-year PGA (AS08 crustal < 50 km, AB03 global in-slab ≥ 50 km): "
        f"**{values['HazardMin']}–{values['HazardMax']}g**, "
        f"mean {values['HazardMean']}g; {values['HazardAboveOne']} dams above 0.1g.\n\n"
        f"Scenario building exposure: {values['BuildingSevere']} Severe (VIII), "
        f"{values['BuildingVeryStrong']} Very Strong (VII), {values['BuildingStrong']} Strong (VI); "
        f"{values['SchoolCount']} schools and {values['HospitalCount']} hospitals above 0.1g. "
        "These are modeled values, not measured damage.\n\n"
        f"Station comparison: {len(stations)} unflagged horizontal pairs; "
        f"{values['InRangeStations']} within 200 km. See the generated paper table and scientific audit."
    )
    text = _replace_block(readme.read_text(encoding="utf-8"), "PUBLICATION", summary)
    text = re.sub(r"Earthquakes-(?:\d|%2[Cc]|,)+-orange",
                  f"Earthquakes-{len(catalog):,}-orange".replace(",", "%2C"), text)
    readme.write_text(text, encoding="utf-8")
    return metadata
