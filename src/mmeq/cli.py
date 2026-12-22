import argparse
import logging
import os
import sys

import pandas as pd

from mmeq import __version__
from mmeq.config import EXPORT_DIR, EXPORT_SUBDIRS, OUTPUT_DIR, MAX_WORKERS
from mmeq.export.pipeline import run_export
from mmeq.export.writer import rebuild_combined
from mmeq.analysis.temporal import (
    monthly_frequency,
    magnitude_distribution,
    magnitude_vs_depth,
)
from mmeq.analysis.seismology import b_value, magnitude_of_completeness, decluster_catalog
from mmeq.analysis.clustering import run_dbscan, plot_clusters_on_map, dams_in_seismic_zones


def setup_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def load_data(path: str = None) -> pd.DataFrame:
    if path is None:
        path = os.path.join(EXPORT_DIR, "csv/combined/earthquakes_combined.csv")
    if not os.path.exists(path):
        logging.error(f"Data file not found: {path}. Run 'export' first.")
        sys.exit(1)
    df = pd.read_csv(path, on_bad_lines="skip")
    df["time_utc"] = pd.to_datetime(df["time_utc"], errors="coerce")
    df = df.dropna(subset=["time_utc"])
    logging.info(f"Loaded {len(df)} records from {path}")
    return df


def cmd_export(args) -> None:
    for subdir in EXPORT_SUBDIRS:
        os.makedirs(os.path.join(EXPORT_DIR, subdir), exist_ok=True)

    if getattr(args, "rebuild", False):
        logging.info("Rebuilding combined catalog from monthly files...")
        n = rebuild_combined()
        print(f"Rebuilt combined catalog: {n} events (CSV + JSON reconciled, sorted by time)")
        return

    run_export(args.workers)


def cmd_analyze(args) -> None:
    df = load_data(args.data)
    os.makedirs(args.output, exist_ok=True)

    if not args.type or "all" in args.type:
        types = ["temporal", "clustering", "seismology"]
    else:
        types = args.type

    if args.min_mag:
        df = df[df["mag"] >= args.min_mag]
        logging.info(f"Filtered to mag >= {args.min_mag}: {len(df)} records")

    if "temporal" in types:
        monthly_frequency(df, os.path.join(args.output, "monthly_frequency_trends.png"))
        magnitude_distribution(df, os.path.join(args.output, "magnitude_distribution.png"))
        magnitude_vs_depth(df, os.path.join(args.output, "mag_vs_depth_relationship.png"))

    if "clustering" in types:
        try:
            import geopandas as gpd
            faults = None
            if os.path.exists("fault_lines.json"):
                faults = gpd.read_file("fault_lines.json").to_crs(epsg=3857)
            plot_clusters_on_map(
                df,
                title="Earthquake Clusters in Myanmar (DBSCAN)",
                filename=os.path.join(args.output, "earthquake_clusters.png"),
                faults_gdf=faults,
                show_dams=not args.no_dams,
            )
        except ImportError:
            logging.error("Install geopandas, contextily, scikit-learn for clustering")

    if "seismology" in types:
        b, a, mc = b_value(df["mag"], min_mag=args.mc)
        print("\nSeismological Summary:")
        print(f"  b-value: {b:.3f}")
        print(f"  a-value: {a:.3f}")
        print(f"  Mc (completeness): {mc:.1f}")
        print(f"  Total events: {len(df)}")

        if args.decluster:
            mainshocks = decluster_catalog(df)
            print(f"  Main shocks: {len(mainshocks)}")
            print(f"  Removed (aftershocks): {len(df) - len(mainshocks)}")

    if args.dam_risk or ("seismology" in types and args.dam_risk):
        risk_df = dams_in_seismic_zones(df)
        if not risk_df.empty:
            risk_csv = os.path.join(args.output, "dam_seismic_risk.csv")
            risk_df.to_csv(risk_csv, index=False)
            print("\nDam-Seismic Risk Analysis:")
            print(f"  Dams in seismic zones: {len(risk_df)}")
            for _, row in risk_df.head(20).iterrows():
                print(f"    {row['dam_name']}: in {row['cluster_name']} "
                      f"(max M{row['cluster_max_mag']:.1f}, {row['cluster_events']} events)")
            print(f"  Full report: {risk_csv}")
        else:
            print("\nNo dams found within seismic cluster zones.")

    print(f"\nAnalysis complete. Outputs saved to {args.output}/")


def cmd_visualize(args) -> None:
    from mmeq.visualization.map import build_earthquake_map

    df = load_data(args.data)
    os.makedirs(args.output, exist_ok=True)

    output_path = os.path.join(args.output, "enhanced_earthquake_map.html")
    build_earthquake_map(
        df,
        output_path=output_path,
        min_mag=args.min_mag,
        show_heatmap=not args.no_heatmap,
        show_markers=not args.no_markers,
        cluster_markers=not args.no_cluster,
        show_dams=not args.no_dams,
    )
    print(f"Map saved to {output_path}")


def _build_interactive_map(df, output_dir, min_mag=0.0, risk_df=None):
    from mmeq.visualization.map import build_earthquake_map
    path = os.path.join(output_dir, "enhanced_earthquake_map.html")
    build_earthquake_map(df, output_path=path, min_mag=min_mag, show_dams=True, risk_df=risk_df)
    return path


def _load_precomputed_risk(catalog_path: str):
    """Load a fresh, previously computed dam_risk_scores.csv, or return None.

    Used by ``mmeq report --reuse-risk`` (env: MMEQ_REUSE_RISK) so CI does not
    recompute risk scores that tools/build_figure_data.py already produced in
    MMEQ_REPORT_DIR (default: report/) earlier in the same build (spec 003 P2).
    The file is considered stale — and is recomputed — if it is older than the
    catalog CSV it would be derived from.
    """
    report_dir = os.environ.get("MMEQ_REPORT_DIR", "report")
    path = os.path.join(report_dir, "dam_risk_scores.csv")
    if not os.path.exists(path):
        logging.info(f"--reuse-risk: {path} not found; computing dam risk scores")
        return None
    if (
        catalog_path
        and os.path.exists(catalog_path)
        and os.path.getmtime(path) < os.path.getmtime(catalog_path)
    ):
        logging.info(f"--reuse-risk: {path} is older than the catalog; recomputing")
        return None
    try:
        risk_df = pd.read_csv(path)
    except (pd.errors.ParserError, pd.errors.EmptyDataError, OSError, UnicodeDecodeError) as e:
        # e.g. a truncated/corrupt file left behind by an interrupted
        # tools/build_figure_data.py run — fall back to recomputing.
        logging.warning(f"--reuse-risk: could not read {path} ({e}); recomputing")
        return None
    if risk_df.empty or "risk_grade" not in risk_df.columns:
        logging.warning(f"--reuse-risk: {path} is empty/invalid; recomputing")
        return None
    logging.info(f"Reusing precomputed dam risk scores from {path} ({len(risk_df)} dams)")
    return risk_df


def cmd_report(args) -> None:
    from mmeq.analysis.dam_risk import dam_risk_scores
    from mmeq.analysis.aftershock import modified_omori_forecast
    from mmeq.analysis.population import estimate_population_exposure
    from mmeq.visualization.dashboard import build_dashboard
    from mmeq.visualization.cross_section import depth_cross_section
    from mmeq.visualization.animated_map import build_animated_map
    from mmeq.visualization.report import generate_pdf_report

    df = load_data(args.data)
    os.makedirs(args.output, exist_ok=True)

    if args.min_mag:
        df = df[df["mag"] >= args.min_mag]
        logging.info(f"Filtered to mag >= {args.min_mag}: {len(df)} records")

    # Gutenberg-Richter parameters for Poissonian hazard (return periods, PSHA)
    # are estimated on a DECLUSTERED catalog so a single aftershock sequence
    # (e.g. the 2025 M7.7) doesn't bias the completeness magnitude and inflate the
    # rate. The dam grade table uses the M7.7 scenario PGA and is unaffected.
    from mmeq.analysis.seismology import decluster_catalog
    df_dec = decluster_catalog(df)
    b, a, mc = b_value(df_dec["mag"], min_mag=args.mc)
    logging.info(f"Declustered G-R: b={b:.3f}, a={a:.3f}, Mc={mc:.1f} (N={len(df_dec)} of {len(df)})")

    risk_df = None
    if not args.no_dams:
        if getattr(args, "reuse_risk", False):
            catalog_path = args.data or os.path.join(
                EXPORT_DIR, "csv/combined/earthquakes_combined.csv"
            )
            risk_df = _load_precomputed_risk(catalog_path)
        if risk_df is None:
            logging.info("Computing dam risk scores...")
            risk_df = dam_risk_scores(df, b, a, mc)
        if not risk_df.empty:
            risk_csv = os.path.join(args.output, "dam_risk_scores.csv")
            risk_df.to_csv(risk_csv, index=False)
            logging.info(f"Dam risk scores saved -> {risk_csv}")
            grades = risk_df["risk_grade"].value_counts()
            print("\nInventory screening grades at lower exposure bound:")
            for g in ["Critical", "High", "Moderate", "Low"]:
                if g in grades.index:
                    print(f"  {g}: {grades[g]} dams")
            print(f"  Highest lower score: {risk_df.iloc[0]['name']} ({risk_df.iloc[0]['composite_risk']:.1f})")

    if not args.no_validation:
        try:
            from mmeq.analysis.shakemap_validation import validate_against_shakemap
            logging.info("Validating ASK08 GMPE against ShakeMap stations...")
            val_df = validate_against_shakemap()
            if not val_df.empty:
                val_csv = os.path.join(args.output, "shakemap_validation.csv")
                val_df.to_csv(val_csv, index=False)
                stations = val_df[val_df["station_code"] != "DAM"]
                mean_ratio = stations["ratio"].dropna().mean()
                print("\nShakeMap Validation:")
                print(f"  Stations: {len(stations)}")
                print(f"  Mean observed/predicted PGA ratio: {mean_ratio:.2f}")
                print(f"  Results: {val_csv}")
        except Exception as e:
            logging.warning("ShakeMap validation failed: %s", e)

    forecast_df = None
    forecast_params = None
    if not args.no_forecast:
        logging.info("Running aftershock forecast...")
        from mmeq.analysis.seismology import select_scenario_event
        main = select_scenario_event(df)
        from datetime import timedelta
        main_utc = pd.to_datetime(main.time_utc, utc=True)
        cutoff = main_utc + timedelta(days=30)
        if args.min_mag > 3 or pd.to_datetime(df.time_utc, utc=True).max() < cutoff:
            logging.warning("Day-30 M>=3 diagnostic needs the full training window and magnitude coverage")
        else:
            forecast_df, forecast_params = modified_omori_forecast(
                df, mainshock_time=main.time_utc, min_mag=3.0, as_of=cutoff
            )
        if forecast_params:
            print(f"\nRegional day-30 hindcast, exploratory (p={forecast_params['p']:.2f}):")
            print(f"  Expected M>=3 in 7d: {forecast_params['expected_aftershocks_7d']:.0f}")
            print(f"  Expected M>=3 in 30d: {forecast_params['expected_aftershocks_30d']:.0f}")
            print(f"  Expected M>=3 in 90d: {forecast_params['expected_aftershocks_90d']:.0f}")

    if not args.no_dashboard:
        logging.info("Building Plotly dashboard...")
        build_dashboard(
            df,
            risk_df=risk_df,
            forecast_params=forecast_params,
            forecast_df=forecast_df,
            output_path=os.path.join(args.output, "dashboard.html"),
        )
        print(f"  Dashboard: {args.output}/dashboard.html")

    if not args.no_3d:
        logging.info("Building 3D cross-section...")
        depth_cross_section(
            df,
            output_path=os.path.join(args.output, "depth_cross_section.html"),
        )
        print(f"  3D view: {args.output}/depth_cross_section.html")

    if not args.no_animated:
        logging.info("Building animated timeline map...")
        build_animated_map(
            df,
            output_path=os.path.join(args.output, "animated_earthquake_map.html"),
            min_mag=args.min_mag,
        )
        print(f"  Animated map: {args.output}/animated_earthquake_map.html")

    if not args.no_population:
        logging.info("Computing population exposure...")
        exposure_df = estimate_population_exposure(df, radius_km=50)
        if not exposure_df.empty:
            exposure_csv = os.path.join(args.output, "population_exposure.csv")
            exposure_df.to_csv(exposure_csv, index=False)
            print("\nPopulation Exposure (top 5):")
            for _, row in exposure_df.head(5).iterrows():
                print(f"  {row['name']}: {row['population_within_50km']:,} people within 50km")

    if not getattr(args, 'no_buildings', False):
        try:
            from mmeq.analysis.osm_exposure import compute_building_exposure
            logging.info("Computing OSM building exposure...")
            bldg_df = compute_building_exposure()
            bldg_csv = os.path.join(args.output, "building_exposure.csv")
            bldg_df.to_csv(bldg_csv, index=False)
            print(f"\nBuilding Exposure ({len(bldg_df)} structures):")
            for mmi in ["Severe (VIII)", "Very Strong (VII)", "Strong (VI)"]:
                if mmi in bldg_df["mmi_label"].values:
                    n = (bldg_df["mmi_label"] == mmi).sum()
                    print(f"  {mmi}: {n:,}")
            schools_high = len(bldg_df[(bldg_df["category"] == "school") & (bldg_df["pga_g"] > 0.1)])
            hospitals_high = len(bldg_df[(bldg_df["category"] == "hospital") & (bldg_df["pga_g"] > 0.1)])
            print(f"  Schools > 0.1g: {schools_high}")
            print(f"  Hospitals > 0.1g: {hospitals_high}")
        except Exception as e:
            logging.warning("OSM building exposure failed: %s", e)

    if not args.no_pdf:
        logging.info("Generating interactive map for report...")
        _build_interactive_map(df, args.output, args.min_mag, risk_df=risk_df)

        logging.info("Generating PDF report...")
        generate_pdf_report(
            df,
            risk_df=risk_df,
            forecast_params=forecast_params,
            b_value=b,
            a_value=a,
            mc=mc,
            output_path=os.path.join(args.output, "myanmar_earthquake_report.pdf"),
            map_image=None,
            cluster_image=os.path.join(args.output, "earthquake_clusters.png") if not args.no_clusters else None,
        )
        print(f"  PDF report: {args.output}/myanmar_earthquake_report.pdf")

    if not args.no_coulomb:
        from mmeq.analysis.coulomb import compute_coulomb_at_dams
        logging.info("Computing Coulomb stress transfer...")
        coulomb_results = compute_coulomb_at_dams()
        if coulomb_results:
            import json as _json
            coulomb_path = os.path.join(args.output, "coulomb_stress_dams.json")
            with open(coulomb_path, "w") as f:
                _json.dump(coulomb_results, f, indent=2)
            n_trig = sum(1 for r in coulomb_results if r["stress_regime"] == "Triggered")
            n_shad = sum(1 for r in coulomb_results if r["stress_regime"] == "Shadow")
            print("\nCoulomb Stress Transfer:")
            print(f"  Triggered (ΔCFS>0): {n_trig} dams")
            print(f"  Stress shadow (ΔCFS<0): {n_shad} dams")
            print(f"  Results: {coulomb_path}")

    if not args.no_fragility and risk_df is not None:
        from mmeq.analysis.fragility import compute_dam_fragilities
        logging.info("Computing dam fragility analysis...")
        frag_results = compute_dam_fragilities(risk_df)
        if frag_results:
            import json as _json
            frag_path = os.path.join(args.output, "dam_fragility.json")
            with open(frag_path, "w") as f:
                _json.dump(frag_results, f, indent=2, allow_nan=False)
            ds_counts = {}
            for r in frag_results:
                ds = r["most_likely_damage"]
                ds_counts[ds] = ds_counts.get(ds, 0) + 1
            print("\nIllustrative fragility by reported type:")
            print(f"  Unclassified: {ds_counts.get(None, 0)} records")
            for ds in ["None", "Slight", "Moderate", "Extensive", "Complete"]:
                print(f"  {ds}: {ds_counts.get(ds, 0)} dams")
            print(f"  Results: {frag_path}")

    if not args.no_hazard:
        # spec 006 / audit M7: the per-dam hazard-curve CSVs on the dashboard
        # were frozen pre-declustering artifacts no pipeline stage refreshed.
        from mmeq.analysis.dam_risk import compute_hazard_curve, load_dams_df
        from mmeq.analysis.integrity import pga_at_475

        dams_df = load_dams_df()
        if dams_df is not None and not dams_df.empty:
            logging.info("Computing per-dam hazard curves (smoothed seismicity)...")
            _t = pd.to_datetime(df["time_utc"], errors="coerce").dropna()
            cat_years = max((_t.max() - _t.min()).days / 365.25, 1.0)
            b_dec, mc_dec = b, mc
            vs30_map = {}
            _vs30_csv = os.path.join(os.environ.get("MMEQ_REPORT_DIR", "report"), "dam_vs30.csv")
            if os.path.exists(_vs30_csv):
                _v = pd.read_csv(_vs30_csv)
                vs30_map = {f"{r['lat']:.4f},{r['lon']:.4f}": float(r["vs30"]) for _, r in _v.iterrows()}

            hz_dir = os.path.join(args.output, "hazard_curves")
            # Clear stale per-dam curves from prior runs: dam name slugs can
            # change between runs, leaving orphan CSVs that misstate any
            # directory-level aggregate (a reviewer summing the raw folder gets
            # the wrong portfolio stats). Regenerate the directory from scratch.
            if os.path.isdir(hz_dir):
                for _f in os.listdir(hz_dir):
                    if _f.endswith(".csv") or _f == "index.html":
                        os.remove(os.path.join(hz_dir, _f))
            os.makedirs(hz_dir, exist_ok=True)
            import numpy as _np
            import re as _re
            seen_names = set()
            pga475 = []
            manifest = []
            for _, dam in dams_df.iterrows():
                vs30 = vs30_map.get(f"{dam['latitude']:.4f},{dam['longitude']:.4f}", 760.0)
                hc = compute_hazard_curve(
                    site_lat=float(dam["latitude"]), site_lon=float(dam["longitude"]),
                    vs30=vs30, declustered_df=df_dec, b_val=b_dec, mc=mc_dec,
                    catalog_years=cat_years,
                )
                slug = _re.sub(r"[^A-Za-z0-9_-]+", "_", str(dam["name"])).strip("_") or "dam"
                # deduplicate filenames (several dams share a name)
                base_slug, suffix = slug, 1
                while slug.casefold() in seen_names:
                    suffix += 1
                    slug = f"{base_slug}_{suffix}"
                seen_names.add(slug.casefold())
                fname = f"{slug}.csv"
                hc.to_csv(os.path.join(hz_dir, fname), index=False)
                p475 = pga_at_475(hc)
                pga475.append(p475)
                manifest.append((fname, str(dam["name"]), p475))

            with open(os.path.join(hz_dir, "index.html"), "w", encoding="utf-8") as f:
                import html as _html
                f.write("<!DOCTYPE html><html><head><meta charset='utf-8'>"
                        "<title>Per-dam hazard curves</title></head><body>"
                        "<h1>Per-dam hazard curves (smoothed-seismicity PSHA)</h1><ul>")
                for fname, name, p475 in manifest:
                    f.write(f"<li><a href='{fname}'>{_html.escape(name)}</a>"
                            f" — 475-yr PGA {p475:.3f} g</li>")
                f.write("</ul></body></html>")

            pga475_arr = _np.array(pga475)
            print("\nHazard Curves (smoothed-seismicity PSHA):")
            print(f"  475-yr PGA: {pga475_arr.min():.3f}-{pga475_arr.max():.3f}g, mean {pga475_arr.mean():.3f}g")
            print(f"  Dams with 475-yr PGA > 0.1g: {(pga475_arr > 0.1).sum()}")
            print(f"  Results: {hz_dir}/")

    if not args.no_montecarlo:
        from mmeq.analysis.dam_risk import monte_carlo_pga
        logging.info("Running Monte Carlo PGA (1000 iterations)...")
        mc_df = monte_carlo_pga(df, n_iterations=1000)
        if not mc_df.empty:
            mc_path = os.path.join(args.output, "monte_carlo_pga.csv")
            mc_df.to_csv(mc_path, index=False)
            print("\nMonte Carlo PGA Uncertainty (1000 iterations):")
            print(f"  Median PGA range: {mc_df['pga_p50_g'].min():.4f}-{mc_df['pga_p50_g'].max():.4f}g")
            print(f"  Dams with P(PGA>0.2g)>50%: {(mc_df['prob_pga_gt_0.2g'] > 0.5).sum()}")
            print(f"  Results: {mc_path}")

    print(f"\nFull report generated in {args.output}/")


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="mmeq",
        description="Myanmar Earthquake Open Data toolkit",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("-v", "--verbose", action="store_true", help="Debug output")
    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    p_audit = subparsers.add_parser("audit", help="Run retrospective scientific diagnostics")
    p_audit.add_argument("--data", default=None)
    p_audit.add_argument("--report", default="docs/report")

    p_publish = subparsers.add_parser("publish", help="Synchronize publication numbers and check site links")
    p_publish.add_argument("--data", default=os.path.join(EXPORT_DIR, "csv/combined/earthquakes_combined.csv"))
    p_publish.add_argument("--site", default="docs")
    p_publish.add_argument("--paper", default="paper")
    p_publish.add_argument("--readme", default="README.md")
    p_publish.add_argument("--report-input", default=os.environ.get("MMEQ_REPORT_DIR", "report"))
    p_publish.add_argument("--check-links", action="store_true", help="Check local links without regenerating")

    # --- export ---
    p_export = subparsers.add_parser("export", help="Fetch & export earthquake data")
    p_export.add_argument("--workers", type=int, default=MAX_WORKERS, help="Parallel workers (env: MMEQ_MAX_WORKERS)")
    p_export.add_argument("--rebuild", action="store_true",
                          help="Rebuild combined CSV+JSON from monthly files (reconcile + sort), then exit")

    # --- analyze ---
    p_analyze = subparsers.add_parser("analyze", help="Run analyses on earthquake data")
    p_analyze.add_argument("--data", default=None, help="Path to CSV (default: combined)")
    p_analyze.add_argument("--output", default=OUTPUT_DIR, help="Output directory")
    p_analyze.add_argument(
        "--type",
        nargs="+",
        choices=["temporal", "clustering", "seismology", "all"],
        default=None,
        help="Analysis types to run",
    )
    p_analyze.add_argument("--min-mag", type=float, default=0.0, help="Minimum magnitude filter")
    p_analyze.add_argument("--mc", type=float, default=None, help="Override magnitude of completeness")
    p_analyze.add_argument("--decluster", action="store_true", help="Run declustering")
    p_analyze.add_argument("--no-dams", action="store_true", help="Disable dam overlay on cluster map")
    p_analyze.add_argument("--dam-risk", action="store_true", help="Analyze dams in seismic zones")

    # --- visualize ---
    p_viz = subparsers.add_parser("visualize", help="Generate interactive map")
    p_viz.add_argument("--data", default=None, help="Path to CSV (default: combined)")
    p_viz.add_argument("--output", default=OUTPUT_DIR, help="Output directory")
    p_viz.add_argument("--min-mag", type=float, default=0.0, help="Minimum magnitude filter")
    p_viz.add_argument("--no-heatmap", action="store_true", help="Disable heatmap layer")
    p_viz.add_argument("--no-markers", action="store_true", help="Disable marker layer")
    p_viz.add_argument("--no-cluster", action="store_true", help="Disable marker clustering")
    p_viz.add_argument("--no-dams", action="store_true", help="Disable dam overlay")

    # --- report (full pipeline) ---
    p_report = subparsers.add_parser("report", help="Generate full report with all analyses")
    p_report.add_argument("--data", default=None, help="Path to CSV (default: combined)")
    p_report.add_argument("--output", default=OUTPUT_DIR, help="Output directory")
    p_report.add_argument("--min-mag", type=float, default=0.0, help="Minimum magnitude filter")
    p_report.add_argument("--mc", type=float, default=None, help="Override magnitude of completeness")
    p_report.add_argument("--no-dams", action="store_true", help="Skip dam risk analysis")
    p_report.add_argument(
        "--reuse-risk",
        action="store_true",
        default=os.environ.get("MMEQ_REUSE_RISK", "").lower() in ("1", "true", "yes"),
        help="Reuse a fresh dam_risk_scores.csv from MMEQ_REPORT_DIR (default: report/) "
             "instead of recomputing it (env: MMEQ_REUSE_RISK=1)",
    )
    p_report.add_argument("--no-validation", action="store_true", help="Skip ShakeMap GMPE validation")
    p_report.add_argument("--no-forecast", action="store_true", help="Skip aftershock forecast")
    p_report.add_argument("--no-dashboard", action="store_true", help="Skip Plotly dashboard")
    p_report.add_argument("--no-3d", action="store_true", help="Skip 3D cross-section")
    p_report.add_argument("--no-animated", action="store_true", help="Skip animated map")
    p_report.add_argument("--no-population", action="store_true", help="Skip population exposure")
    p_report.add_argument("--no-buildings", action="store_true", help="Skip OSM building exposure")
    p_report.add_argument("--no-pdf", action="store_true", help="Skip PDF generation")
    p_report.add_argument("--no-clusters", action="store_true", help="Skip cluster map image")
    p_report.add_argument("--no-coulomb", action="store_true", help="Skip Coulomb stress analysis")
    p_report.add_argument("--no-fragility", action="store_true", help="Skip dam fragility analysis")
    p_report.add_argument("--no-montecarlo", action="store_true", help="Skip Monte Carlo PGA")
    p_report.add_argument("--no-hazard", action="store_true", help="Skip per-dam hazard curves")

    args = parser.parse_args()
    setup_logging(args.verbose)

    if args.command == "export":
        cmd_export(args)
    elif args.command == "analyze":
        cmd_analyze(args)
    elif args.command == "visualize":
        cmd_visualize(args)
    elif args.command == "report":
        cmd_report(args)
    elif args.command == "audit":
        from pathlib import Path
        from mmeq.analysis.integrity import write_diagnostics
        report = Path(args.report)
        write_diagnostics(load_data(args.data), pd.read_csv(report / "dam_risk_scores.csv"),
                          report / "scientific_checks.json")
        print(f"Scientific diagnostics saved in {report}")
    elif args.command == "publish":
        from pathlib import Path
        from mmeq.publication import check_site_links, publish
        if args.check_links:
            check_site_links(Path(args.site))
        else:
            publish(Path(args.data), Path(args.site), Path(args.paper), Path(args.readme), Path(args.report_input))
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
