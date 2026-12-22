# 019 — Platform, Catalog Completeness, Depth-Stratified PSHA, and 3D Okada Coulomb Upgrades

**Status:** Done
**Date:** 2026-12-22
**Branch:** `feat/019-platform-and-model-upgrades`

## Problem

Following the December 2026 scientific integrity audit (specs `013`–`018`), four concrete improvement tracks remained open:

1. **Map performance & dashboard UX:** `docs/report/enhanced_earthquake_map.html` is ~48.6 MB because ~44,442 inline Folium `L.circleMarker` objects (10,218 earthquakes + 34,224 `show=False` OSM buildings) are emitted individually. In addition, the interactive map omits the 2025 M7.7 rupture trace, GEM active faults, and dam screening bounds advertised on the homepage, while `docs/index.html` only displays the top lower-score Critical dams without filtering or hazard-curve links.
2. **PSHA & Coulomb physics:** `compute_hazard_curve` applies the shallow-crustal AS08 GMPE across all focal depths even though >35% of declustered `M >= 4.7` events occur at `>= 70 km` depth (Indo-Burman intraslab region). Meanwhile, `coulomb.py` uses an idealized 7-segment uniform-slip point-source proxy rather than the archived 530-patch variable-slip USGS finite-fault solution (`data/finite_fault/complete_inversion.fsp`) in an elastic half-space (Okada 1992).
3. **Catalog completeness & diagnostics:** Historical USGS `M >= 4.0` backfill stopped at `2019-12-31` (`specs/008-backfill-manifest.csv`), leaving a `2019/2020` coverage boundary for rate analyses, and cross-network near-duplicate pairs are not reported systematically in `scientific_checks.json`.
4. **Engineering, test coverage, CI & docs:** Several modules (`geocoder`, `population`, `temporal`, `report`, `gem_faults`) lack dedicated tests; `tests.yml` and `report_and_pages.yml` do not verify vendored assets or local site links; `decluster_catalog` triggers NumPy timedelta deprecation warnings; and `CLAUDE.md`, `AGENTS.md`, and `go/README.md` contain stale descriptions.

## Design

### Track 1 — Map Performance & Dashboard UX
- Replace per-row Python `folium.CircleMarker` generation in `src/mmeq/visualization/map.py` with compact JSON arrays rendered on `L.canvas({ padding: 0.5 })` (`_CompactEarthquakeMarkers`) while preserving `MapYearFilter`, `MarkerCluster` / `LayerGroup` semantics, `'"eventYear": YYYY'` compatibility, and `_esc()` XSS escaping.
- Lazy-load the 34K OSM buildings overlay (`_LazyOsmMarkers`) only on the first `overlayadd` event.
- Add `2025 M7.7 Rupture Trace` (`data/shakemap/rupture.json`, `show=True`) and `GEM Active Faults` (`data/gem_faults/gem_myanmar_faults.geojson`, `show=False`).
- Enrich dam popups with scenario PGA, Vs30, fault distance, and lower–upper screening scores/grades via optional `risk_df` (auto-loaded from `dam_risk_scores.csv` beside `output_path` when omitted).
- Upgrade `docs/index.html` with a searchable, filterable Dam Screening Explorer showing lower/upper bounds and links to per-dam PSHA CSVs (`publication.json["dam_screening"]`, preserving `critical_dams`).

### Track 2 — Depth-Stratified PSHA & 3D Okada Finite-Fault Coulomb
- Add `estimate_pga_ab03_intraslab` (Atkinson & Boore 2003, *BSSA* 93(4):1703–1729, global in-slab PGA) to `src/mmeq/analysis/dam_risk.py` with config constants `INTRASLAB_DEPTH_KM = 50.0` and `AB03_SLAB_SIGMA_LN = 0.621698` in `src/mmeq/config.py`.
- Stratify `compute_hazard_curve` (default `depth_stratified=True` when `depth` column is present) into shallow crustal (`depth < 50 km`, AS08) and deep intraslab (`depth >= 50 km`, AB03 with 3D slant distance and rate-weighted bin depth). Preserve single-GMPE behavior when `depth` is absent or `depth_stratified=False`.
- Add `load_fsp_subfaults()` in `src/mmeq/analysis/finite_fault.py` parsing all 530 subfaults across 4 segments of `data/finite_fault/complete_inversion.fsp`, preserving column 5 as `center_depth_km` (matching `FFM.geojson` polygon midpoints) and clipping the 106 surface-intersecting top-row patches at `z = 0` inside `okada_dc3d_stress`.
- Implement vectorized pure-NumPy Okada (1992) `dc3d` internal displacement and spatial-derivative equations in `src/mmeq/analysis/okada.py` and resolve traction onto receiver faults in `src/mmeq/analysis/coulomb.py` (default `method="okada_fsp"` at `7.5 km` receiver depth; preserve `"point_source"` and `_patch_coulomb_stress`).

### Track 3 — USGS 2020–2026 Backfill & Catalog Diagnostics
- Fix tz-aware timestamp conversion in `tools/backfill_usgs.py::_drop_crossnetwork_dups` and add `--manifest <path>`.
- Backfill `M >= 4.0` events inside Myanmar ADM1 polygons for `[2020-01-01, 2026-12-01)` (stopping before the rolling active month `2026_12`), freezing newly added IDs in `specs/019-backfill-manifest.csv`.
- Add `infer_event_network()` and `find_cross_network_duplicates()` to `src/mmeq/analysis/seismology.py` and fix timedelta deprecation warnings in `decluster_catalog()`.
- Record `legacy_single_crustal_gmpe`, `cross_network_duplicates`, and `coulomb_models` comparisons in `src/mmeq/analysis/integrity.py::write_diagnostics()`.

### Track 4 — Tests, CI & Documentation
- Add `tests/test_geocoder_and_extras.py`, `tests/test_map_layers_and_perf.py`, `tests/test_ab03_and_psha.py`, and `tests/test_okada_coulomb.py`.
- Add `python tools/fetch_vendor.py --verify` and `mmeq publish --check-links` to `.github/workflows/tests.yml` and pip cache + vendor verification to `.github/workflows/report_and_pages.yml`.
- Update `go/README.md`, `CLAUDE.md`, `AGENTS.md`, `README.md`, `generate_figures.py` (Fig. 11 trace), and `paper/main.tex` to match the upgraded implementation.

## Acceptance Criteria

- [x] `tools/backfill_usgs.py --start 2020-01-01 --end 2026-12-01 --manifest specs/019-backfill-manifest.csv` completes (+59 genuinely missing events; catalog `10,218 -> 10,277`) and `check_catalog_stores` passes on all `683` monthly, yearly, and combined CSV/JSON pairs.
- [x] `docs/report/enhanced_earthquake_map.html` is `4,147,590` bytes (`3.95 MiB` / `4.15 MB` decimal, `< 4.0 MiB` / ~11.8× smaller than `48.87 MB`), contains the 2025 rupture trace (normalizing `"rupture type"` → `"rupture_type"` to prevent a Folium JS `SyntaxError`), GEM active faults, and dam screening popups, and keeps year filtering and XSS escaping intact.
- [x] `estimate_pga_ab03_intraslab` matches OpenQuake `AtkinsonBoore2003SSlab` reference values (rock, NEHRP C/D/E, `M` and depth caps, nonlinear `pga_rock` transition), and all 254 depth-stratified hazard curves pass `pga_at_475` validation (`0.002–0.472 g`, mean `0.189 g`).
- [x] `okada.py::dc3d` analytical spatial derivatives match central finite differences to `4.139e-07` max relative error (`< 1e-6`) and satisfy the free-surface traction-free boundary condition (`2.197e-14 MPa` `< 1e-10` MPa at `z = 0`); `load_fsp_subfaults()` returns `530` subfaults with total moment `5.67e20 N·m` (`Mw = 7.77`).
- [x] `decluster_catalog` emits zero NumPy timedelta deprecation warnings on tz-aware timestamps.
- [x] `docs/index.html`, `README.md`, `paper/generated/*`, `paper/figures/*`, `paper/main.pdf` (17 pages), and `docs/report/paper.pdf` are rebuilt and synchronized via `mmeq report`, `mmeq publish`, `generate_figures.py`, and `latexmk`.
- [x] `ruff check .`, `pytest tests/ -v` (`366 passed`, up from `287`), `(cd go && go vet ./... && go test -race ./...)`, `python tools/fetch_vendor.py --verify` (after adding `!src/mmeq/visualization/vendor/**` to `.gitignore` to track the 7 previously ignored Leaflet/awesome-markers PNGs and refreshing `iso8601.min.js` Terser header `v5.37.0 -> v5.39.0` in `vendor_lock.json`), and `mmeq publish --check-links` all exit 0.

## Data, Figures & Paper Impact
- `quake_exports/` and `specs/019-backfill-manifest.csv` gain 59 missing USGS `M >= 4.0` events from `2020-01` through `2026-11` (`10,277` total).
- `docs/report/hazard_curves/*`, `docs/report/coulomb_stress_dams.json` (`2` Triggered / `146` Shadow / `106` Neutral at `z = 7.5 km`), `docs/report/enhanced_earthquake_map.html` (`3.95 MiB`), `docs/report/publication.json` (with `dam_screening`), `docs/report/scientific_checks.json` (`27` near-duplicate pairs / `20` cross-network + model comparisons), `paper/generated/*`, `paper/figures/*`, `paper/main.pdf`, `docs/report/paper.pdf`, `docs/index.html`, and `README.md` are regenerated together.
