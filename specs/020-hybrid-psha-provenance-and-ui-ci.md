# 020 — Hybrid Fault-Source PSHA, Cited Dam Provenance Audit, Paired Magnitude / Weichert Diagnostics, and Headless Playwright CI Gate

**Status:** Done
**Date:** 2026-12-22
**Branch:** `feat/020-hybrid-psha-provenance-and-ui-ci`

## Problem

After Spec 019 merged (`6f0f944`), four high-impact scientific and engineering gaps remained open:

1. **Active-fault recurrence gap in PSHA:** The depth-stratified Cornell-McGuire integration in `compute_hazard_curve` remains catalog-only; near-Sagaing dams lack an explicit active-fault slip-rate recurrence term (e.g., 18 mm/yr along the 950 km central/northern Sagaing trace `GAF_127`), leaving on-fault hazard lower than fault-source Myanmar PSHA benchmarks (Yang et al. 2023). Meanwhile, `scipy.stats.norm.sf` slows per-dam hazard curve evaluation unnecessarily.
2. **Dam provenance and MIMU 2025 spatial audit:** The raw 2018 ODM inventory (`myanmar_dams.geojson`) must remain untouched (`inventory_sha256` invariant), yet there is no committed per-row provenance CSV explaining why 207 entries have withheld fragility estimates (2 literature conflicts, 6 ambiguous labels, 199 blank) or summarizing the spatial alignment against the 2025 MIMU/CDE hydropower layer (`34` features).
3. **Cross-network magnitude offsets, unequal-period completeness, and warnings:** The catalog pools regional `ml`/`mb` magnitudes without paired empirical offset diagnostics against USGS `mb`/`Mw`, uses a single automatic completeness threshold across 1970–2026 despite heterogeneous detection epochs, and emits a few NumPy generic-timedelta deprecation and unclosed-file warnings in `aftershock.py`, `integrity.py`, `cli.py`, and tests.
4. **Headless browser UI gate in CI:** `tools/check_map_filters.cjs` exists for offline Chromium checks of year filtering and playback, but it does not verify Spec 019's lazy OSM overlay hydration or the `docs/index.html` Dam Screening Explorer, and it is not run automatically in `.github/workflows/tests.yml`.

## Design

### Track 1 — Opt-In Hybrid Active-Fault + Residual-Background PSHA & `ndtr` Acceleration
- Add `MMEQ_*` env-overridable constants in `src/mmeq/config.py`: `SAGAING_SLIP_RATE_MM_YR = 18.0`, `FAULT_SEISMOGENIC_WIDTH_KM = 15.0`, `FAULT_SHEAR_MODULUS_PA = 3.0e10`, `FAULT_BUFFER_KM = 15.0`, and `FAULT_B_VALUE = 0.9`.
- Extend `src/mmeq/analysis/gem_faults.py` with `parse_gem_slip_rate()`, `load_sagaing_fault_trace(step_km=5.0)` (subdividing `GAF_127` into uniform `~5 km` segments), and `summarize_gem_slip_rates()` documenting why only the vertical strike-slip Sagaing trace enters the AS08 vertical-strike-slip kernel.
- Extend `src/mmeq/analysis/dam_risk.py` with `vectorized_distance_to_segments()`, `fault_moment_rate_nm_per_yr()`, `filter_off_fault_shallow_catalog()`, `scipy.special.ndtr(-eps)` replacing `scipy.stats.norm.sf(eps)`, and opt-in `include_fault_sources=False` arguments on `compute_hazard_curve(...)`.
- Preserve catalog-only depth-stratified PSHA (`include_fault_sources=False`, default 50-point `logspace(-3, 0, 50)`) for the published `docs/report/hazard_curves/*.csv`. When `include_fault_sources=True`, carve shallow (`< 50 km` or `NaN`) events at or above `min(Mc, min_mag)` (`M >= 4.7` when `Mc = 4.7`, `min_mag = 5.0`) within `15 km` of `GAF_127` (preventing double counting), float Wells & Coppersmith (1994) strike-slip ruptures along `GAF_127` with moment-rate conservation $\dot{M}_0 = c \mu L W \dot{s}$, and default `pga_levels` to `logspace(-3, 0.5, 60)` (`0.001–3.162 g`) so near-fault curves bracket `1/475 yr`.

### Track 2 — Non-Destructive Cited Dam Provenance & MIMU 2025 Spatial Audit
- Create `tools/build_dam_provenance.py` (`--offline` supported) to snapshot `geonode:mm_hydropowerdam_pt_v20250812` (`34` features sorted by `codeEI`) at `data/dams/mimu_hydropower_v20250812.geojson` and write `data/dams/dam_provenance_audit.csv`.
- Add `src/mmeq/analysis/dam_provenance.py` (`load_mimu_hydropower()`, `audit_dam_provenance()`) classifying every row of `myanmar_dams.geojson` without modifying it: `assigned_illustrative`, `withheld_source_conflict`, `withheld_ambiguous_type`, or `withheld_missing_type`, attaching size missingness, nearest MIMU 2025 match flags (`within_1km_unique`, `within_1km_ambiguous`, `unmatched_gt_1km`, `mimu_unavailable`), and cited JICA/MOEP/NLM/IFC URLs.
- Always regenerate `docs/report/dam_provenance_audit.csv` inside `mmeq publish`, enrich `publication.json["dam_screening"]` with `fragility_disposition` and `mimu_match_flag`, record `dam_provenance_sha256` in `provenance`, and link the CSV from `docs/index.html`.

### Track 3 — Paired Magnitude Offset Diagnostics, Weichert (1980) Recurrence & Warning Cleanup
- Create `tools/build_paired_magnitudes.py` (`--offline` supported) capturing spatio-temporally paired (`<= 35 s`, `<= 250 km`) non-`us` catalog events vs USGS FDSN (`[1970-01-01, 2026-12-01)`, `minmagnitude=2.5`) into `data/usgs_paired_magnitudes.csv`, retaining existing USGS catalog references when matching regional events.
- Add `load_paired_magnitudes()`, `evaluate_paired_magnitude_offsets()` (chronological holdout evaluation with zero future leakage, preserving raw catalog magnitudes), and `weichert_b_value()` (Weichert 1980 MLE for unequal observation periods across magnitude bins via `scipy.optimize.brentq`, enforcing the upper `end_year` bound) to `src/mmeq/analysis/seismology.py`.
- Wire `hybrid_sagaing_fault_18mmyr`, `hybrid_fault_psha`, `dam_provenance`, `paired_magnitude_offsets`, and `weichert_recurrence` into `src/mmeq/analysis/integrity.py::write_diagnostics()`.
- Eliminate NumPy generic-timedelta deprecation warnings in `src/mmeq/analysis/aftershock.py`, `src/mmeq/analysis/integrity.py`, `src/mmeq/cli.py`, and `tests/test_seismology.py`, plus the unclosed file handle warning in `tests/test_map_escaping.py`.

### Track 4 — Headless Playwright Chromium UI Gate
- Extend `tools/check_map_filters.cjs` to test lazy OSM overlay hydration on `enhanced_earthquake_map.html` and the `docs/index.html` Dam Screening Explorer filters/search against `report/publication.json` (aborting all external requests).
- Add a parallel `browser-ui` job (`runs-on: ubuntu-24.04`, `playwright@1.66.1`) to `.github/workflows/tests.yml` running Playwright Chromium on both committed `docs/report` + `docs/index.html` and freshly generated maps containing a gap year in `/tmp/mmeq-fresh-report`.
- Update `tools/README.md`, `generate_figures.py` (2-panel Figure 10), `paper/main.tex`, `CLAUDE.md`, and `AGENTS.md`.

## Acceptance Criteria

- [x] `myanmar_dams.geojson` and all files under `quake_exports/` remain byte-identical (zero diff vs `origin/master`, `10,281` events).
- [x] `compute_hazard_curve(..., include_fault_sources=False)` matches `scipy.stats.norm.sf` baseline exactly via `ndtr(-eps)` (`0.0` max float64 diff) and keeps baseline `docs/report/hazard_curves/*.csv` catalog-only (`0.002–0.472 g`, mean `0.189 g`, `197` > `0.1 g`) and `pga_at_475`-valid.
- [x] `compute_hazard_curve(..., include_fault_sources=True)` conserves moment rate $\dot{M}_0 = c \mu L W \dot{s}$ (`7.695e18 N·m/yr`) to `< 1e-12`, carves `26` shallow on-fault `M >= 4.7` events (`min(Mc, 5.0)`) within `15 km` without dropping deep (`>= 50 km`) intraslab events, increases near-Sagaing 475-yr PGA (`Thettaw` `1.37 km`: `0.191 -> 1.114 g`; `Paung Laung (lower)` `3.20 km`: `0.135 -> 0.918 g`), leaves far-field sites (`Ta Nai Hka` `187.8 km`: `0.250 -> 0.251 g`, synthetic `> 180 km`: `< 0.005 g`), and passes `pga_at_475` for all 254 dams (`0.003–1.114 g`, mean `0.242 g`).
- [x] `data/dams/dam_provenance_audit.csv` and `docs/report/dam_provenance_audit.csv` contain 254 rows with `47` `assigned_illustrative`, `2` `withheld_source_conflict`, `6` `withheld_ambiguous_type`, `199` `withheld_missing_type`, and `32` of `34` MIMU 2025 features matched within `1.0 km` (`27` unique, `10` ambiguous, `217` unmatched).
- [x] `data/usgs_paired_magnitudes.csv` holds `438` deterministic USGS-paired observations (including `16` `iscgem` `mw` pairs with `0.00` offset/RMSE); `evaluate_paired_magnitude_offsets()` reports chronological holdout residuals without mutating raw magnitudes; `weichert_b_value()` recovers known synthetic `b` under both uniform and unequal completeness periods (`b = 0.724 ± 0.010`, `N = 3,120` on declustered catalog).
- [x] `scientific_checks.json` records `hybrid_fault_psha`, `dam_provenance`, `paired_magnitude_offsets`, and `weichert_recurrence`; `fig10_hazard_curves` is a 2-panel comparison; `paper/main.pdf` and `docs/report/paper.pdf` rebuild cleanly with Weichert (1980), Wells & Coppersmith (1994), and Vigny et al. (2003) cited.
- [x] `ruff check .`, `pytest tests/ -v`, `(cd go && go vet ./... && go test -race ./...)`, `python tools/fetch_vendor.py --verify`, `mmeq publish --check-links`, and headless Playwright `tools/check_map_filters.cjs` (on both `docs/report` + `docs/index.html` and `/tmp/mmeq-fresh-report`, including lazy OSM hydration of all `34,224` markers) all exit `0`.

## Data, Figures & Paper Impact
- Adds `data/dams/mimu_hydropower_v20250812.geojson`, `data/dams/dam_provenance_audit.csv`, `data/usgs_paired_magnitudes.csv`, and `docs/report/dam_provenance_audit.csv`.
- Updates `docs/report/publication.json`, `docs/report/scientific_checks.json`, `docs/index.html`, `paper/figures/fig10_hazard_curves.{pdf,png}`, `docs/report/figures/fig10_hazard_curves.png`, `paper/main.tex`, `paper/main.pdf`, `docs/report/paper.pdf`, `README.md`, `tools/README.md`, `CLAUDE.md`, and `AGENTS.md`.
