# CLAUDE.md

Guidance for Claude Code when working in this repository.

## What this is

**Myanmar Earthquake Open Data** (`mmeq-opendata`, v2.1.0) — a Python toolkit that
fetches, validates, analyzes, and visualizes earthquake data for Myanmar (1950–present)
from the [Myanmar Earthquake API](https://mmeq.akze.net), plus a seismic-risk study of
254 Myanmar dams. Outputs auto-deploy to GitHub Pages. The combined catalog is a
**multi-network union** (~62% Thai-network ids, ~22% USGS, plus India/EMSC), USGS-
backfilled for M≥4 completeness through November 2026 (`specs/008-backfill-manifest.csv`
and `specs/019-backfill-manifest.csv`).

It is a **scientific data pipeline**, not a web app. Correctness of the seismology and
ground-motion math matters more than anything else — see "Domain correctness" below.

## Layout

```
src/mmeq/                 # ← canonical v2 package (edit code here)
├── cli.py                # argparse entry point: export | analyze | visualize | report |
│                         #   publish | audit
├── config.py             # all constants + env-var overrides (MMEQ_*)
├── publication.py        # sync publication manifests/tables + local link checks
├── export/               # fetcher.py (API + date ranges), writer.py (CSV/JSON, validate,
│                         #   dedup), pipeline.py (run_export orchestration)
├── analysis/             # seismology (incl. Weichert 1980 & paired Mw diagnostics),
│                         #   dam_risk (AS08/AB03 GMPE, opt-in Sagaing fault PSHA, Vs30),
│                         #   dam_provenance (MIMU 2025 spatial & citation audit),
│                         #   clustering, aftershock, coulomb, okada, fragility,
│                         #   finite_fault, gem_faults, integrity, osm_exposure,
│                         #   population, shakemap_validation, temporal, geocoder
└── visualization/        # map (Folium compact canvas + lazy OSM overlay), map_controls,
                          #   dashboard (Plotly), cross_section (3D), animated_map,
                          #   report (PDF), assets.py + vendor/ (self-hosted JS/CSS —
                          #   see tools/fetch_vendor.py + vendor_lock.json)

go/                       # Go export pipeline ONLY (specs/002+004+014), live in daily CI:
                          #   cmd/mmeq-export + internal/{api,catalog,config,export,geocoder};
                          #   golden-file tested for byte-parity with Python — run
                          #   `cd go && go vet ./... && go test -race ./...` when touching it
tests/                    # pytest suite covering validation, dateranges, writer/fetcher,
                          #   seismology, weichert/paired magnitudes, geocoder, population,
                          #   temporal, report, gem_faults, dam-risk scoring, ab03/PSHA,
                          #   hybrid fault PSHA, dam provenance, okada/coulomb, map XSS +
                          #   perf/layers, vendored assets, publication, and integrity
tools/                    # see tools/README.md — diff_exports.py (Python-vs-Go tree diff),
                          #   backfill.py, backfill_usgs.py (USGS gap/completeness fill),
                          #   build_dam_provenance.py, build_paired_magnitudes.py,
                          #   build_figure_data.py, check_map_filters.cjs (Playwright),
                          #   fetch_vendor.py (+ vendor_lock.json)
data/                     # input datasets: admin boundaries, shakemap, osm, gem_faults,
                          #   finite_fault (complete_inversion.fsp), dams (MIMU 2025 + audit),
                          #   usgs_paired_magnitudes.csv
quake_exports/            # generated earthquake CSV/JSON (csv|json × monthly|yearly|combined)
docs/                     # GitHub Pages site, scientific-integrity.md, generated report/
paper/                    # LaTeX write-up (main.tex) + generated/ + figures/ (14 figs, PDF+PNG)
.github/workflows/        # daily_data_fetch.yml, report_and_pages.yml, tests.yml (+ browser-ui),
                          #   shadow_go_export.yml (nightly Python-vs-Go parity diff)
```

The upstream API service lives in a separate PRIVATE repo (`akzedevops/mmeq-api`,
checked out at `~/mmeq-api`); its interactive docs are at https://mmeq.akze.net/docs.
The export pipeline fetches `/api/v2/export` (full-fidelity raw records — see
`specs/004`); the typed `/api/v2/earthquakes` route deliberately drops legacy columns
and CANNOT reproduce the published 32-column artifact.

### Live root scripts

The old monolithic analysis scripts (`advanalysis.py`, `adv2analysis.py`, `visualizer.py`)
were removed — `src/mmeq/` supersedes them (see git history if needed). One root script
remains live (`dataexport.py` was retired at the spec-002 cutover — the daily CI
now runs the Go `mmeq-export` binary; `mmeq export` remains for local use):

- `generate_figures.py` — generates the 14 paper figures; it **imports `src.mmeq`** and
  is the canonical figure generator (`python generate_figures.py`).

When adding features, put them in `src/mmeq/` and wire them through `cli.py`.

## Commands

```bash
pip install -e ".[dev]"             # setup (Python 3.9+); includes pytest + ruff
ruff check .                        # lint — must be clean (enforced in CI)
pytest tests/ -v                    # run the test suite — do this before/after any change
(cd go && go vet ./... && go test -race ./...)  # Go exporter suite — mandatory for go/
python tools/fetch_vendor.py --verify           # verify pinned vendored JS/CSS assets
mmeq export                         # fetch & export earthquake data (network)
mmeq export --rebuild               # reconcile combined CSV+JSON from monthly files
mmeq analyze --type all             # analyses only
mmeq visualize --min-mag 3.0        # interactive Folium map (canvas + lazy OSM)
mmeq report --output ./report       # full pipeline: all analyses + all outputs
mmeq audit --report docs/report     # write retrospective scientific_checks.json
mmeq publish                        # sync publication.json, paper tables, README numbers
mmeq publish --check-links          # validate local site links without regenerating
python generate_figures.py          # regenerate paper figures
```

The **daily CI runs the Go exporter** (`go/cmd/mmeq-export`, `/api/v2/export` route);
the Python `mmeq export` remains for local use and fetches the same paginated
`/api/v2/export` route when `MMEQ_API_V2_URL` is set (legacy v1 fallback keeps the
500-record-cap bisection). Writes are atomic in both implementations. `mmeq report` has
`--no-*` flags for every stage (`--no-pdf`, `--no-dams`, `--no-coulomb`,
`--no-montecarlo`, …) — use them to run a single stage fast.

**CI gates on tests:** `report_and_pages.yml`'s deploy `needs:` a `test` job (ruff,
pytest, vendor verification), and `tests.yml` runs on every PR/push (adding
`mmeq publish --check-links` and headless Playwright `browser-ui` checks on maps and
the Dam Screening Explorer) — keep both green or the dashboard won't deploy.
**Spec status:** `001`–`004`, `006`–`019` Done; `020` In progress (until merge); `005`
(artifact column-trim) **Rejected** (keep all 32 columns). The December 2026 scientific
integrity audit is documented in [`docs/scientific-integrity.md`](docs/scientific-integrity.md)
(`specs/013`–`018`). See `specs/README.md`.

## Conventions

- Config lives in `src/mmeq/config.py`; everything is overridable via `MMEQ_*` env vars.
  Add new tunables there, not as literals scattered in modules.
- Logging via the stdlib `logging` module (`-v` for DEBUG). No `print` for diagnostics;
  `print` is only for user-facing CLI summaries.
- Optional/heavy deps (`geopandas`, `contextily`) and network stages are wrapped in
  `try/except` so the pipeline degrades gracefully — preserve that pattern.
- Data flows as pandas DataFrames with stable column names: `time_utc`, `mag`, `depth`,
  `lat`/`latitude`, `lon`/`longitude`, `location`. Validation/dedup happens in
  `export/writer.py`.
- The published `quake_exports` artifact is a **research dataset** — keep all 32
  columns; do NOT trim it (spec 005 was rejected for this reason). Its CSV headers
  are per-file and not all in the same order (a known quirk): **parse by column name,
  never by position.**
- The catalog is a **multi-network union** — the same physical earthquake can appear
  under a `us`/`th_`/`in_`/`ems` id with epicenters differing by tens of km. When
  reconciling against another catalog (e.g. USGS), dedup **spatio-temporally** (same
  event if within ~35 s AND ~250 km), never by id alone — id-only comparison massively
  over-counts "missing" events. `tools/backfill_usgs.py` implements this (`specs/008`
  and `specs/019` manifests cover `M ≥ 4` completeness through November 2026).

## Domain correctness (read before touching analysis/)

This code makes scientific claims that are published in `paper/` and on the live
dashboard. Bugs here are silent and serious. See `CHANGELOG.md` and
[`docs/scientific-integrity.md`](docs/scientific-integrity.md). Therefore:

- **Depth-stratified PSHA** (`analysis/dam_risk.py`): Cornell-McGuire integration uses
  Abrahamson & Silva (2008) NGA-West1 (`AS08`) with **rupture distance** for shallow
  crustal events (`depth < 50 km`) and Atkinson & Boore (2003) global in-slab (`AB03`)
  with **3D slant distance** for deep intraslab events (`depth >= 50 km`). Do not revert
  to epicentral distance or a single shallow GMPE.
- **3D Okada (1992) Coulomb model** (`analysis/okada.py`, `analysis/coulomb.py`,
  `analysis/finite_fault.py`): resolves the 530-patch variable-slip USGS FSP inversion
  (`data/finite_fault/complete_inversion.fsp`) at `7.5 km` receiver depth; the legacy
  point-source model is retained only for comparison.
- **Vs30** is a Wald & Allen (2007) slope proxy. Cite the source for any new
  ground-motion/site term.
- **Interactive maps** (`visualization/map.py`) use compact JSON arrays on Leaflet canvas
  plus lazy-loaded OSM building overlays on first `overlayadd` to keep the HTML small,
  while preserving year filtering and `_esc()` XSS escaping.
- Geographic distances must apply `cos(lat)` correction or be done in projected UTM
  (Zone 47N / EPSG:32647); DBSCAN clustering runs in UTM so distances are metric.
- The README tables (event counts, b-value, dam risk grades, PGA ranges) are derived
  numbers — if your change alters them, update README.md, the paper, and figures together
  (run `mmeq publish`).
- When in doubt about a library API (geopandas, scipy, scikit-learn, folium, plotly),
  fetch current docs via Context7 rather than relying on memory.

## Verifying changes

1. `ruff check .`, `pytest tests/ -v`, `python tools/fetch_vendor.py --verify`, and
   `mmeq publish --check-links` must stay green; add tests for new analysis functions.
2. Run the affected stage in isolation (e.g. `mmeq report --no-pdf --no-animated …`)
   and sanity-check the printed summary numbers against expected ranges.
3. CI (`report_and_pages.yml`) runs `test` → `build` (regenerates figures + paper) →
   `deploy` on push to `master` touching `quake_exports/**`, `src/mmeq/**`, `data/**`,
   `generate_figures.py`, `tools/**`, `paper/**`, `docs/index.html`, or `pyproject.toml`.
   The `test` gate must pass before anything ships — but a logically-wrong analysis
   change that still passes tests will deploy, so be careful on `master`.

## Spec-driven workflow

Non-trivial features are developed spec-first. See `specs/README.md`. Start a feature with
the `/spec` command, which drafts a spec under `specs/`, then implements → tests → reviews
in a loop until acceptance criteria pass. Every merged change of substance has a spec
(`001`–`019`, with `005` rejected and `019` in progress until merge) — read the relevant
one before touching that subsystem.

## For contributors (human or agent)

- **[`CONTRIBUTING.md`](CONTRIBUTING.md)** — setup, dev loop, PR/CI flow, domain-correctness
  rules, and the full "before you open a PR" checklist. Read it first.
- **[`tools/README.md`](tools/README.md)** — what every script in `tools/` does and when to
  run it (backfill, vendor pinning, Python-vs-Go diff, figure data).
- **[`docs/scientific-integrity.md`](docs/scientific-integrity.md)** — December 2026
  scientific integrity audit (`specs/013`–`018`).
- **[`AGENTS.md`](AGENTS.md)** — the same guidance for non-Claude coding agents (points here).
