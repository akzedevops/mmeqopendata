# AGENTS.md

Guidance for AI coding agents working in this repository (any agent, not just
Claude). This is the emerging cross-tool convention; the authoritative,
detailed instructions live in **[`CLAUDE.md`](CLAUDE.md)** — read it first.

## The short version

This is a **scientific data pipeline**, not a web app. It fetches, validates,
and analyzes Myanmar earthquake data and publishes a seismic-risk study of 254
dams to a paper + live dashboard. **Correctness of the seismology/ground-motion
math is the top priority** — bugs here are silent and end up in published claims.

## Before you change anything

1. Read [`CLAUDE.md`](CLAUDE.md) (layout, domain-correctness rules, conventions),
   [`CONTRIBUTING.md`](CONTRIBUTING.md) (dev loop, PR/CI flow), and
   [`docs/scientific-integrity.md`](docs/scientific-integrity.md) (December 2026 audit,
   specs `013`–`018`).
2. Non-trivial work is **spec-first**: write `specs/NNN-slug.md` before code and
   read the existing specs (`001`–`019`; `005` rejected, `019` in progress until merge)
   for the subsystem you're touching.

## Hard rules (most-violated first)

- **Edit `src/mmeq/`**, wire through `cli.py` (`export | analyze | visualize | report |
  publish | audit`). The Go code in `go/` is the live export-only byte-parity binary —
  only touch it for export/fetch/write changes, and keep
  `go vet ./... && go test -race ./...` green.
- **Keep `ruff check .`, `pytest tests/ -v`, `python tools/fetch_vendor.py --verify`, and
  `mmeq publish --check-links` green.** Add tests for new analysis functions. "Tests pass"
  ≠ "science correct" — run the affected stage (`mmeq audit`, `mmeq report`) and
  sanity-check the numbers.
- **Preserve the upgraded physics:** PSHA is depth-stratified (`AS08` crustal `< 50 km`
  + `AB03` global in-slab `>= 50 km` with 3D slant distance), and Coulomb stress uses
  the 3D Okada (1992) 530-patch variable-slip USGS FSP model at `7.5 km` receiver depth
  (legacy point-source retained for comparison).
- **Derived numbers move together:** an event-count / b-value / dam-grade / PGA
  change means running `mmeq publish` and updating `README.md`, `paper/main.tex`, and
  the figures in the *same* change.
- **The `quake_exports/` catalog is a research dataset:** keep all 32 columns
  (don't trim — spec 005 rejected), parse CSVs by column *name* not position, and
  dedup against other catalogs **spatio-temporally** (multi-network union — id
  alone massively over-counts; see `tools/backfill_usgs.py` and the `specs/008` +
  `specs/019` manifests through November 2026).
- **Branch + PR**, never push to `master`. CI (ruff, pytest, vendor/link checks,
  `go test`, CodeQL, automated review) gates every PR, and merging to `master`
  auto-deploys the public dashboard.
- Config goes in `src/mmeq/config.py` (`MMEQ_*` env overrides). Logging via
  stdlib `logging`; `print` only for user-facing CLI summaries. Wrap heavy/optional
  deps and network calls in `try/except`.

## Tools

See [`tools/README.md`](tools/README.md) for the maintenance scripts (USGS
backfill, vendor pinning, Python-vs-Go export diff, figure data).
