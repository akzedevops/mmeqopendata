# mmeq-export (Go)

Production Go implementation of the earthquake **fetch → validate → dedup → export**
pipeline — a single stdlib-only static binary that runs the daily CI export cron in place
of `python dataexport.py`.

**Scope:** this binary produces the CSV/JSON artifacts; the scientific analysis, figures,
dashboard, and paper stay in Python and consume those artifacts. The CSV/JSON tree is the
contract boundary. See [`../specs/002-go-export-rewrite.md`](../specs/002-go-export-rewrite.md),
[`../specs/004-v2-export-migration.md`](../specs/004-v2-export-migration.md), and
[`../specs/014-catalog-integrity.md`](../specs/014-catalog-integrity.md)
(with [`../specs/001-data-fetch-upgrade.md`](../specs/001-data-fetch-upgrade.md) as the
earlier Python reference).

**Status:** live in production. `.github/workflows/daily_data_fetch.yml` builds and runs
`mmeq-export` daily against `/api/v2/export` (`--route export`, the default), preserving
the full-fidelity 32-column raw records. Parity with the Python exporter is verified
nightly by `.github/workflows/shadow_go_export.yml` using `tools/diff_exports.py`.

## Layout

```
cmd/mmeq-export/      # CLI entry (stdlib flag parser; export subcommand)
internal/api/         # retrying HTTP client (/api/v2/export, /api/v1, /api/v2)
internal/catalog/     # validate, dedup, date-range, atomic CSV/JSON writer (+ testdata/)
internal/config/      # MMEQ_* env config (mirrors src/mmeq/config.py)
internal/export/      # concurrent export orchestration + calendar-month stepping (spec 014)
internal/geocoder/    # offline ADM1–3 polygons + nearest OSM place (+ testdata/)
```

## Verify & build

```bash
cd go
go vet ./... && go test -race ./...
go build ./cmd/mmeq-export
```

Run an export locally:

```bash
./mmeq-export export --data-dir ../data --export-dir ../quake_exports
```

Supported flags: `--export-dir` (`MMEQ_EXPORT_DIR`), `--data-dir` (`MMEQ_DATA_DIR`),
`--workers` (`MMEQ_MAX_WORKERS`), and `--route export|v1|v2` (`MMEQ_FETCH_ROUTE`, default
`export`). The API host comes from `MMEQ_API_V2_URL` (default `https://mmeq.akze.net`).

## Operations & parity

- **Daily production cron:** `.github/workflows/daily_data_fetch.yml` builds `./cmd/mmeq-export`
  and runs `mmeq-export export --data-dir data`, then dispatches `report_and_pages.yml` when
  `quake_exports/` changes.
- **Nightly parity check:** `.github/workflows/shadow_go_export.yml` runs both Python
  `mmeq export` and Go `mmeq-export` and diffs their output trees via
  `python tools/diff_exports.py --tolerance 1e-9`.
- **Golden parity tests:** `internal/catalog/testdata/` and `internal/geocoder/testdata/`
  pin byte-parity behavior with Python; keep `go vet ./... && go test -race ./...` green when
  editing `go/`.
