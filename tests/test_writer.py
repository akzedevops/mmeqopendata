"""Regression tests for CSV export dedup/overwrite behavior.

Guards the monthly-CSV duplicate-accumulation bug: monthly files are re-fetched
in full each run and must be overwritten, not appended.
"""
import json
import os
import stat

import pandas as pd
import pytest

import mmeq.export.writer as writer
from mmeq.export.writer import (
    load_combined_json,
    merge_combined_json,
    rebuild_combined,
    save_combined_json,
    save_to_csv,
)


def _frame(ids):
    return pd.DataFrame({
        "id": ids,
        "time_utc": ["2025-05-01 00:00:00"] * len(ids),
        "latitude": [22.0] * len(ids),
        "longitude": [96.0] * len(ids),
        "mag": [5.0] * len(ids),
    })


def test_monthly_overwrite_does_not_accumulate(tmp_path):
    path = str(tmp_path / "earthquakes_2025_05.csv")
    df = _frame(["a", "b", "c"])
    # Simulate three CI runs re-fetching the same month.
    for _ in range(3):
        save_to_csv(df, path, overwrite=True)
    out = pd.read_csv(path)
    assert len(out) == 3, "explicit overwrite remains available to maintenance callers"


def test_run_export_merges_backfills_and_retries_after_failure(tmp_path, monkeypatch):
    import mmeq.export.pipeline as pipeline

    monkeypatch.setattr(pipeline, "EXPORT_DIR", str(tmp_path))
    monkeypatch.setattr(
        pipeline,
        "generate_date_ranges",
        lambda: [(2026, 5, "2026-05-01", "2026-05-31")],
    )
    backfill = _frame(["backfill"])
    monthly_dir = tmp_path / "csv" / "monthly"
    monthly_dir.mkdir(parents=True)
    from mmeq.export.writer import save_merged_json

    save_to_csv(backfill, str(monthly_dir / "earthquakes_2026_05.csv"), overwrite=True)
    (tmp_path / "json" / "monthly").mkdir(parents=True)
    save_merged_json(backfill, str(tmp_path / "json" / "monthly" / "earthquakes_2026_05.json"))
    fresh = _frame(["fresh"])

    def fake_fetch(_from, _to):
        return fresh.copy()

    monkeypatch.setattr(pipeline, "fetch_quake_data_complete", fake_fetch)
    monkeypatch.setattr(pipeline, "validate_quake_data", lambda frame: frame)
    pipeline.run_export(workers=1)
    pipeline.run_export(workers=1)

    monthly = pd.read_csv(monthly_dir / "earthquakes_2026_05.csv")
    combined = pd.read_csv(tmp_path / "csv" / "combined" / "earthquakes_combined.csv")
    assert sorted(monthly["id"]) == ["backfill", "fresh"]
    assert sorted(combined["id"]) == ["backfill", "fresh"]
    for path in (
        tmp_path / "json" / "monthly" / "earthquakes_2026_05.json",
        tmp_path / "json" / "yearly" / "earthquakes_2026.json",
        tmp_path / "json" / "combined" / "earthquakes_combined.json",
    ):
        records = load_combined_json(str(path))
        assert sorted(record["id"] for record in records) == ["backfill", "fresh"]

    monkeypatch.setattr(
        pipeline, "fetch_quake_data_complete", lambda _from, _to: (_ for _ in ()).throw(OSError("partial fetch"))
    )
    with pytest.raises(SystemExit) as exc:
        pipeline.run_export(workers=1)
    assert exc.value.code == 1
    assert sorted(pd.read_csv(tmp_path / "csv" / "combined" / "earthquakes_combined.csv")["id"]) == [
        "backfill", "fresh"
    ]
    assert pipeline.generate_date_ranges()[0][:2] == (2026, 5)


def test_run_export_preserves_fresh_types_fields_and_stored_backfills(tmp_path, monkeypatch):
    import mmeq.export.pipeline as pipeline

    monkeypatch.setattr(pipeline, "EXPORT_DIR", str(tmp_path))
    ranges = [(2026, 5, "2026-05-01", "2026-05-31"), (2026, 6, "2026-06-01", "2026-06-30")]
    monkeypatch.setattr(pipeline, "generate_date_ranges", lambda: ranges)
    columns = [
        "latitude", "longitude", "depth", "mag", "magType", "nst", "gap", "dmin",
        "rms", "net", "id", "updated", "location", "place", "country", "continent",
        "type", "timeAdded", "timestamp", "locationInferred", "state",
        "initialPosition", "shakemapURL", "shakemapLastUpdated", "time_utc",
        "time_mmt", "state_region", "district", "township", "nearest_city",
        "place_type", "distance_km",
    ]
    fresh = pd.DataFrame(index=range(2), columns=columns)
    for column in columns:
        fresh[column] = pd.Series([None, None], dtype=object)
    fresh["id"] = ["fresh", "revised"]
    fresh["timeAdded"] = ["00123", "00124"]
    fresh["state"] = ""
    fresh["mag"] = 4.0
    fresh["time_utc"] = ["2026-05-15 00:00:00", "2026-05-20 00:00:00"]
    failed = {"2026-06-01": True}
    monkeypatch.setattr(
        pipeline,
        "fetch_quake_data_complete",
        lambda _from, _to: (_ for _ in ()).throw(OSError("partial fetch")) if failed.get(_from) else (fresh.copy(deep=True) if _from == "2026-05-01" else pd.DataFrame()),
    )
    monkeypatch.setattr(pipeline, "validate_quake_data", lambda frame: frame)
    with pytest.raises(SystemExit) as exc:
        pipeline.run_export(workers=1)
    assert exc.value.code == 1
    failed["2026-06-01"] = False
    pipeline.run_export(workers=1)

    paths = [
        tmp_path / "csv/monthly/earthquakes_2026_05.csv",
        tmp_path / "csv/yearly/earthquakes_2026.csv",
        tmp_path / "csv/combined/earthquakes_combined.csv",
    ]
    for path in paths:
        rows = pd.read_csv(path, dtype=str, keep_default_na=False)
        assert len(rows.columns) == 32
        assert rows["state"].eq("").all()
        assert rows.loc[rows["id"] == "fresh", "timeAdded"].item() == "00123"
    for kind in ("monthly/earthquakes_2026_05", "yearly/earthquakes_2026", "combined/earthquakes_combined"):
        records = load_combined_json(str(tmp_path / "json" / f"{kind}.json"))
        assert next(r for r in records if r["id"] == "fresh")["timeAdded"] == "00123"
        assert all(r["state"] == "" for r in records)

    # Store two older records through the paired stores: revised is superseded
    # by the fresh API row, while csv_only must be appended without duplication.
    monthly_json = tmp_path / "json/monthly/earthquakes_2026_05.json"
    stored = [dict(fresh.iloc[0]), dict(fresh.iloc[1])]
    stored[0]["id"] = "json_only"
    stored[0]["timeAdded"] = "00999"
    stored[1]["mag"] = 9.9
    save_combined_json(stored, str(monthly_json))
    csv_only = dict(fresh.iloc[0])
    csv_only["id"] = "csv_only"
    csv_only["timeAdded"] = "00555"
    pd.DataFrame([stored[1], csv_only]).to_csv(tmp_path / "csv/monthly/earthquakes_2026_05.csv", index=False)
    pipeline.run_export(workers=1)
    records = load_combined_json(str(tmp_path / "json/combined/earthquakes_combined.json"))
    by_id = {r["id"]: r for r in records}
    assert set(by_id) == {"fresh", "revised", "json_only", "csv_only"}
    assert by_id["revised"]["mag"] == 4.0
    assert by_id["json_only"]["timeAdded"] == "00999"
    assert by_id["csv_only"]["timeAdded"] == "00555"
    assert all(r["state"] == "" for r in records)
    assert len(pd.read_csv(paths[-1], dtype=str).columns) == 32

    # Replaying identical input is stable and keeps the typed fresh fields.
    before = (tmp_path / "json/combined/earthquakes_combined.json").read_bytes()
    pipeline.run_export(workers=1)
    after = load_combined_json(str(tmp_path / "json/combined/earthquakes_combined.json"))
    assert (tmp_path / "json/combined/earthquakes_combined.json").read_bytes() == before
    assert len(after) == 4


def test_load_month_frame_rejects_corrupt_json(tmp_path):
    from mmeq.export.pipeline import _load_month_frame

    csv_path = tmp_path / "month.csv"
    json_path = tmp_path / "month.json"
    _frame(["kept"]).to_csv(csv_path, index=False)
    json_path.write_text('{"earthquakes": [', encoding="utf-8")
    with pytest.raises(OSError, match="Could not load JSON store"):
        _load_month_frame(str(csv_path), str(json_path))
    assert json_path.read_text(encoding="utf-8") == '{"earthquakes": ['


def test_dedup_keys_on_id_and_keeps_last(tmp_path):
    path = str(tmp_path / "combined.csv")
    save_to_csv(_frame(["a", "b"]), path, dedup=True)
    # Re-fetch with a revised event "b" (same id, updated mag).
    revised = _frame(["b", "c"])
    revised.loc[revised["id"] == "b", "mag"] = 5.9
    save_to_csv(revised, path, dedup=True)
    out = pd.read_csv(path)
    assert sorted(out["id"]) == ["a", "b", "c"], "no duplicate event ids"
    assert out.loc[out["id"] == "b", "mag"].iloc[0] == 5.9, "revised event wins"


def test_merge_combined_json_dedups_on_id():
    existing = [{"id": "a", "mag": 5.0}, {"id": "b", "mag": 5.0}]
    new = [{"id": "b", "mag": 5.9}, {"id": "c", "mag": 4.0}]
    merged = merge_combined_json(existing, new)
    ids = [r["id"] for r in merged]
    assert ids == ["a", "b", "c"]
    assert next(r for r in merged if r["id"] == "b")["mag"] == 5.9


def test_rebuild_reconciles_json_to_csv_and_sorts(tmp_path):
    # Two monthly files (out of chronological order) + a stale, under-populated combined
    # JSON — the live bug. rebuild_combined must union the monthly data, dedup by id,
    # sort by time_utc, and write CSV and JSON with identical record counts.
    monthly = tmp_path / "csv" / "monthly"
    monthly.mkdir(parents=True)
    (tmp_path / "json" / "combined").mkdir(parents=True)
    (tmp_path / "csv" / "combined").mkdir(parents=True)

    pd.DataFrame({"id": ["b1", "b2"], "time_utc": ["2025-02-02 00:00:00", "2025-02-01 00:00:00"],
                  "mag": [5.0, 4.0]}).to_csv(monthly / "earthquakes_2025_02.csv", index=False)
    pd.DataFrame({"id": ["a1"], "time_utc": ["2025-01-01 00:00:00"], "mag": [3.0]}
                 ).to_csv(monthly / "earthquakes_2025_01.csv", index=False)
    # stale combined JSON with only 1 of the 3 events (mimics the 421-vs-9390 drift)
    (tmp_path / "json" / "combined" / "earthquakes_combined.json").write_text(
        json.dumps({"earthquakes": [{"id": "a1", "time_utc": "2025-01-01 00:00:00", "mag": 3.0}]}))

    n = rebuild_combined(export_dir=str(tmp_path))
    assert n == 3

    csv_df = pd.read_csv(tmp_path / "csv" / "combined" / "earthquakes_combined.csv")
    js = json.loads((tmp_path / "json" / "combined" / "earthquakes_combined.json").read_text())
    assert len(csv_df) == 3 and len(js["earthquakes"]) == 3, "JSON reconciled to CSV count"
    assert list(csv_df["time_utc"]) == sorted(csv_df["time_utc"]), "sorted chronologically"


def test_rebuild_fresh_monthly_beats_stale_combined(tmp_path):
    # Monthly files are the source of truth: a re-fetched monthly row must win over
    # a stale copy of the same event in the derived combined store. An event that
    # lives only in the combined store (no monthly source) must still survive.
    monthly = tmp_path / "csv" / "monthly"
    monthly.mkdir(parents=True)
    (tmp_path / "json" / "combined").mkdir(parents=True)
    combined_dir = tmp_path / "csv" / "combined"
    combined_dir.mkdir(parents=True)

    # Stale combined: ev1 mag=4.0, plus ev_only that exists nowhere else.
    pd.DataFrame(
        {"id": ["ev1", "ev_only"],
         "time_utc": ["2025-03-01 00:00:00", "2025-03-05 00:00:00"],
         "mag": [4.0, 2.5]}
    ).to_csv(combined_dir / "earthquakes_combined.csv", index=False)
    # Fresh monthly: ev1 re-fetched with mag=5.0.
    pd.DataFrame(
        {"id": ["ev1"], "time_utc": ["2025-03-01 00:00:00"], "mag": [5.0]}
    ).to_csv(monthly / "earthquakes_2025_03.csv", index=False)

    n = rebuild_combined(export_dir=str(tmp_path))
    assert n == 2

    csv_df = pd.read_csv(combined_dir / "earthquakes_combined.csv").set_index("id")
    assert csv_df.loc["ev1", "mag"] == 5.0, "fresh monthly row wins over stale combined"
    assert "ev_only" in csv_df.index, "combined-only event survives the rebuild"
    assert csv_df.loc["ev_only", "mag"] == 2.5


def test_atomic_write_leaves_no_tmp(tmp_path):
    # A successful write leaves the file and no leftover *.tmp.
    path = str(tmp_path / "out.csv")
    save_to_csv(_frame(["a", "b"]), path, overwrite=True)
    assert os.path.exists(path)
    assert not any(f.endswith(".tmp") for f in os.listdir(tmp_path)), "no temp file left behind"


def test_atomic_write_produces_world_readable_file(tmp_path):
    # Windows exposes only the owner read/write bits through stat; assert the
    # exact POSIX mode where it is meaningful and owner rw access on Windows.
    path = str(tmp_path / "out.csv")
    save_to_csv(_frame(["a"]), path, overwrite=True)
    expected = 0o666 if os.name == "nt" else 0o644
    assert stat.S_IMODE(os.stat(path).st_mode) == expected


def test_save_combined_json_round_trips(tmp_path):
    # The combined JSON must round-trip through the reader and use the exact
    # _dump_json envelope/formatting shared by every other JSON writer.
    path = str(tmp_path / "earthquakes_combined.json")
    records = [
        {"id": "a", "time_utc": "2025-05-01 00:00:00", "mag": 5.0, "location": "မန္တလေး"},
        {"id": "b", "time_utc": "2025-05-02 00:00:00", "mag": 4.2, "location": "Sagaing"},
    ]
    save_combined_json(records, path)

    assert load_combined_json(path) == records
    with open(path, encoding="utf-8") as f:
        content = f.read()
    expected = json.dumps({"earthquakes": records}, indent=2, ensure_ascii=False)
    assert content == expected, "must match the _dump_json formatting used elsewhere"
    assert "မန္တလေး" in content, "ensure_ascii=False must be preserved"
    assert not any(f.endswith(".tmp") for f in os.listdir(tmp_path))


def test_save_combined_json_is_atomic(tmp_path, monkeypatch):
    # A crash mid-write must leave the previous combined JSON intact: a
    # truncated file parses as [] in load_combined_json and would silently
    # erase the accumulated history on the next merge.
    path = str(tmp_path / "earthquakes_combined.json")
    save_combined_json([{"id": "a", "mag": 5.0}], path)

    def exploding_dump(payload, p):
        with open(p, "w", encoding="utf-8") as f:
            f.write('{"earthquakes": [{"id":')  # truncated garbage
        raise OSError("disk full")

    monkeypatch.setattr(writer, "_dump_json", exploding_dump)
    with pytest.raises(OSError):
        save_combined_json([{"id": "b", "mag": 6.0}], path)

    assert load_combined_json(path) == [{"id": "a", "mag": 5.0}], "history preserved"
    assert not any(f.endswith(".tmp") for f in os.listdir(tmp_path)), "temp cleaned up"


def test_save_merged_json_accumulates_across_runs(tmp_path):
    # Audit C5: the yearly JSON was overwritten with only the latest fetch
    # window (earthquakes_2025.json shipped 98 of 2,469 events). It must merge.
    from mmeq.export.writer import save_merged_json

    path = str(tmp_path / "earthquakes_2025.json")
    save_merged_json(_frame(["a", "b"]), path)
    later = _frame(["b", "c"])
    later.loc[later["id"] == "b", "mag"] = 5.9
    save_merged_json(later, path)

    records = load_combined_json(path)
    ids = [r["id"] for r in records]
    assert ids == ["a", "b", "c"], "earlier-window events must survive later runs"
    assert next(r for r in records if r["id"] == "b")["mag"] == 5.9, "revision wins"


def test_rebuild_regenerates_yearly_from_monthlies(tmp_path):
    # Audit M1: yearly artifacts sat outside every reconciliation path, so a
    # backfilled month-end event never reached the published yearly files.
    for sub in ("csv/monthly", "csv/yearly", "csv/combined", "json/yearly", "json/combined"):
        (tmp_path / sub).mkdir(parents=True)

    m1 = _frame(["a", "b"])
    m2 = _frame(["late"])  # the backfilled straggler month
    m2["time_utc"] = "2025-08-31 23:59:00"
    m1.to_csv(tmp_path / "csv/monthly/earthquakes_2025_05.csv", index=False)
    m2.to_csv(tmp_path / "csv/monthly/earthquakes_2025_08.csv", index=False)

    # Stale shipped yearly: missing "late", holding a yearly-only event.
    stale = _frame(["a", "b", "yearly_only"])
    stale.to_csv(tmp_path / "csv/yearly/earthquakes_2025.csv", index=False)

    rebuild_combined(export_dir=str(tmp_path))

    ycsv = pd.read_csv(tmp_path / "csv/yearly/earthquakes_2025.csv")
    assert sorted(ycsv["id"]) == ["a", "b", "late", "yearly_only"]
    yjson = load_combined_json(str(tmp_path / "json/yearly/earthquakes_2025.json"))
    assert sorted(r["id"] for r in yjson) == ["a", "b", "late", "yearly_only"]
    assert ycsv["time_utc"].is_monotonic_increasing


def test_legacy_missing_text_does_not_coerce_place_names(tmp_path):
    from mmeq.export.pipeline import _load_month_frame

    path = tmp_path / "month.json"
    csv_path = tmp_path / "month.csv"
    frame = _frame(["a", "b", "c"])
    frame["state_region"] = [float("nan"), "Kayah", "Shan"]
    frame["timeAdded"] = [float("nan"), "0042", "0055"]
    frame.to_csv(csv_path, index=False)
    save_combined_json(frame.iloc[:2].to_dict("records"), path)
    loaded = _load_month_frame(csv_path, path).set_index("id")
    assert loaded.loc["b", "state_region"] == "Kayah"
    assert loaded.loc["c", "state_region"] == "Shan"
    assert loaded.loc["c", "timeAdded"] == "0055"


def test_yearly_merge_cannot_erase_damaged_history(tmp_path):
    path = tmp_path / "year.json"
    path.write_text('{"earthquakes": [')
    with pytest.raises(OSError, match="Could not load JSON store"):
        writer.save_merged_json(_frame(["new"]), path)
    assert path.read_text() == '{"earthquakes": ['
