"""Fetch monthly windows in parallel and commit aggregate progress in date order."""
import logging
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd

from mmeq.config import EXPORT_DIR
from mmeq.export.fetcher import fetch_quake_data_complete, generate_date_ranges
from mmeq.export.writer import (
    validate_quake_data,
    save_to_csv,
    save_merged_json,
    load_combined_json,
    merge_combined_json,
    save_combined_json,
)


def _load_month_frame(csv_path: str, json_path: str) -> pd.DataFrame:
    """Load stored monthly records, preferring JSON when an ID is in both."""
    json_frame = pd.DataFrame(load_combined_json(json_path, strict=True))
    if not os.path.exists(csv_path):
        return json_frame
    # Legacy JSON contains bare NaN in text fields such as state_region.
    # Inferring a numeric column from any float would coerce place names
    # and destroy zero-padded codes. Parse only the named measurements.
    csv_frame = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    numeric = {"latitude", "longitude", "depth", "mag", "distance_km"}
    for column in numeric.intersection(csv_frame.columns):
        csv_frame[column] = pd.to_numeric(csv_frame[column], errors="raise")
    if json_frame.empty:
        return csv_frame
    if "id" not in json_frame or "id" not in csv_frame:
        raise ValueError(f"Monthly stores for {csv_path} must have id columns")
    return _merge_month_frame(json_frame, csv_frame)


def _month_record_keys(frame: pd.DataFrame) -> pd.Series:
    """Match by ID, with the established time/coordinate key for legacy rows."""
    return pd.Series([
        ("id", row.get("id")) if pd.notna(row.get("id")) and row.get("id") != ""
        else ("event", row.get("time_utc"), row.get("latitude"), row.get("longitude"))
        for _, row in frame.iterrows()
    ], index=frame.index, dtype=object)


def _merge_month_frame(fresh: pd.DataFrame, stored: pd.DataFrame) -> pd.DataFrame:
    """Keep fresh typed rows; append only stored rows absent from the fresh batch."""
    if stored.empty:
        return fresh
    if fresh.empty:
        return stored.copy()
    fresh_ids = set(_month_record_keys(fresh))
    older = stored.loc[~_month_record_keys(stored).isin(fresh_ids)]
    if older.empty:
        return fresh
    # Union all columns, including fields whose fresh values are all empty.
    return pd.concat([fresh, older], ignore_index=True)


def run_export(workers: int) -> None:
    date_ranges = generate_date_ranges()
    logging.info(f"Processing {len(date_ranges)} months of earthquake data...")

    if not date_ranges:
        logging.info("No new data to process.")
        return

    all_frames = []
    yearly_frames = {}

    def process_month(year, month, from_date, to_date):
        df_raw = fetch_quake_data_complete(from_date, to_date)
        df_valid = validate_quake_data(df_raw)
        return year, month, df_valid

    monthly_frames = {}
    failed_months = set()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(process_month, y, m, fd, td): (y, m)
            for y, m, fd, td in date_ranges
        }
        for future in as_completed(futures):
            try:
                year, month, df_valid = future.result()
            except Exception as exc:
                y, m = futures[future]
                failed_months.add((y, m))
                logging.error(f"Failed to process {y}-{m:02d}: {exc}")
                continue

            monthly_csv = os.path.join(
                EXPORT_DIR, "csv/monthly", f"earthquakes_{year}_{month:02d}.csv"
            )
            monthly_json = os.path.join(
                EXPORT_DIR, "json/monthly", f"earthquakes_{year}_{month:02d}.json"
            )
            # Never round-trip fresh typed rows through CSV. Only older IDs are
            # appended, so a stored revision cannot overwrite this API response.
            try:
                month_frame = _merge_month_frame(
                    df_valid, _load_month_frame(monthly_csv, monthly_json)
                )
                if not df_valid.empty:
                    save_to_csv(month_frame, monthly_csv, dedup=True)
                    save_merged_json(month_frame, monthly_json)
            except Exception as exc:
                failed_months.add((year, month))
                logging.error("Failed to retain monthly data for %d-%02d: %s", year, month, exc)
                continue
            monthly_frames[(year, month)] = month_frame
            logging.info(f"Updated {year}-{month:02d}: {len(df_valid)} records")

    has_error = bool(failed_months)
    # Aggregate only the contiguous successful prefix. Later monthly responses
    # may still be merged above, but cannot advance the combined cursor past a
    # failed month that must be retried on the next run.
    for year, month, _from_date, _to_date in date_ranges:
        if (year, month) in failed_months:
            break
        month_frame = monthly_frames[(year, month)]
        if not month_frame.empty:
            yearly_frames.setdefault(year, []).append(month_frame)
            all_frames.append(month_frame)

    if not all_frames:
        logging.info("No new data to process.")
        if has_error:
            sys.exit(1)
        return

    logging.info("Saving yearly and combined files...")
    for year, frames in yearly_frames.items():
        ydf = pd.concat(frames, ignore_index=True)
        save_to_csv(
            ydf,
            os.path.join(EXPORT_DIR, "csv/yearly", f"earthquakes_{year}.csv"),
            dedup=True,
        )
        # Merge (not overwrite): a run only fetches recent windows, and the
        # yearly JSON must accumulate the whole year like the yearly CSV does.
        save_merged_json(
            ydf,
            os.path.join(EXPORT_DIR, "json/yearly", f"earthquakes_{year}.json"),
        )

    combined_df = pd.concat(all_frames, ignore_index=True)
    combined_csv = os.path.join(EXPORT_DIR, "csv/combined/earthquakes_combined.csv")
    combined_json = os.path.join(EXPORT_DIR, "json/combined/earthquakes_combined.json")

    save_to_csv(combined_df, combined_csv, dedup=True)

    existing_records = load_combined_json(combined_json, strict=True)
    new_records = combined_df.to_dict(orient="records")
    merged = merge_combined_json(existing_records, new_records)
    save_combined_json(merged, combined_json)

    if has_error:
        sys.exit(1)
    logging.info("All done! Earthquake data is up to date!")
