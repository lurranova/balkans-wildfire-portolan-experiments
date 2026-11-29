#!/usr/bin/env python3
"""
LurraNova - Balkans Wildfire Portolan Experiments
Module: 01_sync_firms.py
Extracts regional fire detections via Cloud-Native GeoParquet HTTP Range Requests.
Supports both NRT current-year sync (detections + live) and full 2000-2025 backfill.
"""

import argparse
import os
import time
import urllib.request
import duckdb
import yaml

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "bounds.yaml")
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")
PROCESSED_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "processed")


def load_config():
    with open(CONFIG_PATH, "r") as f:
        return yaml.safe_load(f)


def url_exists(url: str, retries: int = 3) -> bool:
    for attempt in range(1, retries + 1):
        req = urllib.request.Request(
            url,
            method="HEAD",
            headers={"User-Agent": "LurraNova-Portolan-Sync/1.0"}
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return resp.status == 200
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return False
            print(f"[!] HEAD {url} returned HTTP {e.code} (attempt {attempt}/{retries})")
        except Exception as e:
            print(f"[!] HEAD {url} error: {e} (attempt {attempt}/{retries})")
        time.sleep(2 * attempt)
    return False


def sync_year(con, year: int, bbox: dict, region_name: str, force: bool = False) -> str:
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    output_path = os.path.join(OUTPUT_DIR, f"firms_{region_name}_{year}_raw.parquet")

    if os.path.exists(output_path) and not force:
        print(f"[=] Year {year} already cached locally: {output_path} (use --force to refresh)")
        return output_path

    base_url = f"https://data.source.coop/portolan-mirrors/firms-catalog/detections/year={year}"
    main_url = f"{base_url}/detections.parquet"
    live_url = f"{base_url}/live.parquet"

    urls = []
    if url_exists(main_url):
        urls.append(main_url)
    if url_exists(live_url):
        urls.append(live_url)

    if not urls:
        print(f"[!] No Parquet files found for year {year} at {base_url}")
        return ""

    xmin, ymin = bbox["xmin"], bbox["ymin"]
    xmax, ymax = bbox["xmax"], bbox["ymax"]

    source_expr = f"read_parquet({urls})" if len(urls) > 1 else f"'{urls[0]}'"

    # Deduplicate on (acq_datetime, sensor, lon, lat) in case live.parquet overlaps during compaction
    query = f"""
        COPY (
            SELECT DISTINCT ON (acq_datetime, sensor, ROUND(ST_X(geometry), 5), ROUND(ST_Y(geometry), 5))
                acq_datetime,
                acq_date,
                YEAR(acq_date)::INTEGER AS acq_year,
                MONTH(acq_date)::INTEGER AS acq_month,
                sensor,
                satellite,
                instrument,
                confidence,
                confidence_pct,
                frp,
                daynight,
                type,
                ROUND(ST_X(geometry), 5) AS lon,
                ROUND(ST_Y(geometry), 5) AS lat,
                geometry
            FROM {source_expr}
            WHERE ST_Intersects(
                geometry,
                ST_MakeEnvelope({xmin}, {ymin}, {xmax}, {ymax})
            )
            ORDER BY acq_datetime
        ) TO '{output_path}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """

    print(f"[*] Querying Source Cooperative for year {year} ({len(urls)} file(s))...")
    t0 = time.time()
    con.sql(query)
    elapsed = time.time() - t0

    count_res = con.sql(f"SELECT COUNT(*) FROM '{output_path}'").fetchall()[0][0]
    print(f"[+] Year {year}: {count_res:,} detections extracted in {elapsed:.2f}s")
    return output_path


def consolidate_all_years(con, region_name: str):
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    glob_pattern = os.path.join(OUTPUT_DIR, f"firms_{region_name}_*_raw.parquet")
    merged_path = os.path.join(PROCESSED_DIR, f"firms_{region_name}_2000_2026_merged.parquet")

    con.sql(f"""
        COPY (
            SELECT *
            FROM read_parquet('{glob_pattern}')
            ORDER BY acq_datetime
        ) TO '{merged_path}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)
    total = con.sql(f"SELECT COUNT(*) FROM '{merged_path}'").fetchall()[0][0]
    size_mb = os.path.getsize(merged_path) / (1024 * 1024)
    print(f"\n[✓] Consolidated archive saved: {merged_path}")
    print(f"    Total rows: {total:,} | File size: {size_mb:.2f} MB")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Sync NASA FIRMS data from Portolan Catalog")
    parser.add_argument("--region", default="montenegro", help="Region key in config/bounds.yaml")
    parser.add_argument("--start-year", type=int, default=2000, help="Start year for backfill")
    parser.add_argument("--end-year", type=int, default=2026, help="End year")
    parser.add_argument("--current-only", action="store_true", help="Only sync current_year from config")
    parser.add_argument("--force", action="store_true", help="Force re-download existing years")
    args = parser.parse_args()

    cfg = load_config()
    region_cfg = cfg["regions"][args.region]
    bbox = region_cfg["bbox"]
    current_year = cfg["source"]["current_year"]

    con = duckdb.connect()
    con.sql("INSTALL spatial; LOAD spatial;")
    con.sql("INSTALL httpfs; LOAD httpfs;")

    if args.current_only:
        sync_year(con, current_year, bbox, args.region, force=True)
    else:
        for y in range(args.start_year, args.end_year + 1):
            # Always force-refresh current year; cache completed historical years
            sync_year(con, y, bbox, args.region, force=(args.force or y == current_year))
        consolidate_all_years(con, args.region)
