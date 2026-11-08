#!/usr/bin/env python3
"""
LurraNova - Balkans Wildfire Portolan Experiments
Module: 01_sync_firms.py
Extracts regional fire detections via Cloud-Native GeoParquet HTTP Range Requests.
"""

import os
import sys
import time
import duckdb
import yaml

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "bounds.yaml")
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")


def load_config():
    with open(CONFIG_PATH, "r") as f:
        return yaml.safe_load(f)


def sync_year(year: int, bbox: dict, output_path: str):
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    con = duckdb.connect()
    con.sql("INSTALL spatial; LOAD spatial;")
    con.sql("INSTALL httpfs; LOAD httpfs;")

    remote_url = f"https://data.source.coop/portolan-mirrors/firms-catalog/detections/year={year}/detections.parquet"

    xmin, ymin = bbox["xmin"], bbox["ymin"]
    xmax, ymax = bbox["xmax"], bbox["ymax"]

    query = f"""
        COPY (
            SELECT 
                acq_datetime,
                acq_date,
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
            FROM '{remote_url}'
            WHERE ST_Intersects(
                geometry, 
                ST_MakeEnvelope({xmin}, {ymin}, {xmax}, {ymax})
            )
        ) TO '{output_path}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """

    print(f"[*] Querying Source Cooperative for year {year}...")
    t0 = time.time()
    con.sql(query)
    elapsed = time.time() - t0

    count_res = con.sql(f"SELECT COUNT(*) FROM '{output_path}'").fetchall()[0][0]
    print(f"[+] Download complete: {count_res:,} detections extracted in {elapsed:.2f}s")
    print(f"[+] Output saved to: {output_path}")


if __name__ == "__main__":
    cfg = load_config()
    current_year = cfg["source"]["current_year"]
    mne_bbox = cfg["regions"]["montenegro"]["bbox"]

    target_parquet = os.path.join(OUTPUT_DIR, f"firms_mne_{current_year}_raw.parquet")
    sync_year(current_year, mne_bbox, target_parquet)
