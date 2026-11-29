#!/usr/bin/env python3
"""
LurraNova - Balkans Wildfire Portolan Experiments
Module: 02_build_web_artifacts.py
Generates static Cloud-Native web artifacts from the consolidated 2000-2026 GeoParquet:
  1. timeline_stats.json (exact monthly/yearly metrics for timeline & YoY charts)
  2. firms_mne_alltime.pmtiles (vector tiles with year/month/frp properties)
"""

import json
import os
import subprocess
import time
import duckdb

PROCESSED_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "processed")
DEFAULT_INPUT = os.path.join(PROCESSED_DIR, "firms_montenegro_2000_2026_merged.parquet")


def build_timeline_stats(con, input_parquet: str, output_json: str):
    print("[*] Computing exact monthly & yearly timeline statistics...")
    t0 = time.time()

    monthly_rows = con.sql(f"""
        SELECT 
            acq_year,
            acq_month,
            COUNT(*)::INTEGER AS detections,
            ROUND(SUM(COALESCE(frp, 0)), 2) AS total_frp,
            ROUND(MAX(COALESCE(frp, 0)), 2) AS max_frp,
            COUNT(*) FILTER (WHERE sensor LIKE 'MODIS%')::INTEGER AS modis_count,
            COUNT(*) FILTER (WHERE sensor LIKE 'VIIRS%')::INTEGER AS viirs_count
        FROM '{input_parquet}'
        GROUP BY acq_year, acq_month
        ORDER BY acq_year, acq_month
    """).fetchall()

    yearly_rows = con.sql(f"""
        SELECT 
            acq_year,
            COUNT(*)::INTEGER AS detections,
            ROUND(SUM(COALESCE(frp, 0)), 2) AS total_frp,
            ROUND(AVG(COALESCE(frp, 0)), 2) AS avg_frp,
            ROUND(MAX(COALESCE(frp, 0)), 2) AS max_frp,
            COUNT(DISTINCT acq_date)::INTEGER AS active_days
        FROM '{input_parquet}'
        GROUP BY acq_year
        ORDER BY acq_year
    """).fetchall()

    payload = {
        "region": "montenegro",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "years_summary": [
            {
                "year": r[0],
                "detections": r[1],
                "total_frp": r[2],
                "avg_frp": r[3],
                "max_frp": r[4],
                "active_days": r[5],
            }
            for r in yearly_rows
        ],
        "monthly": [
            {
                "year": r[0],
                "month": r[1],
                "ym": f"{r[0]}-{r[1]:02d}",
                "detections": r[2],
                "total_frp": r[3],
                "max_frp": r[4],
                "modis": r[5],
                "viirs": r[6],
            }
            for r in monthly_rows
        ],
    }

    with open(output_json, "w") as f:
        json.dump(payload, f, separators=(",", ":"))

    size_kb = os.path.getsize(output_json) / 1024
    print(f"[+] Saved {output_json} ({size_kb:.2f} KB) in {time.time() - t0:.2f}s")


def build_alltime_pmtiles(con, input_parquet: str, output_pmtiles: str):
    tmp_geojson = os.path.join(PROCESSED_DIR, "tmp_alltime_stream.geojson")

    print("[*] Exporting 2000-2026 points to GeoJSONSeq via DuckDB...")
    t0 = time.time()
    con.sql("SET geometry_always_xy = true;")
    con.sql(f"""
        COPY (
            SELECT 
                acq_year,
                acq_month,
                CAST(acq_date AS VARCHAR) AS acq_date,
                CAST(acq_datetime AS VARCHAR) AS acq_datetime,
                sensor,
                ROUND(COALESCE(frp, 0), 2) AS frp,
                confidence,
                type,
                geometry
            FROM '{input_parquet}'
        ) TO '{tmp_geojson}'
        WITH (FORMAT GDAL, DRIVER 'GeoJSONSeq');
    """)
    print(f"[+] GeoJSONSeq exported in {time.time() - t0:.2f}s")

    print(f"[*] Building {output_pmtiles} via tippecanoe...")
    t1 = time.time()
    cmd = [
        "tippecanoe",
        "-o", output_pmtiles,
        "--minimum-zoom=5",
        "--maximum-zoom=11",
        "-r1",                           # Do not drop features at higher/medium zooms
        "--drop-densest-as-needed",      # Only drop if tile exceeds size safety limit
        "--maximum-tile-bytes=1200000",
        "--extend-zooms-if-still-dropping",
        "--force",
        "-l", "fires",
        tmp_geojson,
    ]
    subprocess.run(cmd, check=True)

    if os.path.exists(tmp_geojson):
        os.remove(tmp_geojson)

    size_mb = os.path.getsize(output_pmtiles) / (1024 * 1024)
    print(f"[+] PMTiles built: {output_pmtiles} ({size_mb:.2f} MB) in {time.time() - t1:.2f}s")


if __name__ == "__main__":
    if not os.path.exists(DEFAULT_INPUT):
        raise FileNotFoundError(f"Merged parquet not found: {DEFAULT_INPUT}")

    con = duckdb.connect()
    con.sql("INSTALL spatial; LOAD spatial;")

    stats_path = os.path.join(PROCESSED_DIR, "timeline_stats.json")
    pmtiles_path = os.path.join(PROCESSED_DIR, "firms_mne_alltime.pmtiles")

    build_timeline_stats(con, DEFAULT_INPUT, stats_path)
    build_alltime_pmtiles(con, DEFAULT_INPUT, pmtiles_path)
