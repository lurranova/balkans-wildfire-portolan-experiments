#!/usr/bin/env python3
"""
LurraNova - Balkans Wildfire Portolan Experiments
Module: 03_build_web_artifacts.py  (Data v2)

Generates static Cloud-Native web artifacts from the spatially enriched
2000-2026 GeoParquet produced by ``02_spatial_enrich.py``:

  1. timeline_stats.json  monthly/yearly metrics (primary stats restricted to
                          ``in_montenegro = true``; ``buffer_detections`` counts
                          the 5 km cross-border buffer band) plus the top-level
                          observability markers ``generated_at_utc`` and
                          ``latest_detection_date``
  2. admin_stats.json     breakdowns by municipality and national park
  3. firms_mne_alltime.pmtiles  vector tiles carrying year/month/frp plus the
                          Data v2 enrichment properties (lossless tippecanoe:
                          ``--maximum-tile-bytes=1200000``, z5..z11)
"""

import json
import os
import subprocess
import time
import duckdb

PROCESSED_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "processed")
DEFAULT_INPUT = os.path.join(PROCESSED_DIR, "firms_montenegro_2000_2026_enriched.parquet")


def build_timeline_stats(con, input_parquet: str, output_json: str):
    print("[*] Computing timeline statistics (primary = in_montenegro)...")
    t0 = time.time()

    monthly_rows = con.sql(f"""
        SELECT
            acq_year,
            acq_month,
            COUNT(*) FILTER (WHERE in_montenegro)::INTEGER AS detections,
            COUNT(*) FILTER (WHERE in_buffer_5km)::INTEGER AS buffer_detections,
            ROUND(SUM(COALESCE(frp, 0)) FILTER (WHERE in_montenegro), 2) AS total_frp,
            ROUND(MAX(COALESCE(frp, 0)) FILTER (WHERE in_montenegro), 2) AS max_frp,
            COUNT(*) FILTER (WHERE in_montenegro AND sensor LIKE 'MODIS%')::INTEGER AS modis_count,
            COUNT(*) FILTER (WHERE in_montenegro AND sensor LIKE 'VIIRS%')::INTEGER AS viirs_count
        FROM '{input_parquet}'
        GROUP BY acq_year, acq_month
        ORDER BY acq_year, acq_month
    """).fetchall()

    yearly_rows = con.sql(f"""
        SELECT
            acq_year,
            COUNT(*) FILTER (WHERE in_montenegro)::INTEGER AS detections,
            COUNT(*) FILTER (WHERE in_buffer_5km)::INTEGER AS buffer_detections,
            ROUND(SUM(COALESCE(frp, 0)) FILTER (WHERE in_montenegro), 2) AS total_frp,
            ROUND(AVG(COALESCE(frp, 0)) FILTER (WHERE in_montenegro), 2) AS avg_frp,
            ROUND(MAX(COALESCE(frp, 0)) FILTER (WHERE in_montenegro), 2) AS max_frp,
            COUNT(DISTINCT acq_date) FILTER (WHERE in_montenegro)::INTEGER AS active_days
        FROM '{input_parquet}'
        GROUP BY acq_year
        ORDER BY acq_year
    """).fetchall()

    # Newest acquisition date in the dataset, rendered YYYY-MM-DD regardless of
    # whether the enriched parquet stores acq_date as DATE or VARCHAR.
    latest_detection_date = con.sql(f"""
        SELECT strftime(CAST(MAX(acq_date) AS DATE), '%Y-%m-%d')
        FROM '{input_parquet}'
    """).fetchall()[0][0]

    payload = {
        "region": "montenegro",
        "scope": "in_montenegro=true (official); buffer_detections = 5 km cross-border band",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "latest_detection_date": latest_detection_date,
        "years_summary": [
            {
                "year": r[0],
                "detections": r[1],
                "buffer_detections": r[2],
                "total_frp": r[3],
                "avg_frp": r[4],
                "max_frp": r[5],
                "active_days": r[6],
            }
            for r in yearly_rows
        ],
        "monthly": [
            {
                "year": r[0],
                "month": r[1],
                "ym": f"{r[0]}-{r[1]:02d}",
                "detections": r[2],
                "buffer_detections": r[3],
                "total_frp": r[4],
                "max_frp": r[5],
                "modis": r[6],
                "viirs": r[7],
            }
            for r in monthly_rows
        ],
    }

    with open(output_json, "w") as f:
        json.dump(payload, f, separators=(",", ":"))

    size_kb = os.path.getsize(output_json) / 1024
    print(f"[+] Saved {output_json} ({size_kb:.2f} KB) in {time.time() - t0:.2f}s")


def build_admin_stats(con, input_parquet: str, output_json: str):
    print("[*] Computing admin breakdowns (municipality / national park)...")
    t0 = time.time()

    muni_rows = con.sql(f"""
        SELECT municipality,
               COUNT(*)::INTEGER AS detections,
               ROUND(SUM(COALESCE(frp, 0)), 2) AS total_frp,
               ROUND(MAX(COALESCE(frp, 0)), 2) AS max_frp,
               COUNT(DISTINCT acq_date)::INTEGER AS active_days
        FROM '{input_parquet}'
        WHERE in_montenegro AND municipality IS NOT NULL
        GROUP BY municipality
        ORDER BY detections DESC
    """).fetchall()

    park_rows = con.sql(f"""
        SELECT national_park,
               COUNT(*)::INTEGER AS detections,
               COUNT(*) FILTER (WHERE in_buffer_5km)::INTEGER AS buffer_detections,
               ROUND(SUM(COALESCE(frp, 0)), 2) AS total_frp,
               ROUND(MAX(COALESCE(frp, 0)), 2) AS max_frp
        FROM '{input_parquet}'
        WHERE national_park IS NOT NULL
        GROUP BY national_park
        ORDER BY detections DESC
    """).fetchall()

    yearly_muni_rows = con.sql(f"""
        SELECT acq_year, municipality, COUNT(*)::INTEGER AS detections
        FROM '{input_parquet}'
        WHERE in_montenegro AND municipality IS NOT NULL
        GROUP BY acq_year, municipality
        ORDER BY acq_year, municipality
    """).fetchall()

    payload = {
        "region": "montenegro",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "by_municipality": [
            {
                "municipality": r[0],
                "detections": r[1],
                "total_frp": r[2],
                "max_frp": r[3],
                "active_days": r[4],
            }
            for r in muni_rows
        ],
        "by_national_park": [
            {
                "national_park": r[0],
                "detections": r[1],
                "buffer_detections": r[2],
                "total_frp": r[3],
                "max_frp": r[4],
            }
            for r in park_rows
        ],
        "yearly_by_municipality": [
            {"year": r[0], "municipality": r[1], "detections": r[2]}
            for r in yearly_muni_rows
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
                in_montenegro,
                in_buffer_5km,
                municipality,
                national_park,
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
        raise FileNotFoundError(
            f"Enriched parquet not found: {DEFAULT_INPUT}\nRun pipeline/02_spatial_enrich.py first."
        )

    con = duckdb.connect()
    con.sql("INSTALL spatial; LOAD spatial;")

    stats_path = os.path.join(PROCESSED_DIR, "timeline_stats.json")
    admin_path = os.path.join(PROCESSED_DIR, "admin_stats.json")
    pmtiles_path = os.path.join(PROCESSED_DIR, "firms_mne_alltime.pmtiles")

    build_timeline_stats(con, DEFAULT_INPUT, stats_path)
    build_admin_stats(con, DEFAULT_INPUT, admin_path)
    build_alltime_pmtiles(con, DEFAULT_INPUT, pmtiles_path)
