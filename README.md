# Balkans Wildfire Portolan Experiments

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Engine](https://img.shields.io/badge/DuckDB-v2.0.0-yellow.svg)](https://duckdb.org/)
[![Data](https://img.shields.io/badge/Source_Cooperative-Portolan_FIRMS-orange.svg)](https://source.coop/portolan-mirrors/firms-catalog)

An open, reproducible research sandbox investigating **Cloud-Native Geospatial** query performance and sub-second regional extraction over the 20-year NASA FIRMS planetary archive.

Initiated by **[LurraNova](https://github.com/lurranova)**, focused on applied environmental data engineering and wildfire intelligence across Montenegro and the Adriatic basin.

## The Core Experiment: Spatial Predicate Pushdown

Querying tiny geographic regions out of monolithic planetary archives (~50–70 Million detections per annual GeoParquet file) typically results in massive network overhead and full-table scans if the query engine cannot inspect coordinates prior to reading byte ranges.

In this experiment, we benchmarked spatial pushdown mechanics against the frozen, complete **2024 archive** (~69M global records) hosted on **[Source Cooperative](https://source.coop/portolan-mirrors/firms-catalog)** by Chris Holmes and the Portolan team.

### Benchmark Results (Transatlantic HTTP Range Requests)

Target Envelope: **Montenegro & Adriatic Border** (`Lon: 18.43..20.35, Lat: 41.85..43.56`).

| Metric | Legacy Engine / Scalar Projections | DuckDB v2.0.0 (Native Spatial Pushdown) | Efficiency Gain |
|:---|:---:|:---:|:---:|
| **Row Groups Scanned** | 690 / 690 (Full Scan) | **2 / 690** | **99.71% Pruned** |
| **Network Data Transferred** | ~480 MiB | **4.0 MiB** | **📉 99.2% Bandwidth Reduction** |
| **HTTP GET Requests** | 1,500+ calls | **8 calls** | **⚡ 138x Request Reduction** |
| **Extracted Detections** | 9,519 rows | **9,519 rows** | **100% Exact Match** |

> **Key Architectural Insight:** The Portolan FIRMS catalog arranges planetary records along a spatial Hilbert curve. When queried using native spatial predicates (`ST_Intersects` with constant envelopes) rather than scalar projections (`ST_X(geom) BETWEEN ...`), modern engines like **DuckDB 2.0.0** accurately parse Parquet bounding box metadata, bypassing 99.7% of the file before downloading byte ranges.

## Reproduce It Yourself

You can verify the spatial pushdown benchmark directly against the live Source Cooperative archive in under 15 seconds. Only `duckdb>=2.0.0` is required (no `pandas` or `numpy` dependencies).

```bash
git clone https://github.com/lurranova/balkans-wildfire-portolan-experiments.git
cd balkans-wildfire-portolan-experiments

pip install "duckdb>=2.0.0"
python reproduce_benchmark.py
```

### Benchmark Output:
```text
=================================================================
[*] Running Cloud-Native Benchmark on DuckDB 2.0.0
[*] Target Archive: Portolan FIRMS 2024 (Global ~69M records)
[*] Regional Envelope: [18.43, 41.85, 20.35, 43.56]
=================================================================
[*] Dispatching HTTP Range query across the Atlantic...

[+] Benchmark completed in 9.42s:
    🎯 Row Groups Scanned: 2 / 690 (99.71% pruned!)
    📦 Network Data In:    4.0 MiB transferred
    🔥 Detections Found:   9,519 points
=================================================================
```

>Try your own region: Open reproduce_benchmark.py and modify the BBOX coordinates to test spatial pushdown performance on Portugal, California, Greece, or any other area.

## Data v2 — Expanded BBOX & Spatial Enrichment

The reproduction benchmark above uses a tight rectangular envelope. For the **production dataset** the fetch bounding box is deliberately padded ~20 km on all sides (`config/bounds.yaml` → `regions.montenegro.bbox` = `[18.15, 41.65, 20.65, 43.75]`) so the *organic* country outline plus its cross-border buffer are fully contained and the rendered map has **no artificial rectangular edges**.

The three-stage pipeline is:

```text
01_sync_firms.py  ->  02_spatial_enrich.py  ->  03_build_web_artifacts.py
```

```bash
python pipeline/01_sync_firms.py --force      # re-sync all years 2000-2026 (idempotent, dedup'd)
python pipeline/02_spatial_enrich.py          # boundaries + 5 km buffer + enrichment
python pipeline/03_build_web_artifacts.py     # stats JSON + PMTiles
```

**`02_spatial_enrich.py`** fetches official boundary geometries from the **OSM Overpass API** (cached under `data/boundaries/`, refresh with `--refresh-boundaries`) and asserts ADM0, **25 municipalities** (`opštine`, including Zeta, Tuzi, Gusinje, Petnjica) and **5 national parks** (Durmitor, Biogradska gora, Lovćen, Skadarsko jezero, Prokletije). It builds an organic **5 km buffer** around ADM0 in metric CRS **EPSG:32634** and tags every detection with:

| Column | Meaning |
|:---|:---|
| `in_montenegro` | inside the ADM0 polygon |
| `in_buffer_5km` | outside ADM0 but inside the 5 km cross-border buffer |
| `municipality` | matched municipality (nearest fallback for OSM slivers) when `in_montenegro` |
| `national_park` | matched national park, if inside one |

Detections are clipped to `in_montenegro OR in_buffer_5km`. Outputs: `data/processed/firms_montenegro_2000_2026_enriched.parquet` and a topology-simplified web overlay `data/processed/mne_admin_layers.geojson` (< 400 KB, `layer_type` ∈ `country_border` / `buffer_5km` / `municipality` / `national_park`).

**`03_build_web_artifacts.py`** reads the enriched parquet and emits `timeline_stats.json` (primary statistics restricted to `in_montenegro = true`, plus `buffer_detections`, and the top-level freshness markers `generated_at_utc` / `latest_detection_date`), `admin_stats.json` (municipality & national-park breakdowns) and lossless `firms_mne_alltime.pmtiles` carrying the enrichment properties.

## Publishing & Automated Refresh

### `04_publish_r2.py` — Cloudflare R2 publisher

Uploads the five built artifacts from `data/processed/` to an S3-compatible Cloudflare R2 bucket. Configuration comes from the environment (all read at runtime):

| Variable | Required | Default | Notes |
|:---|:---:|:---|:---|
| `R2_ENDPOINT_URL` | yes | — | `https://<account_id>.r2.cloudflarestorage.com` |
| `R2_ACCESS_KEY_ID` | yes | — | R2 API token access key |
| `R2_SECRET_ACCESS_KEY` | yes | — | R2 API token secret |
| `R2_BUCKET` | no | `lurranova-geo-data` | target bucket |
| `R2_PREFIX` | no | `wildfires` | key prefix |

Objects are written to `<R2_PREFIX>/<filename>`:

| Artifact | Content-Type | Cache-Control |
|:---|:---|:---|
| `firms_mne_alltime.pmtiles` | `application/octet-stream` | `public, max-age=3600` |
| `timeline_stats.json` | `application/json` | `public, max-age=1800` |
| `admin_stats.json` | `application/json` | `public, max-age=1800` |
| `mne_admin_layers.geojson` | `application/geo+json` | `public, max-age=86400` |
| `firms_montenegro_2000_2026_enriched.parquet` | `application/vnd.apache.parquet` | `public, max-age=3600` |

```bash
python pipeline/04_publish_r2.py --dry-run   # validate the 5 files + print keys/headers, no credentials needed
python pipeline/04_publish_r2.py             # upload (smart-skips unchanged artifacts)
python pipeline/04_publish_r2.py --force     # upload everything unconditionally
```

`timeline_stats.json` and `firms_mne_alltime.pmtiles` carry a `sha256` custom-metadata hash; on quiet days (no new detections) their content is byte-identical and the upload is skipped. The script exits non-zero if any of the five artifacts is missing or empty.

Each run also prints a Markdown summary table comparing the previously deployed and current `timeline_stats.json` — total in-Montenegro detections, 5 km buffer detections, active-year detections, and `latest_detection_date` — with per-artifact upload status; under CI the same table is appended to the GitHub Actions step summary (`$GITHUB_STEP_SUMMARY`).

### GitHub Actions: 6-hourly refresh → R2

`.github/workflows/sync-and-publish-r2.yml` runs the full pipeline every **6 hours** (`0 */6 * * *`), aligned with Portolan's hourly catalog updates and the daily satellite passes over Montenegro, then publishes to R2. It can also be triggered manually (**Actions → Sync FIRMS & Publish to R2 → Run workflow**) with two inputs:

- `refresh_boundaries` (default `false`) — re-download OSM boundaries from Overpass instead of using the cached set.
- `force_publish` (default `false`) — pass `--force` to upload even unchanged artifacts.

The job caches `tippecanoe` (compiled from [`felt/tippecanoe`](https://github.com/felt/tippecanoe), so later runs skip compilation), the OSM boundaries in `data/boundaries/`, and the immutable historical FIRMS extracts in `data/raw/` (only the active current year + `live.parquet` are re-fetched each run).

**Required GitHub Repository Secrets** (Settings → Secrets and variables → Actions):

| Secret | Required |
|:---|:---:|
| `R2_ENDPOINT_URL` | yes |
| `R2_ACCESS_KEY_ID` | yes |
| `R2_SECRET_ACCESS_KEY` | yes |
| `R2_BUCKET` | optional (defaults to `lurranova-geo-data`) |

An optional repository **variable** `R2_PREFIX` overrides the default `wildfires` prefix.

## Repository Structure
```text
balkans-wildfire-portolan-experiments/
├── .github/
│   └── workflows/
│       └── sync-and-publish-r2.yml # 6-hourly FIRMS refresh + R2 publish
├── config/
│   └── bounds.yaml                # Regional bounding boxes and sync parameters
├── pipeline/
│   ├── 01_sync_firms.py           # Incremental Cloud-Native extractor via DuckDB HTTPFS
│   ├── 02_spatial_enrich.py       # Data v2: OSM boundaries + organic 5 km buffer + enrichment
│   ├── 03_build_web_artifacts.py  # timeline_stats.json, admin_stats.json, PMTiles tiles
│   └── 04_publish_r2.py           # Upload artifacts to Cloudflare R2
├── web/
│   └── index.html                 # Standalone MapLibre GL viewer
├── requirements.txt
└── README.md
```

## Live Web Viewer
A standalone, zero-backend interactive web map is available in `web/index.html`. It uses MapLibre GL to visualize regional thermal anomalies styled dynamically by **Fire Radiative Power (MW)**.

### Local Development Server

The map relies on HTTP Range requests (RFC 7233) to load PMTiles and GeoParquet data. Python's built-in `http.server` does not support Range headers, so a thin dev server is bundled at `scripts/serve.py`.

```bash
# Create and activate a virtual environment (recommended)
python3 -m venv .venv
source .venv/bin/activate

# No extra dependencies needed — the server uses only the stdlib.
python3 scripts/serve.py
```

The server starts on `http://localhost:8090` and serves the repo root. Opening it in a browser redirects `http://localhost:8090/` to `/web/`, which loads the map.

## Provenance, Citations & Acknowledgements
- **Thermal Anomaly Data**: NASA FIRMS (Fire Information for Resource Management System), part of NASA Earth Science Data Systems (ESDS). MODIS (Terra/Aqua) and VIIRS (Suomi NPP, NOAA-20, NOAA-21).
- **Portolan Mirror**: Curated and maintained by [Chris Holmes](https://github.com/opencholmes) and the [Portolan Project](https://github.com/portolan-mirrors/firms-catalog), hosted on [Source Cooperative](https://source.coop).
- **Spatial Query Engine**: [DuckDB](https://duckdb.org) and [duckdb-spatial](https://github.com/duckdb/duckdb-spatial) by Max Hawkins & DuckDB Labs contributors.

## About LurraNova
**LurraNova** is an applied data engineering and geospatial intelligence laboratory based in Montenegro.
- Contact: info@lurranova.com
- License: Apache License, Version 2.0

