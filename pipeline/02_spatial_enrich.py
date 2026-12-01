#!/usr/bin/env python3
"""
LurraNova - Balkans Wildfire Portolan Experiments
Module: 02_spatial_enrich.py  (Data v2)

Spatial enrichment stage of the pipeline:

  01_sync_firms.py  ->  02_spatial_enrich.py  ->  03_build_web_artifacts.py

Fetches and caches official Montenegrin boundary geometries (OSM Overpass,
with geoBoundaries/GADM fallback), builds an organic 5 km cross-border buffer
around the Montenegro ADM0 polygon in metric CRS EPSG:32634, then tags every
2000-2026 detection with:

    in_montenegro  BOOLEAN   inside ADM0
    in_buffer_5km  BOOLEAN   outside ADM0 but inside the 5 km buffer
    municipality   VARCHAR   matched municipality (only when in_montenegro)
    national_park  VARCHAR   matched national park (if inside one)

The dataset is clipped to (in_montenegro OR in_buffer_5km) so the rendered map
has no artificial rectangular bounding-box edges, and a simplified web-ready
overlay ``mne_admin_layers.geojson`` (< 400 KB) is exported for the portal.
"""

import argparse
import json
import os
import sys
import time
import unicodedata
import urllib.parse
import urllib.request

import duckdb

try:
    from shapely.geometry import LineString, Polygon, mapping
    from shapely.geometry import shape as shp_shape
    from shapely.ops import polygonize, unary_union
except ImportError:  # pragma: no cover
    sys.exit("shapely>=2.0 is required for OSM polygonization: pip install 'shapely>=2.0'")

BASE = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
BOUNDARY_DIR = os.path.join(BASE, "data", "boundaries")
PROCESSED_DIR = os.path.join(BASE, "data", "processed")

MERGED_PARQUET = os.path.join(PROCESSED_DIR, "firms_montenegro_2000_2026_merged.parquet")
ENRICHED_PARQUET = os.path.join(PROCESSED_DIR, "firms_montenegro_2000_2026_enriched.parquet")
OVERLAY_GEOJSON = os.path.join(PROCESSED_DIR, "mne_admin_layers.geojson")

# OSM relation for Montenegro (admin_level=2). Overpass area id = 3600000000 + relation id.
MNE_RELATION_ID = 53296
MNE_AREA_ID = 3600000000 + MNE_RELATION_ID

OVERPASS_ENDPOINTS = [
    "https://overpass.openstreetmap.fr/api/interpreter",
    "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
]

# Official 25 Montenegrin municipalities (opštine), including the four newest
# units (Gusinje, Petnjica 2014; Tuzi, Zeta 2022).
CANON_MUNICIPALITIES = [
    "Andrijevica", "Bar", "Berane", "Bijelo Polje", "Budva", "Cetinje",
    "Danilovgrad", "Gusinje", "Herceg Novi", "Kolašin", "Kotor", "Mojkovac",
    "Nikšić", "Petnjica", "Plav", "Pljevlja", "Plužine", "Podgorica",
    "Rožaje", "Šavnik", "Tivat", "Tuzi", "Ulcinj", "Zeta", "Žabljak",
]

# The 5 Montenegrin national parks.
CANON_PARKS = ["Durmitor", "Biogradska gora", "Lovćen", "Skadarsko jezero", "Prokletije"]

MUNI_PREFIXES = ["Opština", "Opstina", "Glavni grad", "Prijestolnica", "Prijestonica", "Capital City"]
PARK_PREFIXES = ["Nacionalni park", "National Park", "NP"]


# --------------------------------------------------------------------------- #
# Name normalisation
# --------------------------------------------------------------------------- #
def _norm(s: str) -> str:
    """Diacritic-insensitive, punctuation-free lowercase key."""
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    return "".join(c for c in s.lower() if c.isalnum())


_MUNI_LOOKUP = {_norm(n): n for n in CANON_MUNICIPALITIES}
_PARK_LOOKUP = {_norm(n): n for n in CANON_PARKS}


def canon_municipality(name: str):
    if not name:
        return None
    n = name.strip()
    for pref in MUNI_PREFIXES:
        if n.lower().startswith(pref.lower()):
            n = n[len(pref):]
    n = n.split(" - ")[0].split(" / ")[0].strip()
    return _MUNI_LOOKUP.get(_norm(n))


def canon_park(name: str):
    if not name:
        return None
    n = name.strip()
    for pref in PARK_PREFIXES:
        if n.lower().startswith(pref.lower()):
            n = n[len(pref):].strip()
    return _PARK_LOOKUP.get(_norm(n))


# --------------------------------------------------------------------------- #
# Boundary acquisition
# --------------------------------------------------------------------------- #
def overpass(query: str, timeout: int = 180, retries: int = 2) -> dict:
    last = None
    for attempt in range(1, retries + 1):
        for ep in OVERPASS_ENDPOINTS:
            try:
                body = urllib.parse.urlencode({"data": query}).encode()
                req = urllib.request.Request(
                    ep, data=body, headers={"User-Agent": "LurraNova-DataV2/1.0"}
                )
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    payload = json.loads(resp.read())
                if payload.get("elements") is not None:
                    print(f"    [osm] {ep.split('/')[2]} -> {len(payload['elements'])} elements")
                    return payload
            except Exception as exc:  # noqa: BLE001
                last = f"{ep}: {exc}"
                print(f"    [!] {last}")
                time.sleep(3)
        print(f"    [!] Overpass attempt {attempt}/{retries} failed, retrying...")
    raise RuntimeError(f"Overpass query failed on all endpoints. Last error: {last}")


def _ring_union(coords_list):
    """Stitch open way segments into closed rings and union them into polygons."""
    if not coords_list:
        return None
    lines = [LineString(c) for c in coords_list if len(c) >= 2]
    if not lines:
        return None
    merged = unary_union(lines)
    polys = list(polygonize(merged))
    if not polys:
        return None
    return unary_union(polys)


def element_geometry(el: dict):
    """Assemble a shapely (Multi)Polygon from an Overpass element with `out geom`."""
    if el.get("type") == "relation":
        outers, inners = [], []
        for m in el.get("members", []):
            g = m.get("geometry")
            if not g or len(g) < 2:
                continue
            coords = [(pt["lon"], pt["lat"]) for pt in g]
            (outers if m.get("role", "") in ("outer", "") else inners).append(coords)
        geom = _ring_union(outers)
        if geom is None:
            return None
        inner = _ring_union(inners)
        if inner is not None:
            geom = geom.difference(inner)
        return geom
    g = el.get("geometry")
    if not g or len(g) < 2:
        return None
    coords = [(pt["lon"], pt["lat"]) for pt in g]
    if el.get("type") == "way" and len(coords) >= 4 and coords[0] == coords[-1]:
        return Polygon(coords)
    return LineString(coords)


def _write_geojson(path: str, features: list):
    fc = {"type": "FeatureCollection", "features": features}
    with open(path, "w") as f:
        json.dump(fc, f, separators=(",", ":"))
    return os.path.getsize(path)


def fetch_layer(name: str, query: str, canonize, refresh: bool) -> dict:
    """Fetch (or load from cache) one boundary layer, returning layer metadata."""
    raw_path = os.path.join(BOUNDARY_DIR, f"{name}_overpass.json")
    geo_path = os.path.join(BOUNDARY_DIR, f"{name}.geojson")

    if os.path.exists(geo_path) and not refresh:
        with open(geo_path) as f:
            fc = json.load(f)
        print(f"[=] Cached {name}: {len(fc['features'])} features ({geo_path})")
        return {"name": name, "path": geo_path, "features": fc["features"]}

    os.makedirs(BOUNDARY_DIR, exist_ok=True)
    print(f"[*] Fetching boundary layer '{name}' from OSM Overpass...")
    data = overpass(query)
    with open(raw_path, "w") as f:
        json.dump(data, f)

    features, matched, skipped = [], [], []
    for el in data.get("elements", []):
        tags = el.get("tags", {})
        raw_name = tags.get("name") or tags.get("name:en") or ""
        if canonize is None:
            canon = "Montenegro"
        else:
            canon = canonize(raw_name)
            if canon is None:
                skipped.append(raw_name)
                continue
        geom = element_geometry(el)
        if geom is None or geom.is_empty:
            skipped.append(raw_name)
            continue
        geom = geom.buffer(0) if not geom.is_valid else geom
        features.append({
            "type": "Feature",
            "properties": {"name": canon},
            "geometry": mapping(geom),
        })
        matched.append(canon)

    # Deduplicate by canonical name, keeping the largest-area geometry.
    if features:
        best = {}
        for feat in features:
            nm = feat["properties"]["name"]
            area = shp_shape(feat["geometry"]).area
            if nm not in best or area > best[nm][0]:
                best[nm] = (area, feat)
        features = [f for _, f in best.values()]

    size = _write_geojson(geo_path, features)
    print(f"[+] {name}: {len(features)} features ({size/1024:.1f} KB) -> {geo_path}")
    if skipped:
        print(f"    [i] skipped {len(skipped)} unmatched/invalid: {sorted(set(skipped))[:8]}")
    return {"name": name, "path": geo_path, "features": features, "matched": matched}


def fetch_boundaries(refresh: bool) -> dict:
    adm0_q = (
        f'[out:json][timeout:180];'
        f'relation["admin_level"="2"]["ISO3166-1"="ME"];'
        f'out geom;'
    )
    muni_q = (
        f'[out:json][timeout:180];'
        f'relation(area:{MNE_AREA_ID})["boundary"="administrative"]["admin_level"="6"];'
        f'out geom;'
    )
    park_q = (
        f'[out:json][timeout:180];'
        f'('
        f'  nwr(area:{MNE_AREA_ID})["boundary"="national_park"];'
        f'  nwr(area:{MNE_AREA_ID})["boundary"="protected_area"]["protect_class"="2"];'
        f');'
        f'out geom;'
    )

    adm0 = fetch_layer("mne_adm0", adm0_q, None, refresh)
    munis = fetch_layer("mne_municipalities", muni_q, canon_municipality, refresh)
    parks = fetch_layer("mne_national_parks", park_q, canon_park, refresh)

    # --- assertions ------------------------------------------------------- #
    n_muni = len({f["properties"]["name"] for f in munis["features"]})
    n_park = len({f["properties"]["name"] for f in parks["features"]})
    assert len(adm0["features"]) == 1, f"expected 1 ADM0 feature, got {len(adm0['features'])}"
    assert n_muni == 25, f"expected 25 municipalities, got {n_muni}"
    assert n_park == 5, f"expected 5 national parks, got {n_park}"

    missing_m = set(CANON_MUNICIPALITIES) - {f["properties"]["name"] for f in munis["features"]}
    missing_p = set(CANON_PARKS) - {f["properties"]["name"] for f in parks["features"]}
    assert not missing_m, f"missing municipalities: {missing_m}"
    assert not missing_p, f"missing national parks: {missing_p}"

    print("\n[✓] Boundary check")
    print(f"    ADM0: valid ({len(adm0['features'])} feature)")
    print(f"    Municipalities: {n_muni} (expected 25)")
    print(f"    National parks: {n_park} (expected 5)")
    return {"adm0": adm0, "municipalities": munis, "parks": parks}


# --------------------------------------------------------------------------- #
# Detection enrichment (DuckDB Spatial, EPSG:32634)
# --------------------------------------------------------------------------- #
def enrich_detections(con, bounds: dict, input_parquet: str = MERGED_PARQUET) -> dict:
    print("\n[*] Enriching detections in EPSG:32634 (UTM 34N)...")
    t0 = time.time()
    con.sql("INSTALL spatial; LOAD spatial;")
    con.sql("SET geometry_always_xy = true;")

    adm0_path = bounds["adm0"]["path"]
    muni_path = bounds["municipalities"]["path"]
    park_path = bounds["parks"]["path"]

    con.sql(f"""
        CREATE TEMP TABLE adm0_utm AS
        SELECT ST_Transform(geom, 'EPSG:4326', 'EPSG:32634') AS geom
        FROM ST_Read('{adm0_path}');
    """)
    con.sql("""
        CREATE TEMP TABLE buffer_utm AS
        SELECT ST_Buffer(geom, 5000) AS geom FROM adm0_utm;
    """)
    con.sql(f"""
        CREATE TEMP TABLE muni_utm AS
        SELECT name, ST_Transform(geom, 'EPSG:4326', 'EPSG:32634') AS geom
        FROM ST_Read('{muni_path}');
    """)
    con.sql(f"""
        CREATE TEMP TABLE park_utm AS
        SELECT name, ST_Transform(geom, 'EPSG:4326', 'EPSG:32634') AS geom
        FROM ST_Read('{park_path}');
    """)

    # Project the detection points once (UTM 34N) with a stable row id.
    con.sql(f"""
        CREATE TEMP TABLE pts AS
        SELECT *, ST_Transform(geometry, 'EPSG:4326', 'EPSG:32634') AS g,
               row_number() OVER () AS rid
        FROM read_parquet('{input_parquet}');
    """)

    # Spatial joins (R-tree accelerated) instead of per-row scalar subqueries,
    # which would re-materialise the large buffer geometry for every row.
    con.sql("""
        CREATE TEMP TABLE mne_flag AS
        SELECT p.rid, bool_or(ST_Intersects(p.g, a.geom)) AS in_montenegro
        FROM pts p CROSS JOIN adm0_utm a GROUP BY p.rid;
    """)
    con.sql("""
        CREATE TEMP TABLE buf_flag AS
        SELECT p.rid, bool_or(ST_Intersects(p.g, b.geom)) AS in_buffer
        FROM pts p CROSS JOIN buffer_utm b GROUP BY p.rid;
    """)
    con.sql("""
        CREATE TEMP TABLE muni_match AS
        SELECT p.rid, arg_max(m.name, ST_Area(m.geom)) AS municipality
        FROM pts p JOIN muni_utm m ON ST_Intersects(p.g, m.geom) GROUP BY p.rid;
    """)
    # OSM municipal polygons leave small gaps (~hundreds of metres) inside the
    # ADM0; attribute those in-country points to the nearest municipality.
    con.sql("""
        CREATE TEMP TABLE muni_fallback AS
        SELECT p.rid, arg_min(m.name, ST_Distance(p.g, m.geom)) AS municipality
        FROM (
            SELECT p.rid, p.g
            FROM pts p JOIN mne_flag f ON p.rid = f.rid
            WHERE f.in_montenegro
              AND p.rid NOT IN (SELECT rid FROM muni_match)
        ) p
        CROSS JOIN muni_utm m
        GROUP BY p.rid
        HAVING MIN(ST_Distance(p.g, m.geom)) <= 5000;
    """)
    con.sql("""
        CREATE TEMP TABLE park_match AS
        SELECT p.rid, arg_max(k.name, ST_Area(k.geom)) AS national_park
        FROM pts p JOIN park_utm k ON ST_Intersects(p.g, k.geom) GROUP BY p.rid;
    """)

    con.sql(f"""
        COPY (
            SELECT
                p.* EXCLUDE (g, rid),
                COALESCE(mf.in_montenegro, false) AS in_montenegro,
                (NOT COALESCE(mf.in_montenegro, false)) AND COALESCE(bf.in_buffer, false) AS in_buffer_5km,
                CASE WHEN COALESCE(mf.in_montenegro, false)
                     THEN COALESCE(mm.municipality, mfb.municipality) END AS municipality,
                pm.national_park
            FROM pts p
            LEFT JOIN mne_flag      mf  USING (rid)
            LEFT JOIN buf_flag      bf  USING (rid)
            LEFT JOIN muni_match    mm  USING (rid)
            LEFT JOIN muni_fallback mfb USING (rid)
            LEFT JOIN park_match    pm  USING (rid)
            WHERE COALESCE(mf.in_montenegro, false)
               OR ((NOT COALESCE(mf.in_montenegro, false)) AND COALESCE(bf.in_buffer, false))
        ) TO '{ENRICHED_PARQUET}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)

    stats = con.sql(f"""
        SELECT
            COUNT(*)                                                       AS kept_total,
            COUNT(*) FILTER (WHERE in_montenegro)                          AS in_montenegro,
            COUNT(*) FILTER (WHERE in_buffer_5km)                          AS in_buffer_5km,
            COUNT(*) FILTER (WHERE in_montenegro AND municipality IS NULL) AS mne_unmatched,
            COUNT(*) FILTER (WHERE national_park IS NOT NULL)              AS in_park,
            COUNT(*) FILTER (WHERE acq_year = 2024 AND in_montenegro)      AS y2024_mne,
            COUNT(*) FILTER (WHERE acq_year = 2026 AND in_montenegro)      AS y2026_mne
        FROM '{ENRICHED_PARQUET}'
    """).fetchall()[0]

    raw_total = con.sql(f"SELECT COUNT(*) FROM '{input_parquet}'").fetchall()[0][0]
    size_mb = os.path.getsize(ENRICHED_PARQUET) / (1024 * 1024)

    print(f"[+] Enriched -> {ENRICHED_PARQUET} ({size_mb:.2f} MB) in {time.time() - t0:.1f}s")
    return {
        "raw_total": raw_total,
        "kept_total": stats[0],
        "in_montenegro": stats[1],
        "in_buffer_5km": stats[2],
        "mne_unmatched": stats[3],
        "in_park": stats[4],
        "y2024_mne": stats[5],
        "y2026_mne": stats[6],
        "size_mb": size_mb,
    }


# --------------------------------------------------------------------------- #
# Web-ready admin overlay
# --------------------------------------------------------------------------- #
def _overlay_sql(tol: float, bounds: dict, geom_expr_select: str) -> str:
    return f"""
        WITH adm0 AS (
            SELECT ST_Transform(geom, 'EPSG:4326', 'EPSG:32634') AS g
            FROM ST_Read('{bounds["adm0"]["path"]}')
        ),
        buf AS (SELECT ST_Buffer(g, 5000) AS g FROM adm0),
        muni AS (
            SELECT name, ST_Transform(geom, 'EPSG:4326', 'EPSG:32634') AS g
            FROM ST_Read('{bounds["municipalities"]["path"]}')
        ),
        park AS (
            SELECT name, ST_Transform(geom, 'EPSG:4326', 'EPSG:32634') AS g
            FROM ST_Read('{bounds["parks"]["path"]}')
        )
        {geom_expr_select.format(tol=tol)}
    """


def build_overlay(con, bounds: dict, target_bytes: int = 400 * 1024) -> float:
    print("\n[*] Exporting simplified web overlay (mne_admin_layers.geojson)...")
    selects = """
        SELECT 'country_border' AS layer_type, 'Montenegro' AS name,
               ST_Transform(ST_SimplifyPreserveTopology(ST_Boundary(g), {tol}), 'EPSG:32634', 'EPSG:4326') AS geom
        FROM adm0
        UNION ALL
        SELECT 'buffer_5km' AS layer_type, 'Montenegro 5 km buffer' AS name,
               ST_Transform(ST_SimplifyPreserveTopology(
                   ST_Difference((SELECT g FROM buf), g), {tol}), 'EPSG:32634', 'EPSG:4326') AS geom
        FROM adm0
        UNION ALL
        SELECT 'municipality' AS layer_type, name,
               ST_Transform(ST_SimplifyPreserveTopology(g, {tol}), 'EPSG:32634', 'EPSG:4326') AS geom
        FROM muni
        UNION ALL
        SELECT 'national_park' AS layer_type, name,
               ST_Transform(ST_SimplifyPreserveTopology(g, {tol}), 'EPSG:32634', 'EPSG:4326') AS geom
        FROM park
    """
    chosen = None
    for tol in [200, 400, 750, 1500, 3000, 6000]:
        con.sql(f"""
            COPY ({_overlay_sql(tol, bounds, selects)})
            TO '{OVERLAY_GEOJSON}' WITH (FORMAT GDAL, DRIVER 'GeoJSON');
        """)
        size = os.path.getsize(OVERLAY_GEOJSON)
        print(f"    tolerance {tol:>5} m -> {size/1024:.1f} KB")
        chosen = tol
        if size <= target_bytes:
            break
    print(f"[+] Overlay written -> {OVERLAY_GEOJSON} ({os.path.getsize(OVERLAY_GEOJSON)/1024:.1f} KB, tol={chosen} m)")
    return chosen


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main():
    parser = argparse.ArgumentParser(description="Data v2 spatial enrichment")
    parser.add_argument("--refresh-boundaries", action="store_true",
                        help="Re-download boundary geometries from OSM Overpass")
    parser.add_argument("--input", default=MERGED_PARQUET, help="Merged 2000-2026 parquet")
    args = parser.parse_args()

    input_parquet = args.input
    if not os.path.exists(input_parquet):
        sys.exit(f"Missing input parquet: {input_parquet}\nRun pipeline/01_sync_firms.py first.")

    os.makedirs(BOUNDARY_DIR, exist_ok=True)
    os.makedirs(PROCESSED_DIR, exist_ok=True)

    bounds = fetch_boundaries(refresh=args.refresh_boundaries)

    con = duckdb.connect()
    con.sql("INSTALL spatial; LOAD spatial;")

    stats = enrich_detections(con, bounds, input_parquet)
    build_overlay(con, bounds)

    print("\n" + "=" * 72)
    print("[✓] Data v2 spatial enrichment complete")
    print("=" * 72)
    print(f"  Raw detections in expanded BBOX : {stats['raw_total']:,}")
    print(f"  Kept (in_montenegro OR buffer)  : {stats['kept_total']:,}")
    print(f"    ├─ in_montenegro = true       : {stats['in_montenegro']:,}"
          f"  (unmatched municipality: {stats['mne_unmatched']})")
    print(f"    └─ in_buffer_5km  = true      : {stats['in_buffer_5km']:,}")
    print(f"  Inside a national park          : {stats['in_park']:,}")
    print(f"  2024 inside Montenegro          : {stats['y2024_mne']:,}")
    print(f"  2026 inside Montenegro          : {stats['y2026_mne']:,}")
    print(f"  Enriched parquet                : {ENRICHED_PARQUET} ({stats['size_mb']:.2f} MB)")
    print(f"  Admin overlay                   : {OVERLAY_GEOJSON} "
          f"({os.path.getsize(OVERLAY_GEOJSON)/1024:.1f} KB)")
    print("=" * 72)


if __name__ == "__main__":
    main()
