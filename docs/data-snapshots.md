# Data Snapshots

The app's data does not change between census releases, but a cold start fetches
all of it from six different primary sources — Nomis, ONS ArcGIS, NRS, NISRA,
Democracy Club, and the psephology dataset. That is slow (tens of minutes),
fragile (any one of those hosts can be down or rate-limit you), and unnecessary
to repeat for every build, test run, or new machine.

A **snapshot** is a one-off copy of the app's entire data directory, published to
object storage. Restoring one makes a cold start contact no primary source at all.

## Why a tarball of `/app/data` is sufficient

Every upstream fetch in the codebase writes its result into `DATA_DIR`
(`/app/data`, backed by the `census-data` Docker volume) and is guarded by an
`.exists()` check:

| Data | Cache file | Fetched by |
|---|---|---|
| E&W LSOA boundaries | `boundaries_national_bsc.geojson` | ONS ArcGIS |
| Scotland Data Zones | `boundaries_scotland_dz22.geojson` | maps.gov.scot |
| NI Data Zones | `boundaries_ni_dz21.geojson` | NISRA |
| Adjacency graphs | `adjacency_graph*.json` | derived locally |
| E&W census values | `data_<id>_national.json` | Nomis |
| Scotland census values | `data_<id>_national_sc.json` | derived from NRS OA CSVs |
| NI census values | `data_<id>_national_ni.json` | derived from NISRA MS tables |
| LAD dropdown | `lad_list.json` | Nomis |
| Election overlays | `elections_*.geojson`, `elections_psephology.db` | ONS, Democracy Club, psephology |

So the snapshot is just: make sure every one of those files exists, then tar the
directory up. Nothing needs a database.

## Profiles

`pack --profile runtime` (default) drops files the app no longer reads once the
derived output exists:

- raw `*.zip` source archives (the downloaders delete most of these anyway)
- `dz22_shp/` — the extracted shapefile that `boundaries_scotland_dz22.geojson` came from
- the contents of `scotland_oa_csvs/` (~590 MB of NRS output-area CSVs)
- the contents of `ni_main_statistics/` (~45 MB of NISRA spreadsheets)

The empty `.downloaded` marker inside each of those last two directories **is**
kept — the downloaders short-circuit on the marker, so shipping it stops a
restored container re-fetching ~180 MB of source archives whose only product is
already in the snapshot.

`--profile full` keeps everything byte for byte. Use it if you want to be able to
re-derive Scotland/NI indicators offline (e.g. while changing the extraction
logic in `scotland.py`).

Rough sizes: runtime ≈ 215 MB uncompressed, full ≈ 805 MB uncompressed.

## Creating a snapshot

```bash
# 1. Bring the stack up. Startup prefetch pulls boundaries, Scotland/NI
#    indicators and election overlays; this takes a while on a cold volume.
docker compose up -d --build

# 2. Fill in everything the startup prefetch does not cover — every E&W
#    dataset at national scope, the LAD list, and the election overlays.
#    Waits for the prefetch to settle first.
docker compose exec api python -m tools.snapshot warm

# 3. Check for gaps before packing
docker compose exec api python -m tools.snapshot verify

# 4. Pack. Lands in ./snapshots on the host via the bind mount.
docker compose exec api python -m tools.snapshot pack
```

`pack` writes two files:

- `census-data-runtime-<date>.tar.gz`
- `census-data-runtime-<date>.manifest.json` — creation time, profile, git commit,
  archive sha256, per-file sizes and hashes, and a coverage report

### Warming LAD-scoped caches

The frontend fetches LAD-scoped data and boundaries on their own cache keys, so
selecting a local authority in a restored container still hits Nomis unless you
warm those too. Off by default because it is expensive (86 datasets × 361 LADs).

```bash
# boundaries only, for the LADs you actually develop against
docker compose exec api python -m tools.snapshot warm --lads E09000033,E08000003

# boundaries + every dataset for those LADs
docker compose exec api python -m tools.snapshot warm --lads E09000033 --lad-datasets
```

`--lads all` works but expect it to run for hours and to add substantially to the
archive.

## Publishing

```bash
# S3 (needs boto3 or the AWS CLI in the container: pip install -r requirements-tools.txt)
docker compose exec api python -m tools.snapshot push \
  /app/snapshots/census-data-runtime-20260727.tar.gz \
  --dest s3://my-bucket/census-snapshots/ --latest

# or anywhere on disk / a mounted share
python api/tools/snapshot.py push ./snapshots/census-data-runtime-20260727.tar.gz \
  --dest file:///mnt/shared/census-snapshots/
```

`--latest` additionally writes `latest.manifest.json` at the destination so
consumers can discover the current archive name.

S3-compatible stores (MinIO, Cloudflare R2) work via `AWS_ENDPOINT_URL`.

## Consuming a snapshot

Set `CENSUS_SNAPSHOT_URL` and the container restores it before uvicorn starts:

```bash
# .env
CENSUS_SNAPSHOT_URL=https://my-bucket.s3.eu-west-2.amazonaws.com/census-snapshots/census-data-runtime-20260727.tar.gz
```

```bash
docker compose up -d
```

Behaviour:

- Restore is **skipped if the data volume is already populated**. Set
  `CENSUS_SNAPSHOT_FORCE=1` to overwrite.
- If a sibling `<name>.manifest.json` is reachable, the archive's sha256 is
  verified before extraction.
- A failed restore is logged and boot continues — the app falls back to live
  fetches rather than refusing to start.
- `https://` (including presigned S3 URLs) needs no credentials and no extra
  dependency. `s3://` needs boto3 or the AWS CLI plus the usual AWS env vars.

Manually, or on a host outside Docker:

```bash
python api/tools/snapshot.py restore \
  --from https://.../census-data-runtime-20260727.tar.gz \
  --data-dir ./local-data
```

## Verifying

```bash
docker compose exec api python -m tools.snapshot verify
```

Reports per group:

- `[ok  ]` — complete
- `[GAP ]` — required files missing; those requests will still hit a primary
  source. Run `warm` again.
- `[part]` — a best-effort group. The Scotland and NI indicator sets are derived
  from published source tables and the extractor legitimately cannot produce
  every mapped indicator (it logs a warning per skip). Warming again will not add
  them.

`--strict` exits non-zero on required gaps — suitable for a CI check that a
published snapshot is complete before it is promoted.

## What a snapshot deliberately does not cover

Three request paths are inherently unbounded or live, and stay that way:

- **`/api/lsoa/detail/{code}`** — one Nomis round trip per area, ~35 000 possible
  areas. Cached per area as `detail_<code>.json` once viewed, and those files are
  included in a snapshot, but they are only warmed by actually clicking areas.
- **`/api/selection/aggregate`** for rate datasets — fetches numerator/denominator
  components from Nomis for the exact selected geography, so it cannot be
  precomputed.
- **`/api/query/parse`** — calls the Anthropic API. Unrelated to census sources.

The frontend also loads Leaflet and Google Fonts from CDNs
(`frontend/templates/index.html`); that is outside the data snapshot's scope.

## Refreshing

Census data changes on release cycles, not on a schedule worth automating. When
you do need a new snapshot: clear the volume, bring the stack up, warm, pack,
push under a new dated name. Keep the old archive — pinning
`CENSUS_SNAPSHOT_URL` to a specific dated file (rather than a `latest` alias)
means a build is reproducible.

```bash
docker compose down
docker volume rm census-dashboard_census-data
docker compose up -d --build
```
