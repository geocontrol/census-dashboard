"""
Data snapshot tooling.

Every upstream source this app uses (Nomis, ONS ArcGIS, NRS, NISRA, Democracy
Club, psephology) is fetched once and written into DATA_DIR behind an
`.exists()` check. That makes DATA_DIR a complete, self-contained copy of the
app's data — so a tarball of it can be published to S3 (or any object store)
and restored into a fresh container, and the app will never touch a primary
source again.

Workflow:

    # 1. bring the stack up and let it fetch everything it does not have yet
    docker compose exec api python -m tools.snapshot warm

    # 2. pack DATA_DIR into an archive + manifest
    docker compose exec api python -m tools.snapshot pack --out /app/snapshots

    # 3. publish
    docker compose exec api python -m tools.snapshot push \
        /app/snapshots/census-data-20260727.tar.gz --dest s3://my-bucket/census/

    # 4. anywhere else — set CENSUS_SNAPSHOT_URL and the entrypoint restores it,
    #    or do it by hand:
    python -m tools.snapshot restore --from https://.../census-data-20260727.tar.gz

`verify` reports which cache files are absent, i.e. exactly which requests
would still fall through to a primary source.
"""

from __future__ import annotations

import argparse
import asyncio
import fnmatch
import hashlib
import json
import logging
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional
from urllib.parse import urlparse

# Allow running as `python api/tools/snapshot.py` from the repo root as well as
# `python -m tools.snapshot` from /app inside the container.
_API_ROOT = Path(__file__).resolve().parent.parent
if str(_API_ROOT) not in sys.path:
    sys.path.insert(0, str(_API_ROOT))

logging.basicConfig(level=logging.INFO, format="%(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("snapshot")

DEFAULT_DATA_DIR = Path(os.environ.get("CENSUS_DATA_DIR", "/app/data"))
DEFAULT_BASE_URL = os.environ.get("CENSUS_API_URL", "http://localhost:8000")
MANIFEST_SCHEMA = 1

# Files that exist only as a step towards a derived artefact. Excluded from the
# default "runtime" profile; `--profile full` keeps everything.
#
# The `.downloaded` markers inside scotland_oa_csvs/ and ni_main_statistics/ are
# deliberately kept: the downloaders short-circuit on the marker, so shipping it
# without the bulky contents stops them re-fetching ~180 MB of source archives
# whose only output (data_*_national_sc.json / _ni.json) is already in the snapshot.
RUNTIME_EXCLUDES = [
    "*.zip",
    "dz22_shp/*",
    "scotland_oa_csvs/*",
    "ni_main_statistics/*",
]
RUNTIME_KEEP = [
    "scotland_oa_csvs/.downloaded",
    "ni_main_statistics/.downloaded",
]

ALWAYS_EXCLUDE = ["*.tmp", "*.partial", "snapshots/*", ".DS_Store"]


# ─── shared helpers ──────────────────────────────────────────────────────────


def _sha256_file(path: Path, chunk: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(chunk), b""):
            digest.update(block)
    return digest.hexdigest()


def _human(size: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def _iter_files(data_dir: Path) -> Iterable[Path]:
    for path in sorted(data_dir.rglob("*")):
        if path.is_file():
            yield path


def _matches(rel: str, patterns: list[str]) -> bool:
    return any(fnmatch.fnmatch(rel, pattern) for pattern in patterns)


def _selected_files(data_dir: Path, profile: str) -> list[Path]:
    excludes = list(ALWAYS_EXCLUDE)
    if profile == "runtime":
        excludes += RUNTIME_EXCLUDES

    selected = []
    for path in _iter_files(data_dir):
        rel = path.relative_to(data_dir).as_posix()
        if rel in RUNTIME_KEEP:
            selected.append(path)
            continue
        if _matches(rel, excludes):
            continue
        selected.append(path)
    return selected


def _git_commit() -> Optional[str]:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            cwd=str(_API_ROOT),
            timeout=5,
        )
        return result.stdout.strip() or None
    except Exception:
        return None


def _load_catalogs() -> tuple[dict, dict, dict]:
    """Import the app's dataset catalogues. Returns ({}, {}, {}) if unavailable."""
    try:
        from services.dataset_config import CENSUS_DATASETS
        from scotland import SCOTLAND_INDICATOR_MAP
        from northern_ireland import NI_INDICATOR_MAP

        return CENSUS_DATASETS, SCOTLAND_INDICATOR_MAP, NI_INDICATOR_MAP
    except Exception as exc:  # pragma: no cover - only when run outside the app tree
        logger.warning(f"Could not import dataset catalogues ({exc}); coverage checks skipped")
        return {}, {}, {}


def expected_files() -> dict[str, dict]:
    """The cache files a fully-warmed DATA_DIR should contain, grouped.

    `required=False` groups are best-effort: the app derives Scotland and NI
    indicators from published source tables and legitimately cannot produce
    every one of them (the extractor logs a warning and moves on). Warming
    again will not conjure those, so they must not fail verification.
    """
    census, scotland, ni = _load_catalogs()
    sc_ids = sorted(set(scotland) | {"population_density", "population_total"})
    ni_ids = sorted(set(ni) | {"population_density", "population_total"})

    def group(names: list[str], required: bool = True) -> dict:
        return {"files": names, "required": required}

    return {
        "boundaries": group([
            "boundaries_national_bsc.geojson",
            "boundaries_scotland_dz22.geojson",
            "boundaries_ni_dz21.geojson",
        ]),
        "adjacency": group([
            "adjacency_graph.json",
            "adjacency_graph_scotland.json",
            "adjacency_graph_ni.json",
        ]),
        "lookups": group([
            "oa22_dz22_lookup.json",
            "dz22_names.json",
            "lad_list.json",
            "ni_ms_a01.xlsx",
        ]),
        "markers": group([
            "scotland_oa_csvs/.downloaded",
            "ni_main_statistics/.downloaded",
        ]),
        "elections": group([
            "elections_pcon24_bgc.geojson",
            "elections_psephology.db",
            "elections_wd24_bgc.geojson",
            "elections_local_20240502_results.json",
        ]),
        "datasets_ew": group([f"data_{ds}_national.json" for ds in sorted(census)]),
        "datasets_sc": group(
            [f"data_{ds}_national_sc.json" for ds in sc_ids], required=False
        ),
        "datasets_ni": group(
            [f"data_{ds}_national_ni.json" for ds in ni_ids], required=False
        ),
    }


# ─── warm ────────────────────────────────────────────────────────────────────


async def cmd_warm(args) -> int:
    import httpx

    base = args.base_url.rstrip("/")
    logger.info(f"Warming via {base}")

    async with httpx.AsyncClient(timeout=args.timeout, base_url=base) as client:
        if not await _wait_for_ready(client, args.ready_timeout):
            return 1

        catalog = (await client.get("/api/datasets")).json()
        dataset_ids = [
            ds["id"] for group in catalog.get("categories", {}).values() for ds in group
        ]
        logger.info(f"{len(dataset_ids)} datasets in catalogue")

        await _get(client, "/api/lad/list", "lad_list")

        for name, params in (
            ("ge_2024", {"year": "2024"}),
            ("ge_2019", {"year": "2019"}),
        ):
            await _get(client, "/api/elections/ge/overlay", name, params=params)
        await _get(client, "/api/elections/local/overlay", "local_2024", params={"year": "2024"})

        await _warm_datasets(client, dataset_ids, None, args.concurrency)

        lads = await _resolve_lads(client, args.lads)
        if lads:
            logger.info(
                f"Warming {len(lads)} LAD(s) — boundaries"
                + (" + all datasets" if args.lad_datasets else "")
            )
            for index, lad in enumerate(lads, 1):
                logger.info(f"[{index}/{len(lads)}] {lad}")
                for resolution in args.lad_resolutions.split(","):
                    await _get(
                        client,
                        "/api/boundaries/lsoa",
                        f"boundaries {lad}/{resolution}",
                        params={"lad_code": lad, "resolution": resolution.strip()},
                    )
                if args.lad_datasets:
                    await _warm_datasets(client, dataset_ids, lad, args.concurrency)

    logger.info("Warm complete")
    return 0


async def _wait_for_ready(client, ready_timeout: int) -> bool:
    """Block until the startup prefetch has produced everything it is going to.

    Boundaries and overlays are all-or-nothing, so those are hard requirements.
    The SC/NI indicator counts are not: the extractor skips indicators it cannot
    derive, so we wait for the counts to stop moving rather than for a target.
    """
    deadline = time.monotonic() + ready_timeout
    last = None
    stable_since: Optional[tuple[int, int]] = None
    stable_polls = 0

    while time.monotonic() < deadline:
        try:
            health = (await client.get("/api/health", timeout=30)).json()
        except Exception as exc:
            logger.info(f"  waiting for API ({exc.__class__.__name__})...")
            await asyncio.sleep(5)
            continue

        overlays = set(health.get("election_overlays_ready") or [])
        counts = (
            health.get("scotland_data_indicators", 0),
            health.get("ni_data_indicators", 0),
        )
        core_ready = (
            health.get("boundaries_ready")
            and health.get("scotland_boundaries_ready")
            and health.get("ni_boundaries_ready")
            and {"ge_2024", "ge_2019", "local_2024"} <= overlays
        )

        if core_ready and all(counts):
            stable_polls = stable_polls + 1 if counts == stable_since else 0
            stable_since = counts
            if stable_polls >= 2:
                logger.info(
                    f"Startup prefetch settled (Scotland {counts[0]} / NI {counts[1]} indicators)"
                )
                return True

        summary = (
            f"  boundaries EW={bool(health.get('boundaries_ready'))} "
            f"SC={bool(health.get('scotland_boundaries_ready'))} "
            f"NI={bool(health.get('ni_boundaries_ready'))} | "
            f"SC datasets={counts[0]} NI datasets={counts[1]} | "
            f"overlays={sorted(overlays)}"
        )
        if summary != last:
            logger.info(summary)
            last = summary
        await asyncio.sleep(10)

    logger.error(
        f"Startup prefetch did not settle within {ready_timeout}s. "
        "Check `docker compose logs api` — a failed upstream download leaves gaps in the snapshot."
    )
    return False


async def _warm_datasets(client, dataset_ids: list[str], lad: Optional[str], concurrency: int):
    semaphore = asyncio.Semaphore(concurrency)
    done = 0
    total = len(dataset_ids)

    async def one(dataset_id: str):
        nonlocal done
        async with semaphore:
            params = {"lad_code": lad} if lad else None
            ok = await _get(client, f"/api/lsoa/data/{dataset_id}", dataset_id, params=params, quiet=True)
            done += 1
            scope = lad or "national"
            logger.info(f"  [{done}/{total}] {dataset_id} ({scope}) {'ok' if ok else 'FAILED'}")

    await asyncio.gather(*(one(dataset_id) for dataset_id in dataset_ids))


async def _get(client, path: str, label: str, params: dict | None = None, quiet: bool = False) -> bool:
    for attempt in range(3):
        try:
            resp = await client.get(path, params=params)
            resp.raise_for_status()
            if not quiet:
                logger.info(f"  {label}: ok ({_human(len(resp.content))})")
            return True
        except Exception as exc:
            if attempt == 2:
                logger.warning(f"  {label}: FAILED — {exc}")
                return False
            await asyncio.sleep(2 ** attempt)
    return False


async def _resolve_lads(client, spec: Optional[str]) -> list[str]:
    if not spec:
        return []
    if spec != "all":
        return [code.strip() for code in spec.split(",") if code.strip()]
    lads = (await client.get("/api/lad/list")).json().get("lads", [])
    return [lad["code"] for lad in lads]


# ─── pack ────────────────────────────────────────────────────────────────────


def cmd_pack(args) -> int:
    data_dir = Path(args.data_dir)
    if not data_dir.is_dir():
        logger.error(f"No such data directory: {data_dir}")
        return 1

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d")
    name = args.name or f"census-data-{args.profile}-{stamp}"
    archive_path = out_dir / f"{name}.tar.gz"
    manifest_path = out_dir / f"{name}.manifest.json"

    files = _selected_files(data_dir, args.profile)
    if not files:
        logger.error(f"{data_dir} is empty — run `warm` first")
        return 1

    total_bytes = sum(path.stat().st_size for path in files)
    logger.info(
        f"Packing {len(files)} files ({_human(total_bytes)}) from {data_dir} "
        f"[profile={args.profile}]"
    )

    entries = []
    with tarfile.open(archive_path, "w:gz", compresslevel=args.compresslevel) as tar:
        for index, path in enumerate(files, 1):
            rel = path.relative_to(data_dir).as_posix()
            tar.add(path, arcname=rel)
            entries.append(
                {
                    "path": rel,
                    "bytes": path.stat().st_size,
                    "sha256": _sha256_file(path) if not args.skip_hashes else None,
                }
            )
            if index % 25 == 0 or index == len(files):
                logger.info(f"  [{index}/{len(files)}] {rel}")

    archive_bytes = archive_path.stat().st_size
    manifest = {
        "schema": MANIFEST_SCHEMA,
        "name": name,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "profile": args.profile,
        "git_commit": _git_commit(),
        "source_data_dir": str(data_dir),
        "archive": {
            "filename": archive_path.name,
            "bytes": archive_bytes,
            "sha256": _sha256_file(archive_path),
        },
        "contents": {"files": len(files), "uncompressed_bytes": total_bytes},
        "coverage": _coverage(data_dir),
        "files": entries,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2))

    ratio = f", {archive_bytes / total_bytes * 100:.0f}% of uncompressed" if total_bytes else ""
    logger.info(f"\nArchive:  {archive_path}  ({_human(archive_bytes)}{ratio})")
    logger.info(f"Manifest: {manifest_path}")
    logger.info(f"sha256:   {manifest['archive']['sha256']}")
    _report_coverage(manifest["coverage"])
    return 0


def _coverage(data_dir: Path) -> dict:
    coverage = {}
    for group, spec in expected_files().items():
        names = spec["files"]
        present = [name for name in names if (data_dir / name).exists()]
        coverage[group] = {
            "expected": len(names),
            "present": len(present),
            "required": spec["required"],
            "missing": sorted(set(names) - set(present)),
        }
    coverage["lad_boundaries_cached"] = len(list(data_dir.glob("boundaries_E*.geojson")))
    coverage["lsoa_details_cached"] = len(list(data_dir.glob("detail_*.json")))
    return coverage


def _required_gaps(coverage: dict) -> int:
    return sum(
        len(stats["missing"])
        for stats in coverage.values()
        if isinstance(stats, dict) and stats.get("required")
    )


def _report_coverage(coverage: dict) -> None:
    logger.info("\nCoverage:")
    for group, stats in coverage.items():
        if not isinstance(stats, dict):
            logger.info(f"  {group}: {stats}")
            continue
        if not stats["missing"]:
            mark = "ok  "
        elif stats["required"]:
            mark = "GAP "
        else:
            mark = "part"
        logger.info(f"  [{mark}] {group}: {stats['present']}/{stats['expected']}")
        if stats["missing"]:
            for name in stats["missing"][:10]:
                logger.info(f"           missing {name}")
            if len(stats["missing"]) > 10:
                logger.info(f"           ... and {len(stats['missing']) - 10} more")

    if _required_gaps(coverage):
        logger.warning(
            "\n[GAP] Required cache files are missing — requests for those will still hit a "
            "primary source. Run `warm`, then pack again."
        )
    partial = [
        group
        for group, stats in coverage.items()
        if isinstance(stats, dict) and stats["missing"] and not stats["required"]
    ]
    if partial:
        logger.info(
            f"\n[part] {', '.join(partial)} are incomplete because the app's extractor cannot "
            "derive those indicators from the published source tables (see `docker compose logs api`). "
            "Warming again will not add them; the snapshot is still complete for what the app serves."
        )


# ─── push / restore ──────────────────────────────────────────────────────────


def cmd_push(args) -> int:
    archive = Path(args.archive)
    if not archive.exists():
        logger.error(f"No such archive: {archive}")
        return 1

    manifest = archive.with_suffix("").with_suffix(".manifest.json")
    if not manifest.exists():
        manifest = archive.parent / f"{archive.name.split('.tar')[0]}.manifest.json"

    uploads = [archive] + ([manifest] if manifest.exists() else [])
    dest = args.dest.rstrip("/") + "/"

    for path in uploads:
        _upload(path, dest + path.name)
        logger.info(f"  uploaded {path.name} ({_human(path.stat().st_size)})")

    if args.latest and manifest.exists():
        _upload(manifest, dest + "latest.manifest.json")
        logger.info("  uploaded latest.manifest.json")

    logger.info(f"\nPublished to {dest}")
    logger.info(f"Restore with:\n  CENSUS_SNAPSHOT_URL={dest}{archive.name}")
    return 0


def _upload(path: Path, target: str) -> None:
    scheme = urlparse(target).scheme
    if scheme == "file" or not scheme:
        out = Path(target[len("file://"):] if scheme else target)
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, out)
        return
    if scheme == "s3":
        _s3_upload(path, target)
        return
    raise SystemExit(f"Unsupported destination scheme '{scheme}://' (use s3:// or file://)")


def _s3_upload(path: Path, target: str) -> None:
    parsed = urlparse(target)
    bucket, key = parsed.netloc, parsed.path.lstrip("/")
    try:
        import boto3  # type: ignore

        boto3.client("s3", endpoint_url=os.environ.get("AWS_ENDPOINT_URL")).upload_file(
            str(path), bucket, key
        )
        return
    except ImportError:
        pass

    if shutil.which("aws") is None:
        raise SystemExit(
            "S3 upload needs either boto3 (`pip install boto3`) or the AWS CLI on PATH."
        )
    cmd = ["aws", "s3", "cp", str(path), target]
    if os.environ.get("AWS_ENDPOINT_URL"):
        cmd += ["--endpoint-url", os.environ["AWS_ENDPOINT_URL"]]
    subprocess.run(cmd, check=True)


def cmd_restore(args) -> int:
    data_dir = Path(args.data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)

    existing = [path for path in data_dir.iterdir() if not path.name.startswith(".")]
    if existing and not args.force:
        logger.info(
            f"{data_dir} already has {len(existing)} entries — skipping restore (use --force to overwrite)"
        )
        return 0

    source = args.source or os.environ.get("CENSUS_SNAPSHOT_URL")
    if not source:
        logger.error("No snapshot source given (--from or CENSUS_SNAPSHOT_URL)")
        return 1

    with tempfile.TemporaryDirectory() as tmp:
        local = _download(source, Path(tmp))
        manifest = _download_manifest(source, Path(tmp))

        if manifest:
            expected_hash = manifest.get("archive", {}).get("sha256")
            if expected_hash:
                logger.info("Verifying checksum...")
                actual = _sha256_file(local)
                if actual != expected_hash:
                    logger.error(f"Checksum mismatch\n  expected {expected_hash}\n  got      {actual}")
                    return 1
                logger.info("  checksum ok")
            logger.info(
                f"Snapshot {manifest.get('name')} "
                f"(profile={manifest.get('profile')}, created={manifest.get('created_at')})"
            )

        logger.info(f"Extracting into {data_dir}...")
        with tarfile.open(local, "r:gz") as tar:
            _safe_extract(tar, data_dir)

    count = sum(1 for _ in _iter_files(data_dir))
    logger.info(f"Restored {count} files into {data_dir}")
    return 0


def _safe_extract(tar: tarfile.TarFile, dest: Path) -> None:
    """Extract, refusing any member that would escape dest."""
    resolved_dest = dest.resolve()
    for member in tar.getmembers():
        target = (resolved_dest / member.name).resolve()
        if not str(target).startswith(str(resolved_dest) + os.sep):
            raise SystemExit(f"Refusing unsafe path in archive: {member.name}")
        if member.issym() or member.islnk():
            raise SystemExit(f"Refusing link member in archive: {member.name}")
    try:
        tar.extractall(dest, filter="data")
    except TypeError:  # Python < 3.12
        tar.extractall(dest)


def _download(source: str, tmp: Path) -> Path:
    parsed = urlparse(source)
    target = tmp / Path(parsed.path).name

    if parsed.scheme in ("", "file"):
        origin = Path(parsed.path if parsed.scheme == "file" else source)
        logger.info(f"Copying {origin}...")
        shutil.copy2(origin, target)
        return target

    if parsed.scheme == "s3":
        _s3_download(source, target)
        return target

    if parsed.scheme in ("http", "https"):
        import httpx

        logger.info(f"Downloading {source}...")
        with httpx.stream("GET", source, timeout=600.0, follow_redirects=True) as resp:
            resp.raise_for_status()
            total = int(resp.headers.get("content-length", 0))
            written = 0
            with target.open("wb") as handle:
                for chunk in resp.iter_bytes(1024 * 1024):
                    handle.write(chunk)
                    written += len(chunk)
                    if total and written % (32 * 1024 * 1024) < 1024 * 1024:
                        logger.info(f"  {_human(written)} / {_human(total)}")
        logger.info(f"  downloaded {_human(target.stat().st_size)}")
        return target

    raise SystemExit(f"Unsupported source scheme '{parsed.scheme}://'")


def _s3_download(source: str, target: Path) -> None:
    parsed = urlparse(source)
    bucket, key = parsed.netloc, parsed.path.lstrip("/")
    try:
        import boto3  # type: ignore

        logger.info(f"Downloading {source}...")
        boto3.client("s3", endpoint_url=os.environ.get("AWS_ENDPOINT_URL")).download_file(
            bucket, key, str(target)
        )
        return
    except ImportError:
        pass

    if shutil.which("aws") is None:
        raise SystemExit(
            "S3 download needs either boto3 (`pip install boto3`) or the AWS CLI on PATH. "
            "A presigned/public https:// URL works without either."
        )
    cmd = ["aws", "s3", "cp", source, str(target)]
    if os.environ.get("AWS_ENDPOINT_URL"):
        cmd += ["--endpoint-url", os.environ["AWS_ENDPOINT_URL"]]
    subprocess.run(cmd, check=True)


def _download_manifest(source: str, tmp: Path) -> Optional[dict]:
    """Best-effort fetch of the sibling <name>.manifest.json."""
    base = source.split(".tar")[0]
    candidate = f"{base}.manifest.json"
    try:
        path = _download(candidate, tmp)
        return json.loads(path.read_text())
    except Exception:
        logger.info("  no sibling manifest found — skipping checksum verification")
        return None


# ─── verify ──────────────────────────────────────────────────────────────────


def cmd_verify(args) -> int:
    data_dir = Path(args.data_dir)
    if not data_dir.is_dir():
        logger.error(f"No such data directory: {data_dir}")
        return 1

    coverage = _coverage(data_dir)
    files = _selected_files(data_dir, "full")
    total = sum(path.stat().st_size for path in files)
    logger.info(f"{data_dir}: {len(files)} files, {_human(total)}")
    _report_coverage(coverage)

    gaps = _required_gaps(coverage)
    if gaps:
        logger.warning(f"\n{gaps} required file(s) missing")
        return 1 if args.strict else 0

    logger.info(
        "\nEvery required cache file is present — a cold start from this data directory "
        "contacts no primary source."
    )
    return 0


# ─── cli ─────────────────────────────────────────────────────────────────────


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="snapshot",
        description="Create, publish, and restore offline snapshots of the app's data directory.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    warm = sub.add_parser("warm", help="drive the running API until every cache file exists")
    warm.add_argument("--base-url", default=DEFAULT_BASE_URL)
    warm.add_argument("--timeout", type=float, default=600.0, help="per-request timeout (s)")
    warm.add_argument(
        "--ready-timeout", type=int, default=3600, help="how long to wait for startup prefetch (s)"
    )
    warm.add_argument(
        "--concurrency", type=int, default=3, help="parallel dataset fetches (keep low; Nomis is shared)"
    )
    warm.add_argument(
        "--lads",
        help="also warm LAD-scoped caches: 'all' or a comma-separated list of LAD codes. "
             "Off by default — national scope is what a cold app loads.",
    )
    warm.add_argument("--lad-resolutions", default="bsc,bgc")
    warm.add_argument(
        "--lad-datasets",
        action="store_true",
        help="with --lads, also fetch every dataset per LAD (slow: datasets x LADs Nomis calls)",
    )
    warm.set_defaults(func=lambda args: asyncio.run(cmd_warm(args)))

    pack = sub.add_parser("pack", help="tar + manifest the data directory")
    pack.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    pack.add_argument("--out", default="/app/snapshots")
    pack.add_argument("--name", help="archive basename (default census-data-<profile>-<date>)")
    pack.add_argument(
        "--profile",
        choices=["runtime", "full"],
        default="runtime",
        help="runtime: drop raw source archives and extracted corpora the app no longer reads. "
             "full: everything, byte for byte.",
    )
    pack.add_argument("--compresslevel", type=int, default=6)
    pack.add_argument("--skip-hashes", action="store_true", help="skip per-file sha256 (faster)")
    pack.set_defaults(func=cmd_pack)

    push = sub.add_parser("push", help="upload an archive + manifest to s3:// or file://")
    push.add_argument("archive")
    push.add_argument("--dest", required=True, help="e.g. s3://my-bucket/census-snapshots/")
    push.add_argument(
        "--latest", action="store_true", help="also write latest.manifest.json alongside"
    )
    push.set_defaults(func=cmd_push)

    restore = sub.add_parser("restore", help="download + extract a snapshot into the data directory")
    restore.add_argument("--from", dest="source", help="https://, s3://, or file:// archive URL")
    restore.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    restore.add_argument("--force", action="store_true", help="overwrite a non-empty data dir")
    restore.set_defaults(func=cmd_restore)

    verify = sub.add_parser("verify", help="report which cache files are missing")
    verify.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    verify.add_argument("--strict", action="store_true", help="exit 1 if anything is missing")
    verify.set_defaults(func=cmd_verify)

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args) or 0


if __name__ == "__main__":
    raise SystemExit(main())
