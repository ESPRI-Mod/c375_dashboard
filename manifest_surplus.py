#!/usr/bin/env python3
"""Report ESGpull database rows and data-tree files not required by the manifest.

The manifest (one URL per line) is the single source of truth.  A database
``File`` row is required when its HTTPS-normalized URL appears in the manifest.
An on-disk file is required when its DRS location plus filename matches a
manifest URL.  Everything else is surplus.

Removable absolute paths are printed to stdout, one per line, so the output can
be piped into ``xargs rm`` after review.  A detailed tab-separated report is
written to ``--report``.  Nothing in the ESGpull database or the data tree is
modified.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

from manifest_esgpull import (
    make_esgpull,
    manifest_local_path,
    normalize_search_url,
    read_manifest,
)


def manifest_wanted(records: list) -> tuple[set[str], set[tuple[str, str]], set[tuple[str, str]]]:
    """Index a manifest's records by URL, DRS location, and file identity."""
    wanted_urls: set[str] = set()
    wanted_locations: set[tuple[str, str]] = set()
    wanted_identities: set[tuple[str, str]] = set()
    for record in records:
        if record.error or record.dataset_id is None:
            continue
        wanted_urls.add(normalize_search_url(record.url))
        drs_dir, filename = manifest_local_path(record.url)
        wanted_locations.add((drs_dir, filename))
        wanted_identities.add((record.dataset_id, filename))
    return wanted_urls, wanted_locations, wanted_identities


def db_surplus_rows(
    files,
    data_root: Path,
    wanted_urls: set[str],
    wanted_identities: set[tuple[str, str]],
) -> list[dict[str, object]]:
    """Classify ESGpull File rows whose URL is absent from the manifest."""
    rows: list[dict[str, object]] = []
    for file in files:
        url = normalize_search_url(file.url)
        if url in wanted_urls:
            continue
        local_path = Path(file.local_path) if file.local_path else Path("")
        path = data_root / local_path / file.filename
        rows.append(
            {
                "kind": "db",
                "path": str(path),
                "url": file.url,
                "dataset_id": file.dataset_id,
                "filename": file.filename,
                "status": file.status.name if hasattr(file.status, "name") else str(file.status),
                "sha": file.sha,
                "file_id": file.file_id,
                "size": file.size,
                "note": (
                    "identity matches a manifest URL (replica)"
                    if (file.dataset_id, file.filename) in wanted_identities
                    else ""
                ),
            }
        )
    return rows


def disk_surplus_paths(
    data_root: Path,
    wanted_locations: set[tuple[str, str]],
) -> list[str]:
    """Walk the data tree for files whose DRS location is not in the manifest."""
    if not data_root.is_dir():
        return []
    extra: list[str] = []
    for dirpath, dirnames, filenames in os.walk(data_root, followlinks=False):
        dirnames[:] = sorted(
            d for d in dirnames if not d.startswith(".")
        )
        rel_dir = os.path.relpath(dirpath, data_root)
        rel_dir = "" if rel_dir == "." else rel_dir.replace(os.sep, "/")
        for filename in filenames:
            if (rel_dir, filename) in wanted_locations:
                continue
            extra.append(os.path.join(dirpath, filename))
    return extra


def write_report(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "kind", "path", "url", "dataset_id", "filename",
        "status", "sha", "file_id", "size", "note",
    ]
    with path.open("w", encoding="utf-8", newline="") as handle:
        handle.write("\t".join(fields) + "\n")
        for row in rows:
            values = [str(row.get(field) or "") for field in fields]
            handle.write(
                "\t".join(
                    value.replace("\t", " ").replace("\n", " ")
                    for value in values
                )
                + "\n"
            )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=Path("manifest.txt"))
    parser.add_argument("--esgpull-root", type=Path, required=True)
    parser.add_argument(
        "--report", type=Path, default=Path("outputs/manifest_surplus.tsv")
    )
    parser.add_argument(
        "--paths", type=Path, default=Path("outputs/manifest_surplus_paths.txt")
    )
    parser.add_argument(
        "--db-only", action="store_true", help="compare the database only"
    )
    parser.add_argument(
        "--disk-only", action="store_true", help="compare the data tree only"
    )
    args = parser.parse_args(argv)

    records, duplicates = read_manifest(args.manifest)
    wanted_urls, wanted_locations, wanted_identities = manifest_wanted(records)
    print(
        f"Manifest: {len(wanted_urls):,} wanted URLs "
        f"({duplicates:,} duplicate lines ignored).",
        file=sys.stderr,
        flush=True,
    )

    rows: list[dict[str, object]] = []
    if not args.db_only:
        esg = make_esgpull(args.esgpull_root)
        data_root = esg.config.paths.data
        print(f"Data tree: {data_root}", file=sys.stderr, flush=True)
        from esgpull.models import File
        import sqlalchemy as sa

        files = esg.db.session.scalars(
            sa.select(File).execution_options(yield_per=2_000)
        )
        rows.extend(db_surplus_rows(files, data_root, wanted_urls, wanted_identities))
        db_count = sum(1 for row in rows if row["kind"] == "db")
        print(f"Surplus database rows: {db_count:,}", file=sys.stderr, flush=True)

        if not args.disk_only:
            disk_paths = disk_surplus_paths(data_root, wanted_locations)
            disk_seen = {row["path"] for row in rows if row["kind"] == "db"}
            for path in disk_paths:
                if path in disk_seen:
                    continue
                rows.append(
                    {
                        "kind": "disk",
                        "path": path,
                        "url": "",
                        "dataset_id": "",
                        "filename": os.path.basename(path),
                        "status": "",
                        "sha": "",
                        "file_id": "",
                        "size": "",
                        "note": "",
                    }
                )
            print(f"Surplus data-tree files: {len(disk_paths):,}", file=sys.stderr, flush=True)
    else:
        print("Database comparison skipped.", file=sys.stderr, flush=True)

    rows.sort(key=lambda row: (row["kind"], str(row["path"])))
    write_report(args.report, rows)

    removable = sorted({str(row["path"]) for row in rows})
    args.paths.parent.mkdir(parents=True, exist_ok=True)
    with args.paths.open("w", encoding="utf-8") as handle:
        handle.write("\n".join(removable) + ("\n" if removable else ""))
    for path in removable:
        print(path)

    print(
        f"Wrote {len(removable):,} removable paths to {args.paths} "
        f"and {len(rows):,} detail rows to {args.report}.",
        file=sys.stderr,
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
