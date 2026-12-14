"""Download a monthly NYC TLC Yellow Taxi Parquet file into the Bronze layer.

The source file is written to a ``.part`` file first and only promoted to its
final name after DuckDB can read it, so a failed download never leaves a
corrupt Bronze artifact behind.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from dataclasses import dataclass
from pathlib import Path
from urllib.request import Request, urlopen

# Allow both ``python scripts/ingest.py`` and ``python -m scripts.ingest``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import (  # noqa: E402
    DEFAULT_MONTH,
    parse_month,
    resolve_paths,
    source_url,
)

CHUNK_SIZE = 1024 * 1024
TIMEOUT_SECONDS = 60


@dataclass(frozen=True)
class IngestResult:
    path: Path
    month: str
    url: str
    downloaded: bool
    sha256: str | None = None
    rows: int | None = None


def remote_size(month: str) -> int:
    """Return the byte size of the remote file using a HEAD request."""
    month = parse_month(month)
    with urlopen(
        Request(source_url(month), method="HEAD"), timeout=TIMEOUT_SECONDS
    ) as response:
        return int(response.headers["Content-Length"])


def ensure_raw(month: str, force: bool = False, target: Path | None = None) -> IngestResult:
    """Return the Bronze file for ``month``, downloading it when necessary."""
    month = parse_month(month)
    paths = resolve_paths(month)
    destination = Path(target) if target is not None else paths.raw
    url = source_url(month)

    if destination.exists() and not force:
        print(f"Bronze file already exists: {destination}")
        return IngestResult(path=destination, month=month, url=url, downloaded=False)

    import duckdb

    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_suffix(destination.suffix + ".part")
    digest = hashlib.sha256()

    print(f"Downloading {url}")
    try:
        with urlopen(url, timeout=TIMEOUT_SECONDS) as response, partial.open("wb") as output:
            while chunk := response.read(CHUNK_SIZE):
                output.write(chunk)
                digest.update(chunk)

        connection = duckdb.connect()
        try:
            rows = connection.execute(
                "SELECT COUNT(*) FROM read_parquet(?)", [str(partial)]
            ).fetchone()[0]
        finally:
            connection.close()

        partial.replace(destination)
    finally:
        if partial.exists():
            partial.unlink()

    print(f"Saved {destination} ({rows:,} rows)")
    return IngestResult(
        path=destination,
        month=month,
        url=url,
        downloaded=True,
        sha256=digest.hexdigest(),
        rows=rows,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Download a monthly NYC TLC Yellow Taxi Parquet file."
    )
    parser.add_argument(
        "--month",
        default=DEFAULT_MONTH,
        help="Dataset month in YYYY-MM format (default: %(default)s)",
    )
    parser.add_argument(
        "--force", action="store_true", help="Re-download even if the file exists"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show the resolved URL and remote size without downloading",
    )
    args = parser.parse_args(argv)

    try:
        month = parse_month(args.month)
        url = source_url(month)
        if args.dry_run:
            print(f"Month: {month}")
            print(f"URL: {url}")
            print(f"Remote size: {remote_size(month):,} bytes")
            return 0

        result = ensure_raw(month, force=args.force)
        print(f"Month: {result.month}")
        print(f"URL: {result.url}")
        print(f"File: {result.path}")
        print(f"Downloaded: {'yes' if result.downloaded else 'no (already present)'}")
        if result.sha256:
            print(f"SHA-256: {result.sha256}")
        if result.rows is not None:
            print(f"Rows: {result.rows:,}")
        return 0
    except Exception as error:
        print(f"INGESTION FAILED: {error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
