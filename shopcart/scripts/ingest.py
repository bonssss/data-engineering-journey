"""Download a monthly NYC TLC Yellow Taxi Parquet file into the Bronze layer.

The source file is written to a ``.part`` file first and only promoted to its
final name after DuckDB can read it, so a failed download never leaves a
corrupt Bronze artifact behind. Transient network failures are retried with
exponential backoff, which matters for unattended scheduled runs.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.request import Request, urlopen

# Allow both ``python scripts/ingest.py`` and ``python -m scripts.ingest``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import (  # noqa: E402
    DEFAULT_LOG_LEVEL,
    DEFAULT_MONTH,
    parse_month,
    resolve_paths,
    source_url,
)
from scripts.logging_config import configure_logging, get_logger  # noqa: E402
from scripts.schema_contract import check_schema, validate_schema  # noqa: E402
from scripts.state import month_state, update_month_state  # noqa: E402

logger = get_logger(__name__)

CHUNK_SIZE = 1024 * 1024
TIMEOUT_SECONDS = 60
DEFAULT_RETRIES = 3
RETRY_BACKOFF_SECONDS = 2


@dataclass(frozen=True)
class IngestResult:
    path: Path
    month: str
    url: str
    downloaded: bool
    sha256: str | None = None
    rows: int | None = None


def open_url(url: str | Request, retries: int = DEFAULT_RETRIES, *, method: str | None = None):
    """Open ``url``, retrying transient failures with exponential backoff."""
    if retries < 1:
        raise ValueError("retries must be at least 1")

    for attempt in range(1, retries + 1):
        try:
            request = url
            if method is not None:
                request = Request(url, method=method)
            return urlopen(request, timeout=TIMEOUT_SECONDS)
        except Exception:
            if attempt == retries:
                raise
            delay = RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
            logger.warning(
                "Request attempt %d/%d failed; retrying in %ds",
                attempt,
                retries,
                delay,
            )
            time.sleep(delay)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        while chunk := source.read(CHUNK_SIZE):
            digest.update(chunk)
    return digest.hexdigest()


def remote_metadata(month: str, retries: int = DEFAULT_RETRIES) -> dict:
    """Return remote size and ETag so unchanged sources can be skipped."""
    month = parse_month(month)
    with open_url(source_url(month), retries, method="HEAD") as response:
        return {
            "size": int(response.headers["Content-Length"]),
            "etag": response.headers.get("ETag", ""),
        }


def remote_size(month: str, retries: int = DEFAULT_RETRIES) -> int:
    """Return the byte size of the remote file using a HEAD request."""
    return remote_metadata(month, retries)["size"]


def ensure_raw(
    month: str,
    force: bool = False,
    target: Path | None = None,
    retries: int = DEFAULT_RETRIES,
) -> IngestResult:
    """Return the Bronze file for ``month``, downloading it when necessary."""
    month = parse_month(month)
    paths = resolve_paths(month)
    destination = Path(target) if target is not None else paths.raw
    url = source_url(month)

    known_source = month_state(month).get("source", {})
    if destination.exists() and not force:
        if not known_source:
            # Unknown provenance: trust the local file and record its metadata.
            update_month_state(
                month,
                source={
                    "url": url,
                    "size": destination.stat().st_size,
                    "sha256": file_sha256(destination),
                    "etag": "",
                },
            )
            validate_schema(destination)
            logger.info("Bronze file already exists: %s", destination)
            return IngestResult(path=destination, month=month, url=url, downloaded=False)
        else:
            remote = remote_metadata(month, retries)
            unchanged = (
                bool(known_source.get("etag"))
                and remote["etag"] == known_source["etag"]
                and remote["size"] == known_source.get("size")
            )
            if unchanged:
                validate_schema(destination)
                logger.info("Remote source unchanged: %s", destination)
                return IngestResult(
                    path=destination, month=month, url=url, downloaded=False
                )
            logger.info("Remote source changed; re-downloading %s", url)

    import duckdb

    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_suffix(destination.suffix + ".part")
    digest = hashlib.sha256()

    logger.info("Downloading %s", url)
    etag = ""
    try:
        with open_url(url, retries) as response, partial.open("wb") as output:
            etag = response.headers.get("ETag", "")
            while chunk := response.read(CHUNK_SIZE):
                output.write(chunk)
                digest.update(chunk)

        connection = duckdb.connect()
        try:
            rows = connection.execute(
                "SELECT COUNT(*) FROM read_parquet(?)", [str(partial)]
            ).fetchone()[0]
            schema_report = check_schema(partial, con=connection)
        finally:
            connection.close()

        partial.replace(destination)
    finally:
        if partial.exists():
            partial.unlink()

    update_month_state(
        month,
        source={
            "url": url,
            "size": destination.stat().st_size,
            "etag": etag,
            "sha256": digest.hexdigest(),
            "rows": rows,
        },
        schema={
            "columns": schema_report.observed,
            "added_columns": list(schema_report.added),
        },
    )
    logger.info("Saved %s (%s rows)", destination, f"{rows:,}")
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
    parser.add_argument(
        "--retries",
        type=int,
        default=DEFAULT_RETRIES,
        help="Number of attempts for transient request failures (default: %(default)s)",
    )
    parser.add_argument(
        "--log-level",
        default=DEFAULT_LOG_LEVEL,
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: %(default)s)",
    )
    args = parser.parse_args(argv)
    configure_logging(args.log_level)

    try:
        month = parse_month(args.month)
        url = source_url(month)
        if args.dry_run:
            logger.info("Month: %s", month)
            logger.info("URL: %s", url)
            logger.info("Remote size: %s bytes", f"{remote_size(month, args.retries):,}")
            return 0

        result = ensure_raw(month, force=args.force, retries=args.retries)
        logger.info("Month: %s", result.month)
        logger.info("URL: %s", result.url)
        logger.info("File: %s", result.path)
        logger.info("Downloaded: %s", "yes" if result.downloaded else "no (already present)")
        if result.sha256:
            logger.info("SHA-256: %s", result.sha256)
        if result.rows is not None:
            logger.info("Rows: %s", f"{result.rows:,}")
        return 0
    except Exception as error:
        logger.error("INGESTION FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
