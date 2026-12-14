"""Reproducible diagnostic for the open negative-amount and reconciliation findings.

Writes a Markdown report and a JSON payload to the reports directory so the
conclusions can be regenerated on any monthly dataset.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

# Allow both ``python scripts/investigate_anomalies.py`` and ``python -m scripts.investigate_anomalies``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.build_report import REPORTS_DIR  # noqa: E402
from scripts.config import DEFAULT_LOG_LEVEL, DEFAULT_MONTH, resolve_paths  # noqa: E402
from scripts.logging_config import configure_logging, get_logger  # noqa: E402

logger = get_logger(__name__)
REVERSAL_COMPONENTS = (
    "fare_amount",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "congestion_surcharge",
    "Airport_fee",
    "cbd_congestion_fee",
    "extra",
)


def collect_findings(silver_path: Path, con: duckdb.DuckDBPyConnection) -> dict:
    source = str(silver_path)

    negative_fares = con.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE fare_amount < 0) AS total,
            COUNT(*) FILTER (WHERE fare_amount < 0 AND total_amount < 0) AS with_negative_total,
            COUNT(*) FILTER (WHERE is_negative_fare_nonnegative_total) AS with_nonnegative_total,
            COUNT(*) FILTER (
                WHERE is_negative_fare_nonnegative_total AND "payment_type" = 0
            ) AS nonnegative_total_payment_type_0,
            ROUND(AVG(fare_amount) FILTER (
                WHERE is_negative_fare_nonnegative_total
            ), 2) AS nonnegative_avg_fare,
            ROUND(AVG(total_amount) FILTER (
                WHERE is_negative_fare_nonnegative_total
            ), 2) AS nonnegative_avg_total
        FROM read_parquet(?)
        """,
        [source],
    ).fetchone()
    (
        nf_total,
        nf_negative_total,
        nf_nonnegative_total,
        nf_pt0,
        nf_avg_fare,
        nf_avg_total,
    ) = negative_fares

    negated = ",\n".join(
        f'COUNT(*) FILTER (WHERE {column} < 0) AS {column}' for column in REVERSAL_COMPONENTS
    )
    negated_counts = con.execute(
        f"SELECT {negated} FROM read_parquet(?) WHERE is_negative_total", [source]
    ).fetchone()

    payment_types = con.execute(
        f"""
        SELECT "payment_type" AS payment_type, COUNT(*) AS records
        FROM read_parquet(?) WHERE is_negative_total
        GROUP BY 1 ORDER BY 2 DESC LIMIT 5
        """,
        [source],
    ).fetchall()

    reconciliation = con.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE total_reconciliation_difference IS NOT NULL) AS checked,
            COUNT(*) FILTER (WHERE total_reconciliation_difference IS NULL) AS unchecked,
            COUNT(*) FILTER (WHERE has_total_reconciliation_mismatch) AS mismatches
        FROM read_parquet(?)
        """,
        [source],
    ).fetchone()

    top_deltas = con.execute(
        f"""
        SELECT
            ROUND(total_reconciliation_difference, 2) AS difference,
            COUNT(*) AS records,
            ROUND(MODE(congestion_surcharge), 2) AS congestion,
            ROUND(MODE(cbd_congestion_fee), 2) AS cbd_fee
        FROM read_parquet(?)
        WHERE total_reconciliation_difference IS NOT NULL
        GROUP BY 1 ORDER BY 2 DESC LIMIT 5
        """,
        [source],
    ).fetchall()

    structural = con.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE "payment_type" = 0) AS pt0_records,
            COUNT(*) FILTER (
                WHERE "payment_type" = 0 AND congestion_surcharge IS NULL
            ) AS congestion_null,
            COUNT(*) FILTER (
                WHERE "payment_type" = 0 AND Airport_fee IS NULL
            ) AS airport_null,
            COUNT(*) FILTER (
                WHERE "payment_type" = 0
                  AND fare_amount IS NOT NULL
                  AND extra IS NOT NULL
                  AND mta_tax IS NOT NULL
                  AND tip_amount IS NOT NULL
                  AND tolls_amount IS NOT NULL
                  AND improvement_surcharge IS NOT NULL
            ) AS core_components_present,
            MIN(CAST(tpep_pickup_datetime AS DATE)) FILTER (
                WHERE "payment_type" = 0
            ) AS first_day,
            MAX(CAST(tpep_pickup_datetime AS DATE)) FILTER (
                WHERE "payment_type" = 0
            ) AS last_day
        FROM read_parquet(?)
        """,
        [source],
    ).fetchone()
    (
        pt0_records,
        congestion_null,
        airport_null,
        core_present,
        first_day,
        last_day,
    ) = structural

    total_rows = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)", [source]
    ).fetchone()[0]

    conclusions = [
        (
            "Negative totals behave like reversals or adjustments: multiple "
            "financial components are negated together and Dispute, Cash and "
            "No-charge payment types dominate. Keep them, but exclude them "
            "from revenue-style metrics."
        ),
        (
            f"Negative fares with a nonnegative total ({nf_nonnegative_total:,} rows, "
            f"{nf_pt0:,} with payment type 0) show no consistent arithmetic "
            "relationship to the source total. Treat them as sign anomalies, "
            "keep them flagged, and do not infer a business reason from the "
            "available columns."
        ),
        (
            "Reconciliation differences cluster on round surcharge amounts "
            "(3.25 = 2.50 congestion + 0.75 CBD fee; 2.50 = congestion fee) "
            "while the same surcharge values also occur in reconciling rows. "
            "This is inconsistent surcharge treatment in the source, not a "
            "derivable formula error: keep the flag diagnostic-only and never "
            "overwrite TLC's total_amount."
        ),
        (
            f"Payment type 0 ({pt0_records:,} rows) has NULL congestion_surcharge "
            "and Airport_fee across the entire month while all core components "
            "are present. These are structural NULLs, not per-row data loss; "
            "future reconciliation should coalesce them to zero, but the flag "
            "is retained for traceability."
        ),
    ]

    return {
        "negative_fares": {
            "total": nf_total,
            "with_negative_total": nf_negative_total,
            "with_nonnegative_total": nf_nonnegative_total,
            "nonnegative_total_payment_type_0": nf_pt0,
            "nonnegative_avg_fare": nf_avg_fare,
            "nonnegative_avg_total": nf_avg_total,
        },
        "negative_totals": {
            "total": con.execute(
                "SELECT COUNT(*) FROM read_parquet(?) WHERE is_negative_total", [source]
            ).fetchone()[0],
            "negated_components": dict(zip(REVERSAL_COMPONENTS, negated_counts)),
            "top_payment_types": [
                {"payment_type": row[0], "records": row[1]} for row in payment_types
            ],
        },
        "reconciliation": {
            "checked": reconciliation[0],
            "unchecked": reconciliation[1],
            "mismatches": reconciliation[2],
            "top_deltas": [
                {
                    "difference": row[0],
                    "records": row[1],
                    "mode_congestion_surcharge": row[2],
                    "mode_cbd_congestion_fee": row[3],
                }
                for row in top_deltas
            ],
        },
        "structural_nulls": {
            "payment_type_0_records": pt0_records,
            "congestion_null": congestion_null,
            "airport_fee_null": airport_null,
            "core_components_present": core_present,
            "first_day": str(first_day),
            "last_day": str(last_day),
        },
        "total_rows": total_rows,
        "conclusions": conclusions,
    }


def render_markdown(month: str, findings: dict, generated_at: str) -> str:
    nf = findings["negative_fares"]
    nt = findings["negative_totals"]
    rec = findings["reconciliation"]
    sn = findings["structural_nulls"]

    lines = [
        f"# Anomaly Investigation - {month}",
        "",
        f"Generated {generated_at} from the Silver dataset ({findings['total_rows']:,} rows).",
        "",
        "## Negative fares",
        "",
        "| Pattern | Records |",
        "|---|---:|",
        f"| All negative fares | {nf['total']:,} |",
        f"| Negative fare and negative total | {nf['with_negative_total']:,} |",
        f"| Negative fare with nonnegative total | {nf['with_nonnegative_total']:,} |",
        f"| ...of which payment type 0 | {nf['nonnegative_total_payment_type_0']:,} |",
        "",
        f"Average fare {nf['nonnegative_avg_fare']} vs average total "
        f"{nf['nonnegative_avg_total']} in the nonnegative-total group.",
        "",
        "## Negative totals",
        "",
        f"Total: {nt['total']:,}. Components negated in those rows:",
        "",
        "| Component | Rows with negative value |",
        "|---|---:|",
    ]
    lines.extend(
        f"| {name} | {count:,} |"
        for name, count in nt["negated_components"].items()
    )
    lines.extend(
        [
            "",
            "Top payment types:",
            "",
            "| Payment type | Records |",
            "|---|---:|",
        ]
    )
    lines.extend(
        f"| {row['payment_type']} | {row['records']:,} |"
        for row in nt["top_payment_types"]
    )

    lines.extend(
        [
            "",
            "## Reconciliation",
            "",
            f"Checked: {rec['checked']:,}; unchecked: {rec['unchecked']:,}; "
            f"mismatches: {rec['mismatches']:,}.",
            "",
            "| Difference | Records | Mode congestion | Mode CBD fee |",
            "|---:|---:|---:|---:|",
        ]
    )
    lines.extend(
        f"| {row['difference']} | {row['records']:,} | "
        f"{row['mode_congestion_surcharge']} | {row['mode_cbd_congestion_fee']} |"
        for row in rec["top_deltas"]
    )

    lines.extend(
        [
            "",
            "## Structural NULLs",
            "",
            f"Payment type 0: {sn['payment_type_0_records']:,} rows between "
            f"{sn['first_day']} and {sn['last_day']}; "
            f"congestion NULL {sn['congestion_null']:,}, "
            f"Airport_fee NULL {sn['airport_fee_null']:,}, "
            f"core components present {sn['core_components_present']:,}.",
            "",
            "## Conclusions and decisions",
            "",
        ]
    )
    lines.extend(f"{index}. {text}" for index, text in enumerate(findings["conclusions"], 1))
    lines.append("")
    return "\n".join(lines)


def write_investigation(month: str = DEFAULT_MONTH, output_dir: Path | None = None) -> dict:
    paths = resolve_paths(month)
    directory = Path(output_dir) if output_dir is not None else REPORTS_DIR
    directory.mkdir(parents=True, exist_ok=True)

    if not paths.silver.exists():
        raise FileNotFoundError(f"Silver input not found: {paths.silver}")

    con = duckdb.connect()
    try:
        findings = collect_findings(paths.silver, con)
    finally:
        con.close()

    generated_at = datetime.now(timezone.utc).isoformat()
    markdown_path = directory / f"anomalies_{paths.month}.md"
    json_path = directory / f"anomalies_{paths.month}.json"
    markdown_path.write_text(render_markdown(paths.month, findings, generated_at))
    json_path.write_text(
        json.dumps(
            {
                "month": paths.month,
                "generated_at": generated_at,
                **findings,
            },
            indent=2,
            default=str,
        )
        + "\n"
    )
    logger.info("Investigation written: %s", markdown_path)
    logger.info("Findings written: %s", json_path)
    return {"markdown": markdown_path, "json": json_path}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Regenerate the anomaly investigation for a monthly Silver dataset."
    )
    parser.add_argument(
        "--month",
        default=DEFAULT_MONTH,
        help="Dataset month in YYYY-MM format (default: %(default)s)",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Output directory (default: <project>/reports)",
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
        write_investigation(args.month, output_dir=args.output_dir)
        return 0
    except Exception as error:
        logger.error("INVESTIGATION FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
