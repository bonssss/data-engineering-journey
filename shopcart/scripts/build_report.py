"""Build a self-contained HTML dashboard and JSON summary from Gold tables.

No web framework or charting library is required: the report embeds its data
and draws simple SVG charts, so it can be opened straight from disk or shipped
as a CI artifact.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from html import escape
from pathlib import Path

import duckdb

# Allow both ``python scripts/build_report.py`` and ``python -m scripts.build_report``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import BASE_DIR, DEFAULT_LOG_LEVEL, DEFAULT_MONTH, resolve_paths  # noqa: E402
from scripts.logging_config import configure_logging, get_logger  # noqa: E402

logger = get_logger(__name__)
REPORTS_DIR = BASE_DIR / "reports"

PAYMENT_LABELS = {
    0: "Flex Fare (code 0)",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
}


def payment_label(code) -> str:
    return PAYMENT_LABELS.get(code, f"Code {code}")


def load_gold(paths, con: duckdb.DuckDBPyConnection) -> dict:
    """Return Gold rows as lists of dictionaries keyed by column name."""
    tables = {
        "daily": paths.gold,
        "payment_type": next(
            model.output for model in paths.gold_models if model.name == "payment_type_summary"
        ),
        "hourly": next(
            model.output for model in paths.gold_models if model.name == "hourly_trip_summary"
        ),
    }
    result = {}
    for name, path in tables.items():
        if not path.exists():
            raise FileNotFoundError(f"Gold input not found: {path}")
        columns = [
            row[0]
            for row in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]).fetchall()
        ]
        rows = con.execute(
            f"SELECT * FROM read_parquet('{path.as_posix()}')"
        ).fetchall()
        result[name] = [dict(zip(columns, row)) for row in rows]
    return result


def compute_kpis(data: dict) -> dict:
    daily = data["daily"]
    total_trips = sum(row["total_trips"] for row in daily)
    valid_distance = sum(row["valid_distance_trips"] for row in daily)
    weighted_distance = sum(
        row["avg_trip_distance"] * row["valid_distance_trips"]
        for row in daily
        if row["avg_trip_distance"] is not None
    )
    return {
        "total_trips": total_trips,
        "active_days": len(daily),
        "total_fare_amount": round(sum(row["total_fare_amount"] for row in daily), 2),
        "total_reported_charges": round(
            sum(row["total_reported_charges"] for row in daily), 2
        ),
        "avg_trip_distance": round(weighted_distance / valid_distance, 2)
        if valid_distance
        else None,
        "trips_missing_passenger_count": sum(
            row["trips_missing_passenger_count"] for row in daily
        ),
        "first_pickup_date": str(daily[0]["pickup_date"]) if daily else None,
        "last_pickup_date": str(daily[-1]["pickup_date"]) if daily else None,
    }


def svg_bars(items: list[tuple[str, float]], width: int = 720, height: int = 220) -> str:
    if not items:
        return "<p>No data available.</p>"
    maximum = max(value for _, value in items) or 1
    count = len(items)
    slot = (width - 40) / count
    bar_width = max(2.0, slot - 2)
    parts = [
        f'<svg viewBox="0 0 {width} {height}" width="100%" '
        f'height="{height}" role="img" aria-label="bar chart">'
    ]
    for index, (label, value) in enumerate(items):
        bar_height = (value / maximum) * (height - 50)
        x = 20 + index * slot
        y = height - 30 - bar_height
        parts.append(
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_width:.1f}" '
            f'height="{bar_height:.1f}" fill="#4f46e5">'
            f"<title>{escape(str(label))}: {value}</title></rect>"
        )
        if count <= 24 or index % 3 == 0:
            parts.append(
                f'<text x="{x + bar_width / 2:.1f}" y="{height - 10}" '
                f'font-size="9" text-anchor="middle">{escape(str(label))}</text>'
            )
    parts.append("</svg>")
    return "".join(parts)


def svg_line(items: list[tuple[str, float]], width: int = 720, height: int = 220) -> str:
    if not items:
        return "<p>No data available.</p>"
    maximum = max(value for _, value in items) or 1
    count = len(items)
    step = (width - 40) / max(count - 1, 1)
    points = " ".join(
        f"{20 + index * step:.1f},{height - 30 - (value / maximum) * (height - 50):.1f}"
        for index, (_, value) in enumerate(items)
    )
    return (
        f'<svg viewBox="0 0 {width} {height}" width="100%" height="{height}" '
        f'role="img" aria-label="line chart">'
        f'<polyline fill="none" stroke="#0ea5e9" stroke-width="2" points="{points}"/>'
        "</svg>"
    )


def html_table(columns: list[str], rows: list[dict], limit: int | None = None) -> str:
    shown = rows if limit is None else rows[:limit]
    header = "".join(f"<th>{escape(column)}</th>" for column in columns)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(str(row[column]))}</td>" for column in columns) + "</tr>"
        for row in shown
    )
    note = "" if limit is None or len(rows) <= limit else f"<p>Showing first {limit} of {len(rows)} rows.</p>"
    return f"<table><thead><tr>{header}</tr></thead><tbody>{body}</tbody></table>{note}"


def build_html(month: str, data: dict, kpis: dict, generated_at: str) -> str:
    daily_items = [
        (str(row["pickup_date"]), float(row["total_trips"])) for row in data["daily"]
    ]
    payment_items = [
        (payment_label(row["payment_type"]), float(row["total_trips"]))
        for row in data["payment_type"]
    ]
    hourly_items = [
        (f'{int(row["pickup_hour"]):02d}:00', float(row["total_trips"]))
        for row in data["hourly"]
    ]

    cards = "".join(
        f'<div class="card"><span class="label">{escape(label)}</span>'
        f'<span class="value">{escape(str(value))}</span></div>'
        for label, value in [
            ("Month", month),
            ("Total trips", f'{kpis["total_trips"]:,}'),
            ("Active pickup days", kpis["active_days"]),
            ("Total fare", f'${kpis["total_fare_amount"]:,.2f}'),
            ("Reported charges", f'${kpis["total_reported_charges"]:,.2f}'),
            ("Avg trip distance", kpis["avg_trip_distance"]),
            ("Missing passenger counts", f'{kpis["trips_missing_passenger_count"]:,}'),
        ]
    )

    daily_columns = list(data["daily"][0]) if data["daily"] else []
    payment_columns = list(data["payment_type"][0]) if data["payment_type"] else []
    hourly_columns = list(data["hourly"][0]) if data["hourly"] else []

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>ShopCart Report - {escape(month)}</title>
<style>
body {{ font-family: system-ui, sans-serif; margin: 2rem; color: #1f2937; }}
h1 {{ margin-bottom: 0.25rem; }}
h2 {{ margin-top: 2rem; }}
.cards {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 1rem; }}
.card {{ background: #f3f4f6; border-radius: 8px; padding: 1rem; display: flex; flex-direction: column; }}
.label {{ font-size: 0.8rem; color: #6b7280; }}
.value {{ font-size: 1.3rem; font-weight: 600; }}
table {{ border-collapse: collapse; width: 100%; font-size: 0.85rem; }}
th, td {{ border: 1px solid #d1d5db; padding: 0.35rem 0.5rem; text-align: right; }}
th {{ background: #f3f4f6; }}
th:first-child, td:first-child {{ text-align: left; }}
.note {{ color: #6b7280; font-size: 0.85rem; }}
</style>
</head>
<body>
<h1>ShopCart - NYC Yellow Taxi, {escape(month)}</h1>
<p class="note">Generated {escape(generated_at)} from the Gold layer. Quality gate,
Quarantine and three Gold models are produced by the pipeline.</p>
<section class="cards">{cards}</section>
<h2>Daily trips</h2>
{svg_line(daily_items)}
{html_table(daily_columns, data['daily'])}
<h2>Payment type distribution</h2>
{svg_bars(payment_items)}
{html_table(payment_columns, data['payment_type'])}
<h2>Trips by pickup hour</h2>
{svg_bars(hourly_items)}
{html_table(hourly_columns, data['hourly'])}
<h2>Interpretation notes</h2>
<ul class="note">
<li>Fare averages and totals exclude negative fares.</li>
<li>Distance averages exclude zero and negative distances.</li>
<li>Reported charges use the original TLC total_amount field and include
reversal/adjustment records, so read them as net charges.</li>
<li>Pickup dates outside the dataset month are retained and shown.</li>
<li>See the anomaly investigation report for the conclusions on negative
amounts and reconciliation differences.</li>
</ul>
</body>
</html>
"""


def build_report(month: str = DEFAULT_MONTH, output_dir: Path | None = None) -> dict:
    """Write the HTML dashboard and JSON summary; return their paths."""
    paths = resolve_paths(month)
    directory = Path(output_dir) if output_dir is not None else REPORTS_DIR
    directory.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect()
    try:
        data = load_gold(paths, con)
    finally:
        con.close()

    kpis = compute_kpis(data)
    generated_at = datetime.now(timezone.utc).isoformat()
    html_path = directory / f"shopcart_{paths.month}.html"
    json_path = directory / f"shopcart_{paths.month}.json"
    html_path.write_text(build_html(paths.month, data, kpis, generated_at))
    json_path.write_text(
        json.dumps(
            {
                "month": paths.month,
                "generated_at": generated_at,
                "kpis": kpis,
                **data,
            },
            indent=2,
            default=str,
        )
        + "\n"
    )
    logger.info("Report written: %s", html_path)
    logger.info("Summary written: %s", json_path)
    return {"html": html_path, "json": json_path}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build an HTML dashboard and JSON summary from Gold tables."
    )
    parser.add_argument(
        "--month",
        default=DEFAULT_MONTH,
        help="Dataset month in YYYY-MM format (default: %(default)s)",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Report directory (default: <project>/reports)",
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
        build_report(args.month, output_dir=args.output_dir)
        return 0
    except Exception as error:
        logger.error("REPORT BUILD FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
