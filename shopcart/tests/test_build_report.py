import json

import pytest

from scripts import build_report


def test_build_report_writes_html_and_json(tmp_path):
    paths = build_report.build_report("2025-01", output_dir=tmp_path)

    assert paths["html"].exists()
    assert paths["json"].exists()

    html = paths["html"].read_text()
    for snippet in [
        "ShopCart Report - 2025-01",
        "3,475,226",
        "Daily trips",
        "Payment type distribution",
        "Trips by pickup hour",
        "<svg",
        "Flex Fare (code 0)",
    ]:
        assert snippet in html

    payload = json.loads(paths["json"].read_text())
    assert payload["month"] == "2025-01"
    assert payload["kpis"]["total_trips"] == 3_475_226
    assert len(payload["daily"]) == 33
    assert len(payload["payment_type"]) == 6
    assert len(payload["hourly"]) == 24


def test_cli_builds_report(tmp_path):
    assert build_report.main(
        ["--month", "2025-01", "--output-dir", str(tmp_path)]
    ) == 0
    assert (tmp_path / "shopcart_2025-01.html").exists()


def test_build_report_requires_gold_files(tmp_path):
    with pytest.raises(FileNotFoundError, match="Gold input not found"):
        build_report.build_report("2025-12", output_dir=tmp_path)


def test_payment_label_mapping():
    assert build_report.payment_label(0) == "Flex Fare (code 0)"
    assert build_report.payment_label(1) == "Credit card"
    assert build_report.payment_label(99) == "Code 99"


def test_svg_bars_escapes_labels_and_handles_empty_data():
    chart = build_report.svg_bars([("<script>", 1)])
    assert "&lt;script&gt;" in chart
    assert "<script>" not in chart
    assert build_report.svg_bars([]) == "<p>No data available.</p>"


def test_compute_kpis_uses_weighted_distance():
    data = {
        "daily": [
            {
                "total_trips": 10,
                "valid_distance_trips": 2,
                "avg_trip_distance": 3.0,
                "total_fare_amount": 20.0,
                "total_reported_charges": 25.0,
                "trips_missing_passenger_count": 1,
                "pickup_date": "2025-01-01",
            },
            {
                "total_trips": 5,
                "valid_distance_trips": 3,
                "avg_trip_distance": 5.0,
                "total_fare_amount": 10.0,
                "total_reported_charges": 12.0,
                "trips_missing_passenger_count": 2,
                "pickup_date": "2025-01-02",
            },
        ],
        "payment_type": [],
        "hourly": [],
    }
    kpis = build_report.compute_kpis(data)
    assert kpis["total_trips"] == 15
    assert kpis["avg_trip_distance"] == 4.2
    assert kpis["total_fare_amount"] == 30.0
    assert kpis["trips_missing_passenger_count"] == 3
