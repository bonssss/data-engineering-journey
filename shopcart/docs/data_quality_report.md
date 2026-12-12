
# Data Quality Report

## 1. Dataset Information

| Property | Value |
|---|---|
| Source | NYC TLC |
| Dataset | Yellow Taxi Trip Records |
| Period | January 2025 |
| Format | Parquet |
| Total records | 3,475,226 |
| Raw file size | Approximately 56.42 MB |
| Silver file size | Approximately 68.29 MB |

## 2. Data Quality Findings

| Check | Invalid or missing records |
|---|---:|
| Missing passenger count | 540,149 |
| Negative fare amount | 144,118 |
| Invalid trip distance (<= 0) | 90,893 |
| Negative total amount | 63,037 |
| Dropoff before pickup | 124 |
| Negative fare with nonnegative total | 81,402 |

## 3. Payment Type Findings

| Payment Type | Records |
|---|---:|
| 0 - Unknown | 540,149 |
| 1 - Credit card | 2,444,393 |
| 2 - Cash | 390,429 |
| 3 - No charge | 23,773 |
| 4 - Dispute | 76,481 |
| 5 - Unknown | 1 |

Note: Payment type codes should be interpreted using the source dataset documentation.

## 4. Important Observations

### Missing passenger counts

There are 540,149 records with missing passenger counts.

These records also have payment_type = 0.

### Negative fares

There are 144,118 records with negative fare amounts.

Of these:
- 62,716 have negative total amounts.
- 81,402 have nonnegative total amounts.

Negative amounts should not automatically be deleted. They may represent adjustments, refunds, or other special transactions requiring investigation.

### Invalid trip distances

There are 90,893 records with trip_distance <= 0.

These records have been flagged for further investigation.

### Invalid timestamps

There are 124 records where the dropoff timestamp occurs before the pickup timestamp.

## 5. Data Quality Strategy

The current pipeline uses flag-based validation.

It does not automatically remove records with quality issues.

This preserves the original business information and allows later investigation.

## 6. Validation Result

| Metric | Result |
|---|---:|
| Bronze records | 3,475,226 |
| Silver records | 3,475,226 |
| Records lost | 0 |

The source and transformed record counts match.

This confirms that the current enrichment transformation preserved all source records.

## 7. Investigation: Negative Total Amounts

### Objective

Investigate records where total_amount is negative but fare_amount is zero or positive.

### Findings

There are 321 records matching this condition.

Payment type distribution:

| Payment Type | Records |
|---|---:|
| Cash (2) | 309 |
| Dispute (4) | 6 |
| No charge (3) | 5 |
| Credit card (1) | 1 |
| Total | 321 |

### Financial Component Analysis

The sample records show:

- Fare amounts are zero.
- Many other financial components are also zero.
- Some records have negative MTA tax.
- Average improvement surcharge and congestion surcharge are negative in the grouped results.

### Interpretation

These records may represent adjustments, reversals, or other special transactions.

The available investigation does not establish the exact business reason.

### Engineering Decision

- Preserve all records.
- Retain the negative-total quality flag.
- Do not automatically delete or modify financial values.
- Investigate further using the official TLC data dictionary and additional transaction context.

### Reproducibility

Investigation queries are stored in:

`sql/investigations/02_negative_amount_analysis.sql`

`sql/investigations/03_negative_total_components.sql`
