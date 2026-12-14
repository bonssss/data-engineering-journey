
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

## 8. Investigation Conclusion (January 2025)

The diagnostic was consolidated into `scripts/investigate_anomalies.py`, which
regenerates `reports/anomalies_YYYY-MM.md` and `.json` from Silver. The numbers
below come from that reproducible run.

### Finding 1 - Negative totals are reversals or adjustments

63,037 records have a negative total. 62,716 also have a negative fare, and the
same records frequently negate several other components: mta_tax 57,139,
improvement_surcharge 59,529, congestion_surcharge 48,320, extra 29,202. Payment
type 4 (Dispute) accounts for 37,410, cash 14,111 and no-charge 8,080. Jointly
negated components across dispute/cash/no-charge transactions are consistent
with voided or reversed trips rather than new revenue.

**Decision:** keep the records and the flag, but treat negative totals as
adjustments. Gold fare metrics already exclude negative fares; reported charges
still include these values by design and should be read as *net* charges.

### Finding 2 - Negative fares with nonnegative totals are sign anomalies

81,402 records have a negative fare but a nonnegative total; 81,401 of them are
payment type 0. Their average fare is -4.35 and average total 4.01, with no
consistent arithmetic relationship between the two. Only 529 are close to
`abs(fare)` and 259 to a direct negation. The available columns do not support a
specific business explanation.

**Decision:** do not infer a cause from the data. Keep the flag, exclude these records from fare
averages and totals (already done in Gold), and mark the cause as unresolved
pending official TLC transaction context.

### Finding 3 - Reconciliation mismatches are not a source-data defect

2,935,077 rows were reconciled, 540,149 were unchecked, and 637,043 mismatched.
Mismatches cluster on round surcharge deltas: -3.25 for 391,164 rows (mode
congestion 2.50 + CBD fee 0.75) and -2.50 for 176,748 rows (mode congestion
2.50). The same surcharge values appear in reconciling rows, so no single
formula reproduces `total_amount`. A candidate formula excluding surcharges
raises mismatches to 77%, confirming this is inconsistent surcharge treatment
in the source, not a derivable arithmetic error.

**Decision:** keep `has_total_reconciliation_mismatch` as a diagnostic only.
Never overwrite TLC's `total_amount`, never gate the pipeline on this flag, and
label these records `review` in Quarantine rather than `critical`.

### Finding 4 - "Missing" components are structural NULLs

All 540,149 payment-type-0 records have NULL `congestion_surcharge` and
`Airport_fee` across the whole month (2025-01-01 to 2025-01-31), while all core
components (fare, extra, mta_tax, tip, tolls, improvement_surcharge) are present.
This is a cohort-level schema characteristic, not per-row data loss.

**Decision:** keep the `has_missing_financial_component` flag for traceability,
but treat these two fields as not-applicable (coalesce to zero) in any future
reconciliation. The quality gate limit of 25% already accounts for this cohort.

### Overall status

The investigation is closed with the four decisions above. Two items remain
open only if new source context arrives: the exact business reason for the
payment-type-0 sign anomalies, and official confirmation of which surcharge
components TLC includes in `total_amount`. Neither blocks the pipeline.
