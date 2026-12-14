# Quarantine Layer Data Dictionary

**File:** `data/quarantine/yellow_tripdata_YYYY-MM_quarantine.parquet`

**SQL model:** `scripts/03_quarantine.sql`

**Source:** Silver dataset for the requested month.

**Grain:** One row per Silver record that matches at least one quarantine rule.

Quarantine is an isolation layer for investigation. It never deletes or edits
records: the Silver dataset remains the complete preserved layer. Quarantine
Parquet files are generated artifacts and are gitignored; regenerate them by
running the pipeline.

## Added columns

| Column | Description |
|---|---|
| quarantine_reasons | Comma-separated list of triggered rules: `invalid_time`, `negative_total`, `missing_financial_component`, `reconciliation_mismatch`. |
| quarantine_category | `critical` for invalid time, negative total or missing financial component; `review` for a provisional reconciliation mismatch alone. |

## Rules

| Rule | Condition | Category |
|---|---|---|
| invalid_time | Drop-off timestamp before pickup timestamp | critical |
| negative_total | `total_amount < 0` | critical |
| missing_financial_component | Any financial component is null | critical |
| reconciliation_mismatch | `has_total_reconciliation_mismatch` is true | review |

A record can trigger several rules; all triggered rules are listed. The
reconciliation mismatch is a provisional diagnostic and is labelled `review`
rather than treated as a proven source defect. The January 2025 run isolates
1,209,620 records.
