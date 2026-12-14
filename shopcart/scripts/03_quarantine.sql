-- Silver to Quarantine: isolate records that need investigation.
-- Nothing is deleted: Silver remains the complete, preserved layer.
-- __SILVER_PATH__ and __QUARANTINE_PATH__ are rendered by run_pipeline.py.

COPY (
    SELECT
        *,

        concat_ws(
            ',',
            CASE WHEN is_invalid_time
                THEN 'invalid_time' END,
            CASE WHEN is_negative_total
                THEN 'negative_total' END,
            CASE WHEN has_missing_financial_component
                THEN 'missing_financial_component' END,
            CASE WHEN has_total_reconciliation_mismatch
                THEN 'reconciliation_mismatch' END
        ) AS quarantine_reasons,

        -- Critical defects are hard integrity problems. Reconciliation
        -- mismatches are provisional and are labelled for review only.
        CASE
            WHEN is_invalid_time
                OR is_negative_total
                OR has_missing_financial_component
                THEN 'critical'
            ELSE 'review'
        END AS quarantine_category

    FROM read_parquet('__SILVER_PATH__')
    WHERE
        is_invalid_time
        OR is_negative_total
        OR has_missing_financial_component
        OR COALESCE(has_total_reconciliation_mismatch, false)
)
TO '__QUARANTINE_PATH__'
(FORMAT PARQUET);
