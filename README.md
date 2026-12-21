# Bank ETL & Data Quality Reconciliation Pipeline

Automated Python + SQLite ETL pipeline that validates bank transaction CSVs, flags data-quality anomalies, reconciles core ledger records against bank statements, and outputs JSON/CSV audit reports.

## What It Checks
- **Data Quality Rules:** `DUPLICATE_TX_ID`, `INVALID_DATE`, `MISSING_AMOUNT`, `NON_POSITIVE_AMOUNT`, `OUTLIER_AMOUNT`
- **Cross-Ledger Reconciliation (SQL):** `matched`, `AMOUNT_MISMATCH`, `ONLY_IN_CORE`, `ONLY_IN_BANK`
- **Outputs:** `reconciliation.db` (SQLite), `reports/audit_summary.json`, `reports/discrepancies.csv`

## Run Locally
```bash
python3 -m etl.pipeline
```

## Run Tests
```bash
python3 -m unittest discover -s tests -v
```
