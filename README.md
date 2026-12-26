> **Updated Flagship Version / Обновлённая единая версия:** This prototype has been upgraded and unified into **[CreditPulse Desktop v2.2.0 — Pro Edition](https://github.com/odilovsarvarbek2003-max/creditpulse-desktop)** — offline Windows `.exe`, **ROC-AUC = 0.8803**, SHAP explainability, DuckDB SQL reconciliation, 10,000-scenario Monte Carlo stress test, Excel export, PDF Memo, and UZ/RU/EN interface.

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
