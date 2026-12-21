"""Automated bank transaction ETL, data-quality validation, and SQLite reconciliation."""

from __future__ import annotations

import csv
import json
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Tuple

OUTLIER_THRESHOLDS = {
    "UZS": 500_000_000.0,
    "USD": 100_000.0,
    "EUR": 100_000.0,
}


@dataclass(frozen=True)
class QualityIssue:
    source: str
    tx_id: str
    rule: str
    detail: str


def _parse_amount(raw: str) -> float | None:
    if raw is None or str(raw).strip() == "":
        return None
    try:
        return float(str(raw).strip())
    except ValueError:
        return None


def _valid_date(raw: str) -> bool:
    try:
        datetime.strptime(raw.strip(), "%Y-%m-%d")
        return True
    except (ValueError, AttributeError):
        return False


def validate_and_load_csv(csv_path: Path, source_name: str) -> Tuple[List[Dict], List[QualityIssue]]:
    """Read CSV, flag quality anomalies, and return clean unique rows."""
    clean_rows: List[Dict] = []
    issues: List[QualityIssue] = []
    seen_ids = set()

    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            tx_id = (row.get("tx_id") or "").strip()
            tx_date = (row.get("tx_date") or "").strip()
            account_id = (row.get("account_id") or "").strip()
            currency = (row.get("currency") or "").strip().upper()
            amount = _parse_amount(row.get("amount"))

            if not tx_id:
                issues.append(QualityIssue(source_name, "<EMPTY>", "MISSING_TX_ID", "Blank tx_id"))
                continue
            if tx_id in seen_ids:
                issues.append(QualityIssue(source_name, tx_id, "DUPLICATE_TX_ID", f"Duplicate in {source_name}"))
                continue
            if not _valid_date(tx_date):
                issues.append(QualityIssue(source_name, tx_id, "INVALID_DATE", f"Bad date: {tx_date}"))
                continue
            if amount is None:
                issues.append(QualityIssue(source_name, tx_id, "MISSING_AMOUNT", "Amount is null/non-numeric"))
                continue
            if amount <= 0:
                issues.append(QualityIssue(source_name, tx_id, "NON_POSITIVE_AMOUNT", f"amount={amount}"))
                continue

            limit = OUTLIER_THRESHOLDS.get(currency)
            if limit is not None and amount > limit:
                issues.append(
                    QualityIssue(
                        source_name,
                        tx_id,
                        "OUTLIER_AMOUNT",
                        f"amount={amount} {currency} exceeds threshold {limit}",
                    )
                )

            seen_ids.add(tx_id)
            clean_rows.append(
                {
                    "tx_id": tx_id,
                    "tx_date": tx_date,
                    "account_id": account_id,
                    "currency": currency,
                    "amount": round(amount, 2),
                }
            )
    return clean_rows, issues


def run_pipeline(
    core_csv: Path,
    bank_csv: Path,
    db_path: Path,
    report_json: Path | None = None,
    mismatches_csv: Path | None = None,
) -> Dict:
    """Run full ETL + data quality audit + SQLite cross-ledger reconciliation."""
    core_rows, core_issues = validate_and_load_csv(core_csv, "core_ledger")
    bank_rows, bank_issues = validate_and_load_csv(bank_csv, "bank_statement")

    conn = sqlite3.connect(str(db_path))
    try:
        cur = conn.cursor()
        cur.executescript(
            """
            DROP TABLE IF EXISTS core_ledger;
            DROP TABLE IF EXISTS bank_statement;
            CREATE TABLE core_ledger (
                tx_id TEXT PRIMARY KEY,
                tx_date TEXT NOT NULL,
                account_id TEXT NOT NULL,
                currency TEXT NOT NULL,
                amount REAL NOT NULL
            );
            CREATE TABLE bank_statement (
                tx_id TEXT PRIMARY KEY,
                tx_date TEXT NOT NULL,
                account_id TEXT NOT NULL,
                currency TEXT NOT NULL,
                amount REAL NOT NULL
            );
            """
        )
        cur.executemany(
            "INSERT INTO core_ledger (tx_id, tx_date, account_id, currency, amount) VALUES (?, ?, ?, ?, ?)",
            [(r["tx_id"], r["tx_date"], r["account_id"], r["currency"], r["amount"]) for r in core_rows],
        )
        cur.executemany(
            "INSERT INTO bank_statement (tx_id, tx_date, account_id, currency, amount) VALUES (?, ?, ?, ?, ?)",
            [(r["tx_id"], r["tx_date"], r["account_id"], r["currency"], r["amount"]) for r in bank_rows],
        )
        conn.commit()

        # Matched transactions
        matched = cur.execute(
            """
            SELECT c.tx_id, c.currency, c.amount
            FROM core_ledger c
            JOIN bank_statement b ON c.tx_id = b.tx_id
            WHERE ABS(c.amount - b.amount) < 0.01 AND c.currency = b.currency
            ORDER BY c.tx_id
            """
        ).fetchall()

        # Amount/currency mismatches
        amount_mismatches = cur.execute(
            """
            SELECT c.tx_id, 'AMOUNT_MISMATCH', c.currency, c.amount, b.amount, ROUND(c.amount - b.amount, 2)
            FROM core_ledger c
            JOIN bank_statement b ON c.tx_id = b.tx_id
            WHERE ABS(c.amount - b.amount) >= 0.01 OR c.currency <> b.currency
            ORDER BY c.tx_id
            """
        ).fetchall()

        # Only in core ledger
        only_core = cur.execute(
            """
            SELECT c.tx_id, 'ONLY_IN_CORE', c.currency, c.amount, NULL, c.amount
            FROM core_ledger c
            LEFT JOIN bank_statement b ON c.tx_id = b.tx_id
            WHERE b.tx_id IS NULL
            ORDER BY c.tx_id
            """
        ).fetchall()

        # Only in bank statement
        only_bank = cur.execute(
            """
            SELECT b.tx_id, 'ONLY_IN_BANK', b.currency, NULL, b.amount, -b.amount
            FROM bank_statement b
            LEFT JOIN core_ledger c ON b.tx_id = c.tx_id
            WHERE c.tx_id IS NULL
            ORDER BY b.tx_id
            """
        ).fetchall()
    finally:
        conn.close()

    discrepancies = amount_mismatches + only_core + only_bank
    all_issues = [asdict(i) for i in (core_issues + bank_issues)]

    summary = {
        "core_clean_rows": len(core_rows),
        "bank_clean_rows": len(bank_rows),
        "matched_count": len(matched),
        "amount_mismatch_count": len(amount_mismatches),
        "only_in_core_count": len(only_core),
        "only_in_bank_count": len(only_bank),
        "quality_issue_count": len(all_issues),
        "quality_issues": all_issues,
        "discrepancies": [
            {
                "tx_id": row[0],
                "type": row[1],
                "currency": row[2],
                "core_amount": row[3],
                "bank_amount": row[4],
                "diff": row[5],
            }
            for row in discrepancies
        ],
    }

    if report_json is not None:
        report_json.parent.mkdir(parents=True, exist_ok=True)
        report_json.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    if mismatches_csv is not None:
        mismatches_csv.parent.mkdir(parents=True, exist_ok=True)
        with mismatches_csv.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["tx_id", "type", "currency", "core_amount", "bank_amount", "diff"])
            writer.writerows(discrepancies)

    return summary


if __name__ == "__main__":
    base = Path(__file__).resolve().parent.parent
    result = run_pipeline(
        core_csv=base / "data" / "core_ledger.csv",
        bank_csv=base / "data" / "bank_statement.csv",
        db_path=base / "reconciliation.db",
        report_json=base / "reports" / "audit_summary.json",
        mismatches_csv=base / "reports" / "discrepancies.csv",
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))
