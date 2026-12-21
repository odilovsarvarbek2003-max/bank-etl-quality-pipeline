import tempfile
import unittest
from pathlib import Path

from etl.pipeline import run_pipeline


class TestBankETLPipeline(unittest.TestCase):
    def test_sample_pipeline_detects_all_anomalies(self) -> None:
        base = Path(__file__).resolve().parent.parent
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            report = run_pipeline(
                core_csv=base / "data" / "core_ledger.csv",
                bank_csv=base / "data" / "bank_statement.csv",
                db_path=tmp_dir / "test.db",
                report_json=tmp_dir / "summary.json",
                mismatches_csv=tmp_dir / "discrepancies.csv",
            )
            self.assertEqual(report["core_clean_rows"], 5)
            self.assertEqual(report["bank_clean_rows"], 5)
            self.assertEqual(report["matched_count"], 3)
            self.assertEqual(report["amount_mismatch_count"], 1)
            self.assertEqual(report["only_in_core_count"], 1)
            self.assertEqual(report["only_in_bank_count"], 1)
            rules = {item["rule"] for item in report["quality_issues"]}
            self.assertIn("DUPLICATE_TX_ID", rules)
            self.assertIn("NON_POSITIVE_AMOUNT", rules)
            self.assertIn("MISSING_AMOUNT", rules)
            self.assertIn("OUTLIER_AMOUNT", rules)
            self.assertTrue((tmp_dir / "summary.json").exists())
            self.assertTrue((tmp_dir / "discrepancies.csv").exists())


if __name__ == "__main__":
    unittest.main()
