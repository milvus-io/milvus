import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from minio_parquet_analyzer import MinioParquetAnalyzer, main


class TestAnalysisReports(unittest.TestCase):
    def test_display_reports_and_keep_captured_output(self):
        analyzer = MinioParquetAnalyzer("localhost")
        for command in ("metadata", "analyze", "vector"):
            with self.subTest(command=command), redirect_stdout(io.StringIO()) as out:
                report = "rows: 3\n"
                child = subprocess.CompletedProcess([], 0, report, "")
                with patch("subprocess.run", return_value=child):
                    result = analyzer._run_analysis("sample.parquet", command)
                self.assertEqual(result["stdout"], report)
                self.assertIn(report, out.getvalue())

    def test_batch_metadata_output(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        analyzer = MinioParquetAnalyzer("localhost")
        files = [{"name": "sample.parquet", "size_mb": 1}]
        with tempfile.TemporaryDirectory() as directory, redirect_stdout(io.StringIO()) as out:
            sample = Path(directory) / "sample.parquet"
            pq.write_table(pa.table({"id": [1, 2]}), sample)
            with patch.object(analyzer, "list_parquet_files", return_value=files), \
                    patch.object(analyzer, "_download_file", return_value=str(sample)):
                results = analyzer.batch_analyze("bucket", command="metadata", output_dir=directory)
            self.assertTrue(results[0]["success"], results[0]["error"])
            report = (Path(directory) / "sample_metadata_result.txt").read_text(encoding="utf-8")
            self.assertIn("Rows: 2", report)
            self.assertIn(report, out.getvalue())

    def test_batch_exit_status(self):
        argv = ["analyzer", "--endpoint", "localhost", "--bucket", "bucket", "--batch"]
        for outcomes in ([], [False], [False, False], [True], [False, True]):
            results = [{"success": success} for success in outcomes]
            with self.subTest(outcomes=outcomes), patch.object(sys, "argv", argv), \
                    patch.object(MinioParquetAnalyzer, "batch_analyze", return_value=results):
                if any(outcomes):
                    main()
                else:
                    with self.assertRaises(SystemExit) as exc:
                        main()
                    self.assertEqual(exc.exception.code, 1)
