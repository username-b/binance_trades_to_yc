import datetime as dt
import threading
import unittest
from unittest.mock import Mock

import pandas as pd

from pipeline import TradesPipeline
from normalizer import TradesNormalizer


START = dt.date(2020, 1, 1)


class ParallelDownloadTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.build_url.side_effect = lambda symbol, day: day
        self.client.download_zip.return_value = b"zip"
        self.client.unzip_to_frame.return_value = pd.DataFrame({
            "trade_id": [1, 4], "time": [1577836800000, 1577836800001],
        })
        self.normalizer = Mock()
        self.normalizer.normalize.side_effect = lambda frame, **kwargs: frame
        self.writer = Mock(overwrite=False)
        self.writer.build_key.side_effect = lambda symbol, day: day
        self.writer.exists.return_value = False
        self.writer.write.return_value = True
        self.pipeline = TradesPipeline(self.client, self.normalizer, self.writer)

    def test_conflicting_spot_ids_block_write_and_are_reported(self):
        row = [1, 2, 1, 2, 1_735_689_600_123_456, True]
        self.client.unzip_to_frame.return_value = pd.DataFrame([
            row, row, [*row[:4], row[4] + 1, True], [2, "bad", 1, 2, row[4], True],
        ])
        self.pipeline.normalizer = TradesNormalizer()
        rows = []
        with self.assertRaisesRegex(RuntimeError, START.isoformat()):
            self.pipeline.run_range("BTCUSDT", START, START, quality_rows=rows)
        self.writer.write.assert_not_called()
        self.assertEqual(rows[0]["status"], "error")
        self.assertEqual(rows[0]["invalid_rows"], 1)
        self.assertEqual(rows[0]["duplicate_rows"], 1)
        self.assertEqual(rows[0]["conflicting_trade_ids"], 1)

    def test_two_workers_overlap_on_distinct_shard_dates(self):
        barrier = threading.Barrier(2, timeout=5)

        def download(day):
            barrier.wait()
            return b"zip"

        self.client.download_zip.side_effect = download
        self.pipeline.run_range("BTCUSDT", START, START + dt.timedelta(days=3),
                                shard_id=1, shard_total=2, workers=2)
        self.assertCountEqual([call.args[2] for call in self.writer.write.call_args_list],
                              ["2020-01-02", "2020-01-04"])

    def test_existing_object_skips_download(self):
        self.writer.exists.return_value = True
        self.pipeline.run_range("BTCUSDT", START, START)
        self.client.download_zip.assert_not_called()
        self.writer.write.assert_not_called()

    def test_report_distinguishes_trade_id_gaps_and_missing_archives(self):
        self.client.download_zip.side_effect = [b"zip", None]
        rows = []
        self.pipeline.run_range("BTCUSDT", START, START + dt.timedelta(days=1),
                                quality_rows=rows)
        self.assertEqual(rows[0]["status"], "uploaded")
        self.assertEqual(rows[0]["id_gap_count"], 1)
        self.assertEqual(rows[0]["missing_trade_ids"], 2)
        self.assertEqual(rows[0]["out_of_day_rows"], 0)
        self.assertEqual(rows[1]["status"], "missing_archive")

    def test_failure_does_not_prevent_other_worker_from_writing(self):
        self.writer.overwrite = True

        def download(day):
            if day == "2020-01-01":
                raise OSError("network error")
            return b"zip"

        self.client.download_zip.side_effect = download
        with self.assertRaisesRegex(RuntimeError, "2020-01-01"):
            self.pipeline.run_range("BTCUSDT", START, START + dt.timedelta(days=1), workers=2)
        self.writer.exists.assert_not_called()
        self.writer.write.assert_called_once()
        self.assertEqual(self.writer.write.call_args.args[2], "2020-01-02")
