import datetime as dt
import math
import unittest
from unittest.mock import Mock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from candles import CandleAggregator, build_candles


DAY = dt.date(2026, 11, 13)
START = int(pd.Timestamp(DAY, tz="UTC").timestamp()) * 1_000


def trades():
    frame = pd.DataFrame(
        [
            (10, 2.0, 1.0, 2.0, START, True),
            (11, 2.0, 2.0, 4.0, START, False),
            (12, 4.0, 3.0, 12.0, START + 59_999, True),
            (14, 8.0, 1.0, 8.0, START + 60_000, False),
        ],
        columns=["trade_id", "price", "qty", "quote_qty", "time", "is_buyer_maker"],
    )
    frame["timestamp"] = pd.to_datetime(frame.time, unit="ms", utc=True)
    return frame


class CandleTests(unittest.TestCase):
    def test_all_fields_and_batch_boundary(self):
        frame = trades().iloc[[0, 1, 1, 2, 3]]
        aggregator = CandleAggregator()
        result = aggregator.aggregate_day(
            DAY, pa.Table.from_pandas(frame, preserve_index=False).to_batches(max_chunksize=2)
        )
        self.assertEqual(result.shape, (1440, 17))
        self.assertEqual(aggregator.quality, dict(duplicate_rows=1, id_gaps=1,
                                                  missing_ids=1, max_trade_interval_ms=59_999))
        first = result.iloc[0].to_dict()
        self.assertAlmostEqual(first.pop("rv_trade"), math.log(2) ** 2)
        self.assertEqual(first, dict(
            minute=pd.Timestamp(START, unit="ms", tz="UTC"),
            open=2., high=4., low=2., close=4.,
            first_trade_time=pd.Timestamp(START, unit="ms", tz="UTC"),
            last_trade_time=pd.Timestamp(START + 59_999, unit="ms", tz="UTC"),
            trade_count=3, volume_base=6., volume_quote=18.,
            buyer_maker_count=2, buyer_maker_volume_base=4.,
            buyer_maker_volume_quote=14., sum_qty_sq=14.,
            sum_price_sq_qty=60., price_change_count=1,
        ))
        self.assertEqual(result.iloc[1][["trade_count", "rv_trade", "price_change_count"]].tolist(), [1, 0, 0])
        self.assertTrue(result.iloc[2][["open", "high", "low", "close", "first_trade_time", "last_trade_time"]].isna().all())
        self.assertTrue(result.iloc[2, 7:].eq(0).all())

    def test_rebuild_uses_same_partition_and_parquet(self):
        source, destination = Mock(), Mock()
        source.exists.return_value = True
        source.s3.download_fileobj.side_effect = lambda bucket, key, stream: pq.write_table(
            pa.Table.from_pandas(trades()), stream
        )
        for _ in range(2):
            build_candles(source, destination, "BTCUSDT", DAY, DAY,
                          batch_size=2, allow_missing_days=False)
        first, second = [call.args for call in destination.write.call_args_list]
        self.assertEqual(first[1:], ("BTCUSDT", DAY.isoformat()))
        self.assertEqual(first[1:], second[1:])
        pd.testing.assert_frame_equal(first[0], second[0])
        schema = pa.Table.from_pandas(first[0]).schema
        self.assertEqual(schema.field("minute").type, pa.timestamp("ms", "UTC"))

    def test_allowed_missing_source_is_reported_without_writing(self):
        source, destination = Mock(), Mock()
        source.exists.return_value = False
        rows = []
        build_candles(source, destination, "BTCUSDT", DAY, DAY,
                      batch_size=2, allow_missing_days=True, quality_rows=rows)
        self.assertEqual(rows[0]["status"], "missing_source")
        destination.write.assert_not_called()

    def test_rejects_bad_input(self):
        for column, value, message in [
            ("timestamp", pd.Timestamp(START + 1, unit="ms", tz="UTC"), "timestamp"),
            ("quote_qty", 100., "quote_qty"),
            ("trade_id", 11, "Trade IDs"),
        ]:
            with self.subTest(column=column):
                frame = trades()
                frame.loc[0, column] = value
                with self.assertRaisesRegex(ValueError, message):
                    CandleAggregator().aggregate_day(DAY, pa.Table.from_pandas(frame).to_batches())

    def test_day_boundary_does_not_contribute_to_variation(self):
        aggregator = CandleAggregator()
        frame = trades().iloc[[0]].copy()
        for offset, price in [(0, 2.), (1, 8.)]:
            day = DAY + dt.timedelta(days=offset)
            frame["time"] = START + offset * 86_400_000 + (86_399_999 if offset == 0 else 0)
            frame["timestamp"] = pd.to_datetime(frame.time, unit="ms", utc=True)
            frame["trade_id"] = 10 + offset
            frame["price"] = frame["quote_qty"] = price
            result = aggregator.aggregate_day(day, pa.Table.from_pandas(frame).to_batches())
            self.assertEqual(result.rv_trade.sum(), 0.)
            self.assertEqual(result.price_change_count.sum(), 0)
