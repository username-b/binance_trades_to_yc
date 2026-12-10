import datetime as dt
import math
import unittest
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from timeframe_candles import (
    TIMEFRAMES, StreamingTimeframeAggregator, aggregate_minutes, build_timeframes,
)


COLUMNS = [
    "minute", "open", "high", "low", "close", "first_trade_time", "last_trade_time",
    "trade_count", "volume_base", "volume_quote", "buyer_maker_count",
    "buyer_maker_volume_base", "buyer_maker_volume_quote", "sum_qty_sq",
    "sum_price_sq_qty", "rv_trade", "price_change_count",
]


def minute_frame(start="2026-11-02", periods=10):
    minute = pd.date_range(start, periods=periods, freq="min", tz="UTC").astype(
        "datetime64[ms, UTC]"
    )
    frame = pd.DataFrame({
        "minute": minute,
        "open": np.arange(1, periods + 1, dtype=float),
        "high": np.arange(1.5, periods + 1.5),
        "low": np.arange(.5, periods + .5),
        "close": np.arange(1.25, periods + 1.25),
        "first_trade_time": minute,
        "last_trade_time": minute,
        "trade_count": np.ones(periods, dtype="int64"),
        "volume_base": np.ones(periods),
        "volume_quote": np.arange(1, periods + 1, dtype=float),
        "buyer_maker_count": np.ones(periods, dtype="int64"),
        "buyer_maker_volume_base": np.ones(periods),
        "buyer_maker_volume_quote": np.ones(periods),
        "sum_qty_sq": np.ones(periods),
        "sum_price_sq_qty": np.ones(periods),
        "rv_trade": np.full(periods, .1),
        "price_change_count": np.ones(periods, dtype="int64"),
    })
    return frame[COLUMNS]


def make_empty(frame, rows):
    frame = frame.copy()
    price_columns = ["open", "high", "low", "close"]
    time_columns = ["first_trade_time", "last_trade_time"]
    sum_columns = COLUMNS[7:]
    frame.loc[rows, price_columns] = np.nan
    frame.loc[rows, time_columns] = pd.NaT
    frame.loc[rows, sum_columns] = 0
    return frame


class TimeframeAggregationTests(unittest.TestCase):
    def test_ohlc_sums_rv_and_price_changes(self):
        frame = make_empty(minute_frame(periods=5), [1, 3])
        frame.loc[2, ["open", "close"]] = [4., 5.]
        result = aggregate_minutes(frame, "5min").iloc[0]
        self.assertEqual(result.open, 1.)
        self.assertEqual(result.high, 5.5)
        self.assertEqual(result.low, .5)
        self.assertEqual(result.close, 5.25)
        self.assertEqual(result.trade_count, 3)
        self.assertEqual(result.volume_base, 3.)
        expected = .3 + math.log(4 / 1.25) ** 2 + math.log(5 / 5) ** 2
        self.assertAlmostEqual(result.rv_trade, expected)
        self.assertEqual(result.price_change_count, 4)  # 3 internal + one unequal transition

    def test_empty_interval_keeps_null_prices_and_zero_statistics(self):
        frame = make_empty(minute_frame(periods=10), list(range(5, 10)))
        result = aggregate_minutes(frame, "5min")
        empty = result.iloc[1]
        self.assertTrue(empty[["open", "high", "low", "close",
                               "first_trade_time", "last_trade_time"]].isna().all())
        self.assertTrue(empty.iloc[7:].eq(0).all())

    def test_day_and_week_boundaries_are_explicit(self):
        day = minute_frame("2026-11-01 23:58", 5)
        daily = aggregate_minutes(day, "1D")
        self.assertEqual(daily.minute.tolist(), [
            pd.Timestamp("2026-11-01", tz="UTC"), pd.Timestamp("2026-11-02", tz="UTC")
        ])
        week = aggregate_minutes(day, "1W-MON")
        self.assertEqual(week.minute.tolist(), [
            pd.Timestamp("2026-10-26", tz="UTC"), pd.Timestamp("2026-11-02", tz="UTC")
        ])

    def test_chunked_equals_whole_across_file_boundary(self):
        frame = minute_frame("2026-11-01 23:55", 10)
        whole = aggregate_minutes(frame, "5min")
        aggregator = StreamingTimeframeAggregator("5min")
        parts = [aggregator.feed(frame.iloc[:3]), aggregator.feed(frame.iloc[3:7]),
                 aggregator.feed(frame.iloc[7:]),
                 aggregator.feed(pd.DataFrame(columns=COLUMNS), final=True)]
        chunked = pd.concat(parts, ignore_index=True)
        pd.testing.assert_frame_equal(whole, chunked)
        self.assertEqual(chunked.trade_count.sum(), 10)

    def test_week_edges_gap_and_chunking(self):
        frame = minute_frame("2026-11-01 23:59", 2 * 10080 + 2)
        expected = aggregate_minutes(frame.iloc[1:-1], "1W-MON")
        for size in (1440, 10081, len(frame)):
            aggregator = StreamingTimeframeAggregator("1W-MON")
            parts = [aggregator.feed(frame.iloc[i:i + size])
                     for i in range(0, len(frame), size)]
            parts.append(aggregator.feed(frame.iloc[:0], final=True))
            result = pd.concat(parts, ignore_index=True)
            pd.testing.assert_frame_equal(result, expected)
            self.assertEqual(len(result.columns), 17)
            self.assertEqual(pa.Table.from_pandas(result).schema.types,
                             pa.Table.from_pandas(frame).schema.types)

        aggregator = StreamingTimeframeAggregator("1W-MON")
        self.assertTrue(aggregator.feed(frame.iloc[:1441]).empty)
        aggregator.skip_missing_day()
        result = aggregator.feed(frame.iloc[2881:], final=True)
        pd.testing.assert_frame_equal(result, expected.iloc[1:].reset_index(drop=True))

    def test_build_reads_daily_files_and_writes_month_partitions(self):
        first = minute_frame("2026-10-31 23:55", 5)
        second = minute_frame("2026-11-01", 5)
        source = Mock(bucket="bucket")
        source.build_key.side_effect = lambda symbol, date: date
        source.exists.return_value = True
        tables = iter([first, second])
        source.s3.download_fileobj.side_effect = lambda bucket, key, stream: pq.write_table(
            pa.Table.from_pandas(next(tables), preserve_index=False), stream
        )
        destinations = {name: Mock() for name in TIMEFRAMES}
        build_timeframes(source, destinations, "BTCUSDT", dt.date(2026, 10, 31),
                         dt.date(2026, 11, 1))
        writes = destinations["5m"].write.call_args_list
        self.assertEqual([call.args[2] for call in writes], ["2026-10", "2026-11"])
        self.assertEqual(sum(call.args[0].trade_count.sum() for call in writes), 10)

    def test_retry_after_partial_write_and_conflicting_existing_output(self):
        frame = minute_frame(periods=60)
        source = Mock(bucket="bucket")
        source.exists.return_value = True
        source.s3.download_fileobj.side_effect = lambda bucket, key, stream: pq.write_table(
            pa.Table.from_pandas(frame, preserve_index=False), stream
        )
        destinations = {name: Mock() for name in TIMEFRAMES}
        first = destinations["5m"]
        second = destinations["15m"]
        second.write.side_effect = OSError("upload interrupted")
        day = dt.date(2026, 11, 2)
        with self.assertRaisesRegex(OSError, "upload interrupted"):
            build_timeframes(source, destinations, "BTCUSDT", day, day)
        saved = first.write.call_args.args[0]
        first.write.return_value = False
        first.s3.download_fileobj.side_effect = lambda bucket, key, stream: pq.write_table(
            pa.Table.from_pandas(saved, preserve_index=False), stream
        )
        second.write.side_effect = None
        build_timeframes(source, destinations, "BTCUSDT", day, day)
        self.assertEqual(second.write.call_count, 2)
        saved = saved.iloc[:-1]
        with self.assertRaisesRegex(ValueError, "Existing output differs"):
            build_timeframes(source, destinations, "BTCUSDT", day, day)

    def test_missing_partition_skips_week_and_keeps_complete_days(self):
        source = Mock(bucket="bucket")
        source.build_key.side_effect = lambda symbol, date: date
        source.exists.side_effect = lambda key: key != "2026-11-04"
        source.s3.download_fileobj.side_effect = lambda bucket, key, stream: pq.write_table(
            pa.Table.from_pandas(minute_frame(key, 1440), preserve_index=False), stream
        )
        destinations = {name: Mock() for name in TIMEFRAMES}
        build_timeframes(source, destinations, "BTCUSDT", dt.date(2026, 11, 2),
                         dt.date(2026, 11, 8), allow_missing_days=True)
        destinations["1w"].write.assert_not_called()
        daily = destinations["1d"].write.call_args.args[0]
        self.assertEqual(daily.minute.dt.day.tolist(), [2, 3, 5, 6, 7, 8])


if __name__ == "__main__":
    unittest.main()
