import datetime as dt
import tempfile

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from normalizer import TradesNormalizer


MINUTE_MS = 60_000
DAY_MS = 86_400_000
INPUT = ["timestamp", *TradesNormalizer.COLUMNS]
AGGREGATIONS = {
    "open": ("price", "first"),
    "high": ("price", "max"),
    "low": ("price", "min"),
    "close": ("price", "last"),
    "first_trade_time": ("timestamp", "first"),
    "last_trade_time": ("timestamp", "last"),
    "trade_count": ("trade_id", "size"),
    "volume_base": ("qty", "sum"),
    "volume_quote": ("quote_qty", "sum"),
    "buyer_maker_count": ("is_buyer_maker", "sum"),
    "buyer_maker_volume_base": ("maker_base", "sum"),
    "buyer_maker_volume_quote": ("maker_quote", "sum"),
    "sum_qty_sq": ("qty_sq", "sum"),
    "sum_price_sq_qty": ("price_sq_qty", "sum"),
    "rv_trade": ("rv", "sum"),
    "price_change_count": ("change", "sum"),
}
COUNTS = ["trade_count", "buyer_maker_count", "price_change_count"]


class CandleAggregator:
    def __init__(self):
        self.previous = None

    def aggregate_day(self, day, batches):
        start = (day - dt.date(1970, 1, 1)).days * DAY_MS
        minutes = pd.Index(range(start, start + DAY_MS, MINUTE_MS), name="minute")
        daily = None
        totals = np.zeros(3)

        for batch in batches:
            frame = batch.to_pandas()
            if frame.empty:
                continue
            if frame[INPUT].isna().any().any():
                raise ValueError("Null field in raw trades")
            times = frame.time.to_numpy()
            if ((times < start) | (times >= start + DAY_MS)).any():
                raise ValueError(f"Trade outside UTC partition {day}")
            if not (frame.timestamp == pd.to_datetime(times, unit="ms", utc=True)).all():
                raise ValueError("timestamp does not match time")
            price, qty, quote = (frame[col].to_numpy() for col in ("price", "qty", "quote_qty"))
            if (not np.isfinite([price, qty, quote]).all() or (price <= 0).any()
                    or (qty < 0).any() or (quote < 0).any()):
                raise ValueError("Invalid price or volume")
            if not np.isclose(quote, price * qty, rtol=1e-8, atol=1e-8).all():
                raise ValueError("quote_qty does not match price * qty")

            frame = frame.drop_duplicates(subset=INPUT)
            if self.previous is not None and tuple(frame.iloc[0][INPUT]) == self.previous:
                frame = frame.iloc[1:]
            if frame.empty:
                continue
            ids = frame.trade_id.to_numpy()
            times = frame.time.to_numpy()
            if ((ids[1:] <= ids[:-1]).any() or (times[1:] < times[:-1]).any()
                    or (self.previous is not None
                        and (ids[0] <= self.previous[1] or times[0] < self.previous[5]))):
                raise ValueError("Trade IDs must increase and time must not decrease; check order or conflicting duplicates")

            price = frame.price.to_numpy()
            minute = times // MINUTE_MS * MINUTE_MS
            previous_price = np.r_[self.previous[2] if self.previous else price[0], price[:-1]]
            previous_minute = np.r_[
                self.previous[5] // MINUTE_MS * MINUTE_MS if self.previous else -1, minute[:-1]
            ]
            same_minute = minute == previous_minute
            partial = frame.assign(
                minute=minute,
                maker_base=frame.qty.where(frame.is_buyer_maker, 0.0),
                maker_quote=frame.quote_qty.where(frame.is_buyer_maker, 0.0),
                qty_sq=frame.qty ** 2,
                price_sq_qty=frame.price ** 2 * frame.qty,
                rv=np.where(same_minute, (np.log(price) - np.log(previous_price)) ** 2, 0.0),
                change=same_minute & (price != previous_price),
            ).groupby("minute").agg(**AGGREGATIONS)
            totals += [len(frame), frame.qty.sum(), frame.quote_qty.sum()]
            self.previous = tuple(frame.iloc[-1][INPUT])
            if daily is None:
                daily = partial
            else:
                reducers = {name: "sum" for name in list(AGGREGATIONS)[6:]}
                reducers.update(open="first", high="max", low="min", close="last",
                                first_trade_time="first", last_trade_time="last")
                daily = pd.concat([daily, partial]).groupby(level=0).agg(reducers)

        result = pd.DataFrame(index=minutes) if daily is None else daily.reindex(minutes)
        for name in AGGREGATIONS:
            if name in ("first_trade_time", "last_trade_time"):
                dtype = "datetime64[ms, UTC]"
                result[name] = (result[name].astype(dtype) if name in result
                                else pd.Series(pd.NaT, index=minutes, dtype=dtype))
            elif name in ("open", "high", "low", "close"):
                result[name] = result.get(name, np.nan)
            else:
                result[name] = result[name].fillna(0) if name in result else 0
                result[name] = result[name].astype("int64" if name in COUNTS else "float64")
        result = result[list(AGGREGATIONS)].reset_index()
        result["minute"] = pd.to_datetime(result.minute, unit="ms", utc=True).astype("datetime64[ms, UTC]")
        self.validate(result, totals)
        return result

    @staticmethod
    def validate(result, totals):
        columns = ["trade_count", "volume_base", "volume_quote"]
        if result.trade_count.sum() != totals[0] or not np.allclose(
            result[columns[1:]].sum(), totals[1:], rtol=1e-12, atol=1e-9
        ):
            raise ValueError("Candle totals differ from raw trades")
        active = result[result.trade_count > 0]
        valid = (
            active.open.between(active.low, active.high)
            & active.close.between(active.low, active.high)
            & (active.first_trade_time <= active.last_trade_time)
            & active.buyer_maker_count.between(0, active.trade_count)
            & active.buyer_maker_volume_base.between(0, active.volume_base)
            & active.buyer_maker_volume_quote.between(0, active.volume_quote)
            & active.price_change_count.between(0, active.trade_count - 1)
            & (active[["sum_qty_sq", "sum_price_sq_qty", "rv_trade"]] >= 0).all(axis=1)
            & np.isfinite(active.select_dtypes(include="number")).all(axis=1)
        )
        if not valid.all():
            raise ValueError("Candle validation failed")


def build_candles(source, destination, symbol, start, end, *, batch_size, allow_missing_days):
    aggregator = CandleAggregator()
    failures = []
    for offset in range((end - start).days + 1):
        day = start + dt.timedelta(days=offset)
        key = source.build_key(symbol, day.isoformat())
        previous = aggregator.previous
        try:
            if not source.exists(key):
                if not allow_missing_days:
                    raise FileNotFoundError(f"Missing raw partition: {key}")
                print(f"No raw partition, writing empty minutes: {key}")
                frame = aggregator.aggregate_day(day, ())
            else:
                with tempfile.TemporaryFile() as stream:
                    source.s3.download_fileobj(source.bucket, key, stream)
                    stream.seek(0)
                    parquet = pq.ParquetFile(stream)
                    frame = aggregator.aggregate_day(day, parquet.iter_batches(
                        batch_size=batch_size, columns=INPUT
                    ))
            destination.write(frame, symbol, day.isoformat())
        except Exception as exc:
            aggregator.previous = previous
            failures.append(day.isoformat())
            print(f"ERROR {symbol} {day}: {exc}")
    if failures:
        raise RuntimeError(f"{symbol}: candle build failed for {', '.join(failures)}")
