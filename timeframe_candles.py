import datetime as dt
import tempfile

import numpy as np
import pandas as pd
import pyarrow.parquet as pq


TIMEFRAMES = {
    "5m": "5min",
    "15m": "15min",
    "1h": "1h",
    "4h": "4h",
    "12h": "12h",
    "1d": "1D",
    "1w": "1W-MON",
}


def read_partition(storage, key):
    with tempfile.TemporaryFile() as stream:
        storage.s3.download_fileobj(storage.bucket, key, stream)
        stream.seek(0)
        return pq.read_table(stream).to_pandas()

VALUE_COLUMNS = [
    "open", "high", "low", "close", "first_trade_time", "last_trade_time",
    "trade_count", "volume_base", "volume_quote", "buyer_maker_count",
    "buyer_maker_volume_base", "buyer_maker_volume_quote", "sum_qty_sq",
    "sum_price_sq_qty", "rv_trade", "price_change_count",
]
SUM_COLUMNS = [
    "trade_count", "volume_base", "volume_quote", "buyer_maker_count",
    "buyer_maker_volume_base", "buyer_maker_volume_quote", "sum_qty_sq",
    "sum_price_sq_qty",
]


def interval_starts(minutes: pd.Series, frequency: str) -> pd.Series:
    """Return UTC, left-closed interval labels; weeks start Monday 00:00."""
    if frequency == "1W-MON":
        normalized = minutes.dt.normalize()
        return normalized - pd.to_timedelta(normalized.dt.weekday, unit="D")
    return minutes.dt.floor(frequency)


def aggregate_minutes(frame: pd.DataFrame, frequency: str) -> pd.DataFrame:
    missing = [name for name in ["minute", *VALUE_COLUMNS] if name not in frame]
    if missing:
        raise ValueError(f"Minute candles lack columns: {', '.join(missing)}")
    if frame.empty:
        return frame[["minute", *VALUE_COLUMNS]].copy()
    if not isinstance(frame.minute.dtype, pd.DatetimeTZDtype) or str(frame.minute.dt.tz) != "UTC":
        raise ValueError("minute must be timezone-aware UTC")
    if not frame.minute.is_monotonic_increasing or frame.minute.duplicated().any():
        raise ValueError("Minute candles must be unique and sorted")

    work = frame.copy()
    work["_interval"] = interval_starts(work.minute, frequency)
    active = work.loc[work.trade_count > 0].copy()
    active["_previous_close"] = active.groupby("_interval", sort=False).close.shift()
    transition = active._previous_close.notna()
    active["_rv_transition"] = np.where(
        transition,
        (np.log(active.open) - np.log(active._previous_close)) ** 2,
        0.0,
    )
    active["_change_transition"] = transition & active.open.ne(active._previous_close)

    grouped = work.groupby("_interval", sort=True, observed=True)
    result = grouped.agg(
        open=("open", "first"), high=("high", "max"), low=("low", "min"),
        close=("close", "last"), first_trade_time=("first_trade_time", "first"),
        last_trade_time=("last_trade_time", "last"),
        **{name: (name, "sum") for name in SUM_COLUMNS},
        rv_trade=("rv_trade", "sum"), price_change_count=("price_change_count", "sum"),
    )
    transitions = active.groupby("_interval", sort=True, observed=True).agg(
        _rv_transition=("_rv_transition", "sum"),
        _change_transition=("_change_transition", "sum"),
    )
    result["rv_trade"] += transitions._rv_transition.reindex(result.index, fill_value=0)
    result["price_change_count"] += transitions._change_transition.reindex(
        result.index, fill_value=0
    )
    result.index.name = "minute"
    result = result.reset_index()[["minute", *VALUE_COLUMNS]]

    # Pandas reductions can widen integers; restore the minute schema exactly.
    for column in VALUE_COLUMNS:
        result[column] = result[column].astype(frame[column].dtype)
    result["minute"] = result.minute.astype(frame.minute.dtype)
    return result


class StreamingTimeframeAggregator:
    """Aggregate ordered chunks while retaining only the unfinished last interval."""

    def __init__(self, frequency: str):
        self.frequency = frequency
        duration = pd.Timedelta(days=7) if frequency == "1W-MON" else pd.Timedelta(frequency)
        self.expected_minutes = duration // pd.Timedelta(minutes=1)
        self._carry = None

    def skip_missing_day(self) -> None:
        # Any pending interval touching the missing day cannot be completed.
        # Keep a complete pending interval until the next feed or final flush.
        if self._carry is not None and len(self._carry) < self.expected_minutes:
            self._carry = None

    def feed(self, frame: pd.DataFrame, *, final: bool = False) -> pd.DataFrame:
        if self._carry is None:
            combined = frame
        elif frame.empty:
            combined = self._carry
        else:
            combined = pd.concat([self._carry, frame], ignore_index=True)
        combined = combined.reset_index(drop=True)
        if combined.empty:
            if final:
                self._carry = None
            return combined[["minute", *VALUE_COLUMNS]].copy()
        minutes = combined.minute
        if (not minutes.is_monotonic_increasing or minutes.duplicated().any()
                or not minutes.eq(minutes.dt.floor("min")).all()):
            raise ValueError("Minute candles must be unique, sorted and minute-aligned")
        labels = interval_starts(minutes, self.frequency)
        if final:
            ready, self._carry = combined, None
        else:
            last = labels.iloc[-1]
            ready = combined.loc[labels.ne(last)]
            self._carry = combined.loc[labels.eq(last)].copy()
        ready_labels = labels.loc[ready.index]
        counts = ready_labels.value_counts()
        complete = ready_labels.map(counts).eq(self.expected_minutes)
        return aggregate_minutes(ready.loc[complete], self.frequency)


class MonthlyPartitionSink:
    def __init__(self, writer, symbol: str):
        self.writer = writer
        self.symbol = symbol
        self.partition = None
        self.frames = []

    def add(self, frame: pd.DataFrame) -> None:
        if frame.empty:
            return
        for partition, part in frame.groupby(frame.minute.dt.strftime("%Y-%m"), sort=False):
            if self.partition is not None and partition != self.partition:
                self.flush()
            self.partition = partition
            self.frames.append(part.reset_index(drop=True))

    def flush(self) -> None:
        if self.frames:
            frame = pd.concat(self.frames, ignore_index=True)
            if not self.writer.write(frame, self.symbol, self.partition):
                key = self.writer.build_key(self.symbol, self.partition)
                existing = read_partition(self.writer, key)
                if not frame.equals(existing):
                    raise ValueError(
                        f"Existing output differs: {key}. Rebuild with the intended "
                        "full partition coverage and aggregate.overwrite: true."
                    )
        self.frames = []
        self.partition = None


def build_timeframes(source, destinations: dict, symbol: str, start: dt.date, end: dt.date,
                     *, allow_missing_days: bool = False) -> None:
    aggregators = {name: StreamingTimeframeAggregator(freq)
                   for name, freq in TIMEFRAMES.items()}
    sinks = {name: MonthlyPartitionSink(destinations[name], symbol) for name in TIMEFRAMES}
    failures = []
    for offset in range((end - start).days + 1):
        day = start + dt.timedelta(days=offset)
        key = source.build_key(symbol, day.isoformat())
        try:
            if not source.exists(key):
                if allow_missing_days:
                    print(f"No minute partition, skipping: {key}")
                    for aggregator in aggregators.values():
                        aggregator.skip_missing_day()
                    continue
                raise FileNotFoundError(f"Missing minute partition: {key}")
            frame = read_partition(source, key)
            if not frame.minute.dt.date.eq(day).all():
                raise ValueError(f"Minute outside UTC partition {day}")
            for name, aggregator in aggregators.items():
                sinks[name].add(aggregator.feed(frame))
        except Exception as exc:
            failures.append(day.isoformat())
            print(f"ERROR {symbol} {day}: {exc}")
            break

    if not failures:
        for name, aggregator in aggregators.items():
            sinks[name].add(aggregator.feed(
                pd.DataFrame(columns=["minute", *VALUE_COLUMNS]), final=True
            ))
            sinks[name].flush()
    if failures:
        raise RuntimeError(f"{symbol}: timeframe build failed for {', '.join(failures)}")
