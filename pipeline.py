import datetime as dt
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from time import perf_counter

import numpy as np

from binance_client import BinanceTradesClient
from normalizer import TradesNormalizer
from s3_writer import YandexObjectStorageWriter


class TradesPipeline:
    def __init__(
        self,
        client: BinanceTradesClient,
        normalizer: TradesNormalizer,
        writer: YandexObjectStorageWriter,
    ) -> None:
        self.client = client
        self.normalizer = normalizer
        self.writer = writer

    def _process_day(self, symbol: str, date: dt.date) -> dict:
        day = date.isoformat()
        report = {"symbol": symbol, "date": day}
        stage = "check S3"
        started = perf_counter()
        try:
            if not self.writer.overwrite:
                key = self.writer.build_key(symbol, day)
                if self.writer.exists(key):
                    print(f"Skip exists: s3://{self.writer.bucket}/{key}")
                    return {**report, "status": "skipped_existing"}

            stage = "download"
            download_start = perf_counter()
            content = self.client.download_zip(self.client.build_url(symbol, day))
            download_seconds = perf_counter() - download_start
            if content is None:
                print(f"No data: {symbol} {day} (download={download_seconds:.2f}s)")
                return {**report, "status": "missing_archive"}

            stage = "parse and normalize"
            process_start = perf_counter()
            frame = self.client.unzip_to_frame(content)
            archive_mib = len(content) / (1024 ** 2)
            del content
            if frame.empty:
                print(f"No data: {symbol} {day} (empty CSV)")
                return {**report, "status": "empty_archive", "source_rows": 0}
            report["source_rows"] = len(frame)
            frame = self.normalizer.normalize(frame, quality=report)
            stage = "quality check"
            report["normalized_rows"] = len(frame)
            report["removed_rows"] = report["source_rows"] - len(frame)
            if frame.empty:
                raise ValueError("No valid trades after normalization")
            ids = np.sort(frame["trade_id"].to_numpy())
            gaps = np.diff(ids) - 1
            positive_gaps = gaps[gaps > 0]
            start_ms = (date - dt.date(1970, 1, 1)).days * 86_400_000
            times = frame["time"].to_numpy()
            report.update(
                min_trade_id=int(ids[0]),
                max_trade_id=int(ids[-1]),
                id_gap_count=len(positive_gaps),
                missing_trade_ids=int(positive_gaps.sum()),
                out_of_day_rows=int(((times < start_ms) | (times >= start_ms + 86_400_000)).sum()),
            )
            process_seconds = perf_counter() - process_start

            stage = "compress and upload"
            write_start = perf_counter()
            written = self.writer.write(frame, symbol, day)
            print(
                f"TIMING {symbol} {day}: zip={archive_mib:.1f} MiB rows={len(frame)} "
                f"download={download_seconds:.2f}s parse_normalize={process_seconds:.2f}s "
                f"write={perf_counter() - write_start:.2f}s total={perf_counter() - started:.2f}s "
                f"written={written}"
            )
        except Exception as error:
            print(f"ERROR {symbol} {day} [{stage}, {perf_counter() - started:.2f}s]: {error}")
            return {**report, "status": "error", "stage": stage, "error": str(error)}
        return {**report, "status": "uploaded" if written else "skipped_after_check"}

    def run_range(
        self,
        symbol: str,
        start_date: dt.date,
        end_date: dt.date,
        shard_id: int = 0,
        shard_total: int = 1,
        workers: int = 1,
        *,
        quality_rows: list[dict] | None = None,
    ) -> None:
        if end_date < start_date:
            raise ValueError("date_range.end must not be earlier than date_range.start")
        if shard_total < 1 or not 0 <= shard_id < shard_total:
            raise ValueError("shard_id must be in range [0, shard_total)")
        if type(workers) is not int or workers < 1:
            raise ValueError("download.workers must be a positive integer")

        day_count = (end_date - start_date).days + 1
        dates = [start_date + dt.timedelta(days=offset) for offset in range(day_count)]
        dates = [date for index, date in enumerate(dates) if index % shard_total == shard_id]
        print(f"{symbol}: shard {shard_id}/{shard_total}, {len(dates)} days, workers={workers}")
        process_day = partial(self._process_day, symbol)
        if workers == 1 or len(dates) < 2:
            results = list(map(process_day, dates))
        else:
            with ThreadPoolExecutor(max_workers=min(workers, len(dates))) as executor:
                results = list(executor.map(process_day, dates))

        for previous, current in zip(results, results[1:]):
            if (
                "max_trade_id" in previous and "min_trade_id" in current
                and dt.date.fromisoformat(current["date"]) - dt.date.fromisoformat(previous["date"])
                == dt.timedelta(days=1)
            ):
                current["trade_ids_between_days"] = (
                    current["min_trade_id"] - previous["max_trade_id"] - 1
                )
        if quality_rows is not None:
            quality_rows.extend(results)
        failures = [row["date"] for row in results if row["status"] == "error"]
        if failures:
            failed_dates = ", ".join(failures)
            raise RuntimeError(
                f"{symbol}: failed to process {len(failures)} day(s): {failed_dates}"
            )
