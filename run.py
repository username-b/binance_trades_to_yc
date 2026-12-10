import argparse
import datetime as dt
import json
from collections import Counter
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv

from binance_client import BinanceTradesClient
from config_loader import load_config
from normalizer import TradesNormalizer
from pipeline import TradesPipeline
from s3_writer import YandexObjectStorageWriter


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download individual Binance Spot trades to Yandex Object Storage"
    )
    parser.add_argument("--config", required=True)
    parser.add_argument("--quality-report", type=Path, help="New JSON report file for download mode")
    return parser.parse_args()


def parse_date(value: str | dt.date) -> dt.date:
    return value if isinstance(value, dt.date) else dt.date.fromisoformat(value)


def main() -> None:
    load_dotenv()
    args = parse_args()
    config = load_config(args.config)
    mode = config.get("mode", "download")
    if mode == "aggregate":
        from timeframe_candles import TIMEFRAMES, build_timeframes

        storage = config["storage"]
        options = config.get("aggregate", {})
        bucket = options.get("bucket", storage["bucket"])
        prefix = options.get("prefix", "derived/spot")
        source = YandexObjectStorageWriter(bucket, prefix, dataset="candles_1m")
        destinations = {
            name: YandexObjectStorageWriter(
                bucket, prefix, bool(options.get("overwrite", False)),
                dataset=f"candles_{name}",
            )
            for name in TIMEFRAMES
        }
        start = parse_date(config["date_range"]["start"])
        end = parse_date(config["date_range"]["end"])
        if start > end:
            raise ValueError("date_range.end must not be earlier than date_range.start")
        for symbol in config["symbols"]:
            build_timeframes(
                source, destinations, str(symbol).upper(), start, end,
                allow_missing_days=bool(options.get("allow_missing_days", False)),
            )
        return
    if mode == "candles":
        from candles import build_candles

        storage = config["storage"]
        options = config.get("candles", {})
        source = YandexObjectStorageWriter(storage["bucket"], storage.get("prefix", "raw/spot"))
        destination = YandexObjectStorageWriter(
            options.get("bucket", storage["bucket"]),
            options.get("prefix", "derived/spot"),
            bool(options.get("overwrite", False)),
            dataset="candles_1m",
        )
        start = parse_date(config["date_range"]["start"])
        end = parse_date(config["date_range"]["end"])
        batch_size = int(options.get("batch_size", 250_000))
        if start > end or batch_size < 1:
            raise ValueError("Check date_range and candles.batch_size")
        quality_rows = []
        failures = []
        report_path = args.quality_report or Path(f"candles-quality-{uuid4().hex}.json")
        with report_path.open("x", encoding="utf-8") as report_file:
            try:
                for symbol in config["symbols"]:
                    try:
                        build_candles(
                            source, destination, str(symbol).upper(), start, end,
                            batch_size=batch_size,
                            allow_missing_days=bool(options.get("allow_missing_days", False)),
                            quality_rows=quality_rows,
                        )
                    except RuntimeError as error:
                        failures.append(str(error))
            finally:
                json.dump({"start": start.isoformat(), "end": end.isoformat(),
                           "days": quality_rows}, report_file, ensure_ascii=False, indent=2)
        print(f"Candle quality report: {report_path.resolve()}")
        if failures:
            raise RuntimeError("\n".join(failures))
        return
    if mode != "download":
        raise ValueError("mode must be download, candles or aggregate")
    download = config.get("download", {})
    storage = config["storage"]
    sharding = config.get("sharding", {})

    client = BinanceTradesClient(
        base_root=download.get(
            "base_root", "https://data.binance.vision/data/spot/daily"
        ),
        timeout=tuple(download.get("timeout", [10, 60])),
        max_retries=int(download.get("retries", 3)),
        backoff=int(download.get("backoff", 2)),
    )
    writer = YandexObjectStorageWriter(
        bucket=storage["bucket"],
        prefix=storage.get("prefix", "raw/spot"),
        overwrite=bool(storage.get("overwrite", False)),
    )
    pipeline = TradesPipeline(client, TradesNormalizer(), writer)

    start = parse_date(config["date_range"]["start"])
    end = parse_date(config["date_range"]["end"])
    shard_id = int(sharding.get("shard_id", 0))
    shard_total = int(sharding.get("shard_total", 1))
    report_id = uuid4().hex
    report_path = args.quality_report or Path(f"quality-report-{report_id}.json")
    rows = []
    failures = []
    with report_path.open("x", encoding="utf-8") as report_file:
        try:
            for symbol in config["symbols"]:
                try:
                    pipeline.run_range(
                        str(symbol).upper(), start, end, shard_id, shard_total,
                        workers=download.get("workers", 1), quality_rows=rows,
                    )
                except RuntimeError as error:
                    failures.append(str(error))
        finally:
            summary = dict(Counter(row["status"] for row in rows))
            summary["days_with_quality_findings"] = sum(
                any(row.get(field, 0) for field in (
                    "removed_rows", "missing_trade_ids", "out_of_day_rows",
                    "trade_ids_between_days", "out_of_order_transitions", "conflicting_trade_ids",
                ))
                for row in rows
            )
            json.dump({
                "start": start.isoformat(), "end": end.isoformat(),
                "shard_id": shard_id, "shard_total": shard_total,
                "summary": summary, "days": rows,
            }, report_file, ensure_ascii=False, indent=2)
            report_file.write("\n")
    print(f"Quality report: {report_path.resolve()} {summary}")
    if download.get("upload_quality_report", True):
        report_key = "/".join(filter(None, (
            writer.prefix, "quality-reports", f"shard={shard_id}-of-{shard_total}",
            f"{start}_{end}_{report_id}.json",
        )))
        with report_path.open("rb") as body:
            writer.s3.put_object(
                Bucket=writer.bucket, Key=report_key, Body=body,
                ContentType="application/json",
            )
        print(f"Quality report uploaded: s3://{writer.bucket}/{report_key}")
    if failures:
        raise RuntimeError("\n".join(failures))


if __name__ == "__main__":
    main()
