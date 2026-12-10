import numpy as np
import pandas as pd


class TradesNormalizer:
    """Normalize Binance Vision `trades` rows without aggregating them."""

    COLUMNS = ["trade_id", "price", "qty", "quote_qty", "time", "is_buyer_maker"]
    BINANCE_COLUMNS = ["id", "price", "qty", "quote_qty", "time", "is_buyer_maker"]

    def normalize(self, frame: pd.DataFrame, *, quality: dict | None = None) -> pd.DataFrame:
        if frame.shape[1] < len(self.COLUMNS):
            raise ValueError(
                f"Trades source has {frame.shape[1]} columns; expected at least {len(self.COLUMNS)}"
            )

        result = frame.iloc[:, : len(self.COLUMNS)].reset_index(drop=True)
        result.columns = self.COLUMNS

        for column in ("trade_id", "time"):
            result[column] = pd.to_numeric(result[column], errors="coerce")
        for column in ("price", "qty", "quote_qty"):
            result[column] = pd.to_numeric(result[column], errors="coerce")

        maker = result["is_buyer_maker"]
        if maker.dtype != bool:
            result["is_buyer_maker"] = maker.astype(str).str.lower().map(
                {"true": True, "false": False}
            )

        valid = result.notna().all(axis=1)
        for column in ("trade_id", "time"):
            values = result[column]
            valid &= values.ge(0) & values.lt(2**63) & values.mod(1).eq(0)
        for column in ("price", "qty", "quote_qty"):
            valid &= np.isfinite(result[column])
        valid &= result.price.gt(0) & result.qty.ge(0) & result.quote_qty.ge(0)
        result = result.loc[valid].copy()
        result["trade_id"] = result["trade_id"].astype("int64")
        result["time"] = result["time"].astype("int64")
        # Recent Binance Spot archives use microseconds, while the existing
        # parquet/candles contract stores Unix time in milliseconds.
        time_ms = result.time.where(result.time < 1_000_000_000_000_000, result.time // 1_000)
        result["timestamp"] = pd.to_datetime(time_ms, unit="ms", utc=True, errors="coerce")
        result = result.loc[result.timestamp.notna()].copy()
        invalid_rows = len(frame) - len(result)
        repeated = result.trade_id.duplicated(keep=False)
        candidates = result.loc[repeated, self.COLUMNS]
        unique = candidates.drop_duplicates()
        duplicate_rows = len(candidates) - len(unique)
        conflicting_ids = int(unique.loc[unique.trade_id.duplicated(), "trade_id"].nunique())
        if quality is not None:
            quality.update(invalid_rows=invalid_rows, duplicate_rows=duplicate_rows,
                           conflicting_trade_ids=conflicting_ids)
        if conflicting_ids:
            raise ValueError(f"Conflicting records for {conflicting_ids} trade ID(s)")
        result = result.loc[~result.trade_id.duplicated()].copy()
        if quality is not None:
            quality["out_of_order_transitions"] = int((
                result.trade_id.diff().le(0) | result.timestamp.diff().lt(pd.Timedelta(0))
            ).sum())
        result["time"] = time_ms.loc[result.index].to_numpy()
        result["price"] = result["price"].astype("float64")
        result["qty"] = result["qty"].astype("float64")
        result["quote_qty"] = result["quote_qty"].astype("float64")
        result["is_buyer_maker"] = result["is_buyer_maker"].astype("bool")
        result = result.sort_values(["time", "trade_id"])
        return result[
            ["timestamp", "trade_id", "price", "qty", "quote_qty", "time", "is_buyer_maker"]
        ].reset_index(drop=True)
