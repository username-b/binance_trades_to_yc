import io
import unittest
import zipfile

from binance_client import BinanceTradesClient
from normalizer import TradesNormalizer


def archive(csv):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zipped:
        zipped.writestr("trades.csv", csv)
    return buffer.getvalue()


class BinanceTradesClientTests(unittest.TestCase):
    def test_builds_spot_archive_url(self):
        client = BinanceTradesClient("https://data.binance.vision/data/spot/daily/")
        self.assertEqual(
            client.build_url("BTCUSDT", "2020-12-22"),
            "https://data.binance.vision/data/spot/daily/trades/BTCUSDT/BTCUSDT-trades-2020-12-22.zip",
        )

    def test_reads_spot_row_and_ignores_is_best_match(self):
        header = "id,price,qty,quote_qty,time,is_buyer_maker,is_best_match\n"
        body = "330974515,22736.05,0.017,386.51,1608595200211,false,true\n"
        frame = BinanceTradesClient.unzip_to_frame(archive(header + body))
        result = TradesNormalizer().normalize(frame)
        self.assertEqual(result.trade_id.tolist(), [330974515])
        self.assertEqual(result.is_buyer_maker.tolist(), [False])

    def test_reads_headerless_spot_row(self):
        body = "330974515,22736.05,0.017,386.51,1608595200211,false,true\n"
        frame = BinanceTradesClient.unzip_to_frame(archive(body))
        self.assertEqual(frame.columns.tolist(), BinanceTradesClient.SPOT_COLUMNS)
        self.assertEqual(TradesNormalizer().normalize(frame).trade_id.tolist(), [330974515])

    def test_preserves_first_trade_with_or_without_header(self):
        body = "330974515,22736.05,0.017,386.51,1608595200211,false\n"
        for header in ("", "id,price,qty,quote_qty,time,is_buyer_maker\n",
                       "\ufeff ID ,PRICE,QTY,QUOTE_QTY,TIME,IS_BUYER_MAKER\n"):
            with self.subTest(header=header):
                client = BinanceTradesClient("https://example.test")
                client.download_zip = lambda url: archive(header + body)
                frame = TradesNormalizer().normalize(client.load_day("BTCUSDT", "2020-12-22"))
                self.assertEqual(frame.trade_id.tolist(), [330974515])
                self.assertEqual(frame.quote_qty.tolist(), [386.51])

    def test_empty_csv_returns_empty_frame(self):
        self.assertTrue(BinanceTradesClient.unzip_to_frame(archive("")).empty)

    def test_unknown_header_rejected(self):
        with self.assertRaisesRegex(ValueError, "Unrecognized"):
            BinanceTradesClient.unzip_to_frame(archive("id,time,qty,price,quote_qty,is_buyer_maker\n"))
