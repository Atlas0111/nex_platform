import unittest
from datetime import date, datetime, timezone
from dataclasses import replace
from decimal import Decimal
from nexus.contracts import normalize_row, deduplicate, parse_decimal, parse_id


def fixture(day, unit):
    seconds = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())
    return ["7", "123.123456789012345678", "0.001", "8", "9", str(seconds * unit), "true", "false"]


class ContractTests(unittest.TestCase):
    def test_2024_milliseconds(self):
        day = date(2024, 12, 31)
        row = fixture(day, 1000)
        self.assertEqual(normalize_row(row, "BTCUSDT", day).event_time_us, int(row[5])*1000)

    def test_2025_microseconds(self):
        day = date(2025, 1, 1)
        row = fixture(day, 1000000)
        result = normalize_row(row, "BTCUSDT", day)
        self.assertEqual(result.event_time_us, int(row[5]))
        self.assertEqual(result.price, Decimal(row[1]))
        self.assertTrue(result.buyer_is_maker)

    def test_wrong_unit(self):
        day = date(2025, 1, 1)
        with self.assertRaises(ValueError):
            normalize_row(fixture(day, 1000), "BTCUSDT", day)

    def test_invalid_rows(self):
        day = date(2025, 1, 1)
        for idx, val in [(0,"-1"),(1,"0"),(2,"NaN"),(3,"10"),(6,"yes")]:
            with self.subTest(idx=idx):
                row = fixture(day, 1000000)
                row[idx] = val
                with self.assertRaises(ValueError):
                    normalize_row(row, "BTCUSDT", day)
        with self.assertRaises(ValueError):
            normalize_row(fixture(day,1000000)[:-1], "BTCUSDT", day)

    def test_decimal_bounds(self):
        self.assertEqual(parse_decimal("99999999999999999999.999999999999999999"), Decimal("99999999999999999999.999999999999999999"))
        for value in ["100000000000000000000", "0.0000000000000000001", "1e-3"]:
            with self.assertRaises(ValueError):
                parse_decimal(value)

    def test_id_bounds(self):
        self.assertEqual(parse_id(str(2**63-1)), 2**63-1)
        with self.assertRaises(ValueError):
            parse_id(str(2**63))

    def test_dedup_and_conflict(self):
        day = date(2025, 1, 1)
        row = normalize_row(fixture(day, 1000000), "BTCUSDT", day)
        self.assertEqual(deduplicate([row, row]), ([row], 1))
        with self.assertRaises(ValueError):
            deduplicate([row, replace(row, price=Decimal("2"))])

if __name__ == "__main__":
    unittest.main()
