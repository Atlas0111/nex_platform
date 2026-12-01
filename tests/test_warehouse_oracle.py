from datetime import date
import unittest
from nexus.warehouse_oracle import Oracle, scaled, fixed


def row(i,ts,p,q,maker=True):
    return {"venue":"binance","market_type":"spot","symbol":"BTCUSDT","event_date":date(2025,1,2),
            "agg_trade_id":i,"event_time_us":ts,"price":p,"quantity":q,"buyer_is_maker":maker}


class WarehouseOracleTests(unittest.TestCase):
    def test_exact_product_and_vwap(self):
        o=Oracle()
        o.add(row(1,1735776000000000,"1.000000000000000001","0.000000000000000001"))
        result=o.daily_rows()[0]
        self.assertEqual(result[6],"0.000000000000000001000000000000000001")
        self.assertEqual(result[7],"1.000000000000000001")

    def test_order_and_maker(self):
        o=Oracle()
        o.add(row(2,1735776000000000,"2","1",False))
        o.add(row(1,1735776000000000,"1","2"))
        result=o.daily_rows()[0]
        self.assertEqual(result[8],"1.000000000000000000")
        self.assertEqual(result[11],"2.000000000000000000")
        self.assertEqual(result[-2:],("2.000000000000000000","1.000000000000000000"))

    def test_minute_grain(self):
        o=Oracle()
        o.add(row(1,1735776000000000,"1","1"))
        o.add(row(2,1735776120000000,"1","1"))
        self.assertEqual(len(o.minute_rows()),2)
        self.assertEqual(o.daily_rows()[0][4],2)

    def test_precision_guard(self):
        with self.assertRaises(ValueError):
            scaled("0.0000000000000000001")
        self.assertEqual(fixed(1,18),"0.000000000000000001")
