import unittest
from producer import generate,stations
class Pedali(unittest.TestCase):
    def test_reference(self):
        s=list(stations())
        self.assertEqual(len({x["id"] for x in s}),400)
        self.assertEqual(len({x["city"] for x in s}),4)
    def test_events(self):
        rows=list(generate(50000))
        self.assertEqual(len(rows),50000)
        self.assertEqual(len(set((x["trip_id"],x["status"]) for x in rows)),48992)
        self.assertEqual(list(generate(150)),rows[:150])
        for x in rows:
            for k in ("duration_s","end_station","price_mad","distance_km"):
                self.assertEqual(x[k] is None,x["status"]!="ENDED")
            self.assertEqual(x["battery_pct"] is None,x["vehicle_type"]=="BIKE")
    def test_revenue(self):
        e={x["trip_id"]:x for x in generate(50000) if x["status"]=="ENDED"}
        self.assertEqual(len(e),14402)
        self.assertEqual(sum(round(x["price_mad"]*100) for x in e.values()),27389666)
if __name__=="__main__":unittest.main()
