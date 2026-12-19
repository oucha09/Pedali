"""Contrôle indépendant des indicateurs (bibliothèque standard)."""
import json,collections
from datetime import datetime
from pathlib import Path
from itertools import groupby
events=[json.loads(x) for x in open("data/trips_history.jsonl")]
unique={(x["trip_id"],x["status"]):x for x in events}
end=[x for x in unique.values() if x["status"]=="ENDED"]
raw=[x for x in events if x["status"]=="ENDED"]
stations={x["id"]:x for x in map(json.loads,open("data/stations.json"))}
C=collections.Counter
def period(x):
    h=datetime.fromisoformat(x["event_time"]).hour
    return "matin" if 6<=h<10 else "soir" if 16<=h<21 else "journee"
def amount(rows):
    return round(sum(round(x["price_mad"]*100) for x in rows)/100,2)
edges=C((x["start_station"],x["end_station"],period(x)) for x in end if x["start_station"]!=x["end_station"])
net=C()
for (a,b,p),n in edges.items():
    assert a in stations and b in stations and stations[a]["city"]==stations[b]["city"]
    net[a,p]-=n
    net[b,p]+=n
assert sum(net.values())==0
assert all(edges["S-MAR-"+a,"S-MAR-"+b,"journee"]>=50 for a,b in [("003","004"),("004","005"),("005","003")])
assert all(net["S-CAS-042",p]<0 for p in ("matin","journee","soir"))
assert all(edges[f"S-{k}-010",f"S-{k}-060","matin"]>edges[f"S-{k}-060",f"S-{k}-010","matin"] and edges[f"S-{k}-010",f"S-{k}-060","soir"]<edges[f"S-{k}-060",f"S-{k}-010","soir"] for k in ["CAS","MAR","RAB","TAN"])
print(len(events),len(unique),len(raw),len(end),len(edges),sum(edges.values()),amount(raw),amount(end))
print(C(x["vehicle_id"] for x in unique.values() if x["status"]=="FAULT_REPORTED").most_common(3))
print(C(x["start_station"] for x in raw).most_common(5))
for city in sorted(set(x["city"] for x in end)):
    rows=[x for x in raw if x["city"]==city]
    print(city,len(rows),amount(rows),amount([x for x in end if x["city"]==city]),*[round(sum(d)/len(d),1) for d in [[x["duration_s"] for x in rows if x["vehicle_type"]==v] for v in ["BIKE","EBIKE","SCOOTER"]]])
print(edges.most_common(18))
print({k:v for k,v in net.items() if k[0] in ("S-CAS-042","S-CAS-000","S-CAS-010","S-CAS-060")})
