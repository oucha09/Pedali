"""Simulation reproductible des événements Pedali, en UTC."""
import argparse, json, random, time, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

cities = dict(CAS=("Casablanca",33.57,-7.59), RAB=("Rabat",34.02,-6.84),
              MAR=("Marrakech",31.63,-8.0), TAN=("Tanger",35.77,-5.81))

def stations():
    for k,(city,lat,lon) in cities.items():
        for i in range(100):
            zone = ("gare" if i < 2 else "tourisme" if i in (3,4,5) else
                    "residentiel" if i < 40 else "affaires" if i < 70 else "universite")
            yield dict(id=f"S-{k}-{i:03}",name=f"{city} {i:03}",city=city,
                       quartier=f"Quartier {i//10}",zone=zone,capacity=20+i%21,
                       latitude=lat+(i//10-5)*.006,longitude=lon+(i%10-5)*.006)

def generate(n,live=False):
    r=random.Random(42)
    prefix=uuid.uuid4().hex[:12] if live else "H"
    i=0
    while not n or i<n:
        t=datetime.now(timezone.utc) if live else datetime(2026,11,15,tzinfo=timezone.utc)+timedelta(seconds=i*1.7)
        k=r.choice(list(cities))
        a,b=r.randrange(100),r.randrange(100)
        scenario=r.random()
        if scenario<.08: k,a,b="CAS",42,0
        elif scenario<.17:
            k="MAR"
            a=r.randrange(3,6)
            b=3+(a-2)%3
        elif scenario<.42 and (6<=t.hour<10 or 16<=t.hour<21):
            a,b=(10,60) if t.hour<10 else (60,10)
        if k=="CAS" and b==42: b=1
        vehicle=r.choice(["BIKE","EBIKE","SCOOTER"])
        user=f"U-{r.randrange(600):05}"
        vid=f"V-{vehicle}-{r.randrange(3000):04}"
        statuses=r.choices([["RESERVED","CANCELLED"],["RESERVED","UNLOCKED","FAULT_REPORTED"],
                            ["RESERVED","UNLOCKED","ENDED"]],[10,5,85])[0]
        if statuses[-1]=="FAULT_REPORTED" and r.random()<.6: vehicle,vid="EBIKE","V-EB-0931"
        duration=r.randint(120,2700)
        for status in statuses:
            end=status=="ENDED"
            late=r.randint(1,900) if r.random()<.05 else 0
            dt=t-timedelta(seconds=late+({"RESERVED":duration+30,"UNLOCKED":duration}.get(status,0) if not live else 0))
            event=dict(trip_id=f"T-{prefix}-{i:08}",user_id=user,vehicle_id=vid,vehicle_type=vehicle,
                       start_station=f"S-{k}-{a:03}",end_station=f"S-{k}-{b:03}" if end else None,
                       city=cities[k][0],status=status,duration_s=duration if end else None,
                       distance_km=round(duration/300,2) if end else None,
                       battery_pct=None if vehicle=="BIKE" else r.randrange(101),
                       price_mad=round(2+duration*.012,2) if end else None,event_time=dt.isoformat())
            for _ in range(1+int(r.random()<.02)):
                yield event
                i+=1
                if n and i>=n:return

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--mode",choices=["file","kafka"],default="file")
    p.add_argument("--rate",type=float,default=20)
    p.add_argument("--n",type=int)
    args=p.parse_args()
    path=Path("data")
    path.mkdir(exist_ok=True)
    if args.mode=="file":
        for name,rows in [("stations.json",stations()),("trips_history.jsonl",generate(args.n or 50000))]:
            with (path/name).open("w",encoding="utf8") as f:
                for x in rows:print(json.dumps(x),file=f)
    else:
        from kafka import KafkaProducer
        client=KafkaProducer(bootstrap_servers=__import__("os").getenv("BROKER","kafka:9092"),acks="all")
        for e in generate(args.n,True):
            start=time.monotonic()
            client.send("trips",json.dumps(e).encode(),key=e["trip_id"].encode()).get(timeout=30)
            time.sleep(max(0,1/args.rate-time.monotonic()+start))
        client.close()
