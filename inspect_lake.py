from common import *
s=session("Pedali-Controle")
path=lake+"/gold/kpi_city_10min"
s.sql(f"DESCRIBE HISTORY delta.`{path}`").show(10,False)
for level,df in [("Bronze",s.read.schema(trips).json(lake+"/bronze/trips_raw")),("Silver",s.read.parquet(lake+"/silver/trips_clean"))]:
    print(level,df.count(),df.select("trip_id","status").distinct().count())
    df.filter("status='FAULT_REPORTED'").groupBy("vehicle_id").count().orderBy(F.desc("count")).show(3)
s.read.format("delta").load(path).orderBy(F.desc("window")).show(20,False)
s.stop()