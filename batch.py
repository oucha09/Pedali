import json,time,os
from common import *
s=session("Pedali-Batch")
path=(data if local else lake+"/bronze/history")+"/trips_history.jsonl"
r=s.sparkContext.textFile(path).map(json.loads).filter(lambda x:x["status"]=="ENDED")
def timed(label,fn):
    start=time.perf_counter()
    result=fn()
    print(label,round(time.perf_counter()-start,3),result)
    return result
ca=r.map(lambda x:(x["city"],round(100*x["price_mad"]))).reduceByKey(lambda a,b:a+b)
print(ca.toDebugString())
a=timed("RDD MAD",lambda:ca.mapValues(lambda x:x/100).collect())
print("Durees",r.map(lambda x:((x["city"],x["vehicle_type"]),(x["duration_s"],1))).reduceByKey(lambda a,b:(a[0]+b[0],a[1]+b[1])).mapValues(lambda t:round(t[0]/t[1],2)).collect())
print("Top",r.map(lambda x:(x["start_station"],1)).reduceByKey(lambda a,b:a+b).takeOrdered(5,key=lambda x:(-x[1],x[0])))
df=s.read.schema(trips).json(path).filter("status='ENDED'")
df.createOrReplaceTempView("ended")
b=timed("DF",lambda:df.groupBy("city").agg(F.round(F.sum("price_mad"),2)).collect())
c=timed("SQL",lambda:s.sql("select city,round(sum(price_mad),2) from ended group by city").collect())
assert dict(a)==dict(b)==dict(c)
j=enrich(df,refs(s))
j.explain(True)
j.groupBy("city","zone").agg(F.count("*"),F.round(F.sum("price_mad"),2)).show(40)
@F.udf("string")
def trip_band(d):
    return None if d is None else "court" if d<600 else "moyen" if d<=1800 else "long"
j.cache().count()
counts=[timed(label,lambda:j.groupBy(expr.alias("b")).count().collect()) for label,expr in [("UDF",trip_band("duration_s")),("When",band())]]
assert dict(counts[0])==dict(counts[1])
clean=j.dropDuplicates(["trip_id","status"])
print("Silver",clean.count())
clean.write.mode("overwrite").partitionBy("city").parquet(lake+"/silver/trips_history")
time.sleep(int(os.getenv("UI_WAIT","0")))
s.stop()