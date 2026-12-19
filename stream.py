import json,sys,time
from common import *
s=session("Pedali-Streaming")
s.conf.set("spark.sql.streaming.noDataMicroBatches.enabled","true")
raw=(s.readStream.format("kafka").option("kafka.bootstrap.servers",os.getenv("BROKER","kafka:9092"))
     .option("subscribe","trips").option("startingOffsets","earliest").option("groupIdPrefix","pedali")
     .option("maxOffsetsPerTrigger",int(os.getenv("BATCH_SIZE","10000"))).load().selectExpr("cast(value as string) value"))
events=raw.select(F.from_json("value",trips).alias("e")).select("e.*")
queries=[]
def write(df,name,fmt="console",mode="append",parts=()):
    w=(df.writeStream.format(fmt).outputMode(mode).queryName(name.split("/")[-1])
       .option("checkpointLocation",lake+"/checkpoints/"+name).trigger(processingTime="10 seconds"))
    if parts:w=w.partitionBy(*parts)
    if fmt=="console":w=w.option("truncate","false").option("numRows",25)
    else:w=w.option("path",lake+"/"+name)
    queries.append(w.start())
write(raw,"bronze/trips_raw","text")
if "--console" in sys.argv:
    write(events,"raw")
    write(events.groupBy("city","status").count(),"status",mode="complete")
clean=(events.filter("trip_id is not null and event_time is not null and status is not null")
       .withWatermark("event_time","10 minutes").dropDuplicates(["trip_id","status"]))
write(enrich(clean,refs(s)),"silver/trips_clean","parquet",parts=("city","date"))
# Les fenêtres relisent Silver avec leur propre état et leur propre checkpoint.
def ready():
    jvm=s._jvm
    path=jvm.org.apache.hadoop.fs.Path(lake+"/silver/trips_clean")
    fs=path.getFileSystem(s._jsc.hadoopConfiguration())
    return fs.exists(path) and any(x.getPath().getName().startswith("city=") for x in fs.listStatus(path))
while not ready():
    if s.streams.awaitAnyTermination(2):sys.exit(1)
schema2=T.StructType(trips.fields+[T.StructField(x,T.StringType()) for x in ["zone","quartier","trip_band"]]+[T.StructField("date",T.DateType())])
silver=s.readStream.schema(schema2).parquet(lake+"/silver/trips_clean").withWatermark("event_time","10 minutes")
ended=silver.filter("status='ENDED'")
kpi=ended.groupBy("city",F.window("event_time","10 minutes")).agg(F.count("*").alias("trips"),F.round(F.sum("price_mad"),2).alias("mad"),F.avg("duration_s").alias("mean_s"))
write(kpi,"gold/kpi_city_10min","delta")
rates=silver.groupBy("city",F.window("event_time","10 minutes","5 minutes")).agg(*[F.avg((F.col("status")==x).cast("double")).alias(x) for x in ["FAULT_REPORTED","CANCELLED"]])
write(rates,"gold/rates","parquet")
sessions=ended.groupBy("user_id",F.session_window("event_time","5 minutes")).count().withColumn("seconds",F.expr("unix_timestamp(session_window.end)-unix_timestamp(session_window.start)-300"))
write(sessions,"gold/sessions","parquet")
last={}
while not s.streams.awaitAnyTermination(3):
    for q in queries:
        p=q.lastProgress
        if p and last.get(q.name)!=p["batchId"]:
            last[q.name]=p["batchId"]
            print(json.dumps(p),flush=True)
    if Path("STOP").exists() or (os.getenv("DEMO") and all(x.lastProgress for x in queries) and all(x.lastProgress["numInputRows"]==0 for x in queries)):
        for q in queries:q.stop()
        break
s.stop()