import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T
local=bool(os.getenv("LOCAL_RUN"))
lake=Path("lake").resolve().as_uri() if local and not os.getenv('MINIO_LOCAL') else "s3a://lake"
data=Path("data").resolve().as_uri()
def session(name):
    b=SparkSession.builder.appName(name).config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","4")
    if os.getenv("CONTAINER_LOCAL"):
        b=b.master("local[2]").config("spark.databricks.delta.snapshotPartitions","2")
    elif local:
        b=b.master("local[4]").config("spark.jars",",".join(Path("tools/"+x+".jar").resolve().as_uri() for x in ["gf","gx"]))
        if os.getenv("MINIO_LOCAL"):
            for line in Path("spark-defaults.conf").read_text().splitlines():
                key,value=line.split()
                b=b.config(key,value.replace("minio:9000","127.0.0.1:19000"))
            b=b.config("spark.jars",",".join(p.resolve().as_uri() for p in Path("jars").glob("*.jar")))
    else:
        b=b.master("spark://spark-master:7077").config("spark.driver.host","jupyter")
    s=b.getOrCreate()
    sc=s.sparkContext
    sc.setLogLevel("ERROR")
    print(s.version,sc.master,sc.appName,sc.defaultParallelism)
    return s

def schema(strings,ints,doubles,times=""):
    return T.StructType([T.StructField(k,t()) for names,t in [(strings,T.StringType),(ints,T.IntegerType),(doubles,T.DoubleType),(times,T.TimestampType)] for k in names.split()])
trips=schema("trip_id user_id vehicle_id vehicle_type start_station end_station city status","duration_s battery_pct","distance_km price_mad","event_time")
stations=schema("id name city quartier zone","capacity","latitude longitude")
def refs(s):
    return s.read.schema(stations).json(data+"/stations.json")
def band():
    d=F.col("duration_s")
    return F.when(d<600,"court").when(d<=1800,"moyen").when(d>1800,"long")
def enrich(df,v):
    return df.join(F.broadcast(v.withColumnRenamed("id","start_station").select("start_station","city","zone","quartier")),["start_station","city"]).withColumn("trip_band",band()).withColumn("date",F.to_date("event_time"))
