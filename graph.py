from common import *
from graphframes import GraphFrame
from pyspark.sql import Window
import time,sys
s=session("Pedali-GraphFrames")
base=lake+"/gold/graph_analysis"
v=refs(s).withColumn("vid",F.row_number().over(Window.orderBy("id")).cast("long")).cache()
t=s.read.parquet(lake+"/silver/"+("trips_clean" if "--live" in sys.argv else "trips_history")).filter("status='ENDED'")
h=F.hour("event_time")
p=F.when(h.between(6,9),"matin").when(h.between(16,20),"soir").otherwise("journee")
raw=t.select("city",F.col("start_station").alias("src"),F.col("end_station").alias("dst"),"duration_s","distance_km",p.alias("period"))
valid=raw
for key in ["src","dst"]:
    valid=valid.join(v.select("city",F.col("id").alias(key)),["city",key],"left_semi")
print("Orphelins",raw.count()-valid.count())
def save(df,name):
    df.write.mode("overwrite").partitionBy("city").parquet(base+"/type="+name)
save(v,"vertices")
e=valid.groupBy("city","src","dst","period").agg(F.count("*").alias("n"),F.avg("duration_s").alias("seconds"),F.avg("distance_km").alias("km")).cache()
save(e.filter("src=dst"),"loops")
e=e.filter("src<>dst").cache()
save(e,"edges")
v.groupBy("city").count().show()
e.groupBy("city").agg(F.count("*"),F.sum("n")).show()
g=GraphFrame(v,e)
save(v.select("city","id").join(g.inDegrees,"id","left").join(g.outDegrees,"id","left").fillna(0),"degrees")
start=time.perf_counter()
metrics=g.pageRank(resetProbability=.15,maxIter=10).vertices.select("id","city","pagerank").join(g.degrees,"id","left").fillna(0).cache()
metrics.orderBy(F.desc("pagerank")).show(6)
print("GF temps",time.perf_counter()-start)
save(metrics,"gf")
pairs=g.find("(a)-[x]->(b); (b)-[y]->(a)").filter("a.id<b.id").selectExpr("a.city city","a.id a","b.id b","x.period aller","y.period retour","x.n n1","y.n n2")
pairs.orderBy(F.desc("n1")).show(5)
save(pairs,"return")
cycles=g.find("(a)-[x]->(b); (b)-[y]->(c); (c)-[z]->(a)").filter("a.id<b.id and a.id<c.id and x.period=y.period and y.period=z.period").selectExpr("a.city city","a.id a","b.id b","c.id c","x.period period","least(x.n,y.n,z.n) minimum")
cycles.orderBy(F.desc("minimum")).show(5)
save(cycles,"cycles")
save(e.filter("n>=50"),"corridors")
def flow(key,name):
    return e.groupBy(F.col(key).alias("id"),"period").agg(F.sum("n").alias(name),F.max("n").alias(name+"_max"))
net=v.crossJoin(s.createDataFrame([(x,) for x in ["matin","journee","soir"]],["period"]))
for key,name in [("src","depart"),("dst","arrivee")]:
    net=net.join(flow(key,name),["id","period"],"left")
net=net.fillna(0).withColumn("net",F.col("arrivee")-F.col("depart")).join(metrics,["city","id"]).withColumn("ratio",F.col("net")/F.col("capacity")).withColumn("priorite",(F.col("pagerank")>=1.2)|(F.greatest("depart_max","arrivee_max")>=50)).cache()
save(net,"net")
net.orderBy("ratio").show(5)
from pyspark.sql.window import Window
# Intervalles cumulatifs pour ne jamais affecter deux fois un même véhicule.
def allocation(sign,key):
    w=Window.partitionBy("city","period").orderBy(F.desc("priorite"),F.desc(F.abs("ratio")),"id")
    return net.filter(F.col("ratio")*sign>=.3).withColumn("q",F.least(F.abs("net"),"capacity")).withColumn("hi",F.sum("q").over(w)).select("city","period",F.col("id").alias(key),F.col("hi").alias(key+"1"),(F.col("hi")-F.col("q")).alias(key+"0"))
moves=allocation(1,"pickup").join(allocation(-1,"delivery"),["city","period"]).withColumn("units",F.least("pickup1","delivery1")-F.greatest("pickup0","delivery0")).filter("units>0").select("city","period","pickup","delivery","units")
moves.orderBy(F.desc("units")).show(8)
save(moves,"moves")
s.stop()