import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.sql.functions._
import spark.implicits._
def runPedali(): Unit = {
  val root = sys.env.getOrElse("GRAPH_ROOT","s3a://lake/gold/graph_analysis") + "/type="
  def read(kind:String) = spark.read.parquet(root+kind)
  val stations = read("vertices")
  val ids = stations.select("id","vid")
  val vertices = ids.rdd.map(r => (r.getLong(1),r.getString(0)))
  val trips = read("edges").join(ids.toDF("src","fromId"),Seq("src")).join(ids.toDF("dst","toId"),Seq("dst"))
  val edges = trips.select("fromId","toId","n").rdd.map(r => Edge(r.getLong(0),r.getLong(1),r.getLong(2)))
  val graph = Graph(vertices,edges).cache()
  println("Graphe "+graph.numVertices+" / "+graph.numEdges)
  val start = System.nanoTime()
  val deg = graph.degrees.toDF("vid","gxDegree")
  val pr = graph.staticPageRank(10,0.15).vertices.toDF("vid","gxRank")
  val metrics = ids.join(pr,"vid").join(deg,Seq("vid"),"left").na.fill(0).cache()
  metrics.orderBy(desc("gxRank")).show(6)
  println("GX temps "+(System.nanoTime()-start)/1e9)
  val cc = graph.connectedComponents().vertices.toDF("vid","component")
  val refs = stations.filter($"zone"==="gare").select("vid").as[Long].collect.toSeq
  val paths = ShortestPaths.run(graph,refs).vertices.mapValues(_.toMap).toDF("vid","hops")
  val comparison = metrics.join(read("gf"),"id").join(cc,"vid").join(paths,"vid").withColumn("gap",abs($"gxRank"-$"pagerank")).cache()
  comparison.groupBy("city").agg(countDistinct("component"),max("gap"),max(abs($"degree"-$"gxDegree"))).show()
  comparison.orderBy(desc("gxRank")).show(8,false)
  comparison.write.mode("overwrite").partitionBy("city").parquet(root+"comparison")
}
try { runPedali(); System.exit(0) } catch { case ex:Throwable => ex.printStackTrace(); System.exit(1) }
