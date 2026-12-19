from pyspark.sql import SparkSession
spark=SparkSession.builder.master("spark://spark-master:7077").appName("Pedali-Cluster").getOrCreate()
sc=spark.sparkContext
print("Spark",spark.version,"master",sc.master,"application",sc.appName,"coeurs",sc.defaultParallelism)
print("Test distribue",spark.range(50000,numPartitions=8).count())
print("Parallelisme apres action",sc.defaultParallelism)
spark.stop()