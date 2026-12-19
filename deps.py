from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import urlretrieve
jars="""org.apache.hadoop:hadoop-aws:3.3.4
com.amazonaws:aws-java-sdk-bundle:1.12.262
org.wildfly.openssl:wildfly-openssl:1.1.3.Final
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
org.apache.spark:spark-token-provider-kafka-0-10_2.12:3.5.3
org.apache.kafka:kafka-clients:3.4.1
org.apache.commons:commons-pool2:2.11.1
io.delta:delta-spark_2.12:3.2.1
io.delta:delta-storage:3.2.1
io.graphframes:graphframes-spark3_2.12:0.10.0
io.graphframes:graphframes-graphx-spark3_2.12:0.10.0"""
def fetch(line):
    group,name,v=line.split(":")
    file=f"{name}-{v}.jar"
    path=Path("jars",file)
    if not path.exists():
        urlretrieve(f"https://repo.maven.apache.org/maven2/{group.replace('.','/')}/{name}/{v}/{file}",str(path)+".part")
        Path(str(path)+".part").rename(path)
Path("jars").mkdir(exist_ok=True)
with ThreadPoolExecutor(5) as pool:list(pool.map(fetch,jars.splitlines()))