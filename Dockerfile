FROM apache/spark:3.5.3-python3 AS spark
FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps bash && apt-get clean
COPY --from=spark /opt/spark /opt/spark
ENV SPARK_HOME=/opt/spark PATH="/opt/spark/bin:${PATH}" PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip" PYSPARK_PYTHON=python3 HOME=/tmp
RUN pip3 install --no-cache-dir graphframes-py==0.10.0 kafka-python==2.2.15 jupyterlab==4.3.5 numpy==1.26.4 networkx==3.2.1 matplotlib==3.8.4 pandas==2.2.3
COPY spark-defaults.conf /opt/spark/conf/
WORKDIR /work