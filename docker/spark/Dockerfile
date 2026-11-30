# Image unique utilisee par le Spark Master, les 2 Workers ET Jupyter.
# -> meme version de Spark, de Java et de Python partout (indispensable :
#    le driver PySpark (Jupyter) et les executors doivent avoir le meme Python).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# Connecteur S3A pour lire/ecrire dans MinIO (Spark 3.5 est compile avec Hadoop 3.3.4)
# (jars telecharges au prealable dans docker/spark/jars/ depuis Maven Central :
#  hadoop-aws-3.3.4.jar et aws-java-sdk-bundle-1.12.262.jar)
COPY --chmod=644 jars/*.jar /opt/spark/jars/

# Outils Python : Jupyter (pour le driver), client Kafka (producer.py), analyse
RUN pip install --no-cache-dir \
        jupyterlab==4.2.5 \
        kafka-python==2.0.2 \
        pandas==2.2.3 \
        matplotlib==3.9.2 \
        numpy==1.26.4

# Configuration commune (acces MinIO, etc.)
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

ENV PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip" \
    PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}"

WORKDIR /opt/spark/work-dir
