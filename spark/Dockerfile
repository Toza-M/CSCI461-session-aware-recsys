# Spark 3.5.3 + Python libs needed by PySpark ML (ALS needs numpy) and Redis writes
FROM spark:3.5.3-python3

USER root
# Base image is Ubuntu 20.04 with Python 3.8 -> pin versions that still support 3.8
RUN python3 -m pip install --no-cache-dir --upgrade "pip<25" \
 && python3 -m pip install --no-cache-dir numpy==1.24.4 pandas==2.0.3 pyarrow==17.0.0 redis==5.2.1 PyYAML==6.0.1
RUN mkdir -p /opt/spark-apps && chown -R spark:spark /opt/spark-apps
USER spark
WORKDIR /opt/spark-apps
