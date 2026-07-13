FROM apache/spark:4.0.3

USER root
RUN pip3 install --no-cache-dir pyyaml==6.0.2 kaggle==1.7.4.5 duckdb==1.5.4
ENV HOME=/tmp
USER spark
