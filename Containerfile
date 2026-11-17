FROM apache/spark:4.1.3-python3

USER root
WORKDIR /opt/tcc

COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt

USER spark
