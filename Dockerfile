# -----------------------------------------------------------------------
# AIS Collision Detector – Docker Image
# Base: Bitnami Spark (includes Java + PySpark pre-configured)
# -----------------------------------------------------------------------
FROM apache/spark:3.5.3-python3

USER root

# System dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-pip \
    libgeos-dev \
    libproj-dev \
    proj-data \
    proj-bin \
    libgdal-dev \
    && rm -rf /var/lib/apt/lists/*

# Python dependencies
COPY requirements.txt /app/requirements.txt
RUN pip3 install --no-cache-dir -r /app/requirements.txt

# Application source
COPY src/ /app/src/

# Directories mounted at runtime
RUN mkdir -p /data /output

WORKDIR /app

# Entry point: run the PySpark application via spark-submit
# DATA_DIR and OUTPUT_DIR are read from environment variables
ENV DATA_DIR=/data
ENV OUTPUT_DIR=/output
ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["/opt/spark/bin/spark-submit", \
            "--master", "local[*]", \
            "--driver-memory", "4g", \
            "--executor-memory", "4g", \
            "/app/src/collision_detector.py"]
