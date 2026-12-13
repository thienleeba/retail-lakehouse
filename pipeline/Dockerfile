FROM python:3.11-slim-bookworm
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
ENV TZ=UTC
WORKDIR /app
COPY pipeline/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pipeline ./pipeline
# Download the Delta jars at build time so containers start without fetching them.
RUN python -c "from pipeline.common import get_spark; get_spark().stop()"
CMD ["python", "-u", "-m", "pipeline.main"]
