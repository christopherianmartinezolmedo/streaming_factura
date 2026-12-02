FROM python:3.11-slim
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends default-jre-headless procps >/dev/null && rm -rf /var/lib/apt/lists/*
RUN pip install -q pyspark jupyterlab nbconvert ipykernel
WORKDIR /work
