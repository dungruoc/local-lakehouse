#! /bin/sh

SCRIPT_DIR=$( dirname -- "$( readlink -f -- "${BASH_SOURCE[0]}" )" )
echo $SCRIPT_DIR

PYTHONPATH=${SCRIPT_DIR}/..  uv run ${SCRIPT_DIR}/prepare_medallion.py
PYTHONPATH=${SCRIPT_DIR}/.. SPARK_REMOTE=sc://localhost:15002 uv run -m pyspark.pipelines.cli dry-run --spec pipeline/spark-pipeline.yml
PYTHONPATH=${SCRIPT_DIR}/.. SPARK_REMOTE=sc://localhost:15002 uv run -m pyspark.pipelines.cli run --spec pipeline/spark-pipeline.yml