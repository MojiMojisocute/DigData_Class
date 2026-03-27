export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--driver-memory 4g pyspark-shell"
pytest tests/ -v
python main.py