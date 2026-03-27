## 1. Set Environment Variables
```bash
python -m venv vnev
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--driver-memory 4g pyspark-shell"
```
## 1. run test
```bash
pytest tests/ -v
```
## 1. Run Main Program
```bash
python main.py
```
