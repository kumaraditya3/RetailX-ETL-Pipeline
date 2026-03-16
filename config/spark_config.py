import os
import yaml

CONFIG_DIR = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(CONFIG_DIR, "pipeline_config.yaml"), "r") as f:
    _cfg = yaml.safe_load(f)

BASE_PATH = _cfg["pipeline"]["base_path"]
JAR_PATH = _cfg["spark"]["jar_path"]

def get_path(key: str) -> str:
    return os.path.join(BASE_PATH, _cfg["paths"][key])

def get_spark_session(app_name: str):
    from pyspark.sql import SparkSession
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars", JAR_PATH)
        .config("spark.sql.shuffle.partitions", _cfg["spark"]["shuffle_partitions"])
        .config("spark.driver.memory", _cfg["spark"]["driver_memory"])
        .config("spark.sql.adaptive.enabled", _cfg["spark"]["adaptive_enabled"])
        .getOrCreate()
    )