"""Configuración central por variables de entorno."""
from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    spark_master: str = os.getenv("SPARK_MASTER", "local[*]")
    app_name: str = os.getenv("SPARK_APP_NAME", "riesgo-epidemiologico-justin")
    hdfs_uri: str = os.getenv("HDFS_URI", "hdfs://namenode:9000")
    historical_path: str = os.getenv("HISTORICAL_PATH", "/processed/historico-semanal")
    geojson_path: str = os.getenv("GEOJSON_PATH", "/raw/cartografia/provincias.geojson")
    models_path: str = os.getenv("MODELS_PATH", "/models")
    checkpoint_path: str = os.getenv("CHECKPOINT_PATH", "/processed/_checkpoints/riesgo-v1")
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    topic_cases: str = os.getenv("TOPIC_CASES", "casos-reportados")
    topic_climate: str = os.getenv("TOPIC_CLIMATE", "clima")
    topic_alerts: str = os.getenv("TOPIC_ALERTS", "alertas-riesgo")
    model_version: str = os.getenv("MODEL_VERSION", "mock-v0")
    run_mode: str = os.getenv("RUN_MODE", "mock")


settings = Settings()


def spark_master() -> str:
    return settings.spark_master


def app_name() -> str:
    return settings.app_name
