import logging
from logging.config import dictConfig

from pyspark.sql import SparkSession


def get_spark_session(
    app_name: str = "spark-playground",
    host: str = "localhost",
    port: int = 15002,
) -> SparkSession:
    """Create a SparkSession connected to the Spark Connect server."""
    # Stop any existing local session to avoid SESSION_ALREADY_EXIST error
    existing = SparkSession.getActiveSession()
    if existing is not None:
        existing.stop()

    return (
        SparkSession.builder.remote(f"sc://{host}:{port}")
        .appName(app_name)
        .getOrCreate()
    )


def get_logger():
    """Get a logger instance."""
    logging_config = {
        "version": 1,
        "formatters": {
            "f": {"format": "%(asctime)s %(name)-12s %(levelname)-8s %(message)s"}
        },
        "handlers": {
            "h": {"class": "logging.StreamHandler", "formatter": "f", "level": 20}
        },
        "root": {"handlers": ["h"], "level": 10},
    }

    dictConfig(logging_config)

    logger = logging.getLogger()
    return logger
