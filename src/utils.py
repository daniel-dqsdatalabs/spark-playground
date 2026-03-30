import logging
from logging.config import dictConfig
from typing import List

from delta import DeltaTable  # type: ignore
from pyspark.sql import (
    SparkSession,
)


def get_spark_session(
    app_name: str = "spark-playground",
    host: str = "localhost",
    port: int = 15002,
    config: dict = {},
) -> SparkSession:
    """Create a SparkSession connected to the Spark Connect server."""
    # Stop any existing local session to avoid SESSION_ALREADY_EXIST error
    existing = SparkSession.getActiveSession()
    if existing is not None:
        existing.stop()

    builder = SparkSession.builder.remote(f"sc://{host}:{port}")
    builder.appName(app_name)

    if config:
        builder.config(**config)

    return builder.getOrCreate()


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


def drop_duplicates(delta_table: DeltaTable, duplication_columns: List[str]) -> None:
    """
    Drop duplicates from the Delta table.
    """
    if not isinstance(delta_table, DeltaTable):
        raise TypeError("An existing Delta table is required.")

    if not duplication_columns or len(duplication_columns) == 0:
        raise TypeError("At least one column is required to drop duplicates.")

    data_frame = delta_table.toDF()

    details = delta_table.detail().select("location").collect()[0]

    (
        data_frame.dropDuplicates(duplication_columns)
        .write.format("delta")
        .mode("overwrite")
        .save(details["location"])
    )
