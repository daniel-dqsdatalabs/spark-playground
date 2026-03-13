import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    Row,
)
from spark_expectations.config.user_config import Constants as user_config
from spark_expectations.core.expectations import (
    SparkExpectations,
    WrappedDataFrameWriter,
)

from src.spark_expectations_demo.data_quality_rules_builder import (
    get_rules_for_account,
    product_id_from_table_name,
)
from src.utils import get_spark_session


def mock_data(spark: SparkSession):
    """
    Create mock data for the account and account types tables.
    """
    account_types = spark.createDataFrame(
        data=[
            Row(id=1, name="type a"),
            Row(id=2, name="type b"),
            Row(id=3, name="type c"),
        ]
    )
    account_types.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable("account_types")

    accounts = spark.createDataFrame(
        data=[
            Row(
                id=1,
                name="account 1",
                email="email1@email",
                account_type="type a",
                creation_date=datetime.datetime(2025, 1, 10, 14, 50),
                meta_dq_run_id=None,
                meta_dq_run_datetime=None,
            ),
            Row(
                id=1,
                name="account 1",
                email="email1@email",
                account_type="type a",
                creation_date=datetime.datetime(2025, 1, 10, 14, 50),
                meta_dq_run_id=None,
                meta_dq_run_datetime=None,
            ),
            Row(
                id=2,
                name="account 2",
                email="email2@email",
                account_type="type b",
                creation_date=datetime.datetime(2025, 1, 10, 11, 50),
                meta_dq_run_id=None,
                meta_dq_run_datetime=None,
            ),
            Row(
                id=3,
                name="account 3",
                email="email3@email",
                account_type="type c",
                creation_date=datetime.datetime(2025, 1, 10, 8, 50),
                meta_dq_run_id=None,
                meta_dq_run_datetime=None,
            ),
            Row(
                id=4,
                name="account 4",
                email="email4@email",
                account_type="type XXXX",
                creation_date=datetime.datetime(2025, 1, 9, 14, 50),
                meta_dq_run_id=None,
                meta_dq_run_datetime=None,
            ),
        ],
        schema="id INT, name STRING, email STRING, account_type STRING, creation_date TIMESTAMP, meta_dq_run_id STRING, meta_dq_run_datetime TIMESTAMP",
    )
    accounts.write.format("delta").mode("overwrite").saveAsTable(
        "accounts"
    )


def build_account_table(spark: SparkSession) -> DataFrame:
    """
    Build the account staging table.
    """
    df = spark.createDataFrame(
        data=[
            Row(
                id=1,
                name="account 1",
                email="email1@email",
                account_type="type a",
                creation_date=datetime.datetime(2025, 1, 10, 14, 50),
            ),
            Row(
                id=1,
                name="account 1",
                email="email1@email",
                account_type="type a",
                creation_date=datetime.datetime(2025, 1, 10, 14, 50),
            ),
            Row(
                id=2,
                name="account 5",
                email="email2@email",
                account_type="type b",
                creation_date=datetime.datetime(2025, 1, 10, 11, 50),
            ),
            Row(
                id=3,
                name="account 6",
                email="email3@email",
                account_type="type c",
                creation_date=datetime.datetime(2025, 1, 10, 8, 50),
            ),
            Row(
                id=4,
                name="account 7",
                email="email3@email",
                account_type="type c",
                creation_date=datetime.datetime(2050, 1, 10, 8, 50),
            ),
            Row(
                id=None,
                name="account None",
                email="email3@email",
                account_type="type c",
                creation_date=datetime.datetime(2025, 1, 10, 8, 50),
            ),
            Row(
                id=111,
                name="account 111",
                email="email3@email",
                account_type="type XXXXXXXc",
                creation_date=datetime.datetime(2025, 1, 10, 8, 50),
            ),
        ],
        schema="id INT, name STRING, email STRING, account_type STRING, creation_date TIMESTAMP",
    )
    df.createOrReplaceTempView("accounts_staging")
    return df


def main():
    """
    Main function to run the demo.
    """
    spark = get_spark_session()
    mock_data(spark)
    rules_dataframe = spark.createDataFrame(
        get_rules_for_account(),
        schema="""
            product_id STRING,
            table_name STRING,
            rule_type STRING,
            rule STRING,
            rule_name STRING,
            column_name STRING,
            expectation STRING,
            action_if_failed STRING,
            enable_for_source_dq_validation BOOLEAN, 
            enable_for_target_dq_validation BOOLEAN,
            is_active BOOLEAN, tag STRING, description STRING, enable_error_drop_alert BOOLEAN, error_drop_threshold INT
        """,
    )
    delta_writer = WrappedDataFrameWriter().mode("overwrite").format("delta")

    spark_expectations = SparkExpectations(
        product_id=product_id_from_table_name("accounts"),
        rules_df=rules_dataframe,
        stats_table="data_validation_stats",
        target_and_error_table_writer=delta_writer,
        stats_table_writer=delta_writer,
        debugger=True,
        stats_streaming_options={user_config.se_enable_streaming: False},
    )

    user_conf = {
        user_config.se_notifications_enable_email: False,
        user_config.se_notifications_enable_slack: False,
    }

    @spark_expectations.with_expectations(
        target_table="accounts",
        write_to_table=True,
        user_conf=user_conf,  # type: ignore
        target_table_view="accounts_staging",
    )
    def decorated_build_account_table():
        """
        Validate the account table.
        """
        return build_account_table(spark)

    decorated_build_account_table()

    spark.sql("SELECT * FROM data_validation_stats").show(
        truncate=False
    )
    spark.sql("SELECT * FROM accounts_staging").show(truncate=False)


if __name__ == "__main__":
    main()
