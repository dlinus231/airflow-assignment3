from airflow import DAG
from airflow.decorators import task
from airflow.datasets import Dataset
from datetime import datetime
from operators.snowflake_operators import SnowflakePartitionedTableOperator, SnowflakeDataQualityOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.operators.empty import EmptyOperator

# airflow api-server &
raw_trips_dataset = Dataset("snowflake://urbanrides/raw_trips")
fact_trips_dataset = Dataset("snowflake://urbanrides/fact_trips")

with DAG(
    dag_id='urbanrides_ingestion',
    start_date=datetime(2024, 1, 1),
    schedule=None, # TODO: Is this the right schedule?
    catchup=False
) as dag1:

    @task
    def create_raw_trips_table(connection_id="snowflake_default"):
        hook = SnowflakeHook(snowflake_conn_id=connection_id)
        create_raw_trips_sql = f"""
            CREATE TABLE IF NOT EXISTS RAW_TRIPS (
                trip_id BIGINT,
                trip_date DATE,
                pickup_location_id INT,
                dropoff_location_id INT,
                trip_distance FLOAT,
                fare_amount FLOAT
            );
        """
        hook.run(create_raw_trips_sql)
        
    @task
    def load_file_to_stage(filename):
        hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
        copy_sql = f"""
            COPY INTO RAW_TRIPS
            FROM @assignment3_raw_files_stage/{filename}
            FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = ',' SKIP_HEADER=1 ERROR_ON_COLUMN_COUNT_MISMATCH=FALSE);
        """
        print(f"Loading {filename}...")
        hook.run(copy_sql)
        return filename

    # TODO: List your files here
    files = ['trips_2024_01_01.csv', 'trips_2024_01_02.csv', 'trips_2024_01_03.csv', 'trips_2024_01_04.csv']

    # TODO: Use dynamic task mapping (.expand) to process files
    load_results = load_file_to_stage.expand(filename=files)

    # TODO: Define the dataset outlet
    loads_complete = EmptyOperator(
        task_id = "all_files_loaded",
        outlets = [raw_trips_dataset]
    )

    create_raw_trips_table() >> load_results >> loads_complete

with DAG(
    dag_id='urbanrides_transformation',
    start_date=datetime(2024, 1, 1),
    schedule=[raw_trips_dataset], # TODO: Update to use Data-Aware scheduling
    catchup=False
) as dag2:
    @task
    def create_fact_trips_table(connection_id="snowflake_default"):
        hook = SnowflakeHook(snowflake_conn_id=connection_id)

        create_fact_trips_sql = """
            CREATE TABLE IF NOT EXISTS FACT_TRIPS (
                trip_id BIGINT,
                trip_date DATE,
                pickup_location_id INT,
                dropoff_location_id INT,
                trip_distance FLOAT,
                fare_amount FLOAT
            );
        """

        hook.run(create_fact_trips_sql) 

    partition_value = str(dag2.start_date).split(' ')[0] # get yyyy-mm-dd from the start_date
    print(f"partition_value={partition_value}")

    # TODO: Implement Transformation using SnowflakePartitionedTableOperator
    transform_trips = SnowflakePartitionedTableOperator(
        task_id="transform_raw_to_fact",
        target_table="FACT_TRIPS",
        view_name="LATEST_FACT_VIEW",
        partition_column="trip_date",
        partition_value=partition_value,   # example partition
        sql="""
            SELECT
                trip_id,
                trip_date,
                pickup_location_id,
                dropoff_location_id,
                trip_distance,
                fare_amount
            FROM RAW_TRIPS
        """,
        snowflake_conn_id="snowflake_default"
    )

    # TODO: Implement Quality Checks using SnowflakeDataQualityOperator
    # Quality Check 1
    check_no_negative_distance = SnowflakeDataQualityOperator(
        task_id="check_no_negative_trip_distance",
        check_sql="""
            SELECT COUNT(*)
            FROM FACT_TRIPS
            WHERE trip_distance < 0
        """,
        comparison_op="=",
        threshold=0
    )

    # Quality Check 2
    check_row_count = SnowflakeDataQualityOperator(
        task_id="check_fact_trips_not_empty",
        check_sql="""
            SELECT COUNT(*)
            FROM FACT_TRIPS
        """,
        comparison_op=">",
        threshold=0
    )

    # TODO: Add a final task to signal the fact_trips_dataset is ready
    tasks_complete = EmptyOperator(
        task_id = "all_tasks_complete",
        outlets = [fact_trips_dataset]
    )

    create_fact_trips_table() >> transform_trips >> check_no_negative_distance >> check_row_count >> tasks_complete