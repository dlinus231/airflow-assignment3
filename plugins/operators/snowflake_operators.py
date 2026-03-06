from airflow.models import BaseOperator
# from airflow.utils.decorators import apply_defaults
from airflow.exceptions import AirflowException
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
import operator

class SnowflakePartitionedTableOperator(BaseOperator):
    """
    A custom operator to load data into a partitioned table and update a view
    within a single transaction.
    """

    # @apply_defaults
    def __init__(self,
                 target_table,
                 view_name,
                 partition_column,
                 partition_value,
                 sql,
                 snowflake_conn_id='snowflake_default',
                 *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.target_table = target_table
        self.view_name = view_name
        self.partition_column = partition_column
        self.partition_value = partition_value
        self.sql = sql
        self.snowflake_conn_id = snowflake_conn_id

    def execute(self, context):
        # TODO: Implement the Clean -> Insert -> Swap logic
        # Hint: Use SnowflakeHook(self.snowflake_conn_id)
        # Hint: Ensure all SQL statements run in a single transaction (BEGIN...COMMIT)
        self.log.info("Starting Partitioned Table Update...")
        hook = SnowflakeHook(self.snowflake_conn_id)
        connection = hook.get_conn()
        connection.autocommit(False)

        clean_sql = f"""
            DELETE FROM {self.target_table}
            WHERE {self.partition_column} = {self.partition_value}
        """
        insert_sql = f"""
            INSERT INTO {self.target_table}
            {self.sql}
        """

        view_update_sql = f"""
            CREATE OR REPLACE VIEW {self.view_name} AS
            SELECT * FROM {self.target_table} WHERE {self.partition_column} = {self.partition_value}
        """

        try:
            with connection.cursor() as cur:
                self.log.info("BEGINNING Transaction")
                cur.execute("BEGIN")

                self.log.info("Executing clean SQL")
                cur.execute(clean_sql)

                self.log.info("Executing insert SQL")
                cur.execute(insert_sql)

                self.log.info(f"Updating view to point to: {self.partition_column} = {self.partition_value}")
                cur.execute(view_update_sql)

                self.log.info("COMMITTING Transaction")
                cur.execute("COMMIT")
        except Exception as e:
            self.log.error(f"Error encountered - rolling back! Error: {e}")
            with connection.cursor() as cur:
                cur.execute("ROLLBACK")
        finally:
            connection.close()

        self.log.info("Partitioned Table Update Finished!")

class SnowflakeDataQualityOperator(BaseOperator):
    """
    A custom operator to run a data quality check and fail if the condition is not met.
    """

    # @apply_defaults
    def __init__(self,
                 check_sql,
                 comparison_op,
                 threshold,
                 snowflake_conn_id='snowflake_default',
                 *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.check_sql = check_sql
        self.comparison_op = comparison_op
        self.threshold = threshold
        self.snowflake_conn_id = snowflake_conn_id
        self.OPS = {
            ">": operator.gt,
            ">=": operator.ge,
            "<": operator.lt,
            "<=": operator.le,
            "=": operator.eq,
            "==": operator.eq,
        }

    def execute(self, context):
        # TODO: Run the check_sql
        # TODO: Compare result with threshold using comparison_op
        # TODO: Raise AirflowException if check fails
        self.log.info("Starting Data Quality Check...")
        hook = SnowflakeHook(self.snowflake_conn_id)

        self.log.info("Executing check_sql")
        check_record = hook.get_records(self.check_sql)
        self.log.info(f"Caputed result from check_sql: {check_record}")

        if not check_record or not check_record[0]:
            raise AirflowException("Check_sql returned no results. Expected a single numeric value but got nothing.")
        if len(check_record) != 1 or len(check_record[0]) != 1:
            raise AirflowException("Check_sql query returned more than a single numeric value")

        value = check_record[0][0]
        if self.comparison_op not in self.OPS:
            raise AirflowException(f"Unacceptable operator: {self.comparison_op}. Must be one of the following: '<', '<=', '>', '>=', '=', '=='")

        result = self.OPS[self.comparison_op](value, self.threshold)
        self.log.info(f"Result of quality check: {value} {self.comparison_op} {self.threshold} was: {result} ")
        if not result:
            self.log.error(f"Result of quality check was unacceptable. Data Quality Check completed with task failure!")
            raise AirflowException("Quality check failed. ")
        self.log.info(f"Result of quality check was acceptable. Data Quality Check completed successfully.")
        
