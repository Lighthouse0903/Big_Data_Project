from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime
from airflow.models import Variable

default_args = {"owner": "airflow", "depends_on_past": False, "retries": 1}

with DAG(
    dag_id="ETL_DAG",
    default_args=default_args,
    description="Ingest countries data into HDFS",
    schedule_interval=None,
    start_date=datetime(2025, 8, 11),
    catchup=False,
) as dag:

    spark_ingest_data = SparkSubmitOperator(
        task_id="spark_ingest_data",
        application="/opt/spark/apps/ingest_data.py",
        name="Ingest_Data",
        conn_id="spark_default",
        verbose=True,
        deploy_mode="cluster",
        num_executors=1,
        executor_cores=1,
        executor_memory="512m",
        driver_memory="512m",
        conf={
            "spark.hadoop.fs.defaultFS": "hdfs://namenode:8020",
            "spark.yarn.stagingDir": "hdfs:///user/airflow/.sparkStaging",
            "spark.dynamicAllocation.enabled": "false",
            "spark.driver.memoryOverhead": "256m",
            "spark.executor.memoryOverhead": "256m",
            "spark.yarn.am.memory": "512m",
            "spark.yarn.am.memoryOverhead": "256m",
            "spark.yarn.appMasterEnv.PYSPARK_DRIVER_PYTHON": "/usr/bin/python3",
            "spark.yarn.submit.waitAppCompletion": "true",
        },
    )

    spark_extract_data = SparkSubmitOperator(
        task_id="spark_extract_data",
        application="/opt/spark/apps/extract_data.py",
        name="Extract_Data",
        conn_id="spark_default",
        verbose=True,
        deploy_mode="cluster",
        num_executors=1,
        executor_cores=1,
        executor_memory="512m",
        driver_memory="512m",
        conf={
            "spark.hadoop.fs.defaultFS": "hdfs://namenode:8020",
            "spark.yarn.stagingDir": "hdfs:///user/airflow/.sparkStaging",
            "spark.dynamicAllocation.enabled": "false",
            "spark.driver.memoryOverhead": "256m",
            "spark.executor.memoryOverhead": "256m",
            "spark.yarn.am.memory": "512m",
            "spark.yarn.am.memoryOverhead": "256m",
            "spark.yarn.appMasterEnv.PYSPARK_PYTHON": "/usr/bin/python3",
            "spark.yarn.submit.waitAppCompletion": "true",
        },
    )

    spark_transform_data = SparkSubmitOperator(
        task_id="spark_transform_data",
        application="/opt/spark/apps/transform_data.py",
        name="Transform_Data",
        conn_id="spark_default",
        verbose=True,
        deploy_mode="cluster",
        num_executors=1,
        executor_cores=1,
        executor_memory="512m",
        driver_memory="512m",
        conf={
            "spark.hadoop.fs.defaultFS": "hdfs://namenode:8020",
            "spark.yarn.stagingDir": "hdfs:///user/airflow/.sparkStaging",
            "spark.dynamicAllocation.enabled": "false",
            "spark.driver.memoryOverhead": "256m",
            "spark.executor.memoryOverhead": "256m",
            "spark.yarn.am.memory": "512m",
            "spark.yarn.am.memoryOverhead": "256m",
            "spark.executorEnv.PYSPARK_PYTHON": "/usr/bin/python3",
            "spark.yarn.submit.waitAppCompletion": "true",
        },
    )
    COUNTRIES_PATH = Variable.get(
        "COUNTRIES_PATH",
        default_var="hdfs://namenode:8020/data/trusted/countries/parquet",
    )
    CURRENCIES_PATH = Variable.get(
        "CURRENCIES_PATH",
        default_var="hdfs://namenode:8020/data/trusted/currencies/parquet",
    )

    spark_load_data = SparkSubmitOperator(
        task_id="spark_load_data",
        application="/opt/spark/apps/load_data.py",
        name="Load_Data",
        conn_id="spark_default",
        verbose=True,
        deploy_mode="cluster",
        num_executors=1,
        executor_cores=1,
        executor_memory="512m",
        driver_memory="512m",
        jars="/opt/jars/mysql-connector-java-8.0.29.jar",
        conf={
            "spark.hadoop.fs.defaultFS": "hdfs://namenode:8020",
            "spark.yarn.stagingDir": "hdfs:///user/airflow/.sparkStaging",
            "spark.dynamicAllocation.enabled": "false",
            "spark.driver.memoryOverhead": "256m",
            "spark.executor.memoryOverhead": "256m",
            "spark.yarn.am.memory": "512m",
            "spark.yarn.am.memoryOverhead": "256m",
            "spark.yarn.appMasterEnv.PYSPARK_DRIVER_PYTHON": "/usr/bin/python3",
            "spark.yarn.appMasterEnv.PYSPARK_PYTHON": "/usr/bin/python3",
            "spark.executorEnv.PYSPARK_PYTHON": "/usr/bin/python3",
            "spark.yarn.submit.waitAppCompletion": "true",
            "spark.yarn.appMasterEnv.MYSQL_HOST": "{{ conn.mysql_default.host }}",
            "spark.yarn.appMasterEnv.MYSQL_PORT": "{{ conn.mysql_default.port | default('3306', true) }}",
            "spark.yarn.appMasterEnv.MYSQL_DATABASE": "lighthouse_project",
            "spark.yarn.appMasterEnv.MYSQL_USER": "{{ conn.mysql_default.login }}",
            "spark.yarn.appMasterEnv.MYSQL_PASSWORD": "{{ conn.mysql_default.password }}",
            "spark.executorEnv.MYSQL_HOST": "{{ conn.mysql_default.host }}",
            "spark.executorEnv.MYSQL_PORT": "{{ conn.mysql_default.port | default('3306', true) }}",
            "spark.executorEnv.MYSQL_DATABASE": "lighthouse_project",
            "spark.executorEnv.MYSQL_USER": "{{ conn.mysql_default.login }}",
            "spark.executorEnv.MYSQL_PASSWORD": "{{ conn.mysql_default.password }}",
            "spark.yarn.appMasterEnv.COUNTRIES_PATH": COUNTRIES_PATH,
            "spark.yarn.appMasterEnv.CURRENCIES_PATH": CURRENCIES_PATH,
            "spark.executorEnv.COUNTRIES_PATH": COUNTRIES_PATH,
            "spark.executorEnv.CURRENCIES_PATH": CURRENCIES_PATH,
        },
    )

    spark_ingest_data >> spark_extract_data >> spark_transform_data >> spark_load_data
