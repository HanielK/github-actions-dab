# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # Data Observability Queries
# MAGIC This notebook provides basic queries to build log tables that capture metrics from the Schemas in Curate layer of the PD Lakhouse.
# MAGIC
# MAGIC
# MAGIC ### Overview
# MAGIC | Detail Tag | Information|
# MAGIC | ----------- | ----------- | 
# MAGIC | Originally created By | Haniel W. | 
# MAGIC | Log Tables |<li> data_refresh(DV, UA, PR) </li> <li> </li>
# MAGIC  
# MAGIC
# MAGIC ### History
# MAGIC | Date| Developed By| Description |
# MAGIC | ----------- | ----------- | ------------|
# MAGIC | 19th NOV 2025 | Hanielw W. | <li> Notebook created to define metrics for data loads in the Curate Layer</li>
# MAGIC |  |  | <li> </li>  <li> </li>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dependancies

# COMMAND ----------

dbutils.widgets.text("flow_id", "")
dbutils.widgets.text("flow_name", "")
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("event_id", "")
dbutils.widgets.text("event_name", "")
dbutils.widgets.text("notebook_path", "")
dbutils.widgets.text("WORKSPACE_ROOT", "")
#-------------------------------------------------------------------
flow_id = dbutils.widgets.get("flow_id")
flow_name = dbutils.widgets.get("flow_name")
run_id   = dbutils.widgets.get("run_id")
task_name = dbutils.widgets.get("task_name")
event_id = dbutils.widgets.get("event_id")
event_name = dbutils.widgets.get("event_name")
WORKSPACE_ROOT = dbutils.widgets.get("WORKSPACE_ROOT").rstrip("/")

# print for validatiodion purposes
print(flow_id)
print(flow_name)
print(run_id)
print(task_name)

# COMMAND ----------

# MAGIC %run /Workspace/common/functions

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import *
from datetime import datetime
import time

# COMMAND ----------

# MAGIC %md
# MAGIC ## Set Properties

# COMMAND ----------

# MAGIC %md
# MAGIC #####Verify Schema exists in unity Catalog

# COMMAND ----------

catalog = getCatalog()  # Get Catalog for Environment
env = getEnv()  # Get environment abbreviation
projpath = getProjectPath("gp", "dqo") # Get ProjectPath for Environment

#  projPath  = f"abfss://{project}@{opco}pddap{env}storproj.dfs.core.windows.net/"
db_name = "gpc_proj_dqo" #schema name/DB created for Data Quality & Observability

result = spark.sql(f'SHOW SCHEMAS IN {catalog}').filter(f"databaseName == '{db_name}'").count()

if result > 0:
    print("Database exists")
else:
    print("Database does not exist")

# View catalog and database name
print(catalog)
print(env)
print(db_name)
print(projpath)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Curated Layer Dev Log tables

# COMMAND ----------

# MAGIC %md
# MAGIC ####Truncate Tables

# COMMAND ----------

#--------------------------------------------------------
#uncomment TRUNCATE commands to execute cell below
#--------------------------------------------------------

# catalog = getCatalog()  # Get Catalog for Environment
# env = getEnv()  # Get environment abbreviation

# # List of tables to truncate
# tables_to_truncate = [
#     "cur_table_data_avail_log",
#     "cur_schema_data_avail_log",
#     #"cur_common_quality_checks",
#     "cur_moving_averages_log",
#     "cur_known_tables_log"
# ]

# # Loop through each table and execute the TRUNCATE TABLE command
# for table in tables_to_truncate:
#     spark.sql(f"TRUNCATE TABLE {catalog}.gpc_proj_dqo.{table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Drop Tables

# COMMAND ----------

# catalog = getCatalog()  # Get Catalog for Environment
# env = getEnv()  # Get environment abbreviation
# db_name = "gpc_proj_dqo" #schema name/DB created for Data Quality & Observability

# spark.sql(f"""
# DROP TABLE IF EXISTS {catalog}.gpc_proj_dqo.cur_table_data_avail_log;
# """)
# spark.sql(f"""
# DROP TABLE IF EXISTS {catalog}.gpc_proj_dqo.cur_schema_data_avail_log;
# """)
# spark.sql(f"""
# DROP TABLE IF EXISTS {catalog}.gpc_proj_dqo.cur_common_quality_checks;
# """)
# spark.sql(f"""
# DROP TABLE IF EXISTS {catalog}.gpc_proj_dqo.cur_moving_averages_log;
# """)
# spark.sql(f"""
# DROP TABLE IF EXISTS {catalog}.gpc_proj_dqo.cur_known_tables_log;
# """)

# COMMAND ----------

# MAGIC %md
# MAGIC ####Create Tables

# COMMAND ----------

# MAGIC %md
# MAGIC #####cur_table_data_avail_log Table

# COMMAND ----------

# DBTITLE 1,Cell 16
#--------------------------------------------------
# cur_table_data_avail_log Table
#--------------------------------------------------
from delta.tables import DeltaTable

spark.sql("USE CATALOG {}".format(catalog))
spark.sql("USE SCHEMA gpc_proj_dqo")

location = f"{projpath}cur_table_data_avail_log/"

if not DeltaTable.isDeltaTable(spark, location):
    spark.sql(f"""
        CREATE TABLE cur_table_data_avail_log (
            log_pk LONG GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY,
            pd_env STRING,
            days_since_last_load LONG,
            latest_load_date TIMESTAMP,
            table_name STRING,
            source_schema STRING,
            latest_load_count LONG,
            total_records LONG,
            seven_day_load_count LONG,
            seven_day_count_by_date LONG,
            load_dates DATE,
            flow_id STRING,
            flow_name STRING,
            event_id STRING,
            event_name STRING,
            run_id STRING,
            task_name STRING,
            _md_part STRING,
            log_tstp_utc TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
        USING DELTA
        LOCATION '{location}'
        COMMENT 'curated log table for data availability'
        TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true, 'delta.feature.allowColumnDefaults' = 'supported')
    """)
else:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS cur_table_data_avail_log
        USING DELTA
        LOCATION '{location}'
    """)

print(location)

# COMMAND ----------

# MAGIC %md
# MAGIC #####cur_schema_data_avail_log Table

# COMMAND ----------

# DBTITLE 1,Cell 18
#--------------------------------------------------
# cur_schema_data_avail_log Table
#--------------------------------------------------
from delta.tables import DeltaTable

spark.sql("USE CATALOG {}".format(catalog))
spark.sql("USE SCHEMA gpc_proj_dqo")

location = f"{projpath}cur_schema_data_avail_log/"

# Uses DeltaTable.isDeltaTable(spark, location) to check if a Delta table exists at the location
# If the table doesn't exist: Creates it with the full schema definition including all columns, data types, identity column, and table properties
# If the table already exists: Creates the table reference without specifying schema, avoiding metadata mismatch errors

if not DeltaTable.isDeltaTable(spark, location):
    spark.sql(f"""
        CREATE TABLE cur_schema_data_avail_log (
            log_pk LONG GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY,
            pd_env STRING,
            source_schema STRING,
            total_records LONG,
            seven_day_total_records LONG,
            seven_day_counts_by_date LONG,
            load_dates DATE,
            flow_id STRING,
            flow_name STRING,
            event_id STRING,
            event_name STRING,
            run_id STRING,
            task_name STRING,
            _md_part STRING,
            log_tstp_utc TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
        USING DELTA
        LOCATION '{location}'
        COMMENT 'curated log table for data availability'
        TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true, 'delta.feature.allowColumnDefaults' = 'supported')
    """)
else:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS cur_schema_data_avail_log
        USING DELTA
        LOCATION '{location}'
    """)

print(location)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Track List of Current Tables in a Schema

# COMMAND ----------

# DBTITLE 1,Cell 20
#--------------------------------------------------
# cur_known_tables_log Table
#--------------------------------------------------
from delta.tables import DeltaTable

spark.sql("USE CATALOG {}".format(catalog))
spark.sql("USE SCHEMA gpc_proj_dqo")

location = f"{projpath}cur_known_tables_log/"

# Uses DeltaTable.isDeltaTable(spark, location) to check if a Delta table exists at the location
# If the table doesn't exist: Creates it with the full schema definition including all columns, data types, identity column, and table properties
# If the table already exists: Creates the table reference without specifying schema, avoiding metadata mismatch errors

if not DeltaTable.isDeltaTable(spark, location):
    spark.sql(f"""
        CREATE TABLE cur_known_tables_log (
            log_pk LONG GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY,
            pd_env STRING,
            table_schema STRING,
            table_name STRING,
            created TIMESTAMP,
            flow_id STRING,
            flow_name STRING,
            event_id STRING,
            event_name STRING,
            run_id STRING,
            task_name STRING,
            _md_part STRING,
            log_tstp_utc TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
        USING DELTA
        LOCATION '{location}'
        COMMENT 'curated log table for data availability'
        TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true, 'delta.feature.allowColumnDefaults' = 'supported')
    """)
else:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS cur_known_tables_log
        USING DELTA
        LOCATION '{location}'
    """)

print(location)

# COMMAND ----------

# MAGIC %md
# MAGIC #####cur_moving_averages_log Table

# COMMAND ----------

# DBTITLE 1,Cell 22
#--------------------------------------------------
# cur_moving_averages_log Table
#--------------------------------------------------
from delta.tables import DeltaTable

spark.sql("USE CATALOG {}".format(catalog))
spark.sql("USE SCHEMA gpc_proj_dqo")

location = f"{projpath}cur_moving_averages_log/"

# Uses DeltaTable.isDeltaTable(spark, location) to check if a Delta table exists at the location
# If the table doesn't exist: Creates it with the full schema definition including all columns, data types, identity column, and table properties
# If the table already exists: Creates the table reference without specifying schema, avoiding metadata mismatch errors

if not DeltaTable.isDeltaTable(spark, location):
    spark.sql(f"""
        CREATE TABLE cur_moving_averages_log (
            log_pk LONG GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY,
            pd_env STRING,
            source_schema STRING,
            table_name STRING,
            records_loaded LONG,
            thirty_day_avg LONG,
            thirty_day_stdv DOUBLE,
            quality_code STRING,
            flow_id STRING,
            flow_name STRING,
            event_id STRING,
            event_name STRING,
            run_id STRING,
            task_name STRING,
            _md_part STRING,
            log_tstp_utc TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
        USING DELTA
        LOCATION '{location}'
        COMMENT 'curated log table for data availability'
        TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true, 'delta.feature.allowColumnDefaults' = 'supported')
    """)
else:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS cur_moving_averages_log
        USING DELTA
        LOCATION '{location}'
    """)

print(location)

# COMMAND ----------

# MAGIC %md
# MAGIC #####Delete Mount folder if it Exists

# COMMAND ----------

env = getEnv()  # Get environment abbreviation
# Remove all files and directories in the specified location
# dbutils.fs.rm(f"abfss://projects@gppddap{env}stordata.dfs.core.windows.net/dqo/cur_known_tables_log/", recurse=True)
# dbutils.fs.rm(f"abfss://projects@gppddap{env}stordata.dfs.core.windows.net/dqo/cur_schema_data_avail_log/", recurse=True)
# dbutils.fs.rm(f"abfss://projects@gppddap{env}stordata.dfs.core.windows.net/dqo/cur_known_tables_log/", recurse=True)
# dbutils.fs.rm(f"abfss://projects@gppddap{env}stordata.dfs.core.windows.net/dqo/cur_moving_averages_log/", recurse=True)

# # Recreate the directory to ensure it is empty
# dbutils.fs.mkdirs(f"abfss://projects@gppddap{env}stordata.dfs.core.windows.net/dqo/cur_moving_averages_log/")

# COMMAND ----------

#You can list the files in the specified location using the dbutils.fs.ls command in a Databricks notebook. Here is the code to do that:
# env = getEnv()  # Get environment abbreviation
# dbutils.fs.ls(f"abfss://projects@gppddap{env}stordata.dfs.core.windows.net/dqo/cur_known_tables_log")

# COMMAND ----------

#------------------------------------------------------
#deleted a folder in databricks mnt (keep commented)
#-------------------------------------------------------
# dbutils.fs.rm("/mnt/edge-etl-log/landing_test_log",True)
# dbutils.fs.rm("/mnt/edge-etl-log/raw_test_log",True)
# dbutils.fs.rm("/mnt/edge-etl-log/curated_test_log",True)
# dbutils.fs.rm("/mnt/edge-etl-log/aggregated_test_log",True)
