# Databricks notebook source
# MAGIC %md
# MAGIC # Data Availability Dashboard Queries
# MAGIC This notebook provides basic queries to track the addition of new tables for the Schemas in Curate layer of the PD Lakhouse.
# MAGIC
# MAGIC
# MAGIC ### Overview
# MAGIC | Detail Tag | Information|
# MAGIC | ----------- | ----------- | 
# MAGIC | Originally created By | Haniel W. | 
# MAGIC | Input Datasets |<li>gpc_arcos</li><li>gpc_gis_distribution</li><li>gpc_gis_transmission</li><li>gpc_grid</li><li>gpc_jets</li><li>gpc_maximo</li><li>gpc_meter</li><li>gpc_outage</li><li>gpc_p6</li><li>gpc_scada</li><li>gpc_share_vendor</li><li>gpc_stomp</li><li>gpc_teams</li><li>gpc_wattnetplus</li>
# MAGIC  
# MAGIC
# MAGIC ### History
# MAGIC | Date| Developed By| Description |
# MAGIC | ----------- | ----------- | ------------|
# MAGIC | 4th NOV 2025 | Hanielw W. | <li> Notebook created to define metrics for data loads in the Curate Layer</li>
# MAGIC |  |  | <li> </li>  <li> </li>

# COMMAND ----------

# MAGIC %md
# MAGIC ##Define Parameters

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dependancies

# COMMAND ----------

# MAGIC %run /Workspace/common/functions

# COMMAND ----------


#Defininitions for log table paths
catalog = getCatalog()  # Get Catalog for Environment
env = getEnv()  # Get environment abbreviation
project_path = getProjectPath("gp", "dqo") # expected output: abfss://dqo@gppddapdvstorproj.dfs.core.windows.net
#---------------------------------------------------------------------------------------------
print(project_path)
print(catalog)
print(env)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Track List of Current Log Tables in a Schema

# COMMAND ----------

# set the catalog and schema
catalog = getCatalog()  # Get Catalog for Environment
schem = 'gpc_proj_dqo'

# swithce to the catalog and schema
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schem}")

#list tables
tables_df = spark.sql("SHOW TABLES")

display(tables_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ####Generate A List of All Tables Created in the Last 30 Days

# COMMAND ----------

# set the catalog and schema 
catalog = getCatalog()  # Get Catalog for Environment

# switch to the catalog and schema
spark.sql(f"USE CATALOG {catalog}")

# list all databases
database_df = spark.sql("SHOW DATABASES")

# filter for ONLY GPC curated schemas (INCLUDE 'gpc_proj_pdda', EXCLUDE other 'gpc_proj_' and others)
database_df = database_df.filter(
    (database_df.databaseName.rlike('^gpc_') &
     ~database_df.databaseName.rlike('^gpc_raw_') &
     ~database_df.databaseName.rlike('^gpc_proj_dev') &
     ~database_df.databaseName.rlike('^gpc_proj_dqo')
     )
)

display(database_df)

# COMMAND ----------

from pyspark.sql.functions import col
from pyspark.sql.functions import lit, date_format, current_timestamp
# ------------------------------------------ 
# List  All Tables Created in the Last 30 Days  


catalog = getCatalog()  # Get Catalog for Environment

#get tables with '_md_loaded_tstp_utc' column (WORKING)
tables_df = spark.sql(f"""
                      SELECT table_catalog, table_schema, table_name, created
                      FROM {catalog}.information_schema.tables
                      WHERE table_name IN (
                          SELECT table_name
                          FROM {catalog}.information_schema.columns
                        --   WHERE column_name = '_md_loaded_tstp_utc'
                      ) AND created >= current_date() - INTERVAL 30 DAY
                      """)

# #filetr for ONLY GPC curated tables (WITHOUT 'gpc_raw_' & gpc_stomp)
gpc_tables_df = tables_df.filter(
                                (tables_df.table_schema.rlike('^gpc_') &
                                 ~tables_df.table_schema.rlike('^gpc_raw_') & # ~ this operator in pyspark excludes matches
                                 ~tables_df.table_schema.rlike('^gpc_proj_pdev') & #User generated data generated tables
                                ~tables_df.table_schema.rlike('^gpc_proj_dqo'))
                                 
                                 )

# uncomment to view list of GPC chemas and tables
display(gpc_tables_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Track List of All Current Tables in a Schema

# COMMAND ----------

from pyspark.sql.functions import col
from pyspark.sql.functions import lit, date_format, current_timestamp

catalog = getCatalog()  # Get Catalog for Environment
env = getEnv()  # Get environment abbreviation

# pass in parameters
flow_id = dbutils.widgets.get("flow_id") 
flow_name = dbutils.widgets.get("flow_name")
run_id = dbutils.widgets.get("run_id")
task_name = dbutils.widgets.get("task_name")
event_id = dbutils.widgets.get("event_id")
event_name = dbutils.widgets.get("event_name")

#get tables with '_md_loaded_tstp_utc' column (WORKING)
tables_df = spark.sql(f"""
                      SELECT table_schema, table_name, created
                      FROM {catalog}.information_schema.tables
                      WHERE table_name IN (
                          SELECT table_name
                          FROM {catalog}.information_schema.columns
                        --   WHERE column_name = '_md_loaded_tstp_utc'
                      )
                      """)

#filetr for ONLY GPC tables (Curted and Raw)
gpc_tables_df = tables_df.filter(
                                (tables_df.table_schema.rlike('^gpc_') &
                                 ~tables_df.table_schema.rlike('^gpc_raw_') & # ~ this operator in pyspark excludes matches
                                 ~tables_df.table_schema.rlike('^gpc_proj_pdev')& #User generated data generated tables
                                 ~tables_df.table_schema.rlike('^gpc_proj_dqo')
                                 ))

# Add columns to ensure to match the number of columns defined in the schema
gpc_tables_df = gpc_tables_df.withColumn('flow_id', lit(flow_id)) \
                     .withColumn('flow_name', lit(flow_name)) \
                     .withColumn('event_id', lit(None)) \
                     .withColumn('event_name', lit(None)) \
                     .withColumn('run_id', lit(run_id)) \
                     .withColumn('task_name', lit(task_name)) \
                     .withColumn('pd_env', lit(env)) \
                    .withColumn('_md_part', date_format(current_timestamp(), 'yyyy-MM'))
                    
## uncomment to view list of GPC chemas and tables
display(gpc_tables_df)

# COMMAND ----------

# Define the final schema for the DataFrame
new_order_schema = [
    "pd_env",
    "table_schema",
    "table_name",
    "created",
    "flow_id",
    "flow_name",
    "event_id",
    "event_name",
    "run_id",
    "task_name",
    "_md_part"
]
tbl_list_df = gpc_tables_df.select(new_order_schema)

display(tbl_list_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #####Insert SchemaTable list into TABLE cur_known_tables_log 

# COMMAND ----------

#check if empty dataframe. If not write to log table
if tbl_list_df.count() == 0:
    print("No data to save to table")
    exit()
else:
    tbl_list_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .option("path", project_path + f"cur_known_tables_log/") \
        .saveAsTable(catalog + f".gpc_proj_dqo.cur_known_tables_log")

# COMMAND ----------

# MAGIC %md
# MAGIC #####Use Cells below for Validation

# COMMAND ----------

# Get the Full List of Tables as of Today
catalog = getCatalog()  # Get Catalog for Environment

result = f"""
SELECT table_schema, table_name
FROM {catalog}.gpc_proj_dqo.cur_known_tables_log
"""
display(spark.sql(result))

# COMMAND ----------

catalog = getCatalog()  # Get Catalog for Environment

query = f"""
-- Calculate the new_table_count, old_table_count and total_table_count

WITH new_table_count AS (
    SELECT 
        count(*) AS table_count
    FROM 
        {catalog}.gpc_proj_dqo.cur_known_tables_log
    WHERE 
        created >= current_date() - INTERVAL 30 DAY
)
SELECT 
    table_count,
    'new_table_count' AS table_status
FROM 
    new_table_count

UNION

SELECT 
    (Count(*) - (SELECT table_count FROM new_table_count)) AS table_count,
    'old_table_count' AS table_status
FROM 
    {catalog}.gpc_proj_dqo.cur_known_tables_log

UNION

SELECT 
    Count(*) AS table_count,
    'total_table_count' AS table_status
FROM 
    {catalog}.gpc_proj_dqo.cur_known_tables_log
"""

display(spark.sql(query))
