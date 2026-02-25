# Databricks notebook source
# MAGIC %md
# MAGIC # Data Availability Dashboard 
# MAGIC The purpose of this notebook is to call and execute other notebooks containing basic queries to track the addition of new tables for the Schemas in Curate layer of the PD Lakhouse.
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
# MAGIC | 4th MAY 2025 | Hanielw W. | <li> Notobook created to define metrics for data loads in the Curate Layer</li>
# MAGIC |  |  | <li> </li>  <li> </li>

# COMMAND ----------

# MAGIC %md
# MAGIC ##Notebook Setup

# COMMAND ----------

# MAGIC %md
# MAGIC ###Parameters

# COMMAND ----------

dbutils.widgets.text("flow_id", "")
dbutils.widgets.text("flow_name", "")
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("event_id", "")
dbutils.widgets.text("event_name", "")
dbutils.widgets.text("WORKSPACE_ROOT", "")


# COMMAND ----------

# Get the widget values
flow_id = dbutils.widgets.get("flow_id")
flow_name = dbutils.widgets.get("flow_name")
run_id   = dbutils.widgets.get("run_id")
task_name = dbutils.widgets.get("task_name")
event_id = dbutils.widgets.get("event_id")
event_name = dbutils.widgets.get("event_name")
WORKSPACE_ROOT = dbutils.widgets.get("WORKSPACE_ROOT").rstrip("/")

Layer = "curated"
processName  = "pd-data-availability"

# Print for validation purposes
print(
    "flow_id: ", flow_id,
    " | flow_name: ", flow_name,
    " | run_id: ", run_id,
    " | task_name: ", task_name,
    " | event_id: ", event_id,
    " | event_name: ", event_name,
    " | WORKSPACE_ROOT: ", WORKSPACE_ROOT
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dependencies

# COMMAND ----------

# MAGIC %run /Workspace/common/functions

# COMMAND ----------

# %run /Workspace/gpc/dqo/includes/dqo-parallel-notebooks

# COMMAND ----------

# Initialize configParams with the necessary data
configParams = [{"NOTEBOOK_TIMEOUT": 7200}]  # Example initialization

NOTEBOOK_TIMEOUT = configParams[0]["NOTEBOOK_TIMEOUT"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Start Log

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Notebook Parameters

# COMMAND ----------


#parameters to pass to the child notebooks
args = {"flow_id": flow_id, 
        "flow_name": flow_name,
        "run_id": run_id,
        "task_name": task_name,
        "event_id": event_id,
        "event_name": event_name,
        "WORKSPACE_ROOT": WORKSPACE_ROOT
        # "optimize_flag": optimize_flag
        }


# COMMAND ----------

print(args)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create if not exits - DQO Results Log Tables

# COMMAND ----------

env = getEnv()  # Get environment abbreviation
print(env)

# COMMAND ----------

# If your notebook file is named "data-observability-log-tables"
notebook_path = f"{WORKSPACE_ROOT}/src/notebooks/data-observability-log-tables/data-observability-log-tables"

# Print to verify the path exists
print(f"WORKSPACE_ROOT: {WORKSPACE_ROOT}")
print(f"Full notebook path: {notebook_path}")
print(f"With arguments: {args}")

try:
    result = dbutils.notebook.run(notebook_path, NOTEBOOK_TIMEOUT, args)
    print("Notebook run succeeded with result:", result)
except Exception as e:
    print(f"Notebook run failed for: {notebook_path}")
    print(f"Error type: {type(e).__name__}")
    print(f"Error message: {str(e)}")
    
    # Try to get more details if available
    import traceback
    print("Full traceback:")
    traceback.print_exc()
    
    raise

# Optionally, you can add more detailed logging or error handling here

# COMMAND ----------

# MAGIC %md
# MAGIC ### Optimize Tables

# COMMAND ----------


#-------------------------------------------------
#As per T.O .- SP (Service principal) does not have the permissions to update the curated schemas/tables. You will not be able to do this (OPTIMIZE)
#-------------------------------------------------

# NOTEBOOK_TIMEOUT = 3600  # Set your desired timeout value
# notebook_path = "/Workspace/gpc/dqo/data-availability/optimize-tables"

# if optimizeFlag == "true":
#     try:
#         result = dbutils.notebook.run(
#             notebook_path,
#             NOTEBOOK_TIMEOUT,
#             args
#         )
#         print("Notebook run succeeded with result:", result)
#     except Exception as e:
#         print("Notebook run failed with error:", str(e))
#         # Optionally, you can add more detailed logging or error handling here

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Log Tables - Notebooks

# COMMAND ----------

# MAGIC %md
# MAGIC #### Load New Tables Log

# COMMAND ----------

# If your notebook file is named "data-availability-track-new-tables"
notebook_path = f"{WORKSPACE_ROOT}/src/notebooks/data-availability-track-new-tables/data-availability-track-new-tables"

# Print to verify the path exists
print(f"WORKSPACE_ROOT: {WORKSPACE_ROOT}")
print(f"Full notebook path: {notebook_path}")
print(f"With arguments: {args}")

try:
    result = dbutils.notebook.run(notebook_path, NOTEBOOK_TIMEOUT, args)
    print("Notebook run succeeded with result:", result)
except Exception as e:
    print(f"Notebook run failed for: {notebook_path}")
    print(f"Error type: {type(e).__name__}")
    print(f"Error message: {str(e)}")
    
    # Try to get more details if available
    import traceback
    print("Full traceback:")
    traceback.print_exc()
    
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC #### Load Availability Tables Log

# COMMAND ----------

# If your notebook file is named "data-availability-table-data-loads"
notebook_path = f"{WORKSPACE_ROOT}/src/notebooks/data-availability-table-data-loads/data-availability-table-data-loads"

# Print to verify the path exists
print(f"WORKSPACE_ROOT: {WORKSPACE_ROOT}")
print(f"Full notebook path: {notebook_path}")
print(f"With arguments: {args}")

try:
    result = dbutils.notebook.run(notebook_path, NOTEBOOK_TIMEOUT, args)
    print("Notebook run succeeded with result:", result)
except Exception as e:
    print(f"Notebook run failed for: {notebook_path}")
    print(f"Error type: {type(e).__name__}")
    print(f"Error message: {str(e)}")
    
    # Try to get more details if available
    import traceback
    print("Full traceback:")
    traceback.print_exc()
    
    raise


# COMMAND ----------

# if optimizeFlag == "true":
#   dbutils.notebook.run("/edge/etl-test/utils/optimize-curated-hub", NOTEBOOK_TIMEOUT)
