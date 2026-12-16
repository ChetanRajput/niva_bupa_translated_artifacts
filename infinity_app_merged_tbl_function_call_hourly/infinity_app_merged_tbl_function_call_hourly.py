# Databricks notebook source
# Translated from Talend job infinity_app_merged_tbl_function_call_hourly 0.1 (infinity_app_merged_tbl_function_call_hourly/process/infinity_app_merged_tbl_function_call_hourly_0.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'infinity_app_merged_tbl_function_call_hourly'
CONTEXT_TYPES = {'max_parallel_workers': 'Integer',
 'max_parallel_workers_per_gather': 'Integer',
 'work_mem': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String'}
CONTEXT_DEFAULTS = {'max_parallel_workers': None,
 'max_parallel_workers_per_gather': None,
 'work_mem': '',
 'sourcedbdatabase': '',
 'sourcedbmainschema': '"INFINITY"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_2()  # COMPONENT_OK tPrejob_1 -> tDBConnection_2

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
    # tPostgresqlConnection tDBConnection_1 is deactivated in Talend
    pass

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (infinity_app_merged_tbl)
    run_sql(f"""
SELECT
  `INFINITY`.`infinity_app_merged_table_hr`()
""")
    sj_tDBCommit_1()  # COMPONENT_OK tDBRow_1 -> tDBCommit_1

def sj_tDBCommit_1():
    """Talend subjob starting at tDBCommit_1."""
    globalMap["__current_component"] = 'tDBCommit_1'
    # --- tPostgresqlCommit tDBCommit_1
    # tPostgresqlCommit tDBCommit_1: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # 3 statements, run in order
    # SET max_parallel_workers: Postgres performance setting, nothing to do on Spark
    # SET max_parallel_workers_per_gather: Postgres performance setting, nothing to do on Spark
    # SET work_mem: Postgres performance setting, nothing to do on Spark
    pass

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (postgre_stg)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBRow_2()  # COMPONENT_OK tDBConnection_2 -> tDBRow_2


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, sj_tDBRow_1, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
