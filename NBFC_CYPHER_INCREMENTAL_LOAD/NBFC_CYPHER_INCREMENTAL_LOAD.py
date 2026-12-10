# Databricks notebook source
# Translated from Talend job NBFC_CYPHER_INCREMENTAL_LOAD 0.1 (NBFC_CYPHER_INCREMENTAL_LOAD/process/NBFC_CYPHER_INCREMENTAL_LOAD_0.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NBFC_CYPHER_INCREMENTAL_LOAD'
CONTEXT_TYPES = {'sourcedbserver': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbusername': 'String',
 'sourcedbport': 'String',
 'sourcedbmainschema': 'String',
 'sourcejavaurl': 'String'}
CONTEXT_DEFAULTS = {'sourcedbserver': None,
 'sourcedbdatabase': None,
 'sourcedbusername': None,
 'sourcedbport': None,
 'sourcedbmainschema': '"INFINITY"',
 'sourcejavaurl': None}  # non-secret values from the Talend context file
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
    # --- tPostgresqlRow tDBRow_1
    run_sql(f"""
SELECT
  `CYPHER`.`cypherincrement_bank`('NBFC')
""")
    sj_tDBCommit_1()  # COMPONENT_OK tDBRow_1 -> tDBCommit_1
    # SUBJOB_OK -> tDBInput_3 is deactivated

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

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3
    # tPostgresqlInput tDBInput_3 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_1
    # tPostgresqlOutput tDBOutput_1 is deactivated in Talend
    pass

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    run_sql(f"""
TRUNCATE TABLE   `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl_wrk
""")
    sj_tDBRow_1()  # SUBJOB_OK tDBRow_2 -> tDBRow_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (postgre_stg)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
        sj_tDBRow_2()
    except Exception as _exc:
        raise
    finally:
        sj_tPostjob_1()


run_job(main)
