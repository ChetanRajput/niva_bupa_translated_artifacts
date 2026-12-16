# Databricks notebook source
# Translated from Talend job ohi_data_load_python_code 1.0 (OHI JOBS/ohi_data_load_python_code/process/ohi_data_load_python_code_1.0.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ohi_data_load_python_code'
CONTEXT_TYPES = {'ohi_bronze_pipeline_code': 'String', 'ohi_reconciliation': 'String'}
CONTEXT_DEFAULTS = {'ohi_bronze_pipeline_code': '"ohi_bronze_pipeline_v52.py"',
 'ohi_reconciliation': '"ohi_reconciliation_v2.py"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))

# COMMAND ----------

def sj_tSystem_1():
    """Talend subjob starting at tSystem_1."""
    globalMap["__current_component"] = 'tSystem_1'
    try:
        # --- tSystem tSystem_1 (ohi_bronze_pipeline)
        # @@STUB:Ncaf92e9fc2@@ non_delta_source: tSystem is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("Ncaf92e9fc2: tSystem tSystem_1, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_1()  # SUBJOB_ERROR tSystem_1 -> tDie_1
        raise
    sj_tJava_1()  # SUBJOB_OK tSystem_1 -> tJava_1
    sj_tJava_5()  # SUBJOB_OK tSystem_1 -> tJava_5

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr('OHI Data Load Python Job Completed'))

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('ohi_data_load_failed', 4)

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2 (ohi_data_load)
    print(jstr('OHI Data Load Python Job Started'))
    print(jstr(jconcat('python3 /home/nivanewbi/python_scripts/', context.ohi_bronze_pipeline_code)))
    sj_tSystem_1()  # COMPONENT_OK tJava_2 -> tSystem_1
    sj_tJava_3()  # SUBJOB_OK tJava_2 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3 (ohi_data_load)
    print(jstr('ohi_reconciliation Job Started'))
    sj_tSystem_2()  # COMPONENT_OK tJava_3 -> tSystem_2

def sj_tSystem_2():
    """Talend subjob starting at tSystem_2."""
    globalMap["__current_component"] = 'tSystem_2'
    try:
        # --- tSystem tSystem_2 (ohi_reconciliation)
        # @@STUB:N8881218c04@@ non_delta_source: tSystem is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N8881218c04: tSystem tSystem_2, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_2()  # SUBJOB_ERROR tSystem_2 -> tDie_2
        raise
    sj_tJava_4()  # SUBJOB_OK tSystem_2 -> tJava_4
    sj_tJava_6()  # SUBJOB_OK tSystem_2 -> tJava_6

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    print(jstr('ohi_reconciliation Job Completed'))

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('ohi_data_load_failed', 4)

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    if (globalMap.get('tSystem_1_EXIT_VALUE') != 0):
        raise RuntimeError(jstr('Python Script Failed '))  # Java: throw new RuntimeException(...)

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    if (globalMap.get('tSystem_2_EXIT_VALUE') != 0):
        raise RuntimeError(jstr('Python Script Failed '))  # Java: throw new RuntimeException(...)


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tJava_2, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    if _failed:
        raise _failed[0]


run_job(main)
