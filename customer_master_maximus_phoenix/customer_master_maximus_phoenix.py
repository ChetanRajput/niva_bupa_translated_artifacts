# Databricks notebook source
# Translated from Talend job customer_master_maximus_phoenix 1.3 (customer_master_maximus_phoenix/process/customer_master_maximus_phoenix_1.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'customer_master_maximus_phoenix'
CONTEXT_TYPES = {'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'delta_table_name': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'config_file_path': '"/home/nivanewbi/context_customer_master_preprod.csv"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'delta_table_name': 'customer_master_maximus_delta',
 'hist_table_name': 'customer_master_hist'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))

# COMMAND ----------

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tRunJob_1()  # COMPONENT_OK tJava_1 -> tRunJob_1

def sj_tRunJob_1():
    """Talend subjob starting at tRunJob_1."""
    globalMap["__current_component"] = 'tRunJob_1'
    # --- tRunJob tRunJob_1
    run_child_job('./customer_master_maximus_1', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tRunJob_4()  # COMPONENT_OK tJava_2 -> tRunJob_4

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    # --- tRunJob tRunJob_2
    run_child_job('./customer_master_maximus_2', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tRunJob_3()  # COMPONENT_OK tJava_3 -> tRunJob_3

def sj_tRunJob_3():
    """Talend subjob starting at tRunJob_3."""
    globalMap["__current_component"] = 'tRunJob_3'
    # --- tRunJob tRunJob_3
    run_child_job('./customer_master_phoenix_1', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)

def sj_tRunJob_4():
    """Talend subjob starting at tRunJob_4."""
    globalMap["__current_component"] = 'tRunJob_4'
    # --- tRunJob tRunJob_4
    run_child_job('./customer_master_maximus_3', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)
    sj_tRunJob_2()  # SUBJOB_OK tRunJob_4 -> tRunJob_2

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if True:  # RunIf tJava_6 -> tJava_1
        sj_tJava_1()
    if True:  # RunIf tJava_6 -> tJava_2
        sj_tJava_2()
    if True:  # RunIf tJava_6 -> tJava_3
        sj_tJava_3()


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tJava_6, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    if _failed:
        raise _failed[0]


run_job(main)
