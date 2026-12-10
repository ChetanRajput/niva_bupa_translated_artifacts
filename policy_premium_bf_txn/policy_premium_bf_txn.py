# Databricks notebook source
# Translated from Talend job policy_premium_bf_txn 2.3 (policy_premium_bf_txn/process/policy_premium_bf_txn_2.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_premium_bf_txn'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'sourcedbport': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'sourcedbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbdatabase': 'String',
 'source_system': 'String',
 'table_name': 'String',
 'load_from_date': 'String',
 'last_load_date': 'String',
 'source_table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'dbclass': 'String',
 'dbusername': 'String',
 'javaurl': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'source_system2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema2': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'dbdriver': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'sourcedbport': '5432',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'sourcedbserver': '172.23.119.185',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_sales',
 'targetdblogschema': 'log_db',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbdatabase': 'postgres',
 'source_system': 'Maximus',
 'table_name': None,
 'load_from_date': '1900-01-01 00:00:00',
 'last_load_date': None,
 'source_table_name': None,
 'target_table_name': 'policy_premium',
 'context_file_path': None,
 'dbclass': None,
 'dbusername': None,
 'javaurl': None,
 'saltkey': None,
 'secretkey': None,
 'source_system2': 'Phoenix',
 'endtime': None,
 'sourcedbmainschema2': 'PHOENIX',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'dbdriver': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_policy_premium.csv"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tRunJob_3():
    """Talend subjob starting at tRunJob_3."""
    globalMap["__current_component"] = 'tRunJob_3'
    # --- tRunJob tRunJob_3
    run_child_job('./policy_premium_bf_txn_maximus', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)

def sj_tRunJob_4():
    """Talend subjob starting at tRunJob_4."""
    globalMap["__current_component"] = 'tRunJob_4'
    # --- tRunJob tRunJob_4
    run_child_job('./policy_premium_bf_txn_phoenix', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)

def sj_tRunJob_1():
    """Talend subjob starting at tRunJob_1."""
    globalMap["__current_component"] = 'tRunJob_1'
    try:
        # --- tRunJob tRunJob_1
        run_child_job('./policy_premium_emi_cancelation', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_1()  # COMPONENT_ERROR tRunJob_1 -> tDie_1
        raise

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    try:
        # --- tRunJob tRunJob_2
        run_child_job('./policy_premium_emi_reversal', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_2()  # COMPONENT_ERROR tRunJob_2 -> tDie_2
        raise

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('emi_cancelation_failed', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('emi_reversal_failed', 4)

def sj_tParallelize_1():
    """Talend subjob starting at tParallelize_1."""
    globalMap["__current_component"] = 'tParallelize_1'
    # --- tParallelize tParallelize_1
    # tParallelize tParallelize_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tRunJob_3()  # tParallelize branch (run sequentially; see run_parallel for real parallelism)
    sj_tRunJob_4()  # tParallelize branch (run sequentially; see run_parallel for real parallelism)
    sj_tRunJob_2()  # tParallelize branch (run sequentially; see run_parallel for real parallelism)
    sj_tRunJob_1()  # tParallelize branch (run sequentially; see run_parallel for real parallelism)
    # PARALLELIZE -> tRunJob_5 is deactivated

def sj_tRunJob_5():
    """Talend subjob starting at tRunJob_5."""
    globalMap["__current_component"] = 'tRunJob_5'
    try:
        # --- tRunJob tRunJob_5
        # tRunJob tRunJob_5 is deactivated in Talend
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        # COMPONENT_ERROR -> tDie_3 is deactivated
        raise

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    # tDie tDie_3 is deactivated in Talend
    pass


# COMMAND ----------

def main():
    try:
        sj_tParallelize_1()
    except Exception as _exc:
        raise
    finally:
        pass


run_job(main)
