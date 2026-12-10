# Databricks notebook source
# Translated from Talend job application_workflow_sms 0.5 (application_workflow_sms/process/application_workflow_sms_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'application_workflow_sms'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_system2': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'control_table': 'String',
 'last_load_date': 'String',
 'error_logs_table': 'String',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '2025-04-01 00:00:00',
 'source_system': 'WDMS',
 'source_system2': None,
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'WDMS',
 'sourcedbmainschema2': 'File_Staging',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_operations',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'control_table': 'control_prod',
 'last_load_date': None,
 'error_logs_table': 'error_logs',
 'config_file_path': '"/home/nivanewbi/context_workflow.txt"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tRunJob_2()  # SUBJOB_OK tJava_2 -> tRunJob_2

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    try:
        # --- tRunJob tRunJob_2
        run_child_job('./workflow_sms', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_2()  # COMPONENT_ERROR tRunJob_2 -> tDie_2
        raise

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tRunJob_3()  # SUBJOB_OK tJava_3 -> tRunJob_3

def sj_tRunJob_3():
    """Talend subjob starting at tRunJob_3."""
    globalMap["__current_component"] = 'tRunJob_3'
    try:
        # --- tRunJob tRunJob_3
        run_child_job('./workflow_sms_2nd_ingestion', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tRunJob_3 -> tDie_3
        raise

def sj_tParallelize_1():
    """Talend subjob starting at tParallelize_1."""
    globalMap["__current_component"] = 'tParallelize_1'
    # --- tParallelize tParallelize_1
    # tParallelize tParallelize_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_2()  # tParallelize branch (run sequentially; see run_parallel for real parallelism)
    sj_tJava_3()  # tParallelize branch (run sequentially; see run_parallel for real parallelism)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('exception_failed', 4)

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('hums_failed', 4)


# COMMAND ----------

def main():
    try:
        sj_tParallelize_1()
    except Exception as _exc:
        raise
    finally:
        pass


run_job(main)
