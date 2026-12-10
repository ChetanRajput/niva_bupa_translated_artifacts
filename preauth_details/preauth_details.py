# Databricks notebook source
# Translated from Talend job preauth_details 0.4 (preauth_details/process/preauth_details_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'preauth_details'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'javaurl': 'String',
 'dbusername': 'String',
 'dbdriver': 'String',
 'dbclass': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'secretkey': 'String',
 'saltkey': 'String',
 'dbserver': 'String',
 'dbport': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'tmp_start_dt': 'Date',
 'tmp_end_dt': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'last_load_date': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'backsize': 'Integer',
 'out': 'String',
 'max_rejection_id': 'Integer',
 'rejected_count': 'Integer',
 'rejection_reason': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema3': 'String',
 'targetdbmainschema2': 'String',
 'sourcedbmainschema4': 'String',
 'targetdbmainschema_source': 'String',
 'target_table_hist_name': 'String',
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
 'javaurl': None,
 'dbusername': None,
 'dbdriver': None,
 'dbclass': None,
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_claims',
 'targetdblogschema': 'log_db',
 'secretkey': None,
 'saltkey': None,
 'dbserver': None,
 'dbport': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'tmp_start_dt': None,
 'tmp_end_dt': None,
 'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': 'CA_PREAUTH_EPISODE',
 'table_name': None,
 'target_table_name': 'claims_preauth_details',
 'context_file_path': None,
 'last_load_date': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'backsize': None,
 'out': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': None,
 'source_system2': 'PHOENIX',
 'sourcedbmainschema2': 'PHOENIX',
 'endtime': None,
 'sourcedbmainschema3': None,
 'targetdbmainschema2': None,
 'sourcedbmainschema4': None,
 'targetdbmainschema_source': None,
 'target_table_hist_name': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_preauth_details.csv"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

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
    # --- tRunJob tRunJob_1 (preauth_details_maximus)
    run_child_job('./preauth_details_maximus', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=False)

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tRunJob_2()  # COMPONENT_OK tJava_2 -> tRunJob_2

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    # --- tRunJob tRunJob_2 (preauth_details_phoenix)
    run_child_job('./preauth_details_phoenix', context, dbutils, transmit_whole_context=True, params={'context_file_path': context.config_file_path}, die_on_error=False)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    if True:  # RunIf tJava_3 -> tJava_1
        sj_tJava_1()
    if True:  # RunIf tJava_3 -> tJava_2
        sj_tJava_2()


# COMMAND ----------

def main():
    try:
        sj_tJava_3()
    except Exception as _exc:
        raise
    finally:
        pass


run_job(main)
