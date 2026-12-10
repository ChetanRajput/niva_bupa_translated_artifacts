# Databricks notebook source
# Translated from Talend job agent_activity_master 0.5 (agent_activity_master/process/agent_activity_master_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'agent_activity_master'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'sourcedbserver': 'String',
 'targetdbserver': 'String',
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
 'saltkey': 'String',
 'source_system2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema2': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': None,
 'toemail': None,
 'sourcedbserver': '172.23.119.185',
 'targetdbserver': '172.23.119.186',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_presales',
 'targetdblogschema': 'log_db',
 'sourcedbmainschema': 'UNO',
 'sourcedbdatabase': 'postgres',
 'source_system': 'uno',
 'table_name': None,
 'load_from_date': '1900-01-01 00:00:00',
 'last_load_date': None,
 'source_table_name': None,
 'target_table_name': 'agent_activity_master',
 'context_file_path': None,
 'saltkey': None,
 'source_system2': 'godseye',
 'endtime': None,
 'sourcedbmainschema2': 'godseye',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'config_file_path': '"/home/nivanewbi/context_agent_activity_master.csv"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.secretkey = get_secret(dbutils, 'secretkey', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tRunJob_1()  # COMPONENT_OK tJava_1 -> tRunJob_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tRunJob_1():
    """Talend subjob starting at tRunJob_1."""
    globalMap["__current_component"] = 'tRunJob_1'
    # --- tRunJob tRunJob_1 (agent_activity_master_uno1)
    run_child_job('./agent_activity_master_uno1', context, dbutils, transmit_whole_context=True, params={}, die_on_error=False)

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tRunJob_2()  # COMPONENT_OK tJava_2 -> tRunJob_2
    sj_tJava_3()  # SUBJOB_OK tJava_2 -> tJava_3

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    # --- tRunJob tRunJob_2 (agent_activity_master_uno2)
    run_child_job('./agent_activity_master_uno2', context, dbutils, transmit_whole_context=True, params={}, die_on_error=False)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tRunJob_3()  # COMPONENT_OK tJava_3 -> tRunJob_3

def sj_tRunJob_3():
    """Talend subjob starting at tRunJob_3."""
    globalMap["__current_component"] = 'tRunJob_3'
    # --- tRunJob tRunJob_3 (agent_activity_master_godseye)
    run_child_job('./agent_activity_master_godseye', context, dbutils, transmit_whole_context=True, params={}, die_on_error=False)


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tJava_1, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    if _failed:
        raise _failed[0]


run_job(main)
