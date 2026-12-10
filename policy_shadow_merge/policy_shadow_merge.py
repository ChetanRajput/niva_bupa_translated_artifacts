# Databricks notebook source
# Translated from Talend job policy_shadow_merge 0.2 (policy_shadow_merge/process/policy_shadow_merge_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_shadow_merge'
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
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '2020-03-31 00:00:00',
 'source_system': 'INFINITY',
 'source_system2': None,
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'INFINITY',
 'sourcedbmainschema2': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'infinity_member_merged_table',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'INFINITY',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'Nitu.Kumari4@nivabupa.com',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'config_file_path': '"/home/nivanewbi/infinity_policy_shadow.txt"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tRunJob_1():
    """Talend subjob starting at tRunJob_1."""
    globalMap["__current_component"] = 'tRunJob_1'
    # --- tRunJob tRunJob_1
    run_child_job('./infinity_policy_shadow_with_masterpolicy', context, dbutils, transmit_whole_context=True, params={'source_table_name': context.source_table_name}, die_on_error=False)

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    # @@STUB:N3bec7a21c9@@ component: tFixedFlowInput mode other than single row
    raise NotImplementedError("N3bec7a21c9: tFixedFlowInput tFixedFlowInput_1, see todo.json")
    # --- tFlowToIterate tFlowToIterate_2: the components after it run once per iteration
    for _it_tFlowToIterate_2, _row in enumerate(df_row1.collect(), 1):
        globalMap["tFlowToIterate_2_CURRENT_ITERATION"] = _it_tFlowToIterate_2
        globalMap["tFlowToIterate_2_NB_LINE"] = _it_tFlowToIterate_2
        globalMap.update({'row1' + "." + _k: _v for _k, _v in _row.asDict().items()})
        # --- tJavaFlex tJavaFlex_2
        # @@STUB:N0e2dcf264c@@ component: no writer for tJavaFlex yet
        raise NotImplementedError("N0e2dcf264c: tJavaFlex tJavaFlex_2, see todo.json")
        sj_tRunJob_2()  # COMPONENT_OK tJavaFlex_2 -> tRunJob_2

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    # --- tRunJob tRunJob_2
    run_child_job('./infinity_policy_shadow_without_masterpolicy', context, dbutils, transmit_whole_context=True, params={'source_table_name': context.source_table_name}, die_on_error=False)

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    # @@STUB:N6bf182565a@@ component: tFixedFlowInput mode other than single row
    raise NotImplementedError("N6bf182565a: tFixedFlowInput tFixedFlowInput_2, see todo.json")
    # --- tFlowToIterate tFlowToIterate_1: the components after it run once per iteration
    for _it_tFlowToIterate_1, _row in enumerate(df_row11.collect(), 1):
        globalMap["tFlowToIterate_1_CURRENT_ITERATION"] = _it_tFlowToIterate_1
        globalMap["tFlowToIterate_1_NB_LINE"] = _it_tFlowToIterate_1
        globalMap.update({'row11' + "." + _k: _v for _k, _v in _row.asDict().items()})
        # --- tJavaFlex tJavaFlex_1
        # @@STUB:Nfa8856eaba@@ component: no writer for tJavaFlex yet
        raise NotImplementedError("Nfa8856eaba: tJavaFlex tJavaFlex_1, see todo.json")
        sj_tRunJob_1()  # COMPONENT_OK tJavaFlex_1 -> tRunJob_1
    sj_tFixedFlowInput_1()  # SUBJOB_OK tFixedFlowInput_2 -> tFixedFlowInput_1


# COMMAND ----------

def main():
    try:
        sj_tFixedFlowInput_2()
    except Exception as _exc:
        raise
    finally:
        pass


run_job(main)
