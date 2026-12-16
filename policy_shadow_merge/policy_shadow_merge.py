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
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': '',
 'endtime': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '2020-03-31 00:00:00',
 'source_system': 'INFINITY',
 'source_system2': '',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'INFINITY',
 'sourcedbmainschema2': '',
 'startdateload': '',
 'starttime': None,
 'table_name': '',
 'target_table_name': 'infinity_member_merged_table',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'INFINITY',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'max_rejection_id': None,
 'rejection_reason': '',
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
    run_child_job('./infinity_policy_shadow_with_masterpolicy', context, dbutils, transmit_whole_context=True, params={'source_table_name': context.source_table_name}, die_on_error=True)

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row1 = fixed_flow([('source_table_name', 'string')], [('AASAAN_Policy_Shadow',), ('ASUJA_Policy_Shadow',), ('CORPORATESALARY_Policy_Shadow',), ('FEDFINA_Policy_Shadow',), ('FED_Policy_Shadow',), ('HSL_Policy_shadow',), ('IDBI_Policy_Shadow',), ('KVB_Policy_Shadow',), ('LMS_Policy_Shadow',), ('VAYAM_Policy_Shadow',)] * int(1))
    # --- tFlowToIterate tFlowToIterate_2: the components after it run once per iteration
    for _it_tFlowToIterate_2, _row in enumerate(df_row1.collect(), 1):
        globalMap["tFlowToIterate_2_CURRENT_ITERATION"] = _it_tFlowToIterate_2
        globalMap["tFlowToIterate_2_NB_LINE"] = _it_tFlowToIterate_2
        row1 = _row.asDict()
        globalMap.update({'row1' + "." + _k: _v for _k, _v in _row.asDict().items()})
        # --- tJavaFlex tJavaFlex_2
        pass  # only comments
        print(jstr(row1['source_table_name']))
        context.source_table_name = jstr(row1['source_table_name'])
        pass  # only comments
        sj_tRunJob_2()  # COMPONENT_OK tJavaFlex_2 -> tRunJob_2

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    # --- tRunJob tRunJob_2
    run_child_job('./infinity_policy_shadow_without_masterpolicy', context, dbutils, transmit_whole_context=True, params={'source_table_name': context.source_table_name}, die_on_error=True)

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row11 = fixed_flow([('source_table_name', 'string')], [('AXISBANK_Policy_Shadow',), ('BOB_Policy_Shadow',), ('FINCORP_Policy_Shadow',), ('HFFC_Policy_Shadow',), ('INDIANBANK_Policy_Shadow',), ('IOB_Policy_Shadow',), ('PSCB_Policy_Shadow',), ('SIB_Policy_Shadow',)] * int(1))
    # --- tFlowToIterate tFlowToIterate_1: the components after it run once per iteration
    for _it_tFlowToIterate_1, _row in enumerate(df_row11.collect(), 1):
        globalMap["tFlowToIterate_1_CURRENT_ITERATION"] = _it_tFlowToIterate_1
        globalMap["tFlowToIterate_1_NB_LINE"] = _it_tFlowToIterate_1
        row11 = _row.asDict()
        globalMap.update({'row11' + "." + _k: _v for _k, _v in _row.asDict().items()})
        # --- tJavaFlex tJavaFlex_1
        pass  # only comments
        print(jstr(row11['source_table_name']))
        context.source_table_name = jstr(row11['source_table_name'])
        pass  # only comments
        sj_tRunJob_1()  # COMPONENT_OK tJavaFlex_1 -> tRunJob_1
    sj_tFixedFlowInput_1()  # SUBJOB_OK tFixedFlowInput_2 -> tFixedFlowInput_1


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tFixedFlowInput_2, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    if _failed:
        raise _failed[0]


run_job(main)
