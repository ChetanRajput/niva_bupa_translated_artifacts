# Databricks notebook source
# Translated from Talend job infinity_member_merge 0.4 (infinity_member_merge/process/infinity_member_merge_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'infinity_member_merge'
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
 'config_file_path': '"/home/nivanewbi/infinity_member.txt"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tRunJob_1()  # COMPONENT_OK tJava_1 -> tRunJob_1

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tRunJob_2()  # COMPONENT_OK tJava_2 -> tRunJob_2

def sj_tParallelize_1():
    """Talend subjob starting at tParallelize_1."""
    globalMap["__current_component"] = 'tParallelize_1'
    # --- tParallelize tParallelize_1
    # tParallelize tParallelize_1: nothing to do on Databricks (Delta, no connections)
    pass
    try:
        sj_tJava_9()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_9', _branch_exc)
    try:
        sj_tJava_1()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_1', _branch_exc)
    try:
        sj_tJava_2()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_2', _branch_exc)
    try:
        sj_tJava_5()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_5', _branch_exc)
    try:
        sj_tJava_6()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_6', _branch_exc)
    try:
        sj_tJava_7()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_7', _branch_exc)
    try:
        sj_tJava_8()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_8', _branch_exc)
    try:
        sj_tJava_4()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_4', _branch_exc)
    try:
        sj_tJava_3()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_3', _branch_exc)

def sj_tRunJob_1():
    """Talend subjob starting at tRunJob_1."""
    globalMap["__current_component"] = 'tRunJob_1'
    try:
        # --- tRunJob tRunJob_1
        run_child_job('./infinity_member_corporatesalary', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_1()  # COMPONENT_ERROR tRunJob_1 -> tDie_1
        raise

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    try:
        # --- tRunJob tRunJob_2
        run_child_job('./infinity_member_hsl', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_2()  # COMPONENT_ERROR tRunJob_2 -> tDie_2
        raise

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('corporatesalary is failed', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('HSL is failed', 4)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tRunJob_3()  # COMPONENT_OK tJava_3 -> tRunJob_3

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('Axis is failed', 4)

def sj_tRunJob_3():
    """Talend subjob starting at tRunJob_3."""
    globalMap["__current_component"] = 'tRunJob_3'
    try:
        # --- tRunJob tRunJob_3
        run_child_job('./infinity_member_axis', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tRunJob_3 -> tDie_3
        raise

def sj_tRunJob_4():
    """Talend subjob starting at tRunJob_4."""
    globalMap["__current_component"] = 'tRunJob_4'
    try:
        # --- tRunJob tRunJob_4
        run_child_job('./infinity_member_BFL', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_4()  # COMPONENT_ERROR tRunJob_4 -> tDie_4
        raise

def sj_tRunJob_5():
    """Talend subjob starting at tRunJob_5."""
    globalMap["__current_component"] = 'tRunJob_5'
    try:
        # --- tRunJob tRunJob_5
        run_child_job('./infinity_member_BOB', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_5()  # COMPONENT_ERROR tRunJob_5 -> tDie_5
        raise

def sj_tRunJob_12():
    """Talend subjob starting at tRunJob_12."""
    globalMap["__current_component"] = 'tRunJob_12'
    try:
        # --- tRunJob tRunJob_12
        run_child_job('./infinity_member_IDBI', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_7()  # COMPONENT_ERROR tRunJob_12 -> tDie_7
        raise

def sj_tRunJob_14():
    """Talend subjob starting at tRunJob_14."""
    globalMap["__current_component"] = 'tRunJob_14'
    try:
        # --- tRunJob tRunJob_14
        run_child_job('./infinity_member_INDIANBANK', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_8()  # COMPONENT_ERROR tRunJob_14 -> tDie_8
        raise

def sj_tRunJob_27():
    """Talend subjob starting at tRunJob_27."""
    globalMap["__current_component"] = 'tRunJob_27'
    try:
        # --- tRunJob tRunJob_27
        run_child_job('./infinity_member_MOBIKWIK', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_6()  # COMPONENT_ERROR tRunJob_27 -> tDie_6
        raise

def sj_tDie_4():
    """Talend subjob starting at tDie_4."""
    globalMap["__current_component"] = 'tDie_4'
    # --- tDie tDie_4
    tDie('BFL is failed', 4)

def sj_tDie_5():
    """Talend subjob starting at tDie_5."""
    globalMap["__current_component"] = 'tDie_5'
    # --- tDie tDie_5
    tDie('BOB is failed', 4)

def sj_tDie_6():
    """Talend subjob starting at tDie_6."""
    globalMap["__current_component"] = 'tDie_6'
    # --- tDie tDie_6
    tDie('MOBIKWIK is failed', 4)

def sj_tDie_7():
    """Talend subjob starting at tDie_7."""
    globalMap["__current_component"] = 'tDie_7'
    # --- tDie tDie_7
    tDie('IDBI is failed', 4)

def sj_tDie_8():
    """Talend subjob starting at tDie_8."""
    globalMap["__current_component"] = 'tDie_8'
    # --- tDie tDie_8
    tDie('INDIANBANK is failed', 4)

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tRunJob_4()  # COMPONENT_OK tJava_4 -> tRunJob_4

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tRunJob_5()  # COMPONENT_OK tJava_5 -> tRunJob_5

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tRunJob_27()  # COMPONENT_OK tJava_6 -> tRunJob_27

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tRunJob_12()  # COMPONENT_OK tJava_7 -> tRunJob_12

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tRunJob_14()  # COMPONENT_OK tJava_8 -> tRunJob_14

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tRunJob_6()  # COMPONENT_OK tJava_9 -> tRunJob_6

def sj_tDie_9():
    """Talend subjob starting at tDie_9."""
    globalMap["__current_component"] = 'tDie_9'
    # --- tDie tDie_9
    tDie('IOB is failed', 4)

def sj_tRunJob_6():
    """Talend subjob starting at tRunJob_6."""
    globalMap["__current_component"] = 'tRunJob_6'
    try:
        # --- tRunJob tRunJob_6
        run_child_job('./infinity_member_IOB', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_9()  # COMPONENT_ERROR tRunJob_6 -> tDie_9
        raise


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tParallelize_1, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    if _failed:
        raise _failed[0]


run_job(main)
