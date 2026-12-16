# Databricks notebook source
# Translated from Talend job infinity_member_merge2 0.2 (infinity_member_merge2/process/infinity_member_merge2_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'infinity_member_merge2'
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
    sj_tRunJob_29()  # COMPONENT_OK tJava_1 -> tRunJob_29

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tRunJob_32()  # COMPONENT_OK tJava_2 -> tRunJob_32

def sj_tParallelize_1():
    """Talend subjob starting at tParallelize_1."""
    globalMap["__current_component"] = 'tParallelize_1'
    # --- tParallelize tParallelize_1
    # tParallelize tParallelize_1: nothing to do on Databricks (Delta, no connections)
    pass
    try:
        sj_tJava_3()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_3', _branch_exc)
    try:
        sj_tJava_1()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_1', _branch_exc)
    try:
        sj_tJava_2()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_2', _branch_exc)
    try:
        sj_tJava_4()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_4', _branch_exc)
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
        sj_tJava_9()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_9', _branch_exc)
    try:
        sj_tJava_10()  # tParallelize branch (Talend: own thread; sequential here)
    except Exception as _branch_exc:
        parallel_branch_failed('tJava_10', _branch_exc)

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('PSCB is failed', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('SIB is failed', 4)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tRunJob_33()  # COMPONENT_OK tJava_3 -> tRunJob_33

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('Turtlmement is failed', 4)

def sj_tRunJob_6():
    """Talend subjob starting at tRunJob_6."""
    globalMap["__current_component"] = 'tRunJob_6'
    try:
        # --- tRunJob tRunJob_6
        run_child_job('./infinity_member_FED', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_4()  # COMPONENT_ERROR tRunJob_6 -> tDie_4
        raise

def sj_tRunJob_8():
    """Talend subjob starting at tRunJob_8."""
    globalMap["__current_component"] = 'tRunJob_8'
    try:
        # --- tRunJob tRunJob_8
        run_child_job('./infinity_member_FEDFINA', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_5()  # COMPONENT_ERROR tRunJob_8 -> tDie_5
        raise

def sj_tRunJob_11():
    """Talend subjob starting at tRunJob_11."""
    globalMap["__current_component"] = 'tRunJob_11'
    try:
        # --- tRunJob tRunJob_11
        run_child_job('./infinity_member_FINCORP', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_6()  # COMPONENT_ERROR tRunJob_11 -> tDie_6
        raise

def sj_tRunJob_17():
    """Talend subjob starting at tRunJob_17."""
    globalMap["__current_component"] = 'tRunJob_17'
    try:
        # --- tRunJob tRunJob_17
        run_child_job('./infinity_member_KVB', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_7()  # COMPONENT_ERROR tRunJob_17 -> tDie_7
        raise

def sj_tRunJob_21():
    """Talend subjob starting at tRunJob_21."""
    globalMap["__current_component"] = 'tRunJob_21'
    try:
        # --- tRunJob tRunJob_21
        run_child_job('./infinity_member_LMS', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_8()  # COMPONENT_ERROR tRunJob_21 -> tDie_8
        raise

def sj_tRunJob_26():
    """Talend subjob starting at tRunJob_26."""
    globalMap["__current_component"] = 'tRunJob_26'
    try:
        # --- tRunJob tRunJob_26
        run_child_job('./infinity_member_MANNAPURAM', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_9()  # COMPONENT_ERROR tRunJob_26 -> tDie_9
        raise

def sj_tRunJob_29():
    """Talend subjob starting at tRunJob_29."""
    globalMap["__current_component"] = 'tRunJob_29'
    try:
        # --- tRunJob tRunJob_29
        run_child_job('./infinity_member_PSCB', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_1()  # COMPONENT_ERROR tRunJob_29 -> tDie_1
        raise

def sj_tRunJob_32():
    """Talend subjob starting at tRunJob_32."""
    globalMap["__current_component"] = 'tRunJob_32'
    try:
        # --- tRunJob tRunJob_32
        run_child_job('./infinity_member_SIB', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_2()  # COMPONENT_ERROR tRunJob_32 -> tDie_2
        raise

def sj_tRunJob_33():
    """Talend subjob starting at tRunJob_33."""
    globalMap["__current_component"] = 'tRunJob_33'
    try:
        # --- tRunJob tRunJob_33
        run_child_job('./infinity_member_TURTLEMINT', context, dbutils, transmit_whole_context=True, params={'config_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tRunJob_33 -> tDie_3
        raise

def sj_tDie_4():
    """Talend subjob starting at tDie_4."""
    globalMap["__current_component"] = 'tDie_4'
    # --- tDie tDie_4
    tDie('FED is failed', 4)

def sj_tDie_5():
    """Talend subjob starting at tDie_5."""
    globalMap["__current_component"] = 'tDie_5'
    # --- tDie tDie_5
    tDie('FEDFINA is failed', 4)

def sj_tDie_6():
    """Talend subjob starting at tDie_6."""
    globalMap["__current_component"] = 'tDie_6'
    # --- tDie tDie_6
    tDie('FINCORP is failed', 4)

def sj_tDie_7():
    """Talend subjob starting at tDie_7."""
    globalMap["__current_component"] = 'tDie_7'
    # --- tDie tDie_7
    tDie('KVB is failed', 4)

def sj_tDie_8():
    """Talend subjob starting at tDie_8."""
    globalMap["__current_component"] = 'tDie_8'
    # --- tDie tDie_8
    tDie('LMS is failed', 4)

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tRunJob_6()  # COMPONENT_OK tJava_4 -> tRunJob_6

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tRunJob_8()  # COMPONENT_OK tJava_5 -> tRunJob_8

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tRunJob_11()  # COMPONENT_OK tJava_6 -> tRunJob_11

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tRunJob_17()  # COMPONENT_OK tJava_7 -> tRunJob_17

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tRunJob_21()  # COMPONENT_OK tJava_8 -> tRunJob_21

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tRunJob_26()  # COMPONENT_OK tJava_9 -> tRunJob_26

def sj_tDie_9():
    """Talend subjob starting at tDie_9."""
    globalMap["__current_component"] = 'tDie_9'
    # --- tDie tDie_9
    tDie('MANNAPURAM is failed', 4)

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tRunJob_1()  # COMPONENT_OK tJava_10 -> tRunJob_1

def sj_tRunJob_1():
    """Talend subjob starting at tRunJob_1."""
    globalMap["__current_component"] = 'tRunJob_1'
    try:
        # --- tRunJob tRunJob_1 (infinity_member_PNB)
        run_child_job('./infinity_member_PNB', context, dbutils, transmit_whole_context=True, params={'context_file_path': context.config_file_path}, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_10()  # SUBJOB_ERROR tRunJob_1 -> tDie_10
        raise

def sj_tDie_10():
    """Talend subjob starting at tDie_10."""
    globalMap["__current_component"] = 'tDie_10'
    # --- tDie tDie_10
    tDie('the end is near', 4)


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
