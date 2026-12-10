# Databricks notebook source
# Translated from Talend job claims_preauth 1.5 (claims_preauth/process/claims_preauth_1.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_preauth'
CONTEXT_TYPES = {'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'config_file_path': '"/home/nivanewbi/context_claims_preauth.csv"'}  # non-secret values from the Talend context file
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
    run_child_job('./claims_preauth_maximus', context, dbutils, transmit_whole_context=True, params={'context_file_path': context.config_file_path}, die_on_error=False)

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tRunJob_2()  # COMPONENT_OK tJava_2 -> tRunJob_2

def sj_tRunJob_2():
    """Talend subjob starting at tRunJob_2."""
    globalMap["__current_component"] = 'tRunJob_2'
    # --- tRunJob tRunJob_2
    run_child_job('./claims_preauth_phoenix', context, dbutils, transmit_whole_context=True, params={'context_file_path': context.config_file_path}, die_on_error=False)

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
    _failed = []
    for _sj in (sj_tJava_3, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    if _failed:
        raise _failed[0]


run_job(main)
