# Databricks notebook source
# Translated from Talend job ohi_policy_dependancy_status_check 0.3 (OHI JOBS/ohi_policy_dependancy_status_check/process/ohi_policy_dependancy_status_check_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ohi_policy_dependancy_status_check'
CONTEXT_TYPES = {'can_start_next_plan': 'Integer',
 'config_file_path': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'control_table': 'String',
 'loop_continue': 'Boolean',
 'iteration': 'Integer'}
CONTEXT_DEFAULTS = {'can_start_next_plan': None,
 'config_file_path': '"/home/nivanewbi/context_dependencies_stg_check_job.csv"',
 'targetdbserver': '172.23.119.185',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'control_table': 'control',
 'loop_continue': None,
 'iteration': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_1()  # COMPONENT_OK tPrejob_1 -> tDBConnection_1

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    # --- tPostgresqlConnection tDBConnection_1 (log_db)
    # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (log_db)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tLoop_1():
    """Talend subjob starting at tLoop_1."""
    globalMap["__current_component"] = 'tLoop_1'
    # --- tLoop tLoop_1: the components after it run once per iteration
    i = 0
    _it_tLoop_1 = 0
    while (i <= 1):
        _it_tLoop_1 += 1
        globalMap["tLoop_1_CURRENT_ITERATION"] = _it_tLoop_1
        globalMap["tLoop_1_CURRENT_VALUE"] = i
        # --- tPostgresqlInput tDBInput_3 (log_db.ohi_orchestrator)
        df_row4 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(*) FILTER(WHERE
      priority = 1
      AND CAST(last_load_date AS DATE) = CURRENT_DATE
      AND t_schema_name = 'OHI_POLICY'
      AND (
        remark LIKE 'SUCCESS%'
        OR remark = 'SKIPPED - no data available'
        OR remark = 'SKIPPED - no changed parent records for child'
      )) = COUNT(*) FILTER(WHERE
      priority = 1 AND t_schema_name = 'OHI_POLICY')
    AND COUNT(*) FILTER(WHERE
      priority = 1 AND t_schema_name = 'OHI_POLICY') > 0
    THEN 1
    ELSE 0
  END AS can_start_next_plan
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_orchestrator
"""), ['can_start_next_plan'])
        df_row4 = talend_schema(df_row4, [('can_start_next_plan', 'Integer')])
        # --- tJavaRow tJavaRow_2
        _rows_out = []
        for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
            input_row = row4 = _r.asDict()
            output_row = {}
            context.can_start_next_plan = input_row['can_start_next_plan']
            _rows_out.append(tuple(output_row.get(c) for c in ['cn1', 'cn2']))
        if (context.can_start_next_plan < 1):  # RunIf tJavaRow_2 -> tJava_3
            sj_tJava_3()
        if (context.can_start_next_plan == 1):  # RunIf tJavaRow_2 -> tJava_4
            sj_tJava_4()
        i += 1
    sj_tDie_1()  # SUBJOB_OK tLoop_1 -> tDie_1

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    print(jstr('================================'))
    print(jstr(''))
    print(jstr(jconcat('Current Iteration: ', globalMap.get('tLoop_1_CURRENT_ITERATION'))))
    print(jstr(''))
    print(jstr(jconcat('Current Datetime: ', TalendDate.formatDate('yyyy-MM-dd HH:mm:ss', TalendDate.getCurrentDate()))))
    print(jstr(''))
    print(jstr('OHI Policy P1 table processing is incomplete or has encountered failures'))
    print(jstr(''))
    print(jstr('Process is waiting for the next iteration: '))
    print(jstr(''))
    print(jstr('================================'))
    sj_tDie_2()  # COMPONENT_OK tJava_3 -> tDie_2

def sj_tSleep_1():
    """Talend subjob starting at tSleep_1."""
    globalMap["__current_component"] = 'tSleep_1'
    # --- tSleep tSleep_1
    # tSleep tSleep_1 is deactivated in Talend
    pass

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    print(jstr(''))
    print(jstr('================================'))
    print(jstr(''))
    print(jstr('OHI Policy P1 tables have been successfully completed.'))
    print(jstr(''))
    print(jstr('Proceeding to the next plan.'))
    print(jstr(''))
    print(jstr('================================'))
    job_exit(0)

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('OHI Policy P1 tables failed to complete after all configured iterations. The workflow has been terminated automatically.', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('OHI Policy P1 tables failed to complete after all configured iterations. The workflow has been terminated automatically.', 4)


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
        sj_tLoop_1()
    except Exception as _exc:
        raise
    finally:
        sj_tPostjob_1()


run_job(main)
