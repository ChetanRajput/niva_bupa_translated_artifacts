# Databricks notebook source
# Translated from Talend job beacon_opex_upgrade_dependancy_status_check 0.1 (beacon_opex_upgrade_dependancy_status_check/process/beacon_opex_upgrade_dependancy_status_check_0.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'beacon_opex_upgrade_dependancy_status_check'
CONTEXT_TYPES = {'cn1': 'Integer',
 'cn2': 'Integer',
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
CONTEXT_DEFAULTS = {'cn1': None,
 'cn2': None,
 'config_file_path': '"/home/nivanewbi/context_dependencies_check_beacon_opex_upgrade_job.csv"',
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
    while (i <= 20):
        _it_tLoop_1 += 1
        globalMap["tLoop_1_CURRENT_ITERATION"] = _it_tLoop_1
        globalMap["tLoop_1_CURRENT_VALUE"] = i
        # --- tPostgresqlInput tDBInput_3 (log_db.control)
        # schema log_db resolved at translation time from context.targetdblogschema
        df_row4 = by_position(read_sql(f"""
SELECT
  COUNT(DISTINCT job_name) AS cn1
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  job_name IN (
    'NIVA_BEACON_GL_JE_LINES_STAGING',
    'NIVA_BEACON_GL_JE_HEADERS_STAGING',
    'NIVA_BEACON_GL_JE_SOURCES_TL_STAGING',
    'NIVA_BEACON_GL_JE_CATEGORIES_TL_STAGING',
    'NIVA_BEACON_GL_JE_BATCHES_STAGING',
    'NIVA_BEACON_GL_CODE_COMBINATION_STAGING',
    'NIVA_BEACON_AP_INVOICES_ALL_STAGING',
    'NIVA_BEACON_AP_SUPPLIERS_STAGING'
  )
  AND status = 'success'
  AND CAST(created_date AS DATE) = CURRENT_DATE
  AND CAST(modified_date AS DATE) = CURRENT_DATE
"""), ['cn1'])
        df_row4 = talend_schema(df_row4, [('cn1', 'Integer')])
        # --- tJavaRow tJavaRow_2
        _rows_out = []
        for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
            input_row = row4 = _r.asDict()
            output_row = {}
            context.cn1 = input_row['cn1']
            _rows_out.append(tuple(output_row.get(c) for c in ['cn1', 'cn2']))
        if (context.cn1 < 8):  # RunIf tJavaRow_2 -> tJava_3
            sj_tJava_3()
        if (context.cn1 == 8):  # RunIf tJavaRow_2 -> tJava_4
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
    print(jstr(jconcat('beacon_jobs_count: ', context.cn1)))
    print(jstr(''))
    print(jstr(jconcat(jconcat('dependent table NIVA_BEACON_GL_JE_LINES_STAGING,NIVA_BEACON_GL_JE_HEADERS_STAGING,NIVA_BEACON_GL_JE_SOURCES_TL_STAGING,\r\n', 'NIVA_BEACON_GL_JE_CATEGORIES_TL_STAGING,NIVA_BEACON_GL_JE_BATCHES_STAGING,NIVA_BEACON_GL_CODE_COMBINATION_STAGING,\r\n'), 'NIVA_BEACON_AP_INVOICES_ALL_STAGING,NIVA_BEACON_AP_SUPPLIERS_STAGING not yet completed')))
    print(jstr(''))
    print(jstr('manual error to stop the execution_plan'))
    print(jstr(''))
    print(jstr('================================'))
    sj_tSleep_1()  # COMPONENT_OK tJava_3 -> tSleep_1

def sj_tSleep_1():
    """Talend subjob starting at tSleep_1."""
    globalMap["__current_component"] = 'tSleep_1'
    # --- tSleep tSleep_1
    import time
    time.sleep(int(900))

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    print(jstr(''))
    print(jstr('================================'))
    print(jstr(''))
    print(jstr(jconcat(jconcat('dependent table NIVA_BEACON_GL_JE_LINES_STAGING,NIVA_BEACON_GL_JE_HEADERS_STAGING,NIVA_BEACON_GL_JE_SOURCES_TL_STAGING,\r\n', 'NIVA_BEACON_GL_JE_CATEGORIES_TL_STAGING,NIVA_BEACON_GL_JE_BATCHES_STAGING,NIVA_BEACON_GL_CODE_COMBINATION_STAGING,\r\n'), 'NIVA_BEACON_AP_INVOICES_ALL_STAGING,NIVA_BEACON_AP_SUPPLIERS_STAGING has been completed')))
    print(jstr(''))
    print(jstr('The execution_plan is started'))
    print(jstr(''))
    print(jstr('================================'))
    job_exit(0)

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('dependent table agent_master not yet completed so manually failed the job', 4)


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
