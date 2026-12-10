# Databricks notebook source
# Translated from Talend job qlik_api_call 0.3 (OHI JOBS/qlik_api_call/process/qlik_api_call_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'qlik_api_call'
CONTEXT_TYPES = {'sub_url': 'String',
 'x_qlik': 'String',
 'authorization': 'String',
 'toemail': 'String',
 'fromemail': 'String',
 'starttime': 'Date',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'label_name': 'String',
 'control_table': 'String',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'sub_url': '"dabf8b86-cf6a-42b5-bf11-476df2d00aef"',
 'x_qlik': '"0123456789ABCDEF"',
 'authorization': '"Bearer '
                  'eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.eyJVc2VySWQiOiJuaXZhbmV3YmkiLCJVc2VyRGlyZWN0b3J5IjoiTklWQUJVUEEifQ.H7Un0_nfO27URzG8_kVIe_9jw-CaE2-8XaLxXBsyinn46smL7wlGX7iVNVenJLhC-qS5_Q36EwOvo4JVDLJo1m3HXjXVhbOO6ZfevrpS7CqdJJ3lXG3qjp_YuU2PUgWesPyHyS8PqtJ-ZlCu2tl7O04REsxZqhPxNbAT-ZaC_lwl9coGP5ooxw_HFP9f7RQsaaV_0KDqTqor9WMp0s1PChhtQJt74HPt0hUnlOw6734ton-5Ldlt573Jcbby7ZMD3_z9uTlLOQRtQcTaCmtdBRubh2fv1hpfH5wxt6htn7u9zuglvisAQukbg4BJbJOFYbxVR0ur3zk6lVTs_OoqbA"',
 'toemail': 'consultant.surajvishwakarma@nivabupa.com',
 'fromemail': 'talend-uat@nivabupa.com',
 'starttime': None,
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'label_name': None,
 'control_table': 'control_prod',
 'config_file_path': '"/home/nivanewbi/context_qlik_api_call.csv"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tREST_2():
    """Talend subjob starting at tREST_2."""
    globalMap["__current_component"] = 'tREST_2'
    try:
        # --- tREST tREST_2 (api_call)
        # @@STUB:N6c89c9c7ab@@ non_delta_source: tREST is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N6c89c9c7ab: tREST tREST_2, see todo.json")
        # --- tLogRow tLogRow_1
        # tLogRow tLogRow_1: nothing to do on Databricks (Delta, no connections)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tFixedFlowInput_2()  # SUBJOB_ERROR tREST_2 -> tFixedFlowInput_2
        raise
    sj_tSendMail_2()  # SUBJOB_OK tREST_2 -> tSendMail_2
    sj_tJava_2()  # SUBJOB_OK tREST_2 -> tJava_2

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row1 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.pid").alias('pid'),
    F.col("row1.root_pid").alias('root_pid'),
    F.col("row1.father_pid").alias('father_pid'),
    F.col("row1.project").alias('project'),
    F.col("row1.job").alias('job'),
    F.col("row1.context").alias('context'),
    F.col("row1.priority").alias('priority'),
    F.col("row1.type").alias('type'),
    F.col("row1.origin").alias('origin'),
    F.col("row1.message").alias('message'),
    F.col("row1.code").alias('code')
)
    # --- tJavaRow tJavaRow_1
    row1 = single_row(df_row1)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out1.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out1 = _r.asDict()
        output_row = {}
        column1value = row1['message']
        job_name = row1['job']
        error_time = row1['moment']
        root_pid = row1['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row3 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row3.collect():  # Talend sends one mail per incoming row
        row3 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', context.sub_url), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> qlik application refresh with above task id has not been triggred:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Success - task_id ', context.sub_url), ' '), message='<html>\r\n<body>\r\n<p> qlik application refresh with above task id has been triggred.</p>\r\n</body>\r\n</html>', smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    sj_tDBConnection_1()  # SUBJOB_OK tJava_1 -> tDBConnection_1

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_1()  # COMPONENT_OK tPrejob_1 -> tJava_1

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    # --- tPostgresqlConnection tDBConnection_1 (log_db)
    # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (log_db)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(context.label_name, pid, rootPid, fatherPid, context.sub_url, 'success', context.starttime, TalendDate.getCurrentDate(), None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row4 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(context.label_name, pid, rootPid, fatherPid, context.sub_url, 'failed', context.starttime, TalendDate.getCurrentDate(), None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row4.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    print(jstr(jconcat('API call trigerred task Id: ', context.sub_url)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_2 -> tFixedFlowInput_1


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
        sj_tREST_2()
    except Exception as _exc:
        sj_tLogCatcher_1(_exc)
        raise
    finally:
        sj_tPostjob_1()


run_job(main)
