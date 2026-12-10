# Databricks notebook source
# Translated from Talend job mv_refresh 0.5 (mv_refresh/process/mv_refresh_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'mv_refresh'
CONTEXT_TYPES = {'schemaname': 'String',
 'viewname': 'String',
 'labelname': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbmainschema': 'String',
 'targetdbdatabase': 'String',
 'targetdbusername': 'String',
 'control_table': 'String',
 'starttime': 'Date',
 'toemail': 'String',
 'fromemail': 'String',
 'targetjavaurl': 'String',
 'error_logs_table': 'String',
 'ods_data_load_status_table': 'String',
 'source_table_name': 'String',
 'source_system': 'String'}
CONTEXT_DEFAULTS = {'schemaname': '"cur_preprod_claims"',
 'viewname': '"claims_cashless_mv"',
 'labelname': None,
 'targetdbserver': None,
 'targetdbport': None,
 'targetdbmainschema': None,
 'targetdbdatabase': None,
 'targetdbusername': None,
 'control_table': None,
 'starttime': None,
 'toemail': None,
 'fromemail': None,
 'targetjavaurl': None,
 'error_logs_table': None,
 'ods_data_load_status_table': None,
 'source_table_name': None,
 'source_system': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    try:
        # --- tPostgresqlRow tDBRow_2 (mv_refresh)
        # @@STUB:S1023988bf1@@ sql: postgres-only statement: REFRESH
        raise NotImplementedError("S1023988bf1: tPostgresqlRow tDBRow_2, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tFixedFlowInput_2()  # SUBJOB_ERROR tDBRow_2 -> tFixedFlowInput_2
        sj_tDie_3()  # COMPONENT_ERROR tDBRow_2 -> tDie_3
        raise
    sj_tJava_2()  # SUBJOB_OK tDBRow_2 -> tJava_2
    sj_tFixedFlowInput_1()  # SUBJOB_OK tDBRow_2 -> tFixedFlowInput_1

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    foo = 'bar'
    print(jstr(jconcat(jconcat(jconcat('mv refresh done:', context.schemaname), '.'), context.viewname)))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row1 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp')], [(context.labelname, pid, rootPid, fatherPid, jconcat(jconcat(context.schemaname, '.'), context.viewname), 'failed', context.starttime, TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (control)
    # @@STUB:Nf0c5efac74@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("Nf0c5efac74: tPostgresqlOutput tDBOutput_2, see todo.json")

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp')], [(context.labelname, pid, rootPid, fatherPid, jconcat(jconcat(context.schemaname, '.'), context.viewname), 'success', context.starttime, TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (control)
    # @@STUB:N476b9925f2@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("N476b9925f2: tPostgresqlOutput tDBOutput_1, see todo.json")

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_1()  # COMPONENT_OK tPrejob_1 -> tJava_1

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    sj_tDBConnection_3()  # COMPONENT_OK tJava_1 -> tDBConnection_3
    sj_tJava_5()  # SUBJOB_OK tJava_1 -> tJava_5

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_3 -> tJava_4
        raise

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    try:
        # --- tJava tJava_4
        globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tSendMail_2()  # COMPONENT_ERROR tJava_4 -> tSendMail_2
        raise

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBRow_2()  # COMPONENT_OK tJava_3 -> tDBRow_2

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # COMPONENT_OK tPostjob_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row2 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp')], [(context.labelname, pid, rootPid, fatherPid, jconcat(jconcat(context.schemaname, '.'), context.viewname), 'running', context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (control)
    # @@STUB:N2471420a4f@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("N2471420a4f: tPostgresqlOutput tDBOutput_3, see todo.json")

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_3
    sj_tJava_3()  # SUBJOB_OK tJava_5 -> tJava_3

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('the end is near', 4)

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row3.alias('row3')
    df_out10 = _m.select(
    F.col("row3.moment").alias('moment'),
    F.col("row3.pid").alias('pid'),
    F.col("row3.root_pid").alias('root_pid'),
    F.col("row3.father_pid").alias('father_pid'),
    F.col("row3.project").alias('project'),
    F.col("row3.job").alias('job'),
    F.col("row3.context").alias('context'),
    F.col("row3.priority").alias('priority'),
    F.col("row3.type").alias('type'),
    F.col("row3.origin").alias('origin'),
    F.col("row3.message").alias('message'),
    F.col("row3.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row3.moment").alias('moment'),
    F.col("row3.job").alias('job_name'),
    F.col("row3.message").alias('message'),
    F.col("row3.root_pid").alias('root_pid')
)
    df_out = _m.select(
    F.lit(jobName).alias('job_name'),
    F.lit(context.source_table_name).alias('table_name'),
    F.lit('failed').alias('status'),
    F.lit(context.starttime).alias('created_date'),
    getCurrentDate().alias('modified_date'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(pid).alias('pid'),
    F.lit(fatherPid).alias('father_pid')
)
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_4
    # @@STUB:Na233632acf@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("Na233632acf: tPostgresqlOutput tDBOutput_4, see todo.json")
    # --- tPostgresqlOutput tDBOutput_5
    # @@STUB:Ne24ed47f80@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("Ne24ed47f80: tPostgresqlOutput tDBOutput_5, see todo.json")
    # --- tPostgresqlOutput tDBOutput_6
    # @@STUB:N87d4bf423f@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("N87d4bf423f: tPostgresqlOutput tDBOutput_6, see todo.json")
    # --- tJavaRow tJavaRow_1
    row3 = single_row(df_row3)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row3['message']
        job_name = row3['job']
        error_time = row3['moment']
        root_pid = row3['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_1
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDie_4():
    """Talend subjob starting at tDie_4."""
    globalMap["__current_component"] = 'tDie_4'
    # --- tDie tDie_4
    tDie('the end is near', 4)

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_1()  # COMPONENT_OK tSendMail_2 -> tDie_1

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('the end is near', 4)


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
    except Exception as _exc:
        sj_tLogCatcher_1(_exc)
        raise
    finally:
        sj_tPostjob_1()


run_job(main)
