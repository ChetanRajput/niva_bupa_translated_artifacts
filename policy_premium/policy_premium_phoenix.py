# Databricks notebook source
# Translated from Talend job policy_premium_phoenix 1.4 (policy_premium/process/policy_premium_phoenix_1.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_premium_phoenix'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'sourcedbport': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'sourcedbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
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
 'dbclass': 'String',
 'dbusername': 'String',
 'javaurl': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'source_system2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema2': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'dbdriver': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String',
 'incremental_end_datetime': 'String',
 'environment': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'sourcedbport': '5432',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'sourcedbserver': '172.23.119.185',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_sales',
 'targetdblogschema': 'log_db',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbdatabase': 'postgres',
 'source_system': 'Maximus',
 'table_name': None,
 'load_from_date': '1900-01-01 00:00:00',
 'last_load_date': None,
 'source_table_name': None,
 'target_table_name': 'policy_premium',
 'context_file_path': None,
 'dbclass': None,
 'dbusername': None,
 'javaurl': None,
 'saltkey': None,
 'secretkey': None,
 'source_system2': 'Phoenix',
 'endtime': None,
 'sourcedbmainschema2': 'PHOENIX',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'dbdriver': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': None,
 'incremental_end_datetime': None,
 'environment': 'Prod',
 'hist_table_name': 'policy_premium_hist'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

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
    context.incrementalload = True
    globalMap['tDBOutput_14_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_7_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_10_NB_LINE_INSERTED'] = int('0')
    context.source_table_name = 'policy_member_premium'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_2 -> tDBInput_1
    sj_tJava_3()  # SUBJOB_OK tJava_2 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_3 -> tJava_9
        sj_tJava_9()
    if context.incrementalload:  # RunIf tJava_3 -> tJava_10
        sj_tJava_10()
    sj_tJava_4()  # SUBJOB_OK tJava_3 -> tJava_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_5 -> tDBInput_2
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_2
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row3.alias('row3')
    df_copyOfout1 = _m.select(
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
    F.lit(context.target_table_name).alias('table_name'),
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
    F.lit(context.source_system2).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_1
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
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
    # --- tSendMail tSendMail_2
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_8()  # COMPONENT_ERROR tDBConnection_1 -> tJava_8
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_8 -> tSendMail_1

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
/* select '2025-01-10 00:00:00' as last_load_date */
SELECT
  MIN(last_load_date) AS last_load_date
FROM (
  SELECT
    MAX(created_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
  UNION ALL
  SELECT
    MAX(last_load_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
) AS ab
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_12()  # COMPONENT_OK tJavaRow_2 -> tJava_12

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_14_NB_LINE_INSERTED')

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_8()  # COMPONENT_OK tJava_10 -> tDBInput_8
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_10 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_UPDATED'))

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_7_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (stg_tb_fl)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(last_upd_date) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  source_application = 'Phoenix'
  AND NOT transaction_type IN ('CN', 'DN', 'EMI', 'FLEXI')
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_2 -> tDBRow_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_2 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_11 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_12 -> tFixedFlowInput_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBInput_3()  # SUBJOB_OK tDBConnection_3 -> tDBInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row20 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
    df_row20 = talend_schema(df_row20, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_4 (max_rejection_id)
    _rows_out = []
    for _r in df_row20.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row20 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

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
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_out1 = by_position(read_sql(f"""
SELECT
  a.transaction_id AS transaction_id,
  a.policy_no AS policy_no,
  a.transaction_type AS transaction_type,
  a.transaction_date AS transaction_date,
  a.transaction_reporting_date AS transaction_reporting_date,
  a.cont_no AS cont_no,
  a.cont_yymm AS cont_yymm,
  SUM(a.nop) AS nop,
  SUM(a.policy_nol) AS policy_nol,
  SUM(a.policy_gwp) AS net_premium,
  SUM(a.gross_premium) AS gross_premium,
  MIN(a.upd_date_src) AS last_upd_date,
  MIN(a.create_date_src) AS create_date_src,
  MIN(a.replicationdatetime) AS replicationdatetime,
  a.adj_code,
  a.transaction_desc,
  a.business_model,
  SUM(a.nof) AS nof,
  a.batch_run_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}` AS a
WHERE
  source_application = 'Phoenix'
  AND COALESCE(UPPER(a.transaction_status), 'F') = 'F'
  AND COALESCE(deletion_status, 'N') = 'N'
GROUP BY
  a.transaction_id,
  a.policy_no,
  a.transaction_type,
  a.transaction_date,
  a.transaction_reporting_date,
  a.cont_no,
  a.cont_yymm,
  a.adj_code,
  a.transaction_desc,
  a.business_model,
  a.batch_run_date
"""), ['transaction_id', 'policy_no', 'transaction_type', 'transaction_date', 'transaction_reporting_date', 'cont_no', 'cont_yymm', 'nop', 'policy_nol', 'net_premium', 'gross_premium', 'last_upd_date', 'create_date_src', 'replicationdatetime', 'adj_code', 'transaction_desc', 'business_model', 'nof', 'batch_run_date'])
    df_out1 = talend_schema(df_out1, [('transaction_id', 'String'), ('policy_no', 'String'), ('transaction_type', 'String'), ('transaction_date', 'Date'), ('transaction_reporting_date', 'Date'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('nop', 'BigDecimal'), ('policy_nol', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal'), ('last_upd_date', 'Date'), ('create_date_src', 'Date'), ('replicationdatetime', 'Date'), ('adj_code', 'String'), ('transaction_desc', 'String'), ('business_model', 'String'), ('nof', 'BigDecimal'), ('batch_run_date', 'Date')])
    globalMap["tDBInput_4_NB_LINE"] = df_out1.count()
    # --- tMap tMap_2
    _m = df_out1.alias('out1')
    _m = _m.withColumn("__var_transaction_id_flg", F.when(ISNULL(F.col("out1.transaction_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_no_flg", F.when(ISNULL(F.col("out1.policy_no")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_type_flg", F.when(ISNULL(F.col("out1.transaction_type")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_date_null_flg", F.when(ISNULL(F.col("out1.transaction_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_date_flg", isDate(F.col("out1.transaction_date").cast("string"), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_transaction_reporting_date_null_flg", F.when(ISNULL(F.col("out1.transaction_reporting_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_reporting_date_flg", isDate(F.col("out1.transaction_reporting_date").cast("string"), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_cont_no_flg", F.when(ISNULL(F.col("out1.cont_no")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_cont_yymm_flg", F.when(ISNULL(F.col("out1.cont_yymm")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_nop_flg", F.when(ISNULL(F.col("out1.nop")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_nol_flg", F.when(ISNULL(F.col("out1.policy_nol")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_net_premium_flg", F.when(ISNULL(F.col("out1.net_premium")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_adj_code_flg", F.when(ISNULL(F.col("out1.adj_code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_id_mess", F.when((F.col("__var_transaction_id_flg") == F.lit(False)), F.lit('transaction_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_policy_no_mess", F.when((F.col("__var_policy_no_flg") == F.lit(False)), F.lit('policy_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_type_mess", F.when((F.col("__var_transaction_type_flg") == F.lit(False)), F.lit('transaction_type')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_date_null_mess", F.when((F.col("__var_transaction_date_null_flg") == F.lit(False)), F.lit('transaction_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_date_mess", F.when((F.col("__var_transaction_date_flg") == F.lit(False)), F.lit('transaction_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_reporting_date_null_mess", F.when((F.col("__var_transaction_reporting_date_null_flg") == F.lit(False)), F.lit('transaction_reporting_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_reporting_date_mess", F.when((F.col("__var_transaction_reporting_date_flg") == F.lit(False)), F.lit('transaction_reporting_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_cont_no_mess", F.when((F.col("__var_cont_no_flg") == F.lit(False)), F.lit('cont_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_cont_yymm_mess", F.when((F.col("__var_cont_yymm_flg") == F.lit(False)), F.lit('cont_yymm')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_nop_mess", F.when((F.col("__var_nop_flg") == F.lit(False)), F.lit('nop')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_policy_nol_mess", F.when((F.col("__var_policy_nol_flg") == F.lit(False)), F.lit('policy_nol')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_net_premium_mess", F.when((F.col("__var_net_premium_flg") == F.lit(False)), F.lit('net_premium')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_adj_code_mess", F.when((F.col("__var_adj_code_flg") == F.lit(False)), F.lit('adj_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((((((((((F.col("__var_transaction_id_flg") == F.lit(True)) & (F.col("__var_policy_no_flg") == F.lit(True))) & (F.col("__var_transaction_type_flg") == F.lit(True))) & (F.col("__var_transaction_date_null_flg") == F.lit(True))) & (F.col("__var_transaction_date_flg") == F.lit(True))) & (F.col("__var_transaction_reporting_date_flg") == F.lit(True))) & (F.col("__var_transaction_reporting_date_null_flg") == F.lit(True))) & (F.col("__var_cont_no_flg") == F.lit(True))) & (F.col("__var_cont_yymm_flg") == F.lit(True))) & (F.col("__var_nop_flg") == F.lit(True))) & (F.col("__var_policy_nol_flg") == F.lit(True))) & (F.col("__var_net_premium_flg") == F.lit(True))) & (F.col("__var_adj_code_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_transaction_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_id_mess"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_policy_no_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_policy_no_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_adj_code_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_adj_code_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_transaction_type_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_type_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_transaction_date_null_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_date_null_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_transaction_date_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_date_mess"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_transaction_reporting_date_null_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_reporting_date_null_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_transaction_reporting_date_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_reporting_date_mess"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_cont_no_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_cont_no_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_cont_yymm_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_cont_yymm_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_nop_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_nop_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_policy_nol_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_policy_nol_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_net_premium_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_net_premium_mess"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_transaction_id_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_transaction_id_mess")), F.when((F.col("__var_policy_no_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_policy_no_mess")))), F.when((F.col("__var_adj_code_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_adj_code_mess")))), F.when((F.col("__var_transaction_type_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_type_mess")))), F.when((F.col("__var_transaction_date_null_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_date_null_mess")))), F.when((F.col("__var_transaction_date_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_date_mess")))), F.when((F.col("__var_transaction_reporting_date_null_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_reporting_date_null_mess")))), F.when((F.col("__var_transaction_reporting_date_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_reporting_date_mess")))), F.when((F.col("__var_cont_no_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_cont_no_mess")))), F.when((F.col("__var_cont_yymm_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_cont_yymm_mess")))), F.when((F.col("__var_nop_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_nop_mess")))), F.when((F.col("__var_policy_nol_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_policy_nol_mess")))), F.when((F.col("__var_net_premium_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_net_premium_mess")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_main_flow = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(context.source_system2).alias('source_application'),
    F.col("out1.transaction_id").alias('transaction_id'),
    F.col("out1.policy_no").alias('policy_no'),
    F.col("out1.transaction_type").alias('transaction_type'),
    F.col("out1.transaction_date").alias('transaction_date'),
    F.col("out1.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("out1.cont_no").alias('cont_no'),
    F.col("out1.cont_yymm").alias('cont_yymm'),
    F.col("out1.nop").alias('nop'),
    F.col("out1.policy_nol").alias('policy_nol'),
    F.col("out1.net_premium").alias('net_premium'),
    F.col("out1.gross_premium").alias('gross_premium'),
    F.col("out1.last_upd_date").alias('last_upd_date'),
    F.col("out1.adj_code").alias('adj_code'),
    F.col("out1.transaction_desc").alias('transaction_desc'),
    F.col("out1.create_date_src").alias('create_date_src'),
    F.col("out1.business_model").alias('business_model'),
    F.col("out1.replicationdatetime").alias('replicationdatetime'),
    F.col("out1.nof").alias('nof'),
    F.col("out1.batch_run_date").alias('batch_run_date')
)
    df_mandatory_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.when((F.col("out1.transaction_id").isNull() | F.coalesce(F.col("out1.transaction_id") == F.lit(''), F.lit(False))), F.lit('0')).otherwise(F.col("out1.transaction_id")).alias('transaction_id'),
    F.col("out1.policy_no").alias('policy_no'),
    F.col("out1.adj_code").alias('adj_code')
)
    df_invalid_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.when((F.col("out1.transaction_id").isNull() | F.coalesce(F.col("out1.transaction_id") == F.lit(''), F.lit(False))), F.lit('0')).otherwise(F.col("out1.transaction_id")).alias('transaction_id'),
    F.col("out1.policy_no").alias('policy_no'),
    F.col("out1.transaction_date").alias('transaction_date'),
    F.col("out1.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("out1.adj_code").alias('adj_code')
)
    # --- tPostgresqlOutput tDBOutput_14 (policy_premium)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("source_application").alias("source_application"), F.col("transaction_id").alias("transaction_id"), F.col("policy_no").alias("policy_no"), F.col("transaction_type").alias("transaction_type"), F.col("transaction_date").alias("transaction_date"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("nop").alias("nop"), F.col("policy_nol").alias("policy_nol"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("last_upd_date").alias("last_upd_date"), F.col("adj_code").alias("adj_code"), F.col("transaction_desc").alias("transaction_desc"), F.col("create_date_src").alias("create_date_src"), F.col("business_model").alias("business_model"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("nof").alias("nof"), F.col("batch_run_date").alias("batch_run_date")), _t, 'INSERT', keys=['transaction_id', 'policy_no', 'adj_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row8 = write_json_field(df_mandatory_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('transaction_id', 'transaction_id', True), ('policy_no', 'policy_no', False), ('adj_code', 'adj_code', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('transaction_id', 'transaction_id'), ('policy_no', 'policy_no'), ('adj_code', 'adj_code')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'transaction_id', 'policy_no', 'adj_code'])
    # --- tMap tMap_3
    _m = df_row8.alias('row8')
    df_mandatory_rejected_record = _m.select(
    F.col("row8.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row8.source_field").alias('source_field'),
    F.col("row8.root").alias('rejected_record'),
    F.col("row8.rejection_reason").alias('rejection_reason'),
    F.lit('policy_premium_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_8 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_mandatory_rejected_record.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2 (invalid_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row11 = write_json_field(df_invalid_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('transaction_id', 'transaction_id', True), ('policy_no', 'policy_no', False), ('transaction_date', 'transaction_date', False), ('transaction_reporting_date', 'transaction_reporting_date', False), ('adj_code', 'adj_code', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('transaction_id', 'transaction_id'), ('policy_no', 'policy_no'), ('adj_code', 'adj_code')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'transaction_id', 'policy_no', 'adj_code'])
    # --- tMap tMap_4
    _m = df_row11.alias('row11')
    df_invalid_rejected_record = _m.select(
    F.col("row11.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row11.source_field").alias('source_field'),
    F.col("row11.root").alias('rejected_record'),
    F.col("row11.rejection_reason").alias('rejection_reason'),
    F.lit('policy_premium_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_invalid_rejected_record.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tJava_13()  # SUBJOB_OK tDBInput_4 -> tJava_13

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_9_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_INSERTED')) > 0):  # RunIf tJava_13 -> tDBInput_6
        sj_tDBInput_6()

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row14 = by_position(read_sql(f"""
SELECT
  ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '') AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row14 = talend_schema(df_row14, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row14.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row14 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_9_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_6 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Data Load Notification - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_4_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_14_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_7 (bf_txn_dtl)
    df_row2 = by_position(read_sql(f"""
SELECT
  `DOC_NO`,
  `GL_NEW_COLLECT`
FROM (
  SELECT
    c.`DOC_NO` AS `DOC_NO`,
    cc.`GL_NEW_COLLECT` AS `GL_NEW_COLLECT`,
    ROW_NUMBER() OVER (
      PARTITION BY c.`DOC_NO`
      ORDER BY c.`DOC_NO` NULLS LAST, (
        cc.`GL_NEW_COLLECT` IS NULL
      ) NULLS LAST, c.`REPLICATIONDATETIME` DESC, c.`TXN_TYPE_CODE` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BF_TXN_DTL AS c
  LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BF_TXN_TYPE_GL AS cc
    ON c.`TXN_TYPE_CODE` = cc.`TXN_TYPE_CODE`
) AS _t
WHERE
  _row_number = 1
"""), ['GL_CODE', 'DOC_NO'])
    df_row2 = talend_schema(df_row2, [('GL_CODE', 'String'), ('DOC_NO', 'String')])
    # --- tPostgresqlInput tDBInput_8 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_out1_1 = by_position(read_sql(f"""
WITH updated_keys AS (
  /* Step 1: Find which composite keys have ANY changes in the incremental window */
  SELECT DISTINCT
    transaction_id,
    policy_no,
    adj_code
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}`
  WHERE
    source_application = 'Phoenix'
    AND (
      upd_date_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR last_upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
)
SELECT
  a.transaction_id AS transaction_id,
  a.policy_no AS policy_no,
  a.transaction_type AS transaction_type,
  a.transaction_date AS transaction_date,
  a.transaction_reporting_date AS transaction_reporting_date,
  a.cont_no AS cont_no,
  a.cont_yymm AS cont_yymm,
  SUM(a.nop) AS nop,
  SUM(a.policy_nol) AS policy_nol,
  SUM(a.policy_gwp) AS net_premium,
  SUM(a.gross_premium) AS gross_premium,
  MIN(a.upd_date_src) AS upd_date_src,
  MIN(a.create_date_src) AS create_date_src,
  MIN(a.replicationdatetime) AS replicationdatetime,
  MIN(a.last_upd_date) AS last_upd_date,
  a.adj_code,
  a.transaction_desc,
  a.business_model,
  SUM(a.nof) AS nof,
  MIN(a.batch_run_date)
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}` AS a
WHERE
  a.source_application = 'Phoenix'
  AND COALESCE(UPPER(a.transaction_status), 'F') = 'F'
  AND COALESCE(a.deletion_status, 'N') = 'N'
  AND EXISTS(
    /* Step 2: Only process rows for composite keys that had changes */
    SELECT
      1
    FROM updated_keys AS uk
    WHERE
      uk.transaction_id = a.transaction_id
      AND uk.policy_no = a.policy_no
      AND uk.adj_code = a.adj_code
  )
GROUP BY
  a.transaction_id,
  a.policy_no,
  a.transaction_type,
  a.transaction_date,
  a.transaction_reporting_date,
  a.cont_no,
  a.cont_yymm,
  a.adj_code,
  a.transaction_desc,
  a.business_model
"""), ['transaction_id', 'policy_no', 'transaction_type', 'transaction_date', 'transaction_reporting_date', 'cont_no', 'cont_yymm', 'nop', 'policy_nol', 'net_premium', 'gross_premium', 'upd_date_src', 'create_date_src', 'replicationdatetime', 'last_upd_date', 'adj_code', 'transaction_desc', 'business_model', 'nof', 'batch_run_date'])
    df_out1_1 = talend_schema(df_out1_1, [('transaction_id', 'String'), ('policy_no', 'String'), ('transaction_type', 'String'), ('transaction_date', 'Date'), ('transaction_reporting_date', 'Date'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('nop', 'BigDecimal'), ('policy_nol', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal'), ('upd_date_src', 'Date'), ('create_date_src', 'Date'), ('replicationdatetime', 'Date'), ('last_upd_date', 'Date'), ('adj_code', 'String'), ('transaction_desc', 'String'), ('business_model', 'String'), ('nof', 'BigDecimal'), ('batch_run_date', 'Date')])
    globalMap["tDBInput_8_NB_LINE"] = df_out1_1.count()
    # --- tMap tMap_11
    _m = df_out1_1.alias('out1_1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['DOC_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1_1.transaction_id")).eqNullSafe(F.col("row2.DOC_NO")), 'left')
    _m = _m.withColumn("__var_transaction_id_flg", F.when(ISNULL(F.col("out1_1.transaction_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_no_flg", F.when(ISNULL(F.col("out1_1.policy_no")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_type_flg", F.when(ISNULL(F.col("out1_1.transaction_type")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_date_null_flg", F.when(ISNULL(F.col("out1_1.transaction_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_date_flg", isDate(F.col("out1_1.transaction_date").cast("string"), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_transaction_reporting_date_null_flg", F.when(ISNULL(F.col("out1_1.transaction_reporting_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_reporting_date_flg", isDate(F.col("out1_1.transaction_reporting_date").cast("string"), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_cont_no_flg", F.when(ISNULL(F.col("out1_1.cont_no")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_cont_yymm_flg", F.when(ISNULL(F.col("out1_1.cont_yymm")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_nop_flg", F.when(ISNULL(F.col("out1_1.nop")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_nol_flg", F.when(ISNULL(F.col("out1_1.policy_nol")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_net_premium_flg", F.when(ISNULL(F.col("out1_1.net_premium")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_adj_code_flg", F.when(ISNULL(F.col("out1_1.adj_code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_transaction_id_mess", F.when((F.col("__var_transaction_id_flg") == F.lit(False)), F.lit('transaction_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_policy_no_mess", F.when((F.col("__var_policy_no_flg") == F.lit(False)), F.lit('policy_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_type_mess", F.when((F.col("__var_transaction_type_flg") == F.lit(False)), F.lit('transaction_type')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_date_null_mess", F.when((F.col("__var_transaction_date_null_flg") == F.lit(False)), F.lit('transaction_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_date_mess", F.when((F.col("__var_transaction_date_flg") == F.lit(False)), F.lit('transaction_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_reporting_date_null_mess", F.when((F.col("__var_transaction_reporting_date_null_flg") == F.lit(False)), F.lit('transaction_reporting_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_transaction_reporting_date_mess", F.when((F.col("__var_transaction_reporting_date_flg") == F.lit(False)), F.lit('transaction_reporting_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_cont_no_mess", F.when((F.col("__var_cont_no_flg") == F.lit(False)), F.lit('cont_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_cont_yymm_mess", F.when((F.col("__var_cont_yymm_flg") == F.lit(False)), F.lit('cont_yymm')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_nop_mess", F.when((F.col("__var_nop_flg") == F.lit(False)), F.lit('nop')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_policy_nol_mess", F.when((F.col("__var_policy_nol_flg") == F.lit(False)), F.lit('policy_nol')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_net_premium_mess", F.when((F.col("__var_net_premium_flg") == F.lit(False)), F.lit('net_premium')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_adj_code_mess", F.when((F.col("__var_adj_code_flg") == F.lit(False)), F.lit('adj_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((((((((((F.col("__var_transaction_id_flg") == F.lit(True)) & (F.col("__var_policy_no_flg") == F.lit(True))) & (F.col("__var_transaction_type_flg") == F.lit(True))) & (F.col("__var_transaction_date_null_flg") == F.lit(True))) & (F.col("__var_transaction_date_flg") == F.lit(True))) & (F.col("__var_transaction_reporting_date_flg") == F.lit(True))) & (F.col("__var_transaction_reporting_date_null_flg") == F.lit(True))) & (F.col("__var_cont_no_flg") == F.lit(True))) & (F.col("__var_cont_yymm_flg") == F.lit(True))) & (F.col("__var_nop_flg") == F.lit(True))) & (F.col("__var_policy_nol_flg") == F.lit(True))) & (F.col("__var_net_premium_flg") == F.lit(True))) & (F.col("__var_adj_code_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_transaction_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_id_mess"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_policy_no_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_policy_no_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_adj_code_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_adj_code_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_transaction_type_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_type_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_transaction_date_null_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_date_null_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_transaction_date_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_date_mess"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_transaction_reporting_date_null_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_reporting_date_null_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_transaction_reporting_date_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_transaction_reporting_date_mess"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_cont_no_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_cont_no_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_cont_yymm_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_cont_yymm_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_nop_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_nop_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_policy_nol_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_policy_nol_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_net_premium_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_net_premium_mess"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_transaction_id_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_transaction_id_mess")), F.when((F.col("__var_policy_no_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_policy_no_mess")))), F.when((F.col("__var_adj_code_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_adj_code_mess")))), F.when((F.col("__var_transaction_type_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_type_mess")))), F.when((F.col("__var_transaction_date_null_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_date_null_mess")))), F.when((F.col("__var_transaction_date_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_date_mess")))), F.when((F.col("__var_transaction_reporting_date_null_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_reporting_date_null_mess")))), F.when((F.col("__var_transaction_reporting_date_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_transaction_reporting_date_mess")))), F.when((F.col("__var_cont_no_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_cont_no_mess")))), F.when((F.col("__var_cont_yymm_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_cont_yymm_mess")))), F.when((F.col("__var_nop_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_nop_mess")))), F.when((F.col("__var_policy_nol_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_policy_nol_mess")))), F.when((F.col("__var_net_premium_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_net_premium_mess")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_main_flow_0 = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(context.source_system2).alias('source_application'),
    F.col("out1_1.transaction_id").alias('transaction_id'),
    F.col("out1_1.policy_no").alias('policy_no'),
    F.col("out1_1.transaction_type").alias('transaction_type'),
    F.col("out1_1.transaction_date").alias('transaction_date'),
    F.col("out1_1.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("out1_1.cont_no").alias('cont_no'),
    F.col("out1_1.cont_yymm").alias('cont_yymm'),
    F.col("out1_1.nop").alias('nop'),
    F.col("out1_1.policy_nol").alias('policy_nol'),
    F.col("out1_1.net_premium").alias('net_premium'),
    F.col("out1_1.gross_premium").alias('gross_premium'),
    F.col("out1_1.upd_date_src").alias('last_upd_date'),
    F.col("out1_1.adj_code").alias('adj_code'),
    F.col("out1_1.transaction_desc").alias('transaction_desc'),
    F.col("out1_1.create_date_src").alias('create_date_src'),
    F.col("out1_1.business_model").alias('business_model'),
    F.col("out1_1.replicationdatetime").alias('replicationdatetime'),
    F.col("out1_1.nof").alias('nof'),
    F.col("out1_1.batch_run_date").alias('batch_run_date'),
    F.when(ISNULL(F.col("row2.GL_CODE")), F.lit('NA')).otherwise(F.col("row2.GL_CODE")).alias('gl_new_collect')
)
    df_mandatory_rejected_flow_0 = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.when((F.col("out1_1.transaction_id").isNull() | F.coalesce(F.col("out1_1.transaction_id") == F.lit(''), F.lit(False))), F.lit('0')).otherwise(F.col("out1_1.transaction_id")).alias('transaction_id'),
    F.col("out1_1.policy_no").alias('policy_no'),
    F.col("out1_1.adj_code").alias('adj_code')
)
    df_invalid_rejected_flow_0 = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.when((F.col("out1_1.transaction_id").isNull() | F.coalesce(F.col("out1_1.transaction_id") == F.lit(''), F.lit(False))), F.lit('0')).otherwise(F.col("out1_1.transaction_id")).alias('transaction_id'),
    F.col("out1_1.policy_no").alias('policy_no'),
    F.col("out1_1.transaction_date").alias('transaction_date'),
    F.col("out1_1.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("out1_1.adj_code").alias('adj_code')
)
    # --- tPostgresqlOutput tDBOutput_10 (policy_premium)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow_0.select(F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("source_application").alias("source_application"), F.col("transaction_id").alias("transaction_id"), F.col("policy_no").alias("policy_no"), F.col("transaction_type").alias("transaction_type"), F.col("transaction_date").alias("transaction_date"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("nop").alias("nop"), F.col("policy_nol").alias("policy_nol"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("last_upd_date").alias("last_upd_date"), F.col("adj_code").alias("adj_code"), F.col("transaction_desc").alias("transaction_desc"), F.col("create_date_src").alias("create_date_src"), F.col("business_model").alias("business_model"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("nof").alias("nof"), F.col("batch_run_date").alias("batch_run_date"), F.col("gl_new_collect").alias("gl_new_collect")), _t, 'UPDATE_OR_INSERT', keys=['transaction_id', 'policy_no', 'adj_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_5 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row21 = write_json_field(df_mandatory_rejected_flow_0, 'root', root_tag='rootTag', remove_root=False, elements=[('transaction_id', 'transaction_id', True), ('policy_no', 'policy_no', False), ('adj_code', 'adj_code', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('transaction_id', 'transaction_id'), ('policy_no', 'policy_no'), ('adj_code', 'adj_code')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'transaction_id', 'policy_no', 'adj_code'])
    # --- tMap tMap_12
    _m = df_row21.alias('row21')
    df_mandatory_rejected_record_0 = _m.select(
    F.col("row21.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row21.source_field").alias('source_field'),
    F.col("row21.root").alias('rejected_record'),
    F.col("row21.rejection_reason").alias('rejection_reason'),
    F.lit('policy_premium_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_13 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_mandatory_rejected_record_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_6 (invalid_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row23 = write_json_field(df_invalid_rejected_flow_0, 'root', root_tag='rootTag', remove_root=False, elements=[('transaction_id', 'transaction_id', True), ('policy_no', 'policy_no', False), ('transaction_date', 'transaction_date', False), ('transaction_reporting_date', 'transaction_reporting_date', False), ('adj_code', 'adj_code', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('transaction_id', 'transaction_id'), ('policy_no', 'policy_no'), ('adj_code', 'adj_code')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'transaction_id', 'policy_no', 'adj_code'])
    # --- tMap tMap_13
    _m = df_row23.alias('row23')
    df_invalid_rejected_record_0 = _m.select(
    F.col("row23.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row23.source_field").alias('source_field'),
    F.col("row23.root").alias('rejected_record'),
    F.col("row23.rejection_reason").alias('rejection_reason'),
    F.lit('policy_premium_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_15 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_invalid_rejected_record_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_15_" + _k] = _v
    sj_tJava_14()  # SUBJOB_OK tDBInput_8 -> tJava_14

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_15_NB_LINE_INSERTED') + globalMap.get('tDBOutput_13_NB_LINE_INSERTED')) > 0):  # RunIf tJava_14 -> tDBInput_11
        sj_tDBInput_11()
    sj_tDBInput_5()  # SUBJOB_OK tJava_14 -> tDBInput_5

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row22 = by_position(read_sql(f"""
SELECT
  ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '') AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row22 = talend_schema(df_row22, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row22.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row22 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_15_NB_LINE_INSERTED') + globalMap.get('tDBOutput_13_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_11 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Data Load Notification - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_8_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_10_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row1 = by_position(read_sql(f"""
WITH incremental_data AS (
  SELECT DISTINCT
    policy_no
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}` AS a
  WHERE
    a.source_application = 'Phoenix'
    AND COALESCE(UPPER(a.transaction_status), 'F') = 'F'
    AND (
      upd_date_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR last_upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
), cte AS (
  SELECT
    a.transaction_id,
    a.policy_no,
    a.adj_code,
    COUNT(*) AS cn,
    COUNT(CASE WHEN a.deletion_status = 'Y' THEN 1 ELSE NULL END) AS cn1
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}` AS a
  WHERE
    a.source_application = 'Phoenix'
    AND COALESCE(UPPER(a.transaction_status), 'F') = 'F'
    AND a.policy_no IN (
      SELECT
        policy_no
      FROM incremental_data
    )
  GROUP BY
    a.transaction_id,
    a.policy_no,
    a.adj_code
)
SELECT
  transaction_id,
  policy_no,
  adj_code
FROM cte
WHERE
  cn = cn1
"""), ['transaction_id', 'policy_no', 'adj_code'])
    df_row1 = talend_schema(df_row1, [('transaction_id', 'String'), ('policy_no', 'String'), ('adj_code', 'String')])
    # --- tMap tMap_5
    _m = df_row1.alias('row1')
    df_out3 = _m.select(
    F.col("row1.transaction_id").alias('transaction_id'),
    F.col("row1.policy_no").alias('policy_no'),
    F.col("row1.adj_code").alias('adj_code'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_7 (policy_premium)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out3.select(F.col("transaction_id").alias("transaction_id"), F.col("policy_no").alias("policy_no"), F.col("adj_code").alias("adj_code"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['transaction_id', 'policy_no', 'adj_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (policy_premium_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  transaction_id,
  policy_no,
  transaction_type,
  transaction_date,
  transaction_reporting_date,
  cont_no,
  cont_yymm,
  transaction_desc,
  cont_no_s302,
  cont_yymm_s303,
  nop,
  policy_nol,
  net_premium,
  gross_premium,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  last_upd_date,
  upd_date_bf_txn,
  adj_code,
  create_date_src,
  business_model,
  replicationdatetime,
  batch_run_date,
  nof
)
SELECT
  transaction_id,
  policy_no,
  transaction_type,
  transaction_date,
  transaction_reporting_date,
  cont_no,
  cont_yymm,
  transaction_desc,
  cont_no_s302,
  cont_yymm_s303,
  nop,
  policy_nol,
  net_premium,
  gross_premium,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  last_upd_date,
  upd_date_bf_txn,
  adj_code,
  create_date_src,
  business_model,
  replicationdatetime,
  batch_run_date,
  nof
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}'
  AND source_application = 'Phoenix'
  AND NOT transaction_type IN ('CN', 'DN', 'EMI', 'FLEXI')
""")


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
