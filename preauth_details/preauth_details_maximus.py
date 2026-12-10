# Databricks notebook source
# Translated from Talend job preauth_details_maximus 0.4 (preauth_details/process/preauth_details_maximus_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'preauth_details_maximus'
CONTEXT_TYPES = {'javaurl': 'String',
 'dbusername': 'String',
 'dbdriver': 'String',
 'dbclass': 'String',
 'secretkey': 'String',
 'saltkey': 'String',
 'dbserver': 'String',
 'dbport': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'tmp_start_dt': 'Date',
 'tmp_end_dt': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'last_load_date': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'backsize': 'Integer',
 'out': 'String',
 'max_rejection_id': 'Integer',
 'rejected_count': 'Integer',
 'rejection_reason': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema3': 'String',
 'targetdbmainschema2': 'String',
 'sourcedbmainschema4': 'String',
 'targetdbmainschema_source': 'String',
 'target_table_hist_name': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'javaurl': None,
 'dbusername': None,
 'dbdriver': None,
 'dbclass': None,
 'secretkey': None,
 'saltkey': None,
 'dbserver': None,
 'dbport': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'tmp_start_dt': None,
 'tmp_end_dt': None,
 'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': 'CA_PREAUTH_EPISODE',
 'table_name': None,
 'target_table_name': 'claims_preauth_details',
 'context_file_path': None,
 'last_load_date': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'backsize': None,
 'out': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': None,
 'source_system2': 'PHOENIX',
 'sourcedbmainschema2': 'PHOENIX',
 'endtime': None,
 'sourcedbmainschema3': None,
 'targetdbmainschema2': None,
 'sourcedbmainschema4': None,
 'targetdbmainschema_source': None,
 'target_table_hist_name': None,
 'config_file_path': None,
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_claims',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'incremental_end_datetime': None,
 'hist_table_name': 'claims_preauth_details_hist'}  # non-secret values from the Talend context file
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
    globalMap['tDBOutput_7_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_INSERTED'] = int('0')
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_4()  # SUBJOB_OK tJava_1 -> tJava_4

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # COMPONENT_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBInput_6()  # SUBJOB_OK tDBConnection_3 -> tDBInput_6

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_4 -> tDBInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_4 -> tJava_6

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
/* select max(last_load_date) as last_load_date from \"{context.targetdblogschema}\".\"{context.control_table}\" */
/* where \"job_name\" = '{jobName}' and \"table_name\" = '{context.target_table_name}' and \"status\" = 'success' */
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
    df_row2 = talend_schema(df_row2, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_5()  # COMPONENT_OK tJavaRow_1 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_12
        sj_tJava_12()
    sj_tJava_8()  # SUBJOB_OK tJava_6 -> tJava_8

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_9 -> tDBInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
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
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tJavaRow tJavaRow_2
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
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_12 -> tDBInput_7
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_12 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_9_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_UPDATED'))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_8_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (stg_tb_fl)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(replicationdatetime) AS last_load_date
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  source_application = 'MAXIMUS'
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

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_3 -> tDBRow_1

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

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (CA_PREAUTH_EPISODE)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_unique = by_position(read_sql(f"""
SELECT
  a.`PREAUTH_ID` AS preauth_id,
  CAST(a.`PREAUTH_EPISODE_ID` AS STRING) AS preauth_episode_id,
  CASE
    WHEN CAST(b.`WORK_ITEM_ID` AS STRING) IS NULL
    THEN 'NA'
    ELSE CAST(b.`WORK_ITEM_ID` AS STRING)
  END AS work_item_id,
  CASE
    WHEN CAST(b.`FAX_REQ_ID` AS STRING) IS NULL
    THEN 'NA'
    ELSE CAST(b.`FAX_REQ_ID` AS STRING)
  END AS fax_req_id,
  a.`FAX_SENT_IND` AS fax_sent_indicator,
  a.`EPISODE_ORDER` AS episode_order,
  a.`STATUS` AS preauth_status,
  a.`UPD_DATE` AS status_upd_on,
  b.`FAX_SUBJECT` AS fax_subject,
  b.`RECIPIENT_NAME` AS recipient_name,
  b.`STATUS` AS fax_sent_status,
  b.`UPD_DATE` AS fax_sent_date,
  c.`EMAIL_SENT` AS email_sent_status,
  a.`REPLICATIONDATETIME` AS replicationdatetime,
  a.`CRT_DATE` AS create_datetime_src,
  a.`UPD_DATE` AS upd_datetime_src,
  'MAXIMUS' AS source_application
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.`{context.source_table_name}` AS a
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE_WORK_ITEM AS d
  ON a.`PREAUTH_EPISODE_ID` = d.`PREAUTH_EPISODE_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_FAX_REQ AS b
  ON d.`WORK_ITEM_ID` = b.`WORK_ITEM_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_FAX_REQ_EMAIL AS c
  ON b.`FAX_REQ_ID` = c.`FAX_REQ_ID`
"""), ['preauth_id', 'preauth_episode_id', 'work_item_id', 'fax_req_id', 'fax_sent_indicator', 'episode_order', 'preauth_status', 'status_upd_on', 'fax_subject', 'recipient_name', 'fax_sent_status', 'fax_sent_date', 'email_sent_status', 'replicationdatetime', 'create_datetime_src', 'upd_datetime_src', 'source_application'])
    df_unique = talend_schema(df_unique, [('preauth_id', 'BigDecimal'), ('preauth_episode_id', 'String'), ('work_item_id', 'String'), ('fax_req_id', 'String'), ('fax_sent_indicator', 'String'), ('episode_order', 'Short'), ('preauth_status', 'String'), ('status_upd_on', 'Date'), ('fax_subject', 'String'), ('recipient_name', 'String'), ('fax_sent_status', 'String'), ('fax_sent_date', 'Date'), ('email_sent_status', 'String'), ('replicationdatetime', 'Date'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('source_application', 'String')])
    globalMap["tDBInput_3_NB_LINE"] = df_unique.count()
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_unique, ['preauth_episode_id', 'work_item_id', 'fax_req_id'], case_sensitive=False)
    df_row1 = _uniq
    df_row15 = _dups
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    _m = _m.withColumn("__var_preauth_episode_id_flg", F.when(ISNULL(F.col("row1.preauth_episode_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_work_item_id_flg", F.when(ISNULL(F.col("row1.work_item_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_fax_req_id_flg", F.when(ISNULL(F.col("row1.fax_req_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_preauth_episode_id_mess", F.when((F.col("__var_preauth_episode_id_flg") == F.lit(False)), F.lit('preauth_episode_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_work_item_id_mess", F.when((F.col("__var_work_item_id_flg") == F.lit(False)), F.lit('work_item_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_fax_req_id_mess", F.when((F.col("__var_fax_req_id_flg") == F.lit(False)), F.lit('fax_req_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_preauth_episode_id_flg") == F.lit(True)) & (F.col("__var_work_item_id_flg") == F.lit(True))) & (F.col("__var_fax_req_id_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(F.when((F.col("__var_preauth_episode_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_preauth_episode_id_mess"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_work_item_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_work_item_id_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_fax_req_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_fax_req_id_mess"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(F.when((F.col("__var_preauth_episode_id_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_preauth_episode_id_mess")), F.when((F.col("__var_work_item_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_work_item_id_mess")))), F.when((F.col("__var_fax_req_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_fax_req_id_mess")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_main_flow = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.preauth_id").alias('preauth_id'),
    F.col("row1.preauth_episode_id").alias('preauth_episode_id'),
    F.col("row1.work_item_id").alias('work_item_id'),
    F.col("row1.fax_req_id").alias('fax_req_id'),
    F.col("row1.fax_sent_indicator").alias('fax_sent_indicator'),
    F.col("row1.episode_order").alias('episode_order'),
    F.col("row1.preauth_status").alias('preauth_status'),
    F.col("row1.status_upd_on").alias('status_upd_on'),
    F.col("row1.fax_subject").alias('fax_subject'),
    F.col("row1.recipient_name").alias('recipient_name'),
    F.col("row1.fax_sent_status").alias('fax_sent_status'),
    F.col("row1.fax_sent_date").alias('fax_sent_date'),
    F.col("row1.email_sent_status").alias('email_sent_status'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.source_application").alias('source_application')
)
    df_mandatory_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.when((F.col("row1.preauth_episode_id").isNull() | F.coalesce(F.col("row1.preauth_episode_id") == F.lit(''), F.lit(False))), F.lit('0')).otherwise(F.col("row1.preauth_episode_id")).alias('preauth_episode_id'),
    F.col("row1.work_item_id").alias('work_item_id'),
    F.col("row1.fax_req_id").alias('fax_req_id')
)
    # --- tWriteJSONField tWriteJSONField_1 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row8 = write_json_field(df_mandatory_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('preauth_episode_id', 'preauth_episode_id', True), ('work_item_id', 'work_item_id', False), ('fax_req_id', 'fax_req_id', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('preauth_episode_id', 'preauth_episode_id'), ('work_item_id', 'work_item_id'), ('fax_req_id', 'fax_req_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'preauth_episode_id', 'work_item_id', 'fax_req_id'])
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_mandatory_rejected_record = _m.select(
    F.col("row8.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row8.source_field").alias('source_field'),
    F.col("row8.root").alias('rejected_record'),
    F.col("row8.rejection_reason").alias('rejection_reason'),
    F.lit('preauth_details_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_mandatory_rejected_record.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tMap tMap_3
    _m = df_row15.alias('row15')
    _m = _m.withColumn("__var_rejection_id", sequence_col('s1', (context.max_rejection_id + 1), 1))
    df_rejects = _m.select(
    F.lit('duplicates on composite key preauth_episode_id, work_item_id, fax_req_id').alias('rejection_reason'),
    concat_java(concat_java(concat_java(concat_java(F.col("row15.preauth_episode_id"), F.lit(',')), F.col("row15.work_item_id")), F.lit(',')), F.col("row15.fax_req_id")).alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row15.preauth_episode_id").alias('preauth_episode_id'),
    F.col("row15.work_item_id").alias('work_item_id'),
    F.col("row15.fax_req_id").alias('fax_req_id')
)
    # --- tWriteJSONField tWriteJSONField_3 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row16 = write_json_field(df_rejects, 'root', root_tag='rootTag', remove_root=False, elements=[('preauth_episode_id', 'preauth_episode_id', True), ('work_item_id', 'work_item_id', False), ('fax_req_id', 'fax_req_id', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('preauth_episode_id', 'preauth_episode_id'), ('work_item_id', 'work_item_id'), ('fax_req_id', 'fax_req_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'preauth_episode_id', 'work_item_id', 'fax_req_id'])
    # --- tMap tMap_7
    _m = df_row16.alias('row16')
    df_copyOfmandatory_rejected_record_0 = _m.select(
    F.col("row16.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row16.source_field").alias('source_field'),
    F.col("row16.root").alias('rejected_record'),
    F.col("row16.rejection_reason").alias('rejection_reason'),
    F.lit('preauth_details_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfmandatory_rejected_record_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7 (claims_preauth_details)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("preauth_id").alias("preauth_id"), F.col("preauth_episode_id").alias("preauth_episode_id"), F.col("work_item_id").alias("work_item_id"), F.col("fax_req_id").alias("fax_req_id"), F.col("fax_sent_indicator").alias("fax_sent_indicator"), F.col("episode_order").alias("episode_order"), F.col("preauth_status").alias("preauth_status"), F.col("status_upd_on").alias("status_upd_on"), F.col("fax_subject").alias("fax_subject"), F.col("recipient_name").alias("recipient_name"), F.col("fax_sent_status").alias("fax_sent_status"), F.col("fax_sent_date").alias("fax_sent_date"), F.col("email_sent_status").alias("email_sent_status"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("source_application").alias("source_application")), _t, 'INSERT', keys=['preauth_episode_id', 'work_item_id', 'fax_req_id', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    sj_tJava_13()  # SUBJOB_OK tDBInput_3 -> tJava_13

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') > 0):  # RunIf tJava_13 -> tDBInput_5
        sj_tDBInput_5()

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5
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
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row14.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row14 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_5 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_3_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_7_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row20 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
    df_row20 = talend_schema(df_row20, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_5 (max_rejection_id)
    _rows_out = []
    for _r in df_row20.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row20 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_4 (claims_preauth_details)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    df_row4 = by_position(read_sql(f"""
SELECT
  preauth_episode_id,
  work_item_id,
  fax_req_id,
  source_application
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  source_application = 'MAXIMUS'
"""), ['preauth_episode_id', 'work_item_id', 'fax_req_id', 'source_application'])
    df_row4 = talend_schema(df_row4, [('preauth_episode_id', 'String'), ('work_item_id', 'String'), ('fax_req_id', 'String'), ('source_application', 'String')])
    # --- tPostgresqlInput tDBInput_7 (CA_PREAUTH_EPISODE)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_uniques = by_position(read_sql(f"""
SELECT
  a.`PREAUTH_ID` AS preauth_id,
  CAST(a.`PREAUTH_EPISODE_ID` AS STRING) AS preauth_episode_id,
  CASE
    WHEN CAST(b.`WORK_ITEM_ID` AS STRING) IS NULL
    THEN 'NA'
    ELSE CAST(b.`WORK_ITEM_ID` AS STRING)
  END AS work_item_id,
  CASE
    WHEN CAST(b.`FAX_REQ_ID` AS STRING) IS NULL
    THEN 'NA'
    ELSE CAST(b.`FAX_REQ_ID` AS STRING)
  END AS fax_req_id,
  a.`FAX_SENT_IND` AS fax_sent_indicator,
  a.`EPISODE_ORDER` AS episode_order,
  a.`STATUS` AS preauth_status,
  a.`UPD_DATE` AS status_upd_on,
  b.`FAX_SUBJECT` AS fax_subject,
  b.`RECIPIENT_NAME` AS recipient_name,
  b.`STATUS` AS fax_sent_status,
  b.`UPD_DATE` AS fax_sent_date,
  c.`EMAIL_SENT` AS email_sent_status,
  a.`REPLICATIONDATETIME` AS replicationdatetime,
  a.`CRT_DATE` AS create_datetime_src,
  a.`UPD_DATE` AS upd_datetime_src,
  'MAXIMUS' AS source_application
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.`{context.source_table_name}` AS a
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE_WORK_ITEM AS d
  ON a.`PREAUTH_EPISODE_ID` = d.`PREAUTH_EPISODE_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_FAX_REQ AS b
  ON d.`WORK_ITEM_ID` = b.`WORK_ITEM_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_FAX_REQ_EMAIL AS c
  ON b.`FAX_REQ_ID` = c.`FAX_REQ_ID`
/* WHERE a.\"REPLICATIONDATETIME\" > '{context.last_load_date}' */
WHERE
  (
    a.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  ) /* or a.\"REPLICATIONDATETIME\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' */
  OR (
    b.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  ) /* or b.\"REPLICATIONDATETIME\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' */
  OR (
    c.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  ) /* or c.\"REPLICATIONDATETIME\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' */
"""), ['preauth_id', 'preauth_episode_id', 'work_item_id', 'fax_req_id', 'fax_sent_indicator', 'episode_order', 'preauth_status', 'status_upd_on', 'fax_subject', 'recipient_name', 'fax_sent_status', 'fax_sent_date', 'email_sent_status', 'replicationdatetime', 'create_datetime_src', 'upd_datetime_src', 'source_application'])
    df_uniques = talend_schema(df_uniques, [('preauth_id', 'BigDecimal'), ('preauth_episode_id', 'String'), ('work_item_id', 'String'), ('fax_req_id', 'String'), ('fax_sent_indicator', 'String'), ('episode_order', 'Short'), ('preauth_status', 'String'), ('status_upd_on', 'Date'), ('fax_subject', 'String'), ('recipient_name', 'String'), ('fax_sent_status', 'String'), ('fax_sent_date', 'Date'), ('email_sent_status', 'String'), ('replicationdatetime', 'Date'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('source_application', 'String')])
    globalMap["tDBInput_7_NB_LINE"] = df_uniques.count()
    # --- tUniqRow tUniqRow_2
    _uniq, _dups = tUniqRow(df_uniques, ['preauth_episode_id', 'work_item_id', 'fax_req_id'], case_sensitive=False)
    df_row11 = _uniq
    df_row18 = _dups
    # --- tMap tMap_5
    _m = df_row11.alias('row11')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['preauth_episode_id', 'work_item_id', 'fax_req_id', 'source_application'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.preauth_episode_id")).eqNullSafe(F.col("row4.preauth_episode_id")) & (F.col("row11.work_item_id")).eqNullSafe(F.col("row4.work_item_id")) & (F.col("row11.fax_req_id")).eqNullSafe(F.col("row4.fax_req_id")) & (F.col("row11.source_application")).eqNullSafe(F.col("row4.source_application")), 'left')
    _m = _m.withColumn("__var_preauth_episode_id_flg", F.when(ISNULL(F.col("row11.preauth_episode_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_work_item_id_flg", F.when(ISNULL(F.col("row11.work_item_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_fax_req_id_flg", F.when(ISNULL(F.col("row11.fax_req_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_preauth_episode_id_mess", F.when((F.col("__var_preauth_episode_id_flg") == F.lit(False)), F.lit('preauth_episode_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_work_item_id_mess", F.when((F.col("__var_work_item_id_flg") == F.lit(False)), F.lit('work_item_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_fax_req_id_mess", F.when((F.col("__var_fax_req_id_flg") == F.lit(False)), F.lit('fax_req_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_preauth_episode_id_flg") == F.lit(True)) & (F.col("__var_work_item_id_flg") == F.lit(True))) & (F.col("__var_fax_req_id_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(F.when((F.col("__var_preauth_episode_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_preauth_episode_id_mess"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_work_item_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_work_item_id_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_fax_req_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_fax_req_id_mess"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(F.when((F.col("__var_preauth_episode_id_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_preauth_episode_id_mess")), F.when((F.col("__var_work_item_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_work_item_id_mess")))), F.when((F.col("__var_fax_req_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_fax_req_id_mess")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_update_increment = _m.filter((((((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False))) & F.col("row4.preauth_episode_id").isNotNull()) & F.col("row4.work_item_id").isNotNull()) & F.col("row4.fax_req_id").isNotNull()) & F.col("row4.source_application").isNotNull())).select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row11.preauth_id").alias('preauth_id'),
    F.col("row11.preauth_episode_id").alias('preauth_episode_id'),
    F.col("row11.work_item_id").alias('work_item_id'),
    F.col("row11.fax_req_id").alias('fax_req_id'),
    F.col("row11.fax_sent_indicator").alias('fax_sent_indicator'),
    F.col("row11.episode_order").alias('episode_order'),
    F.col("row11.preauth_status").alias('preauth_status'),
    F.col("row11.status_upd_on").alias('status_upd_on'),
    F.col("row11.fax_subject").alias('fax_subject'),
    F.col("row11.recipient_name").alias('recipient_name'),
    F.col("row11.fax_sent_status").alias('fax_sent_status'),
    F.col("row11.fax_sent_date").alias('fax_sent_date'),
    F.col("row11.email_sent_status").alias('email_sent_status'),
    F.col("row11.replicationdatetime").alias('replicationdatetime'),
    F.col("row11.create_datetime_src").alias('create_datetime_src'),
    F.col("row11.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row11.source_application").alias('source_application')
)
    df_insert_increment = _m.filter((((((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False))) & F.col("row4.preauth_episode_id").isNull()) & F.col("row4.work_item_id").isNull()) & F.col("row4.fax_req_id").isNull()) & F.col("row4.source_application").isNull())).select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row11.preauth_id").alias('preauth_id'),
    F.col("row11.preauth_episode_id").alias('preauth_episode_id'),
    F.col("row11.work_item_id").alias('work_item_id'),
    F.col("row11.fax_req_id").alias('fax_req_id'),
    F.col("row11.fax_sent_indicator").alias('fax_sent_indicator'),
    F.col("row11.episode_order").alias('episode_order'),
    F.col("row11.preauth_status").alias('preauth_status'),
    F.col("row11.status_upd_on").alias('status_upd_on'),
    F.col("row11.fax_subject").alias('fax_subject'),
    F.col("row11.recipient_name").alias('recipient_name'),
    F.col("row11.fax_sent_status").alias('fax_sent_status'),
    F.col("row11.fax_sent_date").alias('fax_sent_date'),
    F.col("row11.email_sent_status").alias('email_sent_status'),
    F.col("row11.replicationdatetime").alias('replicationdatetime'),
    F.col("row11.create_datetime_src").alias('create_datetime_src'),
    F.col("row11.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row11.source_application").alias('source_application')
)
    df_copyOfmandatory_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.when((F.col("row11.preauth_episode_id").isNull() | F.coalesce(F.col("row11.preauth_episode_id") == F.lit(''), F.lit(False))), F.lit('0')).otherwise(F.col("row11.preauth_episode_id")).alias('preauth_episode_id'),
    F.col("row11.work_item_id").alias('work_item_id'),
    F.col("row11.fax_req_id").alias('fax_req_id')
)
    # --- tWriteJSONField tWriteJSONField_2 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row12 = write_json_field(df_copyOfmandatory_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('preauth_episode_id', 'preauth_episode_id', True), ('work_item_id', 'work_item_id', False), ('fax_req_id', 'fax_req_id', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('preauth_episode_id', 'preauth_episode_id'), ('work_item_id', 'work_item_id'), ('fax_req_id', 'fax_req_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'preauth_episode_id', 'work_item_id', 'fax_req_id'])
    # --- tMap tMap_6
    _m = df_row12.alias('row12')
    df_copyOfmandatory_rejected_record = _m.select(
    F.col("row12.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row12.source_field").alias('source_field'),
    F.col("row12.root").alias('rejected_record'),
    F.col("row12.rejection_reason").alias('rejection_reason'),
    F.lit('preauth_details_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_12 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfmandatory_rejected_record.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tMap tMap_8
    _m = df_row18.alias('row18')
    _m = _m.withColumn("__var_rejection_id", sequence_col('s1', (context.max_rejection_id + 1), 1))
    df_copyOfrejects = _m.select(
    F.lit('duplicates on composite key preauth_episode_id, work_item_id, fax_req_id').alias('rejection_reason'),
    concat_java(concat_java(concat_java(concat_java(F.col("row18.preauth_episode_id"), F.lit(',')), F.col("row18.work_item_id")), F.lit(',')), F.col("row18.fax_req_id")).alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row18.preauth_episode_id").alias('preauth_episode_id'),
    F.col("row18.work_item_id").alias('work_item_id'),
    F.col("row18.fax_req_id").alias('fax_req_id')
)
    # --- tWriteJSONField tWriteJSONField_4 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row17 = write_json_field(df_copyOfrejects, 'root', root_tag='rootTag', remove_root=False, elements=[('preauth_episode_id', 'preauth_episode_id', True), ('work_item_id', 'work_item_id', False), ('fax_req_id', 'fax_req_id', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('preauth_episode_id', 'preauth_episode_id'), ('work_item_id', 'work_item_id'), ('fax_req_id', 'fax_req_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'preauth_episode_id', 'work_item_id', 'fax_req_id'])
    # --- tMap tMap_9
    _m = df_row17.alias('row17')
    df_copyOfcopyOfmandatory_rejected_record_0 = _m.select(
    F.col("row17.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row17.source_field").alias('source_field'),
    F.col("row17.root").alias('rejected_record'),
    F.col("row17.rejection_reason").alias('rejection_reason'),
    F.lit('preauth_details_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_13 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfmandatory_rejected_record_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8 (claims_preauth_details)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_update_increment.select(F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("preauth_id").alias("preauth_id"), F.col("preauth_episode_id").alias("preauth_episode_id"), F.col("work_item_id").alias("work_item_id"), F.col("fax_req_id").alias("fax_req_id"), F.col("fax_sent_indicator").alias("fax_sent_indicator"), F.col("episode_order").alias("episode_order"), F.col("preauth_status").alias("preauth_status"), F.col("status_upd_on").alias("status_upd_on"), F.col("fax_subject").alias("fax_subject"), F.col("recipient_name").alias("recipient_name"), F.col("fax_sent_status").alias("fax_sent_status"), F.col("fax_sent_date").alias("fax_sent_date"), F.col("email_sent_status").alias("email_sent_status"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("source_application").alias("source_application")), _t, 'UPDATE', keys=['preauth_episode_id', 'work_item_id', 'fax_req_id', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_9 (claims_preauth_details)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_insert_increment.select(F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("preauth_id").alias("preauth_id"), F.col("preauth_episode_id").alias("preauth_episode_id"), F.col("work_item_id").alias("work_item_id"), F.col("fax_req_id").alias("fax_req_id"), F.col("fax_sent_indicator").alias("fax_sent_indicator"), F.col("episode_order").alias("episode_order"), F.col("preauth_status").alias("preauth_status"), F.col("status_upd_on").alias("status_upd_on"), F.col("fax_subject").alias("fax_subject"), F.col("recipient_name").alias("recipient_name"), F.col("fax_sent_status").alias("fax_sent_status"), F.col("fax_sent_date").alias("fax_sent_date"), F.col("email_sent_status").alias("email_sent_status"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("source_application").alias("source_application")), _t, 'INSERT', keys=['preauth_episode_id', 'work_item_id', 'fax_req_id', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tJava_14()  # SUBJOB_OK tDBInput_7 -> tJava_14

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_12_NB_LINE_INSERTED') > 0):  # RunIf tJava_14 -> tDBInput_8
        sj_tDBInput_8()

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row13 = by_position(read_sql(f"""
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
    df_row13 = talend_schema(df_row13, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row13.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row13 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_12_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_8 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_7_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_9_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (claims_preauth_details_hist)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.hist_table_name}` (
  preauth_id,
  preauth_episode_id,
  work_item_id,
  fax_req_id,
  fax_sent_indicator,
  episode_order,
  preauth_status,
  status_upd_on,
  fax_subject,
  recipient_name,
  fax_sent_status,
  fax_sent_date,
  email_sent_status,
  source_application,
  replicationdatetime,
  creation_date_and_time,
  create_datetime_src,
  upd_datetime_src,
  last_updated_date_and_time,
  deletion_status
)
SELECT
  preauth_id,
  preauth_episode_id,
  work_item_id,
  fax_req_id,
  fax_sent_indicator,
  episode_order,
  preauth_status,
  status_upd_on,
  fax_subject,
  recipient_name,
  fax_sent_status,
  fax_sent_date,
  email_sent_status,
  source_application,
  replicationdatetime,
  creation_date_and_time,
  create_datetime_src,
  upd_datetime_src,
  last_updated_date_and_time,
  deletion_status
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  source_application = 'MAXIMUS' AND last_updated_date_and_time > '{context.last_load_date}'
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
