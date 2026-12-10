# Databricks notebook source
# Translated from Talend job claims_processing_detail_phoenix 1.3 (claims_processing_detail/process/claims_processing_detail_phoenix_1.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_processing_detail_phoenix'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'javaurl': 'String',
 'dbusername': 'String',
 'dbdriver': 'String',
 'dbclass': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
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
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'javaurl': None,
 'dbusername': None,
 'dbdriver': None,
 'dbclass': None,
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_claims',
 'targetdblogschema': 'log_db',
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
 'source_table_name': 'CL_CLM_HIST_LINE',
 'table_name': None,
 'target_table_name': 'claims_processing_detail',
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
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'incremental_end_datetime': None,
 'hist_table_name': 'claims_processing_detail_hist'}  # non-secret values from the Talend context file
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
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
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
    F.lit(context.source_system2).alias('sourcesystem'),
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
    sj_tDBInput_10()  # COMPONENT_OK tJava_12 -> tDBInput_10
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
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_8_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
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
  MAX(upd_datetime_src) AS last_load_date
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  source_application = '{context.source_system}'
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
    # --- tPostgresqlInput tDBInput_3 (cl_clm_hist_line)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row1 = by_position(read_sql(f"""
SELECT
  a.`DISC_AMT` AS discount_to_insurer,
  a.`ADJ_AMT` AS final_approved_amount,
  a.`STATUS` AS cashless_reimbursement_status,
  a.`PAY_DATE` AS claim_settlement_date,
  a.`VOU_NO` AS claim_id,
  a.`LINE_NO` AS line_no,
  a.`PROV_CODE` AS provider_id,
  a.`PATIENT_NO` AS patient_id,
  a.`CLAIM_TYPE` AS claim_type,
  a.`CONT_NO` AS cont_no,
  a.`CONT_YYMM` AS cont_yymm,
  a.`MBR_NO` AS mbr_no,
  a.`PREAUTH_ID` AS preauth_id,
  a.`SUBMIT_BY` AS cashless_flag,
  a.`UPD_DATE` AS last_amend_date,
  a.`PRESENT_AMT` AS billed_amount,
  a.`UPD_USER` AS claim_decision_user,
  a.`REPLICATIONDATETIME` AS replicationdatetime,
  a.`CRT_DATE` AS create_datetime_src,
  a.`UPD_DATE` AS upd_datetime_src,
  a.`BEN_HEAD` AS benefit_head,
  a.`ADM_DATE` AS admission_date,
  a.`DSC_DATE` AS discharge_date,
  a.`RCV_DATE` AS claim_reported_date,
  a.`REJ_REASON` AS deduction_reasons,
  CAST(a.`BATCH_ID` AS STRING) AS batch_id,
  a.`NOTES` AS claim_note,
  a.`SERV_TYPE` AS service_type,
  a.`PROCESS_DATE` AS process_date
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.`{context.source_table_name}` AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_CLM_TXN_VOU AS b
  ON a.`VOU_NO` = b.`VOU_NO`
  AND b.`SERIAL_NO` = (
    SELECT
      MAX(`SERIAL_NO`)
    FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_CLM_TXN_VOU
    WHERE
      `VOU_NO` = b.`VOU_NO`
  )
"""), ['discount_to_insurer', 'final_approved_amount', 'cashless_reimbursement_status', 'claim_settlement_date', 'claim_id', 'line_no', 'provider_id', 'patient_id', 'claim_type', 'cont_no', 'cont_yymm', 'mbr_no', 'preauth_id', 'cashless_flag', 'last_amend_date', 'billed_amount', 'claim_decision_user', 'replicationdatetime', 'create_datetime_src', 'upd_datetime_src', 'benefit_head', 'admission_date', 'discharge_date', 'claim_reported_date', 'deduction_reasons', 'batch_id', 'claim_note', 'service_type', 'process_date'])
    df_row1 = talend_schema(df_row1, [('discount_to_insurer', 'BigDecimal'), ('final_approved_amount', 'BigDecimal'), ('cashless_reimbursement_status', 'String'), ('claim_settlement_date', 'Date'), ('claim_id', 'String'), ('line_no', 'Short'), ('provider_id', 'String'), ('patient_id', 'String'), ('claim_type', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('mbr_no', 'String'), ('preauth_id', 'BigDecimal'), ('cashless_flag', 'String'), ('last_amend_date', 'Date'), ('billed_amount', 'BigDecimal'), ('claim_decision_user', 'String'), ('replicationdatetime', 'Date'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('benefit_head', 'String'), ('admission_date', 'Date'), ('discharge_date', 'Date'), ('claim_reported_date', 'Date'), ('deduction_reasons', 'String'), ('batch_id', 'String'), ('claim_note', 'String'), ('service_type', 'String'), ('process_date', 'Date')])
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_main_flow = _m.select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(context.source_system2).alias('source_application'),
    F.col("row1.discount_to_insurer").alias('discount_to_insurer'),
    F.col("row1.final_approved_amount").alias('final_approved_amount'),
    F.col("row1.cashless_reimbursement_status").alias('cashless_reimbursement_status'),
    F.col("row1.claim_settlement_date").alias('claim_settlement_date'),
    F.col("row1.claim_id").alias('claim_id'),
    F.col("row1.line_no").alias('line_no'),
    F.col("row1.provider_id").alias('provider_id'),
    F.col("row1.patient_id").alias('patient_id'),
    F.col("row1.claim_type").alias('claim_type'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.cont_yymm").alias('cont_yymm'),
    F.col("row1.mbr_no").alias('mbr_no'),
    F.col("row1.preauth_id").alias('preauth_id'),
    F.col("row1.cashless_flag").alias('cashless_flag'),
    F.col("row1.last_amend_date").alias('last_amend_date'),
    F.col("row1.billed_amount").alias('billed_amount'),
    F.col("row1.claim_decision_user").alias('claim_decision_user'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.benefit_head").alias('benefit_head'),
    F.col("row1.admission_date").alias('admission_date'),
    F.col("row1.discharge_date").alias('discharge_date'),
    F.col("row1.claim_reported_date").alias('claim_reported_date'),
    F.col("row1.deduction_reasons").alias('deduction_reasons'),
    F.col("row1.batch_id").alias('batch_id'),
    F.col("row1.claim_note").alias('claim_note'),
    F.col("row1.service_type").alias('service_type'),
    F.col("row1.process_date").alias('process_date')
)
    # --- tPostgresqlOutput tDBOutput_7 (claims_processing_detail)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("source_application").alias("source_application"), F.col("discount_to_insurer").alias("discount_to_insurer"), F.col("final_approved_amount").alias("final_approved_amount"), F.col("cashless_reimbursement_status").alias("cashless_reimbursement_status"), F.col("claim_settlement_date").alias("claim_settlement_date"), F.col("claim_id").alias("claim_id"), F.col("line_no").alias("line_no"), F.col("provider_id").alias("provider_id"), F.col("patient_id").alias("patient_id"), F.col("claim_type").alias("claim_type"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("mbr_no").alias("mbr_no"), F.col("preauth_id").alias("preauth_id"), F.col("cashless_flag").alias("cashless_flag"), F.col("last_amend_date").alias("last_amend_date"), F.col("billed_amount").alias("billed_amount"), F.col("claim_decision_user").alias("claim_decision_user"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("benefit_head").alias("benefit_head"), F.col("admission_date").alias("admission_date"), F.col("discharge_date").alias("discharge_date"), F.col("claim_reported_date").alias("claim_reported_date"), F.col("deduction_reasons").alias("deduction_reasons"), F.col("batch_id").alias("batch_id"), F.col("claim_note").alias("claim_note"), F.col("service_type").alias("service_type"), F.col("process_date").alias("process_date")), _t, 'INSERT', keys=['claim_id', 'line_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBInput_10():
    """Talend subjob starting at tDBInput_10."""
    globalMap["__current_component"] = 'tDBInput_10'
    # --- tPostgresqlInput tDBInput_10 (cl_clm_hist_line)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row22 = by_position(read_sql(f"""
SELECT
  a.`DISC_AMT` AS discount_to_insurer,
  a.`ADJ_AMT` AS final_approved_amount,
  a.`STATUS` AS cashless_reimbursement_status,
  a.`PAY_DATE` AS claim_settlement_date,
  a.`VOU_NO` AS claim_id,
  CAST(a.`LINE_NO` AS STRING) AS line_no,
  a.`PROV_CODE` AS provider_id,
  a.`PATIENT_NO` AS patient_id,
  a.`CLAIM_TYPE` AS claim_type,
  a.`CONT_NO` AS cont_no,
  a.`CONT_YYMM` AS cont_yymm,
  a.`MBR_NO` AS mbr_no,
  a.`PREAUTH_ID` AS preauth_id,
  a.`SUBMIT_BY` AS cashless_flag,
  a.`UPD_DATE` AS last_amend_date,
  a.`PRESENT_AMT` AS billed_amount,
  a.`UPD_USER` AS claim_decision_user,
  a.`REPLICATIONDATETIME` AS replicationdatetime,
  a.`CRT_DATE` AS create_datetime_src,
  a.`UPD_DATE` AS upd_datetime_src,
  a.`BEN_HEAD` AS benefit_head,
  a.`ADM_DATE` AS admission_date,
  a.`DSC_DATE` AS discharge_date,
  a.`RCV_DATE` AS claim_reported_date,
  a.`REJ_REASON` AS deduction_reasons,
  CAST(a.`BATCH_ID` AS STRING) AS batch_id,
  a.`NOTES` AS claim_note,
  a.`SERV_TYPE` AS service_type,
  a.`PROCESS_DATE` AS process_date
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.`{context.source_table_name}` AS a
/* LEFT JOIN \"{context.sourcedbmainschema2}\".\"CL_CLM_TXN_VOU\" b ON a.\"VOU_NO\" = b.\"VOU_NO\" */
/* AND b.\"SERIAL_NO\" = (SELECT MAX(\"SERIAL_NO\") FROM \"{context.sourcedbmainschema2}\".\"CL_CLM_TXN_VOU\" WHERE \"VOU_NO\" = b.\"VOU_NO\") */
WHERE
  (
    a.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['discount_to_insurer', 'final_approved_amount', 'cashless_reimbursement_status', 'claim_settlement_date', 'claim_id', 'line_no', 'provider_id', 'patient_id', 'claim_type', 'cont_no', 'cont_yymm', 'mbr_no', 'preauth_id', 'cashless_flag', 'last_amend_date', 'billed_amount', 'claim_decision_user', 'replicationdatetime', 'create_datetime_src', 'upd_datetime_src', 'benefit_head', 'admission_date', 'discharge_date', 'claim_reported_date', 'deduction_reasons', 'batch_id', 'claim_note', 'service_type', 'process_date'])
    df_row22 = talend_schema(df_row22, [('discount_to_insurer', 'BigDecimal'), ('final_approved_amount', 'BigDecimal'), ('cashless_reimbursement_status', 'String'), ('claim_settlement_date', 'Date'), ('claim_id', 'String'), ('line_no', 'String'), ('provider_id', 'String'), ('patient_id', 'String'), ('claim_type', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('mbr_no', 'String'), ('preauth_id', 'BigDecimal'), ('cashless_flag', 'String'), ('last_amend_date', 'Date'), ('billed_amount', 'BigDecimal'), ('claim_decision_user', 'String'), ('replicationdatetime', 'Date'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('benefit_head', 'String'), ('admission_date', 'Date'), ('discharge_date', 'Date'), ('claim_reported_date', 'Date'), ('deduction_reasons', 'String'), ('batch_id', 'String'), ('claim_note', 'String'), ('service_type', 'String'), ('process_date', 'Date')])
    # --- tMap tMap_3
    _m = df_row22.alias('row22')
    df_update_incremental = _m.select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(context.source_system2).alias('source_application'),
    F.col("row22.discount_to_insurer").alias('discount_to_insurer'),
    F.col("row22.final_approved_amount").alias('final_approved_amount'),
    F.col("row22.cashless_reimbursement_status").alias('cashless_reimbursement_status'),
    F.col("row22.claim_settlement_date").alias('claim_settlement_date'),
    F.col("row22.claim_id").alias('claim_id'),
    F.col("row22.line_no").alias('line_no'),
    F.col("row22.provider_id").alias('provider_id'),
    F.col("row22.patient_id").alias('patient_id'),
    F.col("row22.claim_type").alias('claim_type'),
    F.col("row22.cont_no").alias('cont_no'),
    F.col("row22.cont_yymm").alias('cont_yymm'),
    F.col("row22.mbr_no").alias('mbr_no'),
    F.col("row22.preauth_id").alias('preauth_id'),
    F.col("row22.cashless_flag").alias('cashless_flag'),
    F.col("row22.last_amend_date").alias('last_amend_date'),
    F.col("row22.billed_amount").alias('billed_amount'),
    F.col("row22.claim_decision_user").alias('claim_decision_user'),
    F.col("row22.replicationdatetime").alias('replicationdatetime'),
    F.col("row22.create_datetime_src").alias('create_datetime_src'),
    F.col("row22.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row22.benefit_head").alias('benefit_head'),
    F.col("row22.admission_date").alias('admission_date'),
    F.col("row22.discharge_date").alias('discharge_date'),
    F.col("row22.claim_reported_date").alias('claim_reported_date'),
    F.col("row22.deduction_reasons").alias('deduction_reasons'),
    F.col("row22.batch_id").alias('batch_id'),
    F.col("row22.claim_note").alias('claim_note'),
    F.col("row22.service_type").alias('service_type'),
    F.col("row22.process_date").alias('process_date')
)
    # --- tPostgresqlOutput tDBOutput_8 (claims_processing_detail)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_update_incremental.select(F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("source_application").alias("source_application"), F.col("discount_to_insurer").alias("discount_to_insurer"), F.col("final_approved_amount").alias("final_approved_amount"), F.col("cashless_reimbursement_status").alias("cashless_reimbursement_status"), F.col("claim_settlement_date").alias("claim_settlement_date"), F.col("claim_id").alias("claim_id"), F.col("line_no").alias("line_no"), F.col("provider_id").alias("provider_id"), F.col("patient_id").alias("patient_id"), F.col("claim_type").alias("claim_type"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("mbr_no").alias("mbr_no"), F.col("preauth_id").alias("preauth_id"), F.col("cashless_flag").alias("cashless_flag"), F.col("last_amend_date").alias("last_amend_date"), F.col("billed_amount").alias("billed_amount"), F.col("claim_decision_user").alias("claim_decision_user"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("benefit_head").alias("benefit_head"), F.col("admission_date").alias("admission_date"), F.col("discharge_date").alias("discharge_date"), F.col("claim_reported_date").alias("claim_reported_date"), F.col("deduction_reasons").alias("deduction_reasons"), F.col("batch_id").alias("batch_id"), F.col("claim_note").alias("claim_note"), F.col("service_type").alias("service_type"), F.col("process_date").alias("process_date")), _t, 'UPDATE_OR_INSERT', keys=['source_application', 'claim_id', 'line_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (claims_processing_detail)
    # tPostgresqlInput tDBInput_4 is deactivated in Talend
    pass

def sj_tDBOutput_9():
    """Talend subjob starting at tDBOutput_9."""
    globalMap["__current_component"] = 'tDBOutput_9'
    # --- tPostgresqlOutput tDBOutput_9 (claims_processing_detail)
    # tPostgresqlOutput tDBOutput_9 is deactivated in Talend
    pass

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (target_table_hist)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.hist_table_name}` (
  claim_id,
  line_no,
  claim_type,
  cont_no,
  cont_yymm,
  mbr_no,
  preauth_id,
  cashless_flag,
  discount_to_insurer,
  non_paybles,
  final_approved_amount,
  cashless_reimbursement_status,
  claim_settlement_date,
  provider_id,
  patient_id,
  last_amend_date,
  billed_amount,
  deduction_reasons,
  claim_decision_user,
  replicationdatetime,
  creation_date_and_time,
  last_updated_date_and_time,
  deletion_status,
  create_datetime_src,
  upd_datetime_src,
  source_application,
  benefit_head,
  admission_date,
  discharge_date,
  deduction_code,
  claim_reported_date,
  batch_id,
  claim_note,
  service_type,
  process_date
)
SELECT
  claim_id,
  line_no,
  claim_type,
  cont_no,
  cont_yymm,
  mbr_no,
  preauth_id,
  cashless_flag,
  discount_to_insurer,
  non_paybles,
  final_approved_amount,
  cashless_reimbursement_status,
  claim_settlement_date,
  provider_id,
  patient_id,
  last_amend_date,
  billed_amount,
  deduction_reasons,
  claim_decision_user,
  replicationdatetime,
  creation_date_and_time,
  last_updated_date_and_time,
  deletion_status,
  create_datetime_src,
  upd_datetime_src,
  source_application,
  benefit_head,
  admission_date,
  discharge_date,
  deduction_code,
  claim_reported_date,
  batch_id,
  claim_note,
  service_type,
  process_date
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}' AND LOWER(source_application) = 'phoenix'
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
