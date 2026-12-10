# Databricks notebook source
# Translated from Talend job entity_address_infinity 1.1 (entity_address_infinity/process/entity_address_infinity_1.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'entity_address_infinity'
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
 'incremental_day_count': 'Integer',
 'incremental_end_datetime': 'String',
 'sourcedblogschema': 'String',
 'delta_table_name': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String'}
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
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?tcpKeepAlive=true&socketTimeout=0&keepalives_idle=60&keepalives_interval=30&keepalives_count=10',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_mdm_master',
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
 'source_system': 'Infinity',
 'source_table_name': 'infinity_member_merged_table',
 'table_name': None,
 'target_table_name': 'entity_address_infinity',
 'context_file_path': None,
 'last_load_date': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'INFINITY',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?keepalives_idle=60&keepalives_interval=30&keepalives_count=10',
 'backsize': None,
 'out': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': None,
 'source_system2': None,
 'sourcedbmainschema2': None,
 'endtime': None,
 'sourcedbmainschema3': None,
 'targetdbmainschema2': None,
 'sourcedbmainschema4': None,
 'targetdbmainschema_source': None,
 'target_table_hist_name': None,
 'incremental_day_count': '1',
 'incremental_end_datetime': None,
 'sourcedblogschema': 'log_db',
 'delta_table_name': 'entity_address_infinity_delta',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_entity_address_infinity.csv"'}  # non-secret values from the Talend context file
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
    sj_tLibraryLoad_1()  # COMPONENT_OK tJava_1 -> tLibraryLoad_1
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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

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
/* select max(last_load_date) as last_load_date from \"{context.targetdblogschema}\".\"control\" */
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_12 -> tDBInput_4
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
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(upd_datetime_src_infinity) AS last_load_date
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
WHERE
  CAST(upd_datetime_src_infinity AS DATE) <= CURRENT_DATE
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
    # --- tPostgresqlInput tDBInput_3 (infinity_member_merged_table)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  a.address1 AS address_1, /* DISTINCT ON (application_number, certificate_number, application_form_id) */
  a.address2 AS address_2,
  a.address3 AS address_3,
  COALESCE(a.address1, '') || ' ' || COALESCE(a.address2, '') || ' ' || COALESCE(a.address3, '') AS address,
  a.pincode,
  a.city AS city_name,
  'COMMUNICATION' AS address_type,
  CASE WHEN a.membership_number IS NULL THEN 'NA' ELSE a.membership_number END AS membership_id,
  CASE WHEN a.member_number IS NULL THEN 'NA' ELSE a.member_number END AS member_no,
  CASE WHEN b.partner_id IS NULL THEN 'NA' ELSE b.partner_id END AS customer_id,
  CASE
    WHEN a.coi_number IS NOT NULL
    THEN a.coi_number
    WHEN a.coi_number IS NULL AND a.member_number IS NOT NULL
    THEN a.member_number
    ELSE 'NA'
  END AS certificate_number,
  a.is_proposer,
  CASE WHEN b.application_id IS NULL THEN 'NA' ELSE b.application_id END AS application_id,
  CASE
    WHEN a.application_number IS NULL OR TRIM(a.application_number) = ''
    THEN 'NA'
    ELSE a.application_number
  END AS application_number,
  b.partner_fls AS partner_fls_name,
  a.create_datetime_src AS create_date,
  a.upd_datetime_src AS upd_date,
  a.replicationdatetime,
  CASE
    WHEN a.partner_code IS NULL
    THEN 'InfinityNA'
    ELSE CONCAT('Infinity', COALESCE(a.partner_code, ''))
  END AS source_application,
  a.upd_datetime_src AS upd_datetime_src_infinity,
  'NA' AS cont_no,
  CAST(a.memberid AS STRING) AS application_form_id
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.`{context.source_table_name}` AS a
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl AS b
  ON a.application_number = b.application_number
WHERE
  CAST(a.create_datetime_src AS DATE) >= '2020-04-01' /* and cast(a.create_datetime_src as date)<cast(now() as date) */
"""), ['address_1', 'address_2', 'address_3', 'address', 'pincode', 'city_name', 'address_type', 'membership_id', 'member_no', 'customer_id', 'certificate_number', 'is_proposer', 'application_id', 'application_number', 'partner_fls_name', 'create_date', 'upd_date', 'replicationdatetime', 'source_application', 'upd_datetime_src_infinity', 'cont_no', 'application_form_id'])
    df_row1 = talend_schema(df_row1, [('address_1', 'String'), ('address_2', 'String'), ('address_3', 'String'), ('address', 'String'), ('pincode', 'String'), ('city_name', 'String'), ('address_type', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('customer_id', 'String'), ('certificate_number', 'String'), ('is_proposer', 'String'), ('application_id', 'String'), ('application_number', 'String'), ('partner_fls_name', 'String'), ('create_date', 'Date'), ('upd_date', 'Date'), ('replicationdatetime', 'Date'), ('source_application', 'String'), ('upd_datetime_src_infinity', 'Date'), ('cont_no', 'String'), ('application_form_id', 'String')])
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_main_flow = _m.select(
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.address_1").alias('address_1'),
    F.col("row1.address_2").alias('address_2'),
    F.col("row1.address_3").alias('address_3'),
    F.col("row1.address").alias('address'),
    F.col("row1.pincode").alias('pincode'),
    F.col("row1.city_name").alias('city_name'),
    F.col("row1.address_type").alias('address_type'),
    F.col("row1.membership_id").alias('membership_id'),
    F.col("row1.member_no").alias('member_no'),
    F.col("row1.customer_id").alias('customer_id'),
    F.col("row1.certificate_number").alias('certificate_number'),
    F.col("row1.is_proposer").alias('is_proposer'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.partner_fls_name").alias('partner_fls_name'),
    F.col("row1.create_date").alias('create_date'),
    F.col("row1.upd_date").alias('upd_date'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    UPCASE(F.col("row1.source_application")).alias('source_application'),
    F.col("row1.upd_datetime_src_infinity").alias('upd_datetime_src_infinity'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.application_form_id").alias('application_form_id')
)
    # --- tPostgresqlOutput tDBOutput_7 (entity_address)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("address_1").alias("address_1"), F.col("address_2").alias("address_2"), F.col("address_3").alias("address_3"), F.col("address").alias("address"), F.col("pincode").alias("pincode"), F.col("city_name").alias("city_name"), F.col("address_type").alias("address_type"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("certificate_number").alias("certificate_number"), F.col("is_proposer").alias("is_proposer"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_application").alias("source_application"), F.col("upd_datetime_src_infinity").alias("upd_datetime_src_infinity"), F.col("cont_no").alias("cont_no"), F.col("application_form_id").alias("application_form_id")), _t, 'INSERT', keys=['certificate_number', 'application_number', 'application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBInput_10():
    """Talend subjob starting at tDBInput_10."""
    globalMap["__current_component"] = 'tDBInput_10'
    # --- tPostgresqlInput tDBInput_10 (infinity_member_merged_table)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema log_db resolved at translation time from context.sourcedblogschema
    df_row22 = by_position(read_sql(f"""
SELECT
  a.address1 AS address_1, /* DISTINCT ON (application_number, certificate_number, application_form_id) */
  a.address2 AS address_2,
  a.address3 AS address_3,
  COALESCE(a.address1, '') || ' ' || COALESCE(a.address2, '') || ' ' || COALESCE(a.address3, '') AS address,
  a.pincode,
  a.city AS city_name,
  'COMMUNICATION' AS address_type,
  CASE WHEN a.membership_number IS NULL THEN 'NA' ELSE a.membership_number END AS membership_id,
  CASE WHEN a.member_number IS NULL THEN 'NA' ELSE a.member_number END AS member_no,
  CASE WHEN b.partner_id IS NULL THEN 'NA' ELSE b.partner_id END AS customer_id,
  CASE
    WHEN a.coi_number IS NOT NULL
    THEN a.coi_number
    WHEN a.coi_number IS NULL AND a.member_number IS NOT NULL
    THEN a.member_number
    ELSE 'NA'
  END AS certificate_number,
  a.is_proposer,
  CASE WHEN b.application_id IS NULL THEN 'NA' ELSE b.application_id END AS application_id,
  CASE
    WHEN a.application_number IS NULL OR TRIM(a.application_number) = ''
    THEN 'NA'
    ELSE a.application_number
  END AS application_number,
  b.partner_fls AS partner_fls_name,
  a.create_datetime_src AS create_date,
  a.upd_datetime_src AS upd_date,
  a.replicationdatetime,
  CASE
    WHEN a.partner_code IS NULL
    THEN 'InfinityNA'
    ELSE CONCAT('Infinity', COALESCE(a.partner_code, ''))
  END AS source_application,
  a.upd_datetime_src AS upd_datetime_src_infinity,
  'NA' AS cont_no,
  CAST(a.memberid AS STRING) AS application_form_id
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.`{context.source_table_name}` AS a
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl AS b
  ON a.application_number = b.application_number
WHERE
  (
    a.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
  AND a.`application_number` IN (
    SELECT
      application_number
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  )
"""), ['address_1', 'address_2', 'address_3', 'address', 'pincode', 'city_name', 'address_type', 'membership_id', 'member_no', 'customer_id', 'certificate_number', 'is_proposer', 'application_id', 'application_number', 'partner_fls_name', 'create_date', 'upd_date', 'replicationdatetime', 'source_application', 'upd_datetime_src_infinity', 'cont_no', 'application_form_id'])
    df_row22 = talend_schema(df_row22, [('address_1', 'String'), ('address_2', 'String'), ('address_3', 'String'), ('address', 'String'), ('pincode', 'String'), ('city_name', 'String'), ('address_type', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('customer_id', 'String'), ('certificate_number', 'String'), ('is_proposer', 'String'), ('application_id', 'String'), ('application_number', 'String'), ('partner_fls_name', 'String'), ('create_date', 'Date'), ('upd_date', 'Date'), ('replicationdatetime', 'Date'), ('source_application', 'String'), ('upd_datetime_src_infinity', 'Date'), ('cont_no', 'String'), ('application_form_id', 'String')])
    # --- tMap tMap_3
    _m = df_row22.alias('row22')
    df_update_incremental = _m.select(
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row22.address_1").alias('address_1'),
    F.col("row22.address_2").alias('address_2'),
    F.col("row22.address_3").alias('address_3'),
    F.col("row22.address").alias('address'),
    F.col("row22.pincode").alias('pincode'),
    F.col("row22.city_name").alias('city_name'),
    F.col("row22.address_type").alias('address_type'),
    F.col("row22.membership_id").alias('membership_id'),
    F.col("row22.member_no").alias('member_no'),
    F.col("row22.customer_id").alias('customer_id'),
    F.col("row22.certificate_number").alias('certificate_number'),
    F.col("row22.is_proposer").alias('is_proposer'),
    F.col("row22.application_id").alias('application_id'),
    F.col("row22.application_number").alias('application_number'),
    F.col("row22.partner_fls_name").alias('partner_fls_name'),
    F.col("row22.create_date").alias('create_date'),
    F.col("row22.upd_date").alias('upd_date'),
    F.col("row22.replicationdatetime").alias('replicationdatetime'),
    UPCASE(F.col("row22.source_application")).alias('source_application'),
    F.col("row22.upd_datetime_src_infinity").alias('upd_datetime_src_infinity'),
    F.col("row22.cont_no").alias('cont_no'),
    F.col("row22.application_form_id").alias('application_form_id')
)
    # --- tPostgresqlOutput tDBOutput_8 (entity_address)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_update_incremental.select(F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("address_1").alias("address_1"), F.col("address_2").alias("address_2"), F.col("address_3").alias("address_3"), F.col("address").alias("address"), F.col("pincode").alias("pincode"), F.col("city_name").alias("city_name"), F.col("address_type").alias("address_type"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("certificate_number").alias("certificate_number"), F.col("is_proposer").alias("is_proposer"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_application").alias("source_application"), F.col("upd_datetime_src_infinity").alias("upd_datetime_src_infinity"), F.col("cont_no").alias("cont_no"), F.col("application_form_id").alias("application_form_id")), _t, 'UPDATE_OR_INSERT', keys=['certificate_number', 'application_number', 'application_form_id'])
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
    # --- tPostgresqlInput tDBInput_4 (infinity_member_merged_table)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row14 = by_position(read_sql(f"""
SELECT DISTINCT
  `application_number`
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.`{context.source_table_name}`
WHERE
  TRIM(`application_number`) <> ''
  AND (
    `upd_datetime_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `creation_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['application_number'])
    df_row14 = talend_schema(df_row14, [('application_number', 'String')])
    # --- tMap tMap_4
    _m = df_row14.alias('row14')
    df_out1 = _m.select(
    F.col("row14.application_number").alias('application_number'),
    getCurrentDate().alias('insert_datetime')
)
    # --- tPostgresqlOutput tDBOutput_9 (customer_master_infinity_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("application_number").alias("application_number"), F.col("insert_datetime").alias("insert_datetime")), _t, 'INSERT', keys=['application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_4 -> tDBInput_5

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (customer_master_infinity_delta)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row15 = by_position(read_sql(f"""
SELECT
  application_number,
  insert_datetime
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
"""), ['application_number', 'insert_datetime'])
    df_row15 = talend_schema(df_row15, [('application_number', 'String'), ('insert_datetime', 'Date')])
    # --- tPostgresqlOutput tDBOutput_10 (customer_master_infinity_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row15.select(F.col("application_number").alias("application_number"), F.col("insert_datetime").alias("insert_datetime")), _t, 'INSERT', keys=['application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tDBInput_5 -> tDBRow_1

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (customer_master_infinity)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    run_sql(f"""
DELETE FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
WHERE
  application_number IN (
    SELECT
      application_number
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  )
""")
    sj_tDBInput_10()  # SUBJOB_OK tDBRow_1 -> tDBInput_10

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (postgre_stg_logdb)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tLibraryLoad_1():
    """Talend subjob starting at tLibraryLoad_1."""
    globalMap["__current_component"] = 'tLibraryLoad_1'
    # --- tLibraryLoad tLibraryLoad_1
    # tLibraryLoad tLibraryLoad_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tLibraryLoad_2()  # COMPONENT_OK tLibraryLoad_1 -> tLibraryLoad_2

def sj_tLibraryLoad_2():
    """Talend subjob starting at tLibraryLoad_2."""
    globalMap["__current_component"] = 'tLibraryLoad_2'
    # --- tLibraryLoad tLibraryLoad_2
    # tLibraryLoad tLibraryLoad_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_1()  # COMPONENT_OK tLibraryLoad_2 -> tDBConnection_1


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
