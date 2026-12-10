# Databricks notebook source
# Translated from Talend job application_master_cypher 0.10 (application_master_cypher/process/application_master_cypher_0.10.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'application_master_cypher'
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
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'config_file_path': 'String',
 'environment': 'String'}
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
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/nivadmin?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_sales',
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
 'source_system': 'Cypher',
 'source_table_name': 'cypher_merged_tbl',
 'table_name': None,
 'target_table_name': 'application_master_cypher',
 'context_file_path': None,
 'last_load_date': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'CYPHER',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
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
 'targetdbmainschema_source': 'cur_mdm_master',
 'target_table_hist_name': None,
 'incremental_day_count': '1',
 'incremental_end_datetime': None,
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs_prod',
 'config_file_path': '"/home/nivanewbi/context_application_master_cypher.csv"',
 'environment': 'prod'}  # non-secret values from the Talend context file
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
    globalMap['tDBOutput_13_NB_LINE_INSERTED'] = int('0')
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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    if context.incrementalload:  # RunIf tJava_6 -> tJava_12
        sj_tJava_12()
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_7
        sj_tJava_7()
    sj_tJava_8()  # SUBJOB_OK tJava_6 -> tJava_8

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_7 -> tDBInput_4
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
    sj_tDBInput_3()  # COMPONENT_OK tJava_9 -> tDBInput_3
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
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_15()  # COMPONENT_OK tJava_12 -> tDBInput_15
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_12 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_13_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_UPDATED'))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_8_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (stg_tb_fl)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(upd_datetime_src) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  source_application LIKE 'CYPHER%'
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
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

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
    # --- tPostgresqlInput tDBInput_10 (partner_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row4 = by_position(read_sql(f"""
SELECT
  customer_id AS partner_id,
  agent_code AS agent_code
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.partner_master
"""), ['partner_id', 'agent_code'])
    df_row4 = talend_schema(df_row4, [('partner_id', 'String'), ('agent_code', 'String')])
    # --- tPostgresqlInput tDBInput_11 (channel_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row17 = by_position(read_sql(f"""
SELECT
  sub_channel_id,
  sub_channel_name,
  channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'sub_channel_name', 'channel_name'])
    df_row17 = talend_schema(df_row17, [('sub_channel_id', 'String'), ('sub_channel_name', 'String'), ('channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_12 (agent_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row18 = by_position(read_sql(f"""
SELECT
  agent_code,
  agent_channel
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_master
"""), ['agent_code', 'agent_channel'])
    df_row18 = talend_schema(df_row18, [('agent_code', 'String'), ('agent_channel', 'String')])
    # --- tPostgresqlInput tDBInput_13 (external_employee_hierarchy)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row19 = by_position(read_sql(f"""
SELECT
  partner_fls,
  emp_h_level_1
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.external_employee_hierarchy
"""), ['partner_fls', 'emp_h_level_1'])
    df_row19 = talend_schema(df_row19, [('partner_fls', 'String'), ('emp_h_level_1', 'String')])
    # --- tPostgresqlInput tDBInput_14 (agent_hierarchy)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row21 = by_position(read_sql(f"""
SELECT
  agent_code,
  agent_supervisor
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_hierarchy
"""), ['agent_code', 'agent_supervisor'])
    df_row21 = talend_schema(df_row21, [('agent_code', 'String'), ('agent_supervisor', 'String')])
    # --- tPostgresqlInput tDBInput_4 (cypher_merged_tbl)
    df_row1 = by_position(read_sql(f"""
WITH nol AS (
  SELECT
    `application_number`,
    COUNT(*) AS `policy_nol`
  FROM `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl
  WHERE
    `application_number` <> ''
    AND `coinumber` <> ''
    AND `application_number` NOT LIKE 'API%'
  GROUP BY
    `application_number`
)
SELECT
  c.`pivotal_appid` AS `application_id`,
  c.`application_number` AS `application_number`,
  c.`banca_branch_code` AS `e_branch_code`,
  c.`partner_fls` AS `partner_fls`,
  c.`sp_code` AS `sp_code`,
  c.`bdr_code` AS `bdr_code`,
  c.`sm_code` AS `sm_code`,
  c.`plan_id` AS `plan_id`,
  c.`partner_id` AS `customer_id`,
  CASE WHEN RIGHT(c.`master_policy_number`, 2) = '00' THEN 'New' ELSE 'Renewal' END AS `business_type`,
  c.`banca_branch_code` AS `banca_branch_code`,
  'B2O' AS `business_model`,
  CONCAT(
    COALESCE(c.`member_first_name`, ''),
    COALESCE(c.`member_middle_name`, ''),
    COALESCE(c.`member_last_name`, '')
  ) AS `proposer_name`,
  'Group' AS `product_type`,
  c.`create_datetime_src` AS `application_submission_date`,
  c.`create_datetime_src` AS `application_logged_date`,
  c.`status_description` AS `application_status`,
  CASE WHEN c.`policy_status` = '9' THEN c.`create_datetime_src` ELSE NULL END AS `application_cancellation_date`,
  c.`master_policy_number` AS `master_policynumber`,
  c.`plan_type` AS `si_type`,
  c.`coinumber` AS `coi_number`,
  c.`is_edm` AS `source_system`,
  n.`policy_nol` AS `policy_nol`, /* 1 as \"policy_nol\"  , */
  c.`gross_premium_amount` AS `gross_premium`,
  c.`net_premium_amount` AS `net_premium`,
  c.`si_suminsured` AS `application_si`,
  c.`employee_uniqueid` AS `employee_uniqueid`,
  c.`coporate_name` AS `coporate_name`,
  c.`document_number` AS `document_number`,
  c.`si_flag` AS `si_flag`,
  c.`policy_expiry_date` AS `policy_end_date`,
  c.`policy_inception_date` AS `policy_inception_date`,
  CAST(c.`policy_registeration_date` AS TIMESTAMP) AS `policy_registration_date`,
  c.`staff_number` AS `staff_number`,
  c.`created_by` AS `created_by`,
  c.`create_datetime_src` AS `create_datetime_src`,
  c.`upd_datetime_src` AS `upd_datetime_src`,
  c.`replicationdatetime` AS `replicationdatetime`,
  c.`agent_code` AS `agent_code`,
  'NA' AS `application_form_id`,
  CASE
    WHEN CONCAT(COALESCE(c.`partner_name`, ''), COALESCE(c.`schema_code`, '')) IS NULL
    THEN 'Cypher NA'
    WHEN c.`partner_name` IS NULL
    THEN CONCAT('Cypher NA', COALESCE(c.`schema_code`, ''))
    WHEN c.`schema_code` IS NULL
    THEN CONCAT('Cypher', COALESCE(c.`partner_name`, ''), 'NA')
    ELSE CONCAT('Cypher', COALESCE(c.`partner_name`, ''), COALESCE(c.`schema_code`, ''))
  END AS `source_application`,
  c.`loan_tenure`,
  c.`loan_account_number`,
  c.`bankaccountholdername`,
  c.`gccsum_insured`,
  c.`payment_mode`
FROM `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl AS c
INNER JOIN nol AS n
  ON n.`application_number` = c.`application_number`
WHERE
  c.`member_relation` = 'E'
  AND c.`application_number` <> ' '
  AND c.`coinumber` <> ' '
  AND c.`application_number` NOT LIKE 'API%'
"""), ['application_id', 'application_number', 'e_branch_code', 'partner_fls', 'sp_code', 'bdr_code', 'sm_code', 'plan_id', 'customer_id', 'business_type', 'banca_branch_code', 'business_model', 'proposer_name', 'product_type', 'application_submission_date', 'application_logged_date', 'application_status', 'application_cancellation_date', 'master_policynumber', 'si_type', 'coi_number', 'source_system', 'policy_nol', 'gross_premium', 'net_premium', 'application_si', 'employee_uniqueid', 'coporate_name', 'document_number', 'si_flag', 'policy_end_date', 'policy_inception_date', 'policy_registration_date', 'staff_number', 'created_by', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'agent_code', 'application_form_id', 'source_application', 'loan_tenure', 'loan_account_number', 'bankaccountholdername', 'gccsum_insured', 'payment_mode'])
    df_row1 = talend_schema(df_row1, [('application_id', 'String'), ('application_number', 'String'), ('e_branch_code', 'String'), ('partner_fls', 'String'), ('sp_code', 'String'), ('bdr_code', 'String'), ('sm_code', 'String'), ('plan_id', 'String'), ('customer_id', 'String'), ('business_type', 'String'), ('banca_branch_code', 'String'), ('business_model', 'String'), ('proposer_name', 'String'), ('product_type', 'String'), ('application_submission_date', 'Date'), ('application_logged_date', 'Date'), ('application_status', 'String'), ('application_cancellation_date', 'Date'), ('master_policynumber', 'String'), ('si_type', 'String'), ('coi_number', 'String'), ('source_system', 'String'), ('policy_nol', 'Integer'), ('gross_premium', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('application_si', 'String'), ('employee_uniqueid', 'String'), ('coporate_name', 'String'), ('document_number', 'String'), ('si_flag', 'String'), ('policy_end_date', 'Date'), ('policy_inception_date', 'Date'), ('policy_registration_date', 'Date'), ('staff_number', 'String'), ('created_by', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('agent_code', 'String'), ('application_form_id', 'String'), ('source_application', 'String'), ('loan_tenure', 'String'), ('loan_account_number', 'String'), ('bankaccountholdername', 'String'), ('gccsum_insured', 'String'), ('payment_mode', 'String')])
    # --- tPostgresqlInput tDBInput_9 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row13 = by_position(read_sql(f"""
SELECT
  employee_code,
  i_branch_name,
  emp_branch_code AS i_branch_code,
  sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'i_branch_name', 'i_branch_code', 'sub_channel_id'])
    df_row13 = talend_schema(df_row13, [('employee_code', 'String'), ('i_branch_name', 'String'), ('i_branch_code', 'String'), ('sub_channel_id', 'String')])
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['partner_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.customer_id")).eqNullSafe(F.col("row4.partner_id")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.banca_branch_code")).eqNullSafe(F.col("row13.employee_code")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.sub_channel_id")).eqNullSafe(F.col("row17.sub_channel_id")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.agent_code")).eqNullSafe(F.col("row18.agent_code")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['partner_fls'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.partner_fls")).eqNullSafe(F.col("row19.partner_fls")), 'left')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.agent_code")).eqNullSafe(F.col("row21.agent_code")), 'left')
    _m = _m.withColumn("__var_emp_code", F.when(F.col("row1.banca_branch_code").isNotNull(), F.col("row1.banca_branch_code")).otherwise(F.when((F.col("row1.partner_fls").isNotNull() & F.coalesce(F.col("row1.partner_fls") == F.col("row19.partner_fls"), F.lit(False))), F.col("row19.emp_h_level_1")).otherwise(F.when((F.col("row4.agent_code").isNotNull() & F.coalesce(F.col("row4.agent_code") == F.col("row21.agent_code"), F.lit(False))), F.col("row21.agent_supervisor")).otherwise(F.lit(None)))))
    df_main_flow = _m.select(
    F.lit('no').alias('deletion_status'),
    UPCASE(F.col("row1.source_application")).alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.when(ISNULL(F.col("row1.application_id")), F.lit('NA')).otherwise(F.col("row1.application_id")).alias('application_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.e_branch_code").alias('e_branch_code'),
    F.col("row1.partner_fls").alias('partner_fls'),
    F.col("row1.sp_code").alias('sp_code'),
    F.col("row1.bdr_code").alias('bdr_code'),
    F.col("row1.sm_code").alias('sm_code'),
    F.col("row1.plan_id").alias('plan_id'),
    F.col("row1.customer_id").alias('customer_id'),
    F.col("row1.business_type").alias('business_type'),
    F.col("__var_emp_code").alias('emp_code'),
    F.col("row1.business_model").alias('business_model'),
    F.col("row1.proposer_name").alias('proposer_name'),
    F.col("row1.product_type").alias('product_type'),
    F.col("row1.application_submission_date").alias('application_submission_date'),
    F.col("row1.application_logged_date").alias('application_logged_date'),
    F.col("row1.application_status").alias('application_status'),
    F.col("row1.application_cancellation_date").alias('application_cancellation_date'),
    F.col("row1.master_policynumber").alias('master_policynumber'),
    F.col("row1.si_type").alias('si_type'),
    F.col("row1.coi_number").alias('coi_number'),
    F.col("row1.source_system").alias('source_system'),
    F.col("row1.policy_nol").alias('policy_nol'),
    F.col("row1.gross_premium").alias('gross_premium'),
    F.col("row1.net_premium").alias('net_premium'),
    F.col("row1.application_si").alias('application_si'),
    F.col("row1.employee_uniqueid").alias('employee_uniqueid'),
    F.col("row1.coporate_name").alias('corporate_name'),
    F.col("row1.document_number").alias('document_number'),
    F.col("row1.si_flag").alias('si_flag'),
    F.col("row1.policy_end_date").alias('policy_end_date'),
    F.col("row1.policy_inception_date").alias('policy_inception_date'),
    F.col("row1.policy_registration_date").alias('policy_registration_date'),
    F.col("row1.staff_number").alias('staff_number'),
    F.col("row1.created_by").alias('created_by'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row4.partner_id").alias('partner_id'),
    F.col("row1.agent_code").alias('agent_code'),
    F.col("row13.i_branch_name").alias('i_branch_name'),
    F.col("row13.i_branch_code").alias('i_branch_code'),
    F.col("row17.sub_channel_name").alias('sub_channel_name'),
    F.col("row17.channel_name").alias('channel_name'),
    F.col("row18.agent_channel").alias('agent_channel'),
    getCurrentDate().alias('last_updated_date_and_time_cypher_merged_tbl'),
    F.when(ISNULL(F.col("row1.application_form_id")), F.lit('NA')).otherwise(F.col("row1.application_form_id")).alias('application_form_id'),
    F.col("row1.loan_tenure").alias('loan_tenure'),
    F.col("row1.loan_account_number").alias('loan_account_number'),
    F.col("row1.bankaccountholdername").alias('bankaccountholdername'),
    F.col("row1.gccsum_insured").alias('gccsum_insured'),
    F.col("row1.payment_mode").alias('payment_mode')
)
    # --- tPostgresqlOutput tDBOutput_7 (application_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("sp_code").alias("sp_code"), F.col("bdr_code").alias("bdr_code"), F.col("sm_code").alias("sm_code"), F.col("plan_id").alias("plan_id"), F.col("customer_id").alias("customer_id"), F.col("business_type").alias("business_type"), F.col("emp_code").alias("emp_code"), F.col("business_model").alias("business_model"), F.col("proposer_name").alias("proposer_name"), F.col("product_type").alias("product_type"), F.col("application_submission_date").alias("application_submission_date"), F.col("application_logged_date").alias("application_logged_date"), F.col("application_status").alias("application_status"), F.col("application_cancellation_date").alias("application_cancellation_date"), F.col("master_policynumber").alias("master_policynumber"), F.col("si_type").alias("si_type"), F.col("coi_number").alias("coi_number"), F.col("source_system").alias("source_system"), F.col("policy_nol").alias("policy_nol"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("application_si").alias("application_si"), F.col("employee_uniqueid").alias("employee_uniqueid"), F.col("corporate_name").alias("corporate_name"), F.col("document_number").alias("document_number"), F.col("si_flag").alias("si_flag"), F.col("policy_end_date").alias("policy_end_date"), F.col("policy_inception_date").alias("policy_inception_date"), F.col("policy_registration_date").alias("policy_registration_date"), F.col("staff_number").alias("staff_number"), F.col("created_by").alias("created_by"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("partner_id").alias("partner_id"), F.col("agent_code").alias("agent_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("i_branch_code").alias("i_branch_code"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("channel_name").alias("channel_name"), F.col("agent_channel").alias("agent_channel"), F.col("last_updated_date_and_time_cypher_merged_tbl").alias("last_updated_date_and_time_cypher_merged_tbl"), F.col("application_form_id").alias("application_form_id"), F.col("loan_tenure").alias("loan_tenure"), F.col("loan_account_number").alias("loan_account_number"), F.col("bankaccountholdername").alias("bankaccountholdername"), F.col("gccsum_insured").alias("gccsum_insured"), F.col("payment_mode").alias("payment_mode")), _t, 'INSERT', keys=['application_number', 'coi_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (cypher_merged_tbl)
    # schema CYPHER resolved at translation time from context.sourcedbmainschema
    df_row22 = by_position(read_sql(f"""
WITH nol AS (
  SELECT
    `application_number`,
    COUNT(*) AS `policy_nol`
  FROM `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl
  WHERE
    `application_number` <> ''
    AND `coinumber` <> ''
    AND `application_number` NOT LIKE 'API%'
  GROUP BY
    `application_number`
)
SELECT
  c.`pivotal_appid` AS `application_id`,
  c.`application_number` AS `application_number`,
  c.`banca_branch_code` AS `e_branch_code`,
  c.`partner_fls` AS `partner_fls`,
  c.`sp_code` AS `sp_code`,
  c.`bdr_code` AS `bdr_code`,
  c.`sm_code` AS `sm_code`,
  c.`plan_id` AS `plan_id`,
  c.`partner_id` AS `customer_id`,
  CASE WHEN RIGHT(c.`master_policy_number`, 2) = '00' THEN 'New' ELSE 'Renewal' END AS `business_type`,
  c.`banca_branch_code` AS `banca_branch_code`,
  'B2O' AS `business_model`,
  CONCAT(
    COALESCE(c.`member_first_name`, ''),
    COALESCE(c.`member_middle_name`, ''),
    COALESCE(c.`member_last_name`, '')
  ) AS `proposer_name`,
  'Group' AS `product_type`,
  c.`create_datetime_src` AS `application_submission_date`,
  c.`create_datetime_src` AS `application_logged_date`,
  c.`status_description` AS `application_status`,
  CASE WHEN c.`policy_status` = '9' THEN c.`create_datetime_src` ELSE NULL END AS `application_cancellation_date`,
  c.`master_policy_number` AS `master_policynumber`,
  c.`plan_type` AS `si_type`,
  c.`coinumber` AS `coi_number`,
  c.`is_edm` AS `source_system`,
  n.`policy_nol` AS `policy_nol`, /* 1 as \"policy_nol\"  , */
  c.`gross_premium_amount` AS `gross_premium`,
  c.`net_premium_amount` AS `net_premium`,
  c.`si_suminsured` AS `application_si`,
  c.`employee_uniqueid` AS `employee_uniqueid`,
  c.`coporate_name` AS `coporate_name`,
  c.`document_number` AS `document_number`,
  c.`si_flag` AS `si_flag`,
  c.`policy_expiry_date` AS `policy_end_date`,
  c.`policy_inception_date` AS `policy_inception_date`,
  CAST(c.`policy_registeration_date` AS TIMESTAMP) AS `policy_registration_date`,
  c.`staff_number` AS `staff_number`,
  c.`created_by` AS `created_by`,
  c.`create_datetime_src` AS `create_datetime_src`,
  c.`upd_datetime_src` AS `upd_datetime_src`,
  c.`replicationdatetime` AS `replicationdatetime`,
  c.`agent_code` AS `agent_code`,
  'NA' AS `application_form_id`,
  CASE
    WHEN CONCAT(COALESCE(c.`partner_name`, ''), COALESCE(c.`schema_code`, '')) IS NULL
    THEN 'Cypher NA'
    WHEN c.`partner_name` IS NULL
    THEN CONCAT('Cypher NA', COALESCE(c.`schema_code`, ''))
    WHEN c.`schema_code` IS NULL
    THEN CONCAT('Cypher', COALESCE(c.`partner_name`, ''), 'NA')
    ELSE CONCAT('Cypher', COALESCE(c.`partner_name`, ''), COALESCE(c.`schema_code`, ''))
  END AS `source_application`,
  c.`loan_tenure`,
  c.`loan_account_number`,
  c.`bankaccountholdername`,
  c.`gccsum_insured`,
  c.`payment_mode`
FROM `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl AS c
INNER JOIN nol AS n
  ON n.`application_number` = c.`application_number`
WHERE
  c.`member_relation` = 'E'
  AND c.`application_number` <> ' '
  AND c.`coinumber` <> ' '
  AND c.`application_number` NOT LIKE 'API%'
  AND c.`upd_datetime_src` IS NOT NULL
  AND (
    c.`upd_datetime_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR c.`replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR c.`creation_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['application_id', 'application_number', 'e_branch_code', 'partner_fls', 'sp_code', 'bdr_code', 'sm_code', 'plan_id', 'customer_id', 'business_type', 'banca_branch_code', 'business_model', 'proposer_name', 'product_type', 'application_submission_date', 'application_logged_date', 'application_status', 'application_cancellation_date', 'master_policynumber', 'si_type', 'coi_number', 'source_system', 'policy_nol', 'gross_premium', 'net_premium', 'application_si', 'employee_uniqueid', 'coporate_name', 'document_number', 'si_flag', 'policy_end_date', 'policy_inception_date', 'policy_registration_date', 'staff_number', 'created_by', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'agent_code', 'application_form_id', 'source_application', 'loan_tenure', 'loan_account_number', 'bankaccountholdername', 'gccsum_insured', 'payment_mode'])
    df_row22 = talend_schema(df_row22, [('application_id', 'String'), ('application_number', 'String'), ('e_branch_code', 'String'), ('partner_fls', 'String'), ('sp_code', 'String'), ('bdr_code', 'String'), ('sm_code', 'String'), ('plan_id', 'String'), ('customer_id', 'String'), ('business_type', 'String'), ('banca_branch_code', 'String'), ('business_model', 'String'), ('proposer_name', 'String'), ('product_type', 'String'), ('application_submission_date', 'Date'), ('application_logged_date', 'Date'), ('application_status', 'String'), ('application_cancellation_date', 'Date'), ('master_policynumber', 'String'), ('si_type', 'String'), ('coi_number', 'String'), ('source_system', 'String'), ('policy_nol', 'Integer'), ('gross_premium', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('application_si', 'String'), ('employee_uniqueid', 'String'), ('coporate_name', 'String'), ('document_number', 'String'), ('si_flag', 'String'), ('policy_end_date', 'Date'), ('policy_inception_date', 'Date'), ('policy_registration_date', 'Date'), ('staff_number', 'String'), ('created_by', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('agent_code', 'String'), ('application_form_id', 'String'), ('source_application', 'String'), ('loan_tenure', 'String'), ('loan_account_number', 'String'), ('bankaccountholdername', 'String'), ('gccsum_insured', 'String'), ('payment_mode', 'String')])
    # --- tPostgresqlInput tDBInput_16 (partner_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row23 = by_position(read_sql(f"""
SELECT
  customer_id AS partner_id,
  agent_code AS agent_code
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.partner_master
"""), ['partner_id', 'agent_code'])
    df_row23 = talend_schema(df_row23, [('partner_id', 'String'), ('agent_code', 'String')])
    # --- tPostgresqlInput tDBInput_17 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row24 = by_position(read_sql(f"""
SELECT
  employee_code,
  i_branch_name,
  emp_branch_code AS i_branch_code,
  sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'i_branch_name', 'i_branch_code', 'sub_channel_id'])
    df_row24 = talend_schema(df_row24, [('employee_code', 'String'), ('i_branch_name', 'String'), ('i_branch_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_18 (channel_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row25 = by_position(read_sql(f"""
SELECT
  sub_channel_id,
  sub_channel_name,
  channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'sub_channel_name', 'channel_name'])
    df_row25 = talend_schema(df_row25, [('sub_channel_id', 'String'), ('sub_channel_name', 'String'), ('channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_19 (agent_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row26 = by_position(read_sql(f"""
SELECT
  agent_code,
  agent_channel
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_master
"""), ['agent_code', 'agent_channel'])
    df_row26 = talend_schema(df_row26, [('agent_code', 'String'), ('agent_channel', 'String')])
    # --- tPostgresqlInput tDBInput_21 (external_employee_hierarchy)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row28 = by_position(read_sql(f"""
SELECT
  partner_fls,
  emp_h_level_1
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.external_employee_hierarchy
"""), ['partner_fls', 'emp_h_level_1'])
    df_row28 = talend_schema(df_row28, [('partner_fls', 'String'), ('emp_h_level_1', 'String')])
    # --- tPostgresqlInput tDBInput_22 (agent_hierarchy)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema_source
    df_row29 = by_position(read_sql(f"""
SELECT
  agent_code,
  agent_supervisor
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_hierarchy
"""), ['agent_code', 'agent_supervisor'])
    df_row29 = talend_schema(df_row29, [('agent_code', 'String'), ('agent_supervisor', 'String')])
    # --- tPostgresqlInput tDBInput_5 (application_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  application_number,
  application_form_id,
  coi_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  source_application LIKE 'CYPHER%'
"""), ['application_number', 'application_form_id', 'coi_number'])
    df_row8 = talend_schema(df_row8, [('application_number', 'String'), ('application_form_id', 'String'), ('coi_number', 'String')])
    # --- tMap tMap_7
    _m = df_row22.alias('row22')
    _lk = df_row23.alias('row23')
    _lk = dedupe_lookup(_lk, ['partner_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row22.customer_id")).eqNullSafe(F.col("row23.partner_id")), 'left')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row22.banca_branch_code")).eqNullSafe(F.col("row24.employee_code")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row24.sub_channel_id")).eqNullSafe(F.col("row25.sub_channel_id")), 'left')
    _lk = df_row26.alias('row26')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row22.agent_code")).eqNullSafe(F.col("row26.agent_code")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['partner_fls'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row22.partner_fls")).eqNullSafe(F.col("row28.partner_fls")), 'left')
    _lk = df_row29.alias('row29')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row23.agent_code")).eqNullSafe(F.col("row29.agent_code")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['application_number', 'application_form_id', 'coi_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row22.application_number")).eqNullSafe(F.col("row8.application_number")) & (F.col("row22.application_form_id")).eqNullSafe(F.col("row8.application_form_id")) & (F.col("row22.coi_number")).eqNullSafe(F.col("row8.coi_number")), 'left')
    _m = _m.withColumn("__var_emp_code", F.when(F.col("row22.banca_branch_code").isNotNull(), F.col("row22.banca_branch_code")).otherwise(F.when((F.col("row22.partner_fls").isNotNull() & F.coalesce(F.col("row22.partner_fls") == F.col("row28.partner_fls"), F.lit(False))), F.col("row28.emp_h_level_1")).otherwise(F.when((F.col("row26.agent_code").isNotNull() & F.coalesce(F.col("row26.agent_code") == F.col("row29.agent_code"), F.lit(False))), F.col("row29.agent_supervisor")).otherwise(F.lit(None)))))
    df_update_incremental = _m.filter((F.col("row8.application_number").isNotNull() & F.col("row8.coi_number").isNotNull())).select(
    F.lit('no').alias('deletion_status'),
    UPCASE(F.col("row22.source_application")).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.when(ISNULL(F.col("row22.application_id")), F.lit('NA')).otherwise(F.col("row22.application_id")).alias('application_id'),
    F.col("row22.application_number").alias('application_number'),
    F.col("row22.e_branch_code").alias('e_branch_code'),
    F.col("row22.partner_fls").alias('partner_fls'),
    F.col("row22.sp_code").alias('sp_code'),
    F.col("row22.bdr_code").alias('bdr_code'),
    F.col("row22.sm_code").alias('sm_code'),
    F.col("row22.plan_id").alias('plan_id'),
    F.col("row22.customer_id").alias('customer_id'),
    F.col("row22.business_type").alias('business_type'),
    F.col("__var_emp_code").alias('emp_code'),
    F.col("row22.business_model").alias('business_model'),
    F.col("row22.proposer_name").alias('proposer_name'),
    F.col("row22.product_type").alias('product_type'),
    F.col("row22.application_submission_date").alias('application_submission_date'),
    F.col("row22.application_logged_date").alias('application_logged_date'),
    F.col("row22.application_status").alias('application_status'),
    F.col("row22.application_cancellation_date").alias('application_cancellation_date'),
    F.col("row22.master_policynumber").alias('master_policynumber'),
    F.col("row22.si_type").alias('si_type'),
    F.col("row22.coi_number").alias('coi_number'),
    F.col("row22.source_system").alias('source_system'),
    F.col("row22.policy_nol").alias('policy_nol'),
    F.col("row22.gross_premium").alias('gross_premium'),
    F.col("row22.net_premium").alias('net_premium'),
    F.col("row22.application_si").alias('application_si'),
    F.col("row22.employee_uniqueid").alias('employee_uniqueid'),
    F.col("row22.coporate_name").alias('corporate_name'),
    F.col("row22.document_number").alias('document_number'),
    F.col("row22.si_flag").alias('si_flag'),
    F.col("row22.policy_end_date").alias('policy_end_date'),
    F.col("row22.policy_inception_date").alias('policy_inception_date'),
    F.col("row22.policy_registration_date").alias('policy_registration_date'),
    F.col("row22.staff_number").alias('staff_number'),
    F.col("row22.created_by").alias('created_by'),
    F.col("row22.create_datetime_src").alias('create_datetime_src'),
    F.col("row22.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row22.replicationdatetime").alias('replicationdatetime'),
    getCurrentDate().alias('last_updated_date_and_time_cypher_merged_tbl'),
    F.when(ISNULL(F.col("row22.application_form_id")), F.lit('NA')).otherwise(F.col("row22.application_form_id")).alias('application_form_id'),
    F.col("row23.partner_id").alias('partner_id'),
    F.col("row22.agent_code").alias('agent_code'),
    F.col("row24.i_branch_name").alias('i_branch_name'),
    F.col("row24.i_branch_code").alias('i_branch_code'),
    F.col("row25.sub_channel_name").alias('sub_channel_name'),
    F.col("row25.channel_name").alias('channel_name'),
    F.col("row26.agent_channel").alias('agent_channel'),
    F.col("row22.loan_tenure").alias('loan_tenure'),
    F.col("row22.loan_account_number").alias('loan_account_number'),
    F.col("row22.bankaccountholdername").alias('bankaccountholdername'),
    F.col("row22.gccsum_insured").alias('gccsum_insured'),
    F.col("row22.payment_mode").alias('payment_mode')
)
    df_insert_incremental = _m.filter((F.col("row8.application_number").isNull() & F.col("row8.coi_number").isNull())).select(
    F.lit('no').alias('deletion_status'),
    UPCASE(F.col("row22.source_application")).alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.when(ISNULL(F.col("row22.application_id")), F.lit('NA')).otherwise(F.col("row22.application_form_id")).alias('application_id'),
    F.col("row22.application_number").alias('application_number'),
    F.col("row22.e_branch_code").alias('e_branch_code'),
    F.col("row22.partner_fls").alias('partner_fls'),
    F.col("row22.sp_code").alias('sp_code'),
    F.col("row22.plan_id").alias('plan_id'),
    F.col("row22.customer_id").alias('customer_id'),
    F.col("row22.business_type").alias('business_type'),
    F.col("__var_emp_code").alias('emp_code'),
    F.col("row22.business_model").alias('business_model'),
    F.col("row22.proposer_name").alias('proposer_name'),
    F.col("row22.product_type").alias('product_type'),
    F.col("row22.application_submission_date").alias('application_submission_date'),
    F.col("row22.application_logged_date").alias('application_logged_date'),
    F.col("row22.application_status").alias('application_status'),
    F.col("row22.application_cancellation_date").alias('application_cancellation_date'),
    F.col("row22.master_policynumber").alias('master_policynumber'),
    F.col("row22.si_type").alias('si_type'),
    F.col("row22.coi_number").alias('coi_number'),
    F.col("row22.source_system").alias('source_system'),
    F.col("row22.policy_nol").alias('policy_nol'),
    F.col("row22.gross_premium").alias('gross_premium'),
    F.col("row22.net_premium").alias('net_premium'),
    F.col("row22.application_si").alias('application_si'),
    F.col("row22.employee_uniqueid").alias('employee_uniqueid'),
    F.col("row22.coporate_name").alias('corporate_name'),
    F.col("row22.document_number").alias('document_number'),
    F.col("row22.si_flag").alias('si_flag'),
    F.col("row22.policy_end_date").alias('policy_end_date'),
    F.col("row22.policy_inception_date").alias('policy_inception_date'),
    F.col("row22.policy_registration_date").alias('policy_registration_date'),
    F.col("row22.staff_number").alias('staff_number'),
    F.col("row22.created_by").alias('created_by'),
    F.col("row22.create_datetime_src").alias('create_datetime_src'),
    F.col("row22.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row22.replicationdatetime").alias('replicationdatetime'),
    F.col("row23.partner_id").alias('partner_id'),
    F.col("row22.agent_code").alias('agent_code'),
    F.col("row24.i_branch_name").alias('i_branch_name'),
    F.col("row24.i_branch_code").alias('i_branch_code'),
    F.col("row25.sub_channel_name").alias('sub_channel_name'),
    F.col("row25.channel_name").alias('channel_name'),
    F.col("row26.agent_channel").alias('agent_channel'),
    getCurrentDate().alias('last_updated_date_and_time_cypher_merged_tbl'),
    F.when(ISNULL(F.col("row22.application_form_id")), F.lit('NA')).otherwise(F.col("row22.application_form_id")).alias('application_form_id'),
    F.col("row22.loan_tenure").alias('loan_tenure'),
    F.col("row22.loan_account_number").alias('loan_account_number'),
    F.col("row22.bankaccountholdername").alias('bankaccountholdername'),
    F.col("row22.gccsum_insured").alias('gccsum_insured'),
    F.col("row22.payment_mode").alias('payment_mode')
)
    # --- tPostgresqlOutput tDBOutput_13 (application_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_insert_incremental.select(F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("sp_code").alias("sp_code"), F.col("plan_id").alias("plan_id"), F.col("customer_id").alias("customer_id"), F.col("business_type").alias("business_type"), F.col("emp_code").alias("emp_code"), F.col("business_model").alias("business_model"), F.col("proposer_name").alias("proposer_name"), F.col("product_type").alias("product_type"), F.col("application_submission_date").alias("application_submission_date"), F.col("application_logged_date").alias("application_logged_date"), F.col("application_status").alias("application_status"), F.col("application_cancellation_date").alias("application_cancellation_date"), F.col("master_policynumber").alias("master_policynumber"), F.col("si_type").alias("si_type"), F.col("coi_number").alias("coi_number"), F.col("source_system").alias("source_system"), F.col("policy_nol").alias("policy_nol"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("application_si").alias("application_si"), F.col("employee_uniqueid").alias("employee_uniqueid"), F.col("corporate_name").alias("corporate_name"), F.col("document_number").alias("document_number"), F.col("si_flag").alias("si_flag"), F.col("policy_end_date").alias("policy_end_date"), F.col("policy_inception_date").alias("policy_inception_date"), F.col("policy_registration_date").alias("policy_registration_date"), F.col("staff_number").alias("staff_number"), F.col("created_by").alias("created_by"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("partner_id").alias("partner_id"), F.col("agent_code").alias("agent_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("i_branch_code").alias("i_branch_code"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("channel_name").alias("channel_name"), F.col("agent_channel").alias("agent_channel"), F.col("last_updated_date_and_time_cypher_merged_tbl").alias("last_updated_date_and_time_cypher_merged_tbl"), F.col("application_form_id").alias("application_form_id"), F.col("loan_tenure").alias("loan_tenure"), F.col("loan_account_number").alias("loan_account_number"), F.col("bankaccountholdername").alias("bankaccountholdername"), F.col("gccsum_insured").alias("gccsum_insured"), F.col("payment_mode").alias("payment_mode")), _t, 'INSERT', keys=['application_number', 'coi_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8 (application_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_update_incremental.select(F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("sp_code").alias("sp_code"), F.col("bdr_code").alias("bdr_code"), F.col("sm_code").alias("sm_code"), F.col("plan_id").alias("plan_id"), F.col("customer_id").alias("customer_id"), F.col("business_type").alias("business_type"), F.col("emp_code").alias("emp_code"), F.col("business_model").alias("business_model"), F.col("proposer_name").alias("proposer_name"), F.col("product_type").alias("product_type"), F.col("application_submission_date").alias("application_submission_date"), F.col("application_logged_date").alias("application_logged_date"), F.col("application_status").alias("application_status"), F.col("application_cancellation_date").alias("application_cancellation_date"), F.col("master_policynumber").alias("master_policynumber"), F.col("si_type").alias("si_type"), F.col("coi_number").alias("coi_number"), F.col("source_system").alias("source_system"), F.col("policy_nol").alias("policy_nol"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("application_si").alias("application_si"), F.col("employee_uniqueid").alias("employee_uniqueid"), F.col("corporate_name").alias("corporate_name"), F.col("document_number").alias("document_number"), F.col("si_flag").alias("si_flag"), F.col("policy_end_date").alias("policy_end_date"), F.col("policy_inception_date").alias("policy_inception_date"), F.col("policy_registration_date").alias("policy_registration_date"), F.col("staff_number").alias("staff_number"), F.col("created_by").alias("created_by"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("last_updated_date_and_time_cypher_merged_tbl").alias("last_updated_date_and_time_cypher_merged_tbl"), F.col("application_form_id").alias("application_form_id"), F.col("partner_id").alias("partner_id"), F.col("agent_code").alias("agent_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("i_branch_code").alias("i_branch_code"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("channel_name").alias("channel_name"), F.col("agent_channel").alias("agent_channel"), F.col("loan_tenure").alias("loan_tenure"), F.col("loan_account_number").alias("loan_account_number"), F.col("bankaccountholdername").alias("bankaccountholdername"), F.col("gccsum_insured").alias("gccsum_insured"), F.col("payment_mode").alias("payment_mode")), _t, 'UPDATE', keys=['application_number', 'coi_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v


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
