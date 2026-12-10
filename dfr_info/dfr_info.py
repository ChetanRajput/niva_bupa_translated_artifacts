# Databricks notebook source
# Translated from Talend job dfr_info 2.9 (dfr_info/process/dfr_info_2.9.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'dfr_info'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'dbclass': 'String',
 'dbdriver': 'String',
 'dbusername': 'String',
 'javaurl': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'proceed_flag': 'Boolean',
 'last_load_date_control_lookup': 'String',
 'last_load_date_control_main': 'String',
 'where': 'String',
 'lookup_table_data_change': 'Boolean',
 'endloop': 'Boolean',
 'endtime': 'Date',
 'limit': 'Integer',
 'offset': 'Long',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'max_rejection_id': 'Integer',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbmainschema2': 'String',
 'targetdbmainschema3': 'String',
 'targetdbmainschema4': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'targetjavaurl1': 'String',
 'targetdbserver1': 'String',
 'targetdbport1': 'String',
 'targetdbdatabase1': 'String',
 'targetdbmainschema1': 'String',
 'targetdbusername1': 'String',
 'targetdblogschema1': 'String',
 'target_table_name1': 'String',
 'sourcedbmainschema1': 'String',
 'sourcedbmainschema3': 'String',
 'target_table_name_hist': 'String',
 'incremental_end_datetime': 'String',
 'control_table': 'String',
 'config_file_path': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'delta': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'maximus',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'dfr_info',
 'context_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'proceed_flag': None,
 'last_load_date_control_lookup': None,
 'last_load_date_control_main': None,
 'where': None,
 'lookup_table_data_change': None,
 'endloop': None,
 'endtime': None,
 'limit': None,
 'offset': None,
 'source_system2': None,
 'sourcedbmainschema2': 'UNO',
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'max_rejection_id': '0',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbmainschema2': None,
 'targetdbmainschema3': None,
 'targetdbmainschema4': None,
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'targetjavaurl1': None,
 'targetdbserver1': None,
 'targetdbport1': None,
 'targetdbdatabase1': None,
 'targetdbmainschema1': None,
 'targetdbusername1': None,
 'targetdblogschema1': None,
 'target_table_name1': None,
 'sourcedbmainschema1': 'cur_sales',
 'sourcedbmainschema3': 'cur_finance',
 'target_table_name_hist': 'dfr_info_hist',
 'incremental_end_datetime': None,
 'control_table': 'control_prod',
 'config_file_path': '"/home/nivanewbi/context_dfr_info.csv"',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'delta': 'dfr_info_delta'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword1 = get_secret(dbutils, 'targetdbpassword1', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # only comments
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_2 -> tJava_8
        sj_tJava_8()
    sj_tJava_5()  # SUBJOB_OK tJava_2 -> tJava_5

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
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
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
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

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_13()  # SUBJOB_OK tJava_3 -> tJava_13

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_1_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_15()  # SUBJOB_OK tJava_5 -> tJava_15

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_13_NB_LINE_INSERTED')

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    globalMap['recordCount'] = (globalMap.get('tDBOutput_1_NB_LINE_INSERTED') + globalMap.get('tDBOutput_1_NB_LINE_UPDATED'))

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_20()  # COMPONENT_OK tJava_7 -> tDBInput_20
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_11()  # COMPONENT_OK tJava_8 -> tDBInput_11
    sj_tSetGlobalVar_3()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_3

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    globalMap['tDBOutput_13_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
    globalMap['recordCount'] = int('0')
    context.source_table_name = 'MR_MRREWNXLS01_HIST'
    context.proceed_flag = False
    context.lookup_table_data_change = False
    globalMap['tDBOutput_5_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_INSERTED'] = int('0')
    globalMap['rejectionCount'] = int('0')
    context.max_rejection_id = 0
    context.last_load_date_control_main = '1900-01-01 00:00:00'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_src)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_1 -> tJava_11
        raise
    sj_tDBConnection_7()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_7

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_5()  # COMPONENT_OK tDBConnection_4 -> tDBConnection_5

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # COMPONENT_OK tDBClose_1 -> tDBClose_4

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_5()  # COMPONENT_OK tDBClose_3 -> tDBClose_5

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
SELECT
  MIN(ab.last_load_date) AS last_load_date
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
) AS ab /* select '2025-08-18 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss', input_row['last_load_date'])
            context.incrementalload = True
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_4()  # COMPONENT_OK tJavaRow_2 -> tJava_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.target_table_name), ' :'), context.last_load_date)))
    print(jstr(jconcat('incremental load : ', context.incrementalload)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # only comments
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_1
    sj_tJava_9()  # SUBJOB_OK tJava_6 -> tJava_9

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    # COMPONENT_OK -> tDBInput_7 is deactivated
    sj_tJava_2()  # SUBJOB_OK tJava_13 -> tJava_2

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (rejected_records)
    # tPostgresqlInput tDBInput_7 is deactivated in Talend
    # --- tJavaRow tJavaRow_3 (max_rejection_id)
    # tJavaRow tJavaRow_3 is deactivated in Talend
    pass

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # COMPONENT_OK tDBClose_4 -> tDBClose_3

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row22 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_12 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row22.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_1 -> tDBRow_1

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tDBConnection_7():
    """Talend subjob starting at tDBConnection_7."""
    globalMap["__current_component"] = 'tDBConnection_7'
    try:
        # --- tPostgresqlConnection tDBConnection_7 (postgre_ods)
        # tPostgresqlConnection tDBConnection_7: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_1()  # SUBJOB_ERROR tDBConnection_7 -> tJava_1
        raise
    sj_tDBConnection_4()  # COMPONENT_OK tDBConnection_7 -> tDBConnection_4

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    sj_tDBInput_18()  # COMPONENT_OK tJava_15 -> tDBInput_18
    sj_tJava_6()  # SUBJOB_OK tJava_15 -> tJava_6

def sj_tDBInput_18():
    """Talend subjob starting at tDBInput_18."""
    globalMap["__current_component"] = 'tDBInput_18'
    # --- tPostgresqlInput tDBInput_18 (max_date)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row16 = by_position(read_sql(f"""
SELECT
  MAX(upd_datetime_src) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
"""), ['last_load_date'])
    df_row16 = talend_schema(df_row16, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row16.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row16 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDBInput_10():
    """Talend subjob starting at tDBInput_10."""
    globalMap["__current_component"] = 'tDBInput_10'
    # --- tPostgresqlInput tDBInput_10
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
WITH ranked_policies AS (
  SELECT
    `MR_MRREWNXLS01_HIST`.`NET_PREM_TWO_YEAR_Z2` AS net_premium_two_year_z2,
    `MR_MRREWNXLS01_HIST`.`GROSS_PREM_TWO_YEAR_Z2` AS gross_premium_two_year_z2,
    `MR_MRREWNXLS01_HIST`.`NET_PREM_Z2` AS net_premium_z2,
    `MR_MRREWNXLS01_HIST`.`GROSS_PREM_Z2` AS gross_premium_z2,
    `MR_MRREWNXLS01_HIST`.`O_S_NET_PREM_TWO_YR` AS online_staff_net_premium_two_yr,
    `MR_MRREWNXLS01_HIST`.`O_S_NET_PREM_THREE_YR` AS online_staff_net_premium_three_yr,
    `MR_MRREWNXLS01_HIST`.`O_S_NET_PREM` AS online_staff_net_premium,
    `MR_MRREWNXLS01_HIST`.`O_S_GROSS_PREM_TWO_YR` AS online_staff_gross_premium_two_yr,
    `MR_MRREWNXLS01_HIST`.`O_S_GROSS_PREM_THREE_YR` AS online_staff_gross_premium_three_yr,
    `MR_MRREWNXLS01_HIST`.`O_S_GROSS_PREM` AS online_staff_gross_premium,
    `MR_MRREWNXLS01_HIST`.`POLICY_NUMBER`, /*      \"MR_MRREWNXLS01_HIST\".\"APP_NO\", */ /*      \"MR_MRREWNXLS01_HIST\".\"PIVOTAL_APP_ID\", */
    `MR_MRREWNXLS01_HIST`.`PIVOTAL_ID`,
    `MR_MRREWNXLS01_HIST`.`TERM_DATE`,
    `MR_MRREWNXLS01_HIST`.`INSURED_COUNT`,
    `MR_MRREWNXLS01_HIST`.`PLAN_DESC`,
    `MR_MRREWNXLS01_HIST`.`PLAN_ID`,
    `MR_MRREWNXLS01_HIST`.`PROD_TYPE`,
    `MR_MRREWNXLS01_HIST`.`BILL_CYCLE`,
    `MR_MRREWNXLS01_HIST`.`INTERMEDIARY`,
    `MR_MRREWNXLS01_HIST`.`SG_SI_PREMIUM`,
    `MR_MRREWNXLS01_HIST`.`GROSS_PREM`,
    `MR_MRREWNXLS01_HIST`.`RENEWAL_SPLIT_CHECK`,
    `MR_MRREWNXLS01_HIST`.`CRT_DATE`, /*     \"MR_MRREWNXLS01_HIST\".\"NO_CLAIM_BONUS\", */
    `MR_MRREWNXLS01_HIST`.`UPD_DATE`,
    `MR_MRREWNXLS01_HIST`.`REPLICATIONDATETIME`,
    CAST(COALESCE(NULLIF(`MR_MRREWNXLS01_HIST`.`NO_CLAIM_BONUS`, ''), '0') AS DECIMAL) AS no_claim_bonus,
    ROW_NUMBER() OVER (
      PARTITION BY `POLICY_NUMBER`
      ORDER BY (
        CASE WHEN `PROPOSER_RELATION` = 'Self' THEN 1 ELSE 0 END
      ) DESC NULLS FIRST, `CRT_DATE` DESC NULLS FIRST
    ) AS rn_latest,
    ROW_NUMBER() OVER (
      PARTITION BY `MR_MRREWNXLS01_HIST`.`POLICY_NUMBER`
      ORDER BY `MR_MRREWNXLS01_HIST`.`CRT_DATE` ASC NULLS LAST
    ) AS rn_oldest
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MRREWNXLS01_HIST
  /* WHERE \"PROPOSER_RELATION\"='Self' */
  WHERE
    `MR_MRREWNXLS01_HIST`.`POLICY_NUMBER` IN (
      SELECT
        policy_number
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}`
    )
)
SELECT
  rp_latest.net_premium_two_year_z2,
  rp_latest.gross_premium_two_year_z2,
  rp_latest.net_premium_z2,
  rp_latest.gross_premium_z2,
  rp_latest.online_staff_net_premium_two_yr,
  rp_latest.online_staff_net_premium_three_yr,
  rp_latest.online_staff_net_premium,
  rp_latest.online_staff_gross_premium_two_yr,
  rp_latest.online_staff_gross_premium_three_yr,
  rp_latest.online_staff_gross_premium,
  rp_latest.`POLICY_NUMBER`, /*    rp_latest.\"APP_NO\", */ /*    rp_latest.\"PIVOTAL_APP_ID\", */
  rp_latest.`PIVOTAL_ID`,
  rp_latest.`TERM_DATE`,
  rp_latest.`INSURED_COUNT`,
  rp_latest.`PLAN_DESC`,
  rp_latest.`PLAN_ID`,
  rp_latest.`PROD_TYPE`,
  rp_latest.`BILL_CYCLE`,
  rp_latest.`INTERMEDIARY`,
  rp_latest.`SG_SI_PREMIUM`,
  rp_latest.`GROSS_PREM`,
  rp_latest.`RENEWAL_SPLIT_CHECK`,
  rp_oldest.`CRT_DATE`, /*  rp_latest.\"NO_CLAIM_BONUS\", */ /* AS oldest_crt_date,   -- Oldest created date */
  rp_latest.`UPD_DATE`, /* rp_latest.\"CRT_DATE\" AS latest_crt_date,   -- Latest created date */
  rp_latest.`REPLICATIONDATETIME`,
  rp_latest.`no_claim_bonus`
FROM ranked_policies AS rp_latest
JOIN ranked_policies AS rp_oldest
  ON rp_latest.`POLICY_NUMBER` = rp_oldest.`POLICY_NUMBER`
WHERE
  rp_latest.rn_latest = 1 AND rp_oldest.rn_oldest = 1
"""), ['net_premium_two_year_z2', 'gross_premium_two_year_z2', 'net_premium_z2', 'gross_premium_z2', 'online_staff_net_premium_two_yr', 'online_staff_net_premium_three_yr', 'online_staff_net_premium', 'online_staff_gross_premium_two_yr', 'online_staff_gross_premium_three_yr', 'online_staff_gross_premium', 'POLICY_NUMBER', 'PIVOTAL_ID', 'TERM_DATE', 'INSURED_COUNT', 'PLAN_DESC', 'PLAN_ID', 'PROD_TYPE', 'BILL_CYCLE', 'INTERMEDIARY', 'SG_SI_PREMIUM', 'GROSS_PREM', 'RENEWAL_SPLIT_CHECK', 'CRT_DATE', 'UPD_DATE', 'REPLICATIONDATETIME', 'no_claim_bonus'])
    df_row2 = talend_schema(df_row2, [('net_premium_two_year_z2', 'String'), ('gross_premium_two_year_z2', 'String'), ('net_premium_z2', 'String'), ('gross_premium_z2', 'String'), ('online_staff_net_premium_two_yr', 'String'), ('online_staff_net_premium_three_yr', 'String'), ('online_staff_net_premium', 'String'), ('online_staff_gross_premium_two_yr', 'String'), ('online_staff_gross_premium_three_yr', 'String'), ('online_staff_gross_premium', 'String'), ('POLICY_NUMBER', 'String'), ('PIVOTAL_ID', 'String'), ('TERM_DATE', 'String'), ('INSURED_COUNT', 'String'), ('PLAN_DESC', 'String'), ('PLAN_ID', 'String'), ('PROD_TYPE', 'String'), ('BILL_CYCLE', 'String'), ('INTERMEDIARY', 'String'), ('SG_SI_PREMIUM', 'String'), ('GROSS_PREM', 'String'), ('RENEWAL_SPLIT_CHECK', 'String'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('REPLICATIONDATETIME', 'Date'), ('no_claim_bonus', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_12
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row7 = by_position(read_sql(f"""
SELECT
  a.`application_logged_date`,
  a.`application_id`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master AS a
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}` AS b
  ON a.application_id = b.application_id
WHERE
  b.application_id IS NOT NULL /* where \"application_id\" in (select application_id from  \"{context.targetdblogschema}\".dfr_info_delta_preprod where application_id is not null) */ /* where \"updated_date\" >= CURRENT_DATE - INTERVAL '1 week' */
"""), ['application_logged_date', 'application_id'])
    df_row7 = talend_schema(df_row7, [('application_logged_date', 'Date'), ('application_id', 'String')])
    # --- tPostgresqlInput tDBInput_13
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row11 = by_position(read_sql(f"""
SELECT
  `policy_product`.`policy_number`,
  `policy_product`.`name_of_the_product`,
  `policy_product`.`card_type_variant`,
  `policy_product`.`product_version`,
  `policy_product`.`si_type`,
  `policy_product`.`product_name`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}` AS b
  ON `policy_product`.policy_number = b.policy_number /* where \"policy_product\".\"policy_number\"  in (select policy_number from  \"{context.targetdblogschema}\".dfr_info_delta_preprod) */ /* where \"last_updated_date_and_time\" >= CURRENT_DATE - INTERVAL '2 days' */
"""), ['policy_number', 'name_of_the_product', 'card_type_variant', 'product_version', 'si_type', 'product_name'])
    df_row11 = talend_schema(df_row11, [('policy_number', 'String'), ('name_of_the_product', 'String'), ('card_type_variant', 'String'), ('product_version', 'String'), ('si_type', 'String'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_14
    # schema UNO resolved at translation time from context.sourcedbmainschema2
    # schema UNO resolved at translation time from context.sourcedbmainschema2
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row12 = by_position(read_sql(f"""
/* SELECT */
/*	a.\"mbh_appforyourself\", */
/*	a.\"mbh_policynumber\" */
/* FROM \"{context.sourcedbmainschema2}\".\"mbh_policyBase\" a */
/* inner join \"{context.targetdblogschema}\".\"{context.delta}\" b on a.mbh_policynumber=b.policy_number */
SELECT
  a.mbh_appforyourself,
  b.mbh_policynumber
FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase AS a
LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase AS b
  ON a.mbh_masterpolicyno = b.`mbh_policyId`
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}` AS c
  ON b.mbh_policynumber = c.policy_number
WHERE
  a.mbh_appforyourself IS NOT NULL
"""), ['mbh_appforyourself', 'mbh_policynumber'])
    df_row12 = talend_schema(df_row12, [('mbh_appforyourself', 'String'), ('mbh_policynumber', 'String')])
    # --- tPostgresqlInput tDBInput_15
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row14 = by_position(read_sql(f"""
SELECT
  `financialreceipt`.`mode_of_payment`,
  `financialreceipt`.`transaction_date`,
  `financialreceiptdetails`.`application_id`
FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
INNER JOIN `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails
  ON CAST((
    `financialreceipt`.`receipt_id`
  ) AS STRING) = `financialreceiptdetails`.`receipt_id`
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}` AS b
  ON `financialreceiptdetails`.`application_id` = b.application_id
WHERE
  `financialreceipt`.`source_application` = 'libra'
  AND b.application_id IS NOT NULL /* and \"financialreceiptdetails\".\"application_id\" in (select application_id from  \"{context.targetdblogschema}\".dfr_info_delta_preprod where application_id is not null) */
"""), ['mode_of_payment', 'transaction_date', 'application_id'])
    df_row14 = talend_schema(df_row14, [('mode_of_payment', 'String'), ('transaction_date', 'Date'), ('application_id', 'String')])
    # --- tPostgresqlInput tDBInput_8
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row1 = by_position(read_sql(f"""
SELECT
  `policy_master`.`policy_status`,
  `policy_master`.`policy_start_date`,
  `policy_master`.`policy_end_date`,
  `policy_master`.`policy_si`,
  `policy_master`.`i_branch_code`,
  `policy_master`.`agent_code`,
  `policy_master`.`policy_issuance_date`,
  `policy_master`.`channel_name`,
  `policy_master`.`business_model`,
  `policy_master`.`policy_number`,
  `policy_master`.`application_id`,
  `policy_master`.`application_no`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}` AS b
  ON `policy_master`.policy_number = b.policy_number /* where \"policy_master\".\"policy_number\" in (select policy_number from  \"{context.targetdblogschema}\".dfr_info_delta_preprod) */ /* where \"policy_master\".\"upd_date\" >= CURRENT_DATE - INTERVAL '1 week' */
"""), ['policy_status', 'policy_start_date', 'policy_end_date', 'policy_si', 'i_branch_code', 'agent_code', 'policy_issuance_date', 'channel_name', 'business_model', 'policy_number', 'application_id', 'application_no'])
    df_row1 = talend_schema(df_row1, [('policy_status', 'String'), ('policy_start_date', 'Date'), ('policy_end_date', 'Date'), ('policy_si', 'BigDecimal'), ('i_branch_code', 'String'), ('agent_code', 'String'), ('policy_issuance_date', 'Date'), ('channel_name', 'String'), ('business_model', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('application_no', 'String')])
    # --- tMap tMap_4
    _m = df_row2.alias('row2')
    _lk = df_row1.alias('row1')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.POLICY_NUMBER")).eqNullSafe(F.col("row1.policy_number")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['mbh_policynumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.POLICY_NUMBER")).eqNullSafe(F.col("row12.mbh_policynumber")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_id")).eqNullSafe(F.col("row7.application_id")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_id")).eqNullSafe(F.col("row14.application_id")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.POLICY_NUMBER")).eqNullSafe(F.col("row11.policy_number")), 'left')
    df_main = _m.select(
    F.col("row1.application_no").alias('Due_Application_Number'),
    F.col("row1.application_id").alias('Due_Application_ID'),
    F.col("row7.application_logged_date").alias('Due_Application_logged_date'),
    F.col("row2.POLICY_NUMBER").alias('Due_Policy_number'),
    F.col("row2.PIVOTAL_ID").alias('Due_Customer_ID'),
    F.col("row1.policy_status").alias('Due_policy_status'),
    F.col("row1.policy_start_date").alias('Due_Policy_Start_Date'),
    F.col("row1.policy_end_date").alias('Due_Policy_End_Date'),
    F.when((~ISNULL(F.col("row2.TERM_DATE"))), parseDate('dd/MM/yyyy', F.col("row2.TERM_DATE"))).otherwise(F.lit(None)).alias('Due_Renewal_Date'),
    F.when((~ISNULL(F.col("row2.INSURED_COUNT"))), F.col("row2.INSURED_COUNT").cast("int")).otherwise(F.lit(None)).alias('Due_Policy_NOL'),
    F.col("row2.PLAN_DESC").alias('Due_Product_Name_Desc'),
    F.col("row2.PLAN_ID").alias('Due_Plan_ID'),
    F.col("row2.PROD_TYPE").alias('Due_Product_Code'),
    _stub("E3480634ca5").alias('Due_Policy_Tenure'),
    F.col("row2.INTERMEDIARY").alias('Due_Agent_Channel'),
    F.when((~ISNULL(F.col("row2.SG_SI_PREMIUM"))), F.col("row2.SG_SI_PREMIUM").cast("decimal(38,10)")).otherwise(F.lit(None)).alias('Due_safe_gaurd_premium'),
    F.when(((~ISNULL(F.col("row2.GROSS_PREM"))) & (~(F.length(F.col("row2.GROSS_PREM")) == 0))), F.col("row2.GROSS_PREM").cast("decimal(38,10)")).otherwise(F.lit(None)).alias('Due_Policy_GWP'),
    F.when((~ISNULL(F.col("row2.RENEWAL_SPLIT_CHECK"))), F.coalesce(F.lower(F.col("row2.RENEWAL_SPLIT_CHECK")) == F.lit("true"), F.lit(False))).otherwise(F.lit(None)).alias('Due_Split_flag'),
    F.col("row1.policy_si").alias('Due_Policy_SI'),
    F.col("row12.mbh_appforyourself").alias('Payment_Url'),
    F.col("row1.i_branch_code").alias('i_branch_code'),
    F.col("row1.agent_code").alias('Agent_Code'),
    F.col("row2.no_claim_bonus").alias('NO_CLAIM_BONUS'),
    F.col("row11.name_of_the_product").alias('Due_Name_of_the_Product'),
    F.col("row11.card_type_variant").alias('Due_Variant'),
    F.col("row1.policy_issuance_date").alias('Due_Policy_Issuance_Date'),
    F.col("row1.channel_name").alias('Due_CHANNEL_NAME'),
    F.col("row1.business_model").alias('due_Business_Model'),
    F.col("row1.agent_code").alias('Due_AGENT_CODE'),
    F.col("row11.product_version").alias('due_Product_Version'),
    F.col("row14.mode_of_payment").alias('due_Mode_Of_Payment'),
    F.col("row14.transaction_date").alias('due_Date_Of_Payment'),
    F.col("row11.si_type").alias('Due_SI_Type'),
    F.lit(None).alias('Claim_Taken'),
    F.col("row2.CRT_DATE").alias('Create_DateTime_src'),
    F.col("row2.UPD_DATE").alias('Upd_DateTime_Src'),
    F.col("row2.REPLICATIONDATETIME").alias('REPLICATIONDATETIME'),
    F.lit('N').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row11.product_name").alias('due_product_name'),
    F.col("row2.net_premium_two_year_z2").alias('net_premium_two_year_z2'),
    F.col("row2.gross_premium_two_year_z2").alias('gross_premium_two_year_z2'),
    F.col("row2.net_premium_z2").alias('net_premium_z2'),
    F.col("row2.gross_premium_z2").alias('gross_premium_z2'),
    F.col("row2.online_staff_net_premium_two_yr").alias('online_staff_net_premium_two_yr'),
    F.col("row2.online_staff_net_premium_three_yr").alias('online_staff_net_premium_three_yr'),
    F.col("row2.online_staff_net_premium").alias('online_staff_net_premium'),
    F.col("row2.online_staff_gross_premium_two_yr").alias('online_staff_gross_premium_two_yr'),
    F.col("row2.online_staff_gross_premium_three_yr").alias('online_staff_gross_premium_three_yr'),
    F.col("row2.online_staff_gross_premium").alias('online_staff_gross_premium')
)
    # --- tMap tMap_5
    _m = df_main.alias('main')
    _m = _m.withColumn("__var_Due_Policy_number", F.when(ISNULL(F.col("main.Due_Policy_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_Upd_DateTime_Src", F.when(ISNULL(F.col("main.Upd_DateTime_Src")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_Due_Policy_number_msg", F.when((F.col("__var_Due_Policy_number") == F.lit(False)), F.lit('Due_Policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_Upd_DateTime_Src_msg", F.when((F.col("__var_Upd_DateTime_Src") == F.lit(False)), F.lit('Upd_DateTime_Src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_Due_Policy_number") == F.lit(True)) & (F.col("__var_Upd_DateTime_Src") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_Due_Policy_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_Due_Policy_number_msg"), F.lit(' is null ; '))), F.when((F.col("__var_Upd_DateTime_Src_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_Upd_DateTime_Src_msg"), F.lit(' is null ; ')))))
    _m = _m.withColumn("__var_flag", F.when(F.col("__var_rejection_reason").contains(F.lit('is null')), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_Due_Policy_number_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_Due_Policy_number_msg")), F.when((F.col("__var_Upd_DateTime_Src_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_Upd_DateTime_Src_msg")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_inc_target = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("main.Due_Application_Number").alias('due_application_number'),
    F.col("main.Due_Application_ID").alias('due_application_id'),
    F.col("main.Due_Application_logged_date").alias('due_application_logged_date'),
    F.col("main.Due_Policy_number").alias('due_policy_number'),
    F.col("main.Due_Customer_ID").alias('due_customer_id'),
    F.col("main.Due_policy_status").alias('due_policy_status'),
    F.col("main.Due_Policy_Start_Date").alias('due_policy_start_date'),
    F.col("main.Due_Policy_End_Date").alias('due_policy_end_date'),
    F.col("main.Due_Renewal_Date").alias('due_renewal_date'),
    F.col("main.Due_Policy_NOL").alias('due_policy_nol'),
    F.col("main.Due_Product_Name_Desc").alias('due_product_name_desc'),
    F.col("main.Due_Plan_ID").alias('due_plan_id'),
    F.col("main.Due_Product_Code").alias('due_product_code'),
    F.col("main.Due_Policy_Tenure").alias('due_policy_tenure'),
    F.col("main.Due_Agent_Channel").alias('due_agent_channel'),
    F.col("main.Due_safe_gaurd_premium").alias('due_safe_gaurd_premium'),
    F.col("main.Due_Policy_GWP").alias('due_policy_gwp'),
    F.col("main.Due_Split_flag").alias('due_split_flag'),
    F.col("main.Due_Policy_SI").alias('due_policy_si'),
    F.col("main.Payment_Url").alias('payment_url'),
    F.col("main.i_branch_code").alias('i_branch_code'),
    F.col("main.Agent_Code").alias('agent_code'),
    F.col("main.NO_CLAIM_BONUS").alias('no_claim_bonus'),
    F.col("main.Due_Name_of_the_Product").alias('due_name_of_the_product'),
    F.col("main.Due_Variant").alias('due_variant'),
    F.col("main.Due_Policy_Issuance_Date").alias('due_policy_issuance_date'),
    F.col("main.Due_CHANNEL_NAME").alias('due_channel_name'),
    F.col("main.due_Business_Model").alias('due_business_model'),
    F.col("main.Due_AGENT_CODE").alias('due_agent_code'),
    F.col("main.due_Product_Version").alias('due_product_version'),
    F.col("main.due_Mode_Of_Payment").alias('due_mode_of_payment'),
    F.col("main.due_Date_Of_Payment").alias('due_date_of_payment'),
    F.col("main.Due_SI_Type").alias('due_si_type'),
    F.col("main.Claim_Taken").alias('claim_taken'),
    F.col("main.Create_DateTime_src").alias('create_datetime_src'),
    F.col("main.Upd_DateTime_Src").alias('upd_datetime_src'),
    F.col("main.REPLICATIONDATETIME").alias('replication_date'),
    F.when(F.coalesce(F.col("main.deletion_status") == F.lit('N'), F.lit(False)), F.lit(False)).otherwise(F.lit(True)).alias('deletion_status'),
    F.col("main.source_application").alias('source_application'),
    F.col("main.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("main.due_product_name").alias('due_product_name'),
    F.col("main.net_premium_two_year_z2").alias('net_premium_two_year_z2'),
    F.col("main.gross_premium_two_year_z2").alias('gross_premium_two_year_z2'),
    F.col("main.net_premium_z2").alias('net_premium_z2'),
    F.col("main.gross_premium_z2").alias('gross_premium_z2'),
    F.col("main.online_staff_net_premium_two_yr").alias('online_staff_net_premium_two_yr'),
    F.col("main.online_staff_net_premium_three_yr").alias('online_staff_net_premium_three_yr'),
    F.col("main.online_staff_net_premium").alias('online_staff_net_premium'),
    F.col("main.online_staff_gross_premium_two_yr").alias('online_staff_gross_premium_two_yr'),
    F.col("main.online_staff_gross_premium_three_yr").alias('online_staff_gross_premium_three_yr'),
    F.col("main.online_staff_gross_premium").alias('online_staff_gross_premium')
)
    df_inc_mandatory_rejects = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.when((~ISNULL(F.col("main.Due_Policy_number"))), F.lit('')).otherwise(F.col("main.Due_Policy_number")).alias('due_policy_number')
)
    # --- tPostgresqlOutput tDBOutput_1 (dfr_info)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_inc_target.select(F.col("due_application_number").alias("due_application_number"), F.col("due_application_id").alias("due_application_id"), F.col("due_application_logged_date").alias("due_application_logged_date"), F.col("due_policy_number").alias("due_policy_number"), F.col("due_customer_id").alias("due_customer_id"), F.col("due_policy_status").alias("due_policy_status"), F.col("due_policy_start_date").alias("due_policy_start_date"), F.col("due_policy_end_date").alias("due_policy_end_date"), F.col("due_renewal_date").alias("due_renewal_date"), F.col("due_policy_nol").alias("due_policy_nol"), F.col("due_product_name_desc").alias("due_product_name_desc"), F.col("due_plan_id").alias("due_plan_id"), F.col("due_product_code").alias("due_product_code"), F.col("due_policy_tenure").alias("due_policy_tenure"), F.col("due_agent_channel").alias("due_agent_channel"), F.col("due_safe_gaurd_premium").alias("due_safe_gaurd_premium"), F.col("due_policy_gwp").alias("due_policy_gwp"), F.col("due_split_flag").alias("due_split_flag"), F.col("due_policy_si").alias("due_policy_si"), F.col("payment_url").alias("payment_url"), F.col("i_branch_code").alias("i_branch_code"), F.col("agent_code").alias("agent_code"), F.col("no_claim_bonus").alias("no_claim_bonus"), F.col("due_name_of_the_product").alias("due_name_of_the_product"), F.col("due_variant").alias("due_variant"), F.col("due_policy_issuance_date").alias("due_policy_issuance_date"), F.col("due_channel_name").alias("due_channel_name"), F.col("due_business_model").alias("due_business_model"), F.col("due_agent_code").alias("due_agent_code"), F.col("due_product_version").alias("due_product_version"), F.col("due_mode_of_payment").alias("due_mode_of_payment"), F.col("due_date_of_payment").alias("due_date_of_payment"), F.col("due_si_type").alias("due_si_type"), F.col("claim_taken").alias("claim_taken"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replication_date").alias("replication_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("due_product_name").alias("due_product_name"), F.col("net_premium_two_year_z2").alias("net_premium_two_year_z2"), F.col("gross_premium_two_year_z2").alias("gross_premium_two_year_z2"), F.col("net_premium_z2").alias("net_premium_z2"), F.col("gross_premium_z2").alias("gross_premium_z2"), F.col("online_staff_net_premium_two_yr").alias("online_staff_net_premium_two_yr"), F.col("online_staff_net_premium_three_yr").alias("online_staff_net_premium_three_yr"), F.col("online_staff_net_premium").alias("online_staff_net_premium"), F.col("online_staff_gross_premium_two_yr").alias("online_staff_gross_premium_two_yr"), F.col("online_staff_gross_premium_three_yr").alias("online_staff_gross_premium_three_yr"), F.col("online_staff_gross_premium").alias("online_staff_gross_premium")), _t, 'UPDATE_OR_INSERT', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row13 = write_json_field(df_inc_mandatory_rejects, 'root', root_tag='rootTag', remove_root=False, elements=[('due_policy_number', 'due_policy_number', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('due_policy_number', 'due_policy_number'), ('root', 'rejection_reason')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'due_policy_number'])
    # --- tMap tMap_6
    _m = df_row13.alias('row13')
    df_inc_mandatory_rejected = _m.select(
    F.col("row13.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row13.source_field").alias('source_field'),
    F.col("row13.root").alias('rejected_record'),
    F.col("row13.rejection_reason").alias('rejection_reason'),
    F.lit('dfr_info_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_3 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_inc_mandatory_rejected.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBInput_19()  # SUBJOB_OK tDBInput_10 -> tDBInput_19

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    # --- tPostgresqlConnection tDBConnection_5 (postgre_src_log_db)
    # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBClose_5():
    """Talend subjob starting at tDBClose_5."""
    globalMap["__current_component"] = 'tDBClose_5'
    # --- tPostgresqlClose tDBClose_5 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_5: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_16():
    """Talend subjob starting at tDBInput_16."""
    globalMap["__current_component"] = 'tDBInput_16'
    # --- tPostgresqlInput tDBInput_16
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row17 = by_position(read_sql(f"""
SELECT
  a.policy_number,
  b.application_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master AS b
  ON a.application_id = b.application_id
LEFT JOIN `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails AS c
  ON c.application_id = b.application_id
WHERE
  (
    a.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
UNION ALL
SELECT
  a.policy_number,
  b.application_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master AS b
  ON a.application_id = b.application_id
LEFT JOIN `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails AS c
  ON c.application_id = b.application_id
WHERE
  (
    b.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR b.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
UNION ALL
SELECT
  a.policy_number,
  b.application_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master AS b
  ON a.application_id = b.application_id
LEFT JOIN `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails AS c
  ON c.application_id = b.application_id
WHERE
  (
    c.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR c.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
UNION ALL
SELECT
  a.policy_number,
  b.application_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master AS b
  ON a.application_id = b.application_id
LEFT JOIN `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails AS c
  ON c.application_id = b.application_id
WHERE
  a.policy_number IN (
    SELECT
      policy_number
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}`
    WHERE
      flag = 0
  )
"""), ['policy_number', 'application_id'])
    df_row17 = talend_schema(df_row17, [('policy_number', 'String'), ('application_id', 'String')])
    # --- tMap tMap_8
    _m = df_row17.alias('row17')
    df_out1 = _m.select(
    F.col("row17.policy_number").alias('policy_number'),
    F.col("row17.application_id").alias('application_id')
)
    df_out2 = _m.select(
    F.col("row17.policy_number").alias('policy_number'),
    F.col("row17.application_id").alias('application_id'),
    F.lit(1).alias('flag')
)
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_out1, ['policy_number', 'application_id'], case_sensitive=False)
    df_row18 = _uniq
    # --- tPostgresqlOutput tDBOutput_10 (dfr_info_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row18.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tUniqRow tUniqRow_2
    _uniq, _dups = tUniqRow(df_out2, ['policy_number', 'application_id', 'flag'], case_sensitive=False)
    df_row19 = _uniq
    # --- tPostgresqlOutput tDBOutput_14 (dfr_info_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta}"
    _res = write_delta(df_row19.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("flag").alias("flag")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v
    sj_tDBRow_2()  # SUBJOB_OK tDBInput_16 -> tDBRow_2

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (dfr_info_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name_hist}` (
  due_application_number,
  due_application_id,
  due_application_logged_date,
  due_policy_number,
  due_customer_id,
  due_policy_status,
  due_policy_start_date,
  due_policy_end_date,
  due_renewal_date,
  due_policy_nol,
  due_product_name_desc,
  due_plan_id,
  due_product_code,
  due_policy_tenure,
  due_agent_channel,
  due_safe_gaurd_premium,
  due_policy_gwp,
  due_split_flag,
  due_policy_si,
  payment_url,
  i_branch_code,
  agent_code,
  no_claim_bonus,
  due_name_of_the_product,
  due_variant,
  due_policy_issuance_date,
  due_channel_name,
  due_business_model,
  due_agent_code,
  due_product_version,
  due_mode_of_payment,
  due_date_of_payment,
  due_si_type,
  claim_taken,
  create_datetime_src,
  upd_datetime_src,
  replication_date,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  due_product_name,
  net_premium_two_year_z2,
  gross_premium_two_year_z2,
  net_premium_z2,
  gross_premium_z2,
  online_staff_net_premium_two_yr,
  online_staff_net_premium_three_yr,
  online_staff_net_premium,
  online_staff_gross_premium_two_yr,
  online_staff_gross_premium_three_yr,
  online_staff_gross_premium
)
SELECT
  due_application_number,
  due_application_id,
  due_application_logged_date,
  due_policy_number,
  due_customer_id,
  due_policy_status,
  due_policy_start_date,
  due_policy_end_date,
  due_renewal_date,
  due_policy_nol,
  due_product_name_desc,
  due_plan_id,
  due_product_code,
  due_policy_tenure,
  due_agent_channel,
  due_safe_gaurd_premium,
  due_policy_gwp,
  due_split_flag,
  due_policy_si,
  payment_url,
  i_branch_code,
  agent_code,
  no_claim_bonus,
  due_name_of_the_product,
  due_variant,
  due_policy_issuance_date,
  due_channel_name,
  due_business_model,
  due_agent_code,
  due_product_version,
  due_mode_of_payment,
  due_date_of_payment,
  due_si_type,
  claim_taken,
  create_datetime_src,
  upd_datetime_src,
  replication_date,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  due_product_name,
  net_premium_two_year_z2,
  gross_premium_two_year_z2,
  net_premium_z2,
  gross_premium_z2,
  online_staff_net_premium_two_yr,
  online_staff_net_premium_three_yr,
  online_staff_net_premium,
  online_staff_gross_premium_two_yr,
  online_staff_gross_premium_three_yr,
  online_staff_gross_premium
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}'
""")

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11 (MR_MRREWNXLS01_HIST)
    df_row15 = by_position(read_sql(f"""
SELECT DISTINCT
  `POLICY_NUMBER` AS policy_number
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MRREWNXLS01_HIST
WHERE
  (
    `UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
UNION ALL
SELECT DISTINCT
  b.mbh_policynumber AS policy_number
FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase AS a
LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase AS b
  ON a.mbh_masterpolicyno = b.`mbh_policyId`
WHERE
  a.mbh_appforyourself IS NOT NULL
  AND (
    a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.`ModifiedOn` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
UNION ALL
SELECT DISTINCT
  (
    b.`CONT_NO` || SUBSTRING(b.`CONT_YYMM`, 1, 4) || b.`RENEW_YEAR_NO`
  ) AS policy_number
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_NO_CLAIM_BONUS AS a
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS b
  ON a.`CONT_NO` = b.`CONT_NO` AND a.`CONT_YYMM` = b.`CONT_YYMM`
WHERE
  (
    a.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['policy_number'])
    df_row15 = talend_schema(df_row15, [('policy_number', 'String')])
    # --- tMap tMap_9
    _m = df_row15.alias('row15')
    df_out3 = _m.select(
    F.col("row15.policy_number").alias('policy_number'),
    F.lit(None).alias('application_id'),
    F.lit(0).alias('flag')
)
    # --- tPostgresqlOutput tDBOutput_5 (dfr_info_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out3.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("flag").alias("flag")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBInput_16()  # SUBJOB_OK tDBInput_11 -> tDBInput_16

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # schema log_db resolved at translation time from context.targetdblogschema
    run_sql(f"""
DELETE FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}`
WHERE
  flag = 0
""")
    sj_tDBInput_10()  # SUBJOB_OK tDBRow_2 -> tDBInput_10

def sj_tDBInput_19():
    """Talend subjob starting at tDBInput_19."""
    globalMap["__current_component"] = 'tDBInput_19'
    # --- tPostgresqlInput tDBInput_17 (MR_MRREWNXLS01_HIST)
    df_row21 = by_position(read_sql(f"""
SELECT DISTINCT
  `POLICY_NUMBER` AS policy_number
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MRREWNXLS01_HIST
"""), ['policy_number'])
    df_row21 = talend_schema(df_row21, [('policy_number', 'String')])
    # --- tPostgresqlInput tDBInput_19 (dfr_info)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row20 = by_position(read_sql(f"""
SELECT
  due_policy_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  deletion_status = FALSE AND source_application = 'maximus'
"""), ['due_policy_number'])
    df_row20 = talend_schema(df_row20, [('due_policy_number', 'String')])
    # --- tMap tMap_10
    _m = df_row20.alias('row20')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row20.due_policy_number")).eqNullSafe(F.col("row21.policy_number")), 'left')
    df_out4 = _m.filter(F.col("row21.policy_number").isNull()).select(
    F.col("row20.due_policy_number").alias('due_policy_number'),
    F.lit(True).alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_9 (dfr_info)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out4.select(F.col("due_policy_number").alias("due_policy_number"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_20():
    """Talend subjob starting at tDBInput_20."""
    globalMap["__current_component"] = 'tDBInput_20'
    # --- tPostgresqlInput tDBInput_20
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row23 = by_position(read_sql(f"""
WITH ranked_policies /* WHERE  \"POLICY_NUMBER\" IN (select due_policy_number from log_db.dfr_info_missing) */ AS (
  SELECT
    `MR_MRREWNXLS01_HIST`.`NET_PREM_TWO_YEAR_Z2` AS net_premium_two_year_z2,
    `MR_MRREWNXLS01_HIST`.`GROSS_PREM_TWO_YEAR_Z2` AS gross_premium_two_year_z2,
    `MR_MRREWNXLS01_HIST`.`NET_PREM_Z2` AS net_premium_z2,
    `MR_MRREWNXLS01_HIST`.`GROSS_PREM_Z2` AS gross_premium_z2,
    `MR_MRREWNXLS01_HIST`.`O_S_NET_PREM_TWO_YR` AS online_staff_net_premium_two_yr,
    `MR_MRREWNXLS01_HIST`.`O_S_NET_PREM_THREE_YR` AS online_staff_net_premium_three_yr,
    `MR_MRREWNXLS01_HIST`.`O_S_NET_PREM` AS online_staff_net_premium,
    `MR_MRREWNXLS01_HIST`.`O_S_GROSS_PREM_TWO_YR` AS online_staff_gross_premium_two_yr,
    `MR_MRREWNXLS01_HIST`.`O_S_GROSS_PREM_THREE_YR` AS online_staff_gross_premium_three_yr,
    `MR_MRREWNXLS01_HIST`.`O_S_GROSS_PREM` AS online_staff_gross_premium,
    `MR_MRREWNXLS01_HIST`.`POLICY_NUMBER`, /*      \"MR_MRREWNXLS01_HIST\".\"APP_NO\", */ /*      \"MR_MRREWNXLS01_HIST\".\"PIVOTAL_APP_ID\", */
    `MR_MRREWNXLS01_HIST`.`PIVOTAL_ID`,
    `MR_MRREWNXLS01_HIST`.`TERM_DATE`,
    `MR_MRREWNXLS01_HIST`.`INSURED_COUNT`,
    `MR_MRREWNXLS01_HIST`.`PLAN_DESC`,
    `MR_MRREWNXLS01_HIST`.`PLAN_ID`,
    `MR_MRREWNXLS01_HIST`.`PROD_TYPE`,
    `MR_MRREWNXLS01_HIST`.`BILL_CYCLE`,
    `MR_MRREWNXLS01_HIST`.`INTERMEDIARY`,
    `MR_MRREWNXLS01_HIST`.`SG_SI_PREMIUM`,
    `MR_MRREWNXLS01_HIST`.`GROSS_PREM`,
    `MR_MRREWNXLS01_HIST`.`RENEWAL_SPLIT_CHECK`,
    `MR_MRREWNXLS01_HIST`.`CRT_DATE`, /*   \"MR_MRREWNXLS01_HIST\".\"NO_CLAIM_BONUS\", */
    `MR_MRREWNXLS01_HIST`.`UPD_DATE`,
    `MR_MRREWNXLS01_HIST`.`REPLICATIONDATETIME`,
    CAST(COALESCE(NULLIF(`MR_MRREWNXLS01_HIST`.`NO_CLAIM_BONUS`, ''), '0') AS DECIMAL) AS no_claim_bonus,
    ROW_NUMBER() OVER (
      PARTITION BY `POLICY_NUMBER`
      ORDER BY (
        CASE WHEN `PROPOSER_RELATION` = 'Self' THEN 1 ELSE 0 END
      ) DESC NULLS FIRST, `CRT_DATE` DESC NULLS FIRST
    ) AS rn_latest,
    ROW_NUMBER() OVER (
      PARTITION BY `MR_MRREWNXLS01_HIST`.`POLICY_NUMBER`
      ORDER BY `MR_MRREWNXLS01_HIST`.`CRT_DATE` ASC NULLS LAST
    ) AS rn_oldest
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MRREWNXLS01_HIST
  /* WHERE \"PROPOSER_RELATION\"='Self' */
  WHERE
    CAST(`MR_MRREWNXLS01_HIST`.`CRT_DATE` AS DATE) >= '2020-04-01'
)
SELECT
  rp_latest.net_premium_two_year_z2,
  rp_latest.gross_premium_two_year_z2,
  rp_latest.net_premium_z2,
  rp_latest.gross_premium_z2,
  rp_latest.online_staff_net_premium_two_yr,
  rp_latest.online_staff_net_premium_three_yr,
  rp_latest.online_staff_net_premium,
  rp_latest.online_staff_gross_premium_two_yr,
  rp_latest.online_staff_gross_premium_three_yr,
  rp_latest.online_staff_gross_premium,
  rp_latest.`POLICY_NUMBER`, /*   rp_latest.\"APP_NO\", */ /*    rp_latest.\"PIVOTAL_APP_ID\", */
  rp_latest.`PIVOTAL_ID`,
  rp_latest.`TERM_DATE`,
  rp_latest.`INSURED_COUNT`,
  rp_latest.`PLAN_DESC`,
  rp_latest.`PLAN_ID`,
  rp_latest.`PROD_TYPE`,
  rp_latest.`BILL_CYCLE`,
  rp_latest.`INTERMEDIARY`,
  rp_latest.`SG_SI_PREMIUM`,
  rp_latest.`GROSS_PREM`,
  rp_latest.`RENEWAL_SPLIT_CHECK`,
  rp_oldest.`CRT_DATE`, /*    rp_latest.\"NO_CLAIM_BONUS\", */ /* AS oldest_crt_date,   -- Oldest created date */
  rp_latest.`UPD_DATE`, /* rp_latest.\"CRT_DATE\" AS latest_crt_date,   -- Latest created date */
  rp_latest.`REPLICATIONDATETIME`,
  rp_latest.`no_claim_bonus`
FROM ranked_policies AS rp_latest
JOIN ranked_policies AS rp_oldest
  ON rp_latest.`POLICY_NUMBER` = rp_oldest.`POLICY_NUMBER`
WHERE
  rp_latest.rn_latest = 1 AND rp_oldest.rn_oldest = 1
"""), ['net_premium_two_year_z2', 'gross_premium_two_year_z2', 'net_premium_z2', 'gross_premium_z2', 'online_staff_net_premium_two_yr', 'online_staff_net_premium_three_yr', 'online_staff_net_premium', 'online_staff_gross_premium_two_yr', 'online_staff_gross_premium_three_yr', 'online_staff_gross_premium', 'POLICY_NUMBER', 'PIVOTAL_ID', 'TERM_DATE', 'INSURED_COUNT', 'PLAN_DESC', 'PLAN_ID', 'PROD_TYPE', 'BILL_CYCLE', 'INTERMEDIARY', 'SG_SI_PREMIUM', 'GROSS_PREM', 'RENEWAL_SPLIT_CHECK', 'CRT_DATE', 'UPD_DATE', 'REPLICATIONDATETIME', 'no_claim_bonus'])
    df_row23 = talend_schema(df_row23, [('net_premium_two_year_z2', 'String'), ('gross_premium_two_year_z2', 'String'), ('net_premium_z2', 'String'), ('gross_premium_z2', 'String'), ('online_staff_net_premium_two_yr', 'String'), ('online_staff_net_premium_three_yr', 'String'), ('online_staff_net_premium', 'String'), ('online_staff_gross_premium_two_yr', 'String'), ('online_staff_gross_premium_three_yr', 'String'), ('online_staff_gross_premium', 'String'), ('POLICY_NUMBER', 'String'), ('PIVOTAL_ID', 'String'), ('TERM_DATE', 'String'), ('INSURED_COUNT', 'String'), ('PLAN_DESC', 'String'), ('PLAN_ID', 'String'), ('PROD_TYPE', 'String'), ('BILL_CYCLE', 'String'), ('INTERMEDIARY', 'String'), ('SG_SI_PREMIUM', 'String'), ('GROSS_PREM', 'String'), ('RENEWAL_SPLIT_CHECK', 'String'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('REPLICATIONDATETIME', 'Date'), ('no_claim_bonus', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_21
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    df_row24 = by_position(read_sql(f"""
SELECT
  `policy_master`.`policy_status`,
  `policy_master`.`policy_start_date`,
  `policy_master`.`policy_end_date`,
  `policy_master`.`policy_si`,
  `policy_master`.`i_branch_code`,
  `policy_master`.`agent_code`,
  `policy_master`.`policy_issuance_date`,
  `policy_master`.`channel_name`,
  `policy_master`.`business_model`,
  `policy_master`.`policy_number`,
  `policy_master`.`application_id`,
  `policy_master`.`application_no`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.dfr_info_policy_number AS b
  ON `policy_master`.policy_number = b.`POLICY_NUMBER`
"""), ['policy_status', 'policy_start_date', 'policy_end_date', 'policy_si', 'i_branch_code', 'agent_code', 'policy_issuance_date', 'channel_name', 'business_model', 'policy_number', 'application_id', 'application_no'])
    df_row24 = talend_schema(df_row24, [('policy_status', 'String'), ('policy_start_date', 'Date'), ('policy_end_date', 'Date'), ('policy_si', 'BigDecimal'), ('i_branch_code', 'String'), ('agent_code', 'String'), ('policy_issuance_date', 'Date'), ('channel_name', 'String'), ('business_model', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('application_no', 'String')])
    # --- tPostgresqlInput tDBInput_22
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    df_row25 = by_position(read_sql(f"""
SELECT
  a.`application_logged_date`,
  a.`application_id`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master AS a
WHERE
  a.application_id IS NOT NULL
"""), ['application_logged_date', 'application_id'])
    df_row25 = talend_schema(df_row25, [('application_logged_date', 'Date'), ('application_id', 'String')])
    # --- tPostgresqlInput tDBInput_23
    # schema cur_sales resolved at translation time from context.sourcedbmainschema1
    df_row26 = by_position(read_sql(f"""
SELECT
  `policy_product`.`policy_number`,
  `policy_product`.`name_of_the_product`,
  `policy_product`.`card_type_variant`,
  `policy_product`.`product_version`,
  `policy_product`.`si_type`,
  `policy_product`.`product_name`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.dfr_info_policy_number AS b
  ON `policy_product`.policy_number = b.`POLICY_NUMBER`
"""), ['policy_number', 'name_of_the_product', 'card_type_variant', 'product_version', 'si_type', 'product_name'])
    df_row26 = talend_schema(df_row26, [('policy_number', 'String'), ('name_of_the_product', 'String'), ('card_type_variant', 'String'), ('product_version', 'String'), ('si_type', 'String'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_24
    # schema UNO resolved at translation time from context.sourcedbmainschema2
    # schema UNO resolved at translation time from context.sourcedbmainschema2
    df_row27 = by_position(read_sql(f"""
/* SELECT */
/*	a.\"mbh_appforyourself\", */
/*	a.\"mbh_policynumber\" */
/* FROM \"{context.sourcedbmainschema2}\".\"mbh_policyBase\" a */
/* inner join log_db.dfr_info_policy_number b on a.\"mbh_policynumber\" = b.\"POLICY_NUMBER\"' */
SELECT
  a.mbh_appforyourself,
  b.mbh_policynumber
FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase AS a
LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase AS b
  ON a.mbh_masterpolicyno = b.`mbh_policyId`
WHERE
  a.mbh_appforyourself IS NOT NULL
"""), ['mbh_appforyourself', 'mbh_policynumber'])
    df_row27 = talend_schema(df_row27, [('mbh_appforyourself', 'String'), ('mbh_policynumber', 'String')])
    # --- tPostgresqlInput tDBInput_25
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    df_row28 = by_position(read_sql(f"""
SELECT
  `financialreceipt`.`mode_of_payment`,
  `financialreceipt`.`transaction_date`,
  `financialreceiptdetails`.`application_id`
FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
INNER JOIN `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails
  ON CAST((
    `financialreceipt`.`receipt_id`
  ) AS STRING) = `financialreceiptdetails`.`receipt_id`
WHERE
  `financialreceipt`.`source_application` = 'libra'
"""), ['mode_of_payment', 'transaction_date', 'application_id'])
    df_row28 = talend_schema(df_row28, [('mode_of_payment', 'String'), ('transaction_date', 'Date'), ('application_id', 'String')])
    # --- tMap tMap_11
    _m = df_row23.alias('row23')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row23.POLICY_NUMBER")).eqNullSafe(F.col("row24.policy_number")), 'left')
    _lk = df_row27.alias('row27')
    _lk = dedupe_lookup(_lk, ['mbh_policynumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row23.POLICY_NUMBER")).eqNullSafe(F.col("row27.mbh_policynumber")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row24.application_id")).eqNullSafe(F.col("row25.application_id")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row24.application_id")).eqNullSafe(F.col("row28.application_id")), 'left')
    _lk = df_row26.alias('row26')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row23.POLICY_NUMBER")).eqNullSafe(F.col("row26.policy_number")), 'left')
    df_copyOfmain = _m.select(
    F.col("row24.application_no").alias('Due_Application_Number'),
    F.col("row24.application_id").alias('Due_Application_ID'),
    F.col("row25.application_logged_date").alias('Due_Application_logged_date'),
    F.col("row23.POLICY_NUMBER").alias('Due_Policy_number'),
    F.col("row23.PIVOTAL_ID").alias('Due_Customer_ID'),
    F.col("row24.policy_status").alias('Due_policy_status'),
    F.col("row24.policy_start_date").alias('Due_Policy_Start_Date'),
    F.col("row24.policy_end_date").alias('Due_Policy_End_Date'),
    F.when((~ISNULL(F.col("row23.TERM_DATE"))), parseDate('dd/MM/yyyy', F.col("row23.TERM_DATE"))).otherwise(F.lit(None)).alias('Due_Renewal_Date'),
    F.when((~ISNULL(F.col("row23.INSURED_COUNT"))), F.col("row23.INSURED_COUNT").cast("int")).otherwise(F.lit(None)).alias('Due_Policy_NOL'),
    F.col("row23.PLAN_DESC").alias('Due_Product_Name_Desc'),
    F.col("row23.PLAN_ID").alias('Due_Plan_ID'),
    F.col("row23.PROD_TYPE").alias('Due_Product_Code'),
    _stub("E3480634ca5").alias('Due_Policy_Tenure'),
    F.col("row23.INTERMEDIARY").alias('Due_Agent_Channel'),
    F.when((~ISNULL(F.col("row23.SG_SI_PREMIUM"))), F.col("row23.SG_SI_PREMIUM").cast("decimal(38,10)")).otherwise(F.lit(None)).alias('Due_safe_gaurd_premium'),
    F.when(((~ISNULL(F.col("row23.GROSS_PREM"))) & (~(F.length(F.col("row23.GROSS_PREM")) == 0))), F.col("row23.GROSS_PREM").cast("decimal(38,10)")).otherwise(F.lit(None)).alias('Due_Policy_GWP'),
    F.when((~ISNULL(F.col("row23.RENEWAL_SPLIT_CHECK"))), F.coalesce(F.lower(F.col("row23.RENEWAL_SPLIT_CHECK")) == F.lit("true"), F.lit(False))).otherwise(F.lit(None)).alias('Due_Split_flag'),
    F.col("row24.policy_si").alias('Due_Policy_SI'),
    F.col("row27.mbh_appforyourself").alias('Payment_Url'),
    F.col("row24.i_branch_code").alias('i_branch_code'),
    F.col("row24.agent_code").alias('Agent_Code'),
    F.col("row23.no_claim_bonus").alias('NO_CLAIM_BONUS'),
    F.col("row26.name_of_the_product").alias('Due_Name_of_the_Product'),
    F.col("row26.card_type_variant").alias('Due_Variant'),
    F.col("row24.policy_issuance_date").alias('Due_Policy_Issuance_Date'),
    F.col("row24.channel_name").alias('Due_CHANNEL_NAME'),
    F.col("row24.business_model").alias('due_Business_Model'),
    F.col("row24.agent_code").alias('Due_AGENT_CODE'),
    F.col("row26.product_version").alias('due_Product_Version'),
    F.col("row28.mode_of_payment").alias('due_Mode_Of_Payment'),
    F.col("row28.transaction_date").alias('due_Date_Of_Payment'),
    F.col("row26.si_type").alias('Due_SI_Type'),
    F.lit(None).alias('Claim_Taken'),
    F.col("row23.CRT_DATE").alias('Create_DateTime_src'),
    F.col("row23.UPD_DATE").alias('Upd_DateTime_Src'),
    F.col("row23.REPLICATIONDATETIME").alias('REPLICATIONDATETIME'),
    F.lit('N').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row26.product_name").alias('due_product_name'),
    F.col("row23.net_premium_two_year_z2").alias('net_premium_two_year_z2'),
    F.col("row23.gross_premium_two_year_z2").alias('gross_premium_two_year_z2'),
    F.col("row23.net_premium_z2").alias('net_premium_z2'),
    F.col("row23.gross_premium_z2").alias('gross_premium_z2'),
    F.col("row23.online_staff_net_premium_two_yr").alias('online_staff_net_premium_two_yr'),
    F.col("row23.online_staff_net_premium_three_yr").alias('online_staff_net_premium_three_yr'),
    F.col("row23.online_staff_net_premium").alias('online_staff_net_premium'),
    F.col("row23.online_staff_gross_premium_two_yr").alias('online_staff_gross_premium_two_yr'),
    F.col("row23.online_staff_gross_premium_three_yr").alias('online_staff_gross_premium_three_yr'),
    F.col("row23.online_staff_gross_premium").alias('online_staff_gross_premium')
)
    # --- tMap tMap_12
    _m = df_copyOfmain.alias('copyOfmain')
    df_copyOfinc_target = _m.select(
    F.col("copyOfmain.Due_Application_Number").alias('due_application_number'),
    F.col("copyOfmain.Due_Application_ID").alias('due_application_id'),
    F.col("copyOfmain.Due_Application_logged_date").alias('due_application_logged_date'),
    F.col("copyOfmain.Due_Policy_number").alias('due_policy_number'),
    F.col("copyOfmain.Due_Customer_ID").alias('due_customer_id'),
    F.col("copyOfmain.Due_policy_status").alias('due_policy_status'),
    F.col("copyOfmain.Due_Policy_Start_Date").alias('due_policy_start_date'),
    F.col("copyOfmain.Due_Policy_End_Date").alias('due_policy_end_date'),
    F.col("copyOfmain.Due_Renewal_Date").alias('due_renewal_date'),
    F.col("copyOfmain.Due_Policy_NOL").alias('due_policy_nol'),
    F.col("copyOfmain.Due_Product_Name_Desc").alias('due_product_name_desc'),
    F.col("copyOfmain.Due_Plan_ID").alias('due_plan_id'),
    F.col("copyOfmain.Due_Product_Code").alias('due_product_code'),
    F.col("copyOfmain.Due_Policy_Tenure").alias('due_policy_tenure'),
    F.col("copyOfmain.Due_Agent_Channel").alias('due_agent_channel'),
    F.col("copyOfmain.Due_safe_gaurd_premium").alias('due_safe_gaurd_premium'),
    F.col("copyOfmain.Due_Policy_GWP").alias('due_policy_gwp'),
    F.col("copyOfmain.Due_Split_flag").alias('due_split_flag'),
    F.col("copyOfmain.Due_Policy_SI").alias('due_policy_si'),
    F.col("copyOfmain.Payment_Url").alias('payment_url'),
    F.col("copyOfmain.i_branch_code").alias('i_branch_code'),
    F.col("copyOfmain.Agent_Code").alias('agent_code'),
    F.col("copyOfmain.NO_CLAIM_BONUS").alias('no_claim_bonus'),
    F.col("copyOfmain.Due_Name_of_the_Product").alias('due_name_of_the_product'),
    F.col("copyOfmain.Due_Variant").alias('due_variant'),
    F.col("copyOfmain.Due_Policy_Issuance_Date").alias('due_policy_issuance_date'),
    F.col("copyOfmain.Due_CHANNEL_NAME").alias('due_channel_name'),
    F.col("copyOfmain.due_Business_Model").alias('due_business_model'),
    F.col("copyOfmain.Due_AGENT_CODE").alias('due_agent_code'),
    F.col("copyOfmain.due_Product_Version").alias('due_product_version'),
    F.col("copyOfmain.due_Mode_Of_Payment").alias('due_mode_of_payment'),
    F.col("copyOfmain.due_Date_Of_Payment").alias('due_date_of_payment'),
    F.col("copyOfmain.Due_SI_Type").alias('due_si_type'),
    F.col("copyOfmain.Claim_Taken").alias('claim_taken'),
    F.col("copyOfmain.Create_DateTime_src").alias('create_datetime_src'),
    F.col("copyOfmain.Upd_DateTime_Src").alias('upd_datetime_src'),
    F.col("copyOfmain.REPLICATIONDATETIME").alias('replication_date'),
    F.when(F.coalesce(F.col("copyOfmain.deletion_status") == F.lit('N'), F.lit(False)), F.lit(False)).otherwise(F.lit(True)).alias('deletion_status'),
    F.col("copyOfmain.source_application").alias('source_application'),
    F.col("copyOfmain.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("copyOfmain.due_product_name").alias('due_product_name'),
    F.col("copyOfmain.net_premium_two_year_z2").alias('net_premium_two_year_z2'),
    F.col("copyOfmain.gross_premium_two_year_z2").alias('gross_premium_two_year_z2'),
    F.col("copyOfmain.net_premium_z2").alias('net_premium_z2'),
    F.col("copyOfmain.gross_premium_z2").alias('gross_premium_z2'),
    F.col("copyOfmain.online_staff_net_premium_two_yr").alias('online_staff_net_premium_two_yr'),
    F.col("copyOfmain.online_staff_net_premium_three_yr").alias('online_staff_net_premium_three_yr'),
    F.col("copyOfmain.online_staff_net_premium").alias('online_staff_net_premium'),
    F.col("copyOfmain.online_staff_gross_premium_two_yr").alias('online_staff_gross_premium_two_yr'),
    F.col("copyOfmain.online_staff_gross_premium_three_yr").alias('online_staff_gross_premium_three_yr'),
    F.col("copyOfmain.online_staff_gross_premium").alias('online_staff_gross_premium')
)
    # --- tPostgresqlOutput tDBOutput_15 (dfr_info)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfinc_target.select(F.col("due_application_number").alias("due_application_number"), F.col("due_application_id").alias("due_application_id"), F.col("due_application_logged_date").alias("due_application_logged_date"), F.col("due_policy_number").alias("due_policy_number"), F.col("due_customer_id").alias("due_customer_id"), F.col("due_policy_status").alias("due_policy_status"), F.col("due_policy_start_date").alias("due_policy_start_date"), F.col("due_policy_end_date").alias("due_policy_end_date"), F.col("due_renewal_date").alias("due_renewal_date"), F.col("due_policy_nol").alias("due_policy_nol"), F.col("due_product_name_desc").alias("due_product_name_desc"), F.col("due_plan_id").alias("due_plan_id"), F.col("due_product_code").alias("due_product_code"), F.col("due_policy_tenure").alias("due_policy_tenure"), F.col("due_agent_channel").alias("due_agent_channel"), F.col("due_safe_gaurd_premium").alias("due_safe_gaurd_premium"), F.col("due_policy_gwp").alias("due_policy_gwp"), F.col("due_split_flag").alias("due_split_flag"), F.col("due_policy_si").alias("due_policy_si"), F.col("payment_url").alias("payment_url"), F.col("i_branch_code").alias("i_branch_code"), F.col("agent_code").alias("agent_code"), F.col("no_claim_bonus").alias("no_claim_bonus"), F.col("due_name_of_the_product").alias("due_name_of_the_product"), F.col("due_variant").alias("due_variant"), F.col("due_policy_issuance_date").alias("due_policy_issuance_date"), F.col("due_channel_name").alias("due_channel_name"), F.col("due_business_model").alias("due_business_model"), F.col("due_agent_code").alias("due_agent_code"), F.col("due_product_version").alias("due_product_version"), F.col("due_mode_of_payment").alias("due_mode_of_payment"), F.col("due_date_of_payment").alias("due_date_of_payment"), F.col("due_si_type").alias("due_si_type"), F.col("claim_taken").alias("claim_taken"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replication_date").alias("replication_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("due_product_name").alias("due_product_name"), F.col("net_premium_two_year_z2").alias("net_premium_two_year_z2"), F.col("gross_premium_two_year_z2").alias("gross_premium_two_year_z2"), F.col("net_premium_z2").alias("net_premium_z2"), F.col("gross_premium_z2").alias("gross_premium_z2"), F.col("online_staff_net_premium_two_yr").alias("online_staff_net_premium_two_yr"), F.col("online_staff_net_premium_three_yr").alias("online_staff_net_premium_three_yr"), F.col("online_staff_net_premium").alias("online_staff_net_premium"), F.col("online_staff_gross_premium_two_yr").alias("online_staff_gross_premium_two_yr"), F.col("online_staff_gross_premium_three_yr").alias("online_staff_gross_premium_three_yr"), F.col("online_staff_gross_premium").alias("online_staff_gross_premium")), _t, 'INSERT', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_15_" + _k] = _v

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_1 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (CL_NO_CLAIM_BONUS)
    # tPostgresqlInput tDBInput_3 is deactivated in Talend
    pass

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (CL_NO_CLAIM_BONUS)
    # tPostgresqlInput tDBInput_2 is deactivated in Talend
    pass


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
