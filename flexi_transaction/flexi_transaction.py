# Databricks notebook source
# Translated from Talend job flexi_transaction 1.8 (flexi_transaction/process/flexi_transaction_1.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'flexi_transaction'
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
 'targetdbmainschema3': 'String',
 'targetdbmainschema4': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'last_load_date_main': 'String',
 'TMINUS1': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'control_table': 'String',
 'config_file_path': 'String',
 'error_logs_table': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String',
 'targetdbmainschema_source': 'String',
 'target_table_name_source': 'String'}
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
 'load_from_date': '2020-03-31 00:00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'flexi_transaction',
 'context_file_path': None,
 'last_load_date': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'backsize': '50000',
 'out': '/home/nivanewbi/',
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': None,
 'source_system2': None,
 'sourcedbmainschema2': None,
 'endtime': None,
 'sourcedbmainschema3': None,
 'targetdbmainschema2': None,
 'sourcedbmainschema4': None,
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbmainschema3': None,
 'targetdbmainschema4': None,
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;',
 'last_load_date_main': None,
 'TMINUS1': '2024-10-17 23:59:59',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'application_rejected_records',
 'control_table': 'control_prod',
 'config_file_path': '"/home/nivanewbi/context_flexi_transaction.txt"',
 'error_logs_table': 'error_logs',
 'incremental_end_datetime': None,
 'hist_table_name': None,
 'targetdbmainschema_source': None,
 'target_table_name_source': None}  # non-secret values from the Talend context file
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
    sj_tJava_2()  # COMPONENT_OK tPrejob_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_INSERTED'] = int('0')
    context.source_table_name = 'TB_FLEXI_TRANSACTION'
    globalMap['tDBOutput_13_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_14_NB_LINE_INSERTED'] = int('0')
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_2 -> tDBConnection_1
    sj_tJava_1()  # SUBJOB_OK tJava_2 -> tJava_1

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_1 -> tJava_3
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_2 -> tJava_4
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_4 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_4()  # COMPONENT_OK tDBConnection_3 -> tDBConnection_4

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
    MAX(modified_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
) AS ab
"""), ['last_load_date'])
    df_row2 = talend_schema(df_row2, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_5()  # COMPONENT_OK tJavaRow_2 -> tJava_5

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
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_8
        sj_tJava_8()
    sj_tJava_9()  # SUBJOB_OK tJava_6 -> tJava_9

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
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_8 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_UPDATED'))

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_8_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_1 -> tDBInput_1
    sj_tJava_15()  # SUBJOB_OK tJava_1 -> tJava_15

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row4 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row4.alias('row4')
    df_out10 = _m.select(
    F.col("row4.moment").alias('moment'),
    F.col("row4.pid").alias('pid'),
    F.col("row4.root_pid").alias('root_pid'),
    F.col("row4.father_pid").alias('father_pid'),
    F.col("row4.project").alias('project'),
    F.col("row4.job").alias('job'),
    F.col("row4.context").alias('context'),
    F.col("row4.priority").alias('priority'),
    F.col("row4.type").alias('type'),
    F.col("row4.origin").alias('origin'),
    F.col("row4.message").alias('message'),
    F.col("row4.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row4.moment").alias('moment'),
    F.col("row4.job").alias('job_name'),
    F.col("row4.message").alias('message'),
    F.col("row4.root_pid").alias('root_pid')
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
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tJavaRow tJavaRow_1
    row4 = single_row(df_row4)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row4['message']
        job_name = row4['job']
        error_time = row4['moment']
        root_pid = row4['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_1
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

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

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    sj_tJava_6()  # SUBJOB_OK tJava_15 -> tJava_6

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_flexi_transaction = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    `PIVOTAL_ID` AS customer_id,
    `PIVOTAL_APP_ID` AS application_id,
    `APPLICATION_NUMBER` AS application_number,
    `POLICY_NO` AS policy_number,
    `CONTRACT_NO` AS cont_no,
    `CONT_YYMM` AS cont_yymm,
    `MEMBER_ID` AS member_id,
    `ENROLMENT_MODE` AS enrolment_mode,
    `ISSUE_DATE` AS issue_date,
    `NEXT_PAID_DATE` AS next_paid_date,
    `NEXT_DUE_DATE` AS next_due_date,
    `POLICY_STATUS` AS policy_status,
    `PAYMENT_FREQUENCY` AS payment_frequency,
    `PREMIUM` AS premium,
    `ENROLMENT_PREMIUM` AS enrolment_premium,
    `ENROLLMENTPREMIUM_PREDISCOUNT` AS enrollmentpremium_prediscount,
    `ENROLLMENT_PREMIUM_DISCOUNT` AS enrollment_premium_discount,
    `ENROLMENT_GST` AS enrolment_gst,
    `MINIMUM_MONTHLY_PREMIUM` AS minimum_monthly_premium,
    `MINMONTHLYPREMIUM_PREDISCOUNT` AS minmonthlypremium_prediscount,
    `MIN_MONTHLY_PREMIUM_DISCOUNT` AS min_monthly_premium_discount,
    `MINIMUM_MONTHLY_PREMIUM_GST` AS minimum_monthly_premium_gst,
    `PAID_AMOUNT` AS paid_amount,
    `TENURE` AS tenure,
    `DISCOUNTED_PERCENT` AS discounted_percent,
    `BALANCE_PREMIUM` AS balance_premium,
    `REMARKS` AS remarks,
    `CREATED_DATE` AS create_datetime_src,
    `DATELASTUPDT` AS upd_datetime_src,
    `STATUS` AS status,
    `BRSPAYMENT_DATE` AS brspayment_date,
    `RENEW_YEAR_NO` AS renew_year_no,
    `BF_TXN_DOC_NO` AS bf_txn_doc_no,
    `BF_TXN_DOC_STATUS` AS bf_txn_doc_status,
    `ADHOC_AMOUNT` AS adhoc_amount,
    `TERM_DATE` AS term_date,
    `TERMINATION_REASON_CODE` AS termination_reason_code,
    `GROSS_PREMIUM_RECEIVED` AS gross_premium_received,
    `REFUND_SLAB` AS refund_slab,
    `PROD_TYPE` AS prod_type,
    `BILL_CYCLE` AS bill_cycle,
    `MAXIMUS_EMI_AMOUNT` AS maximus_emi_amount,
    `EMI_DIFFERENCE_AMOUNT` AS emi_difference_amount,
    `REPLICATIONDATETIME` AS replicationdatetime,
    ROW_NUMBER() OVER (PARTITION BY `POLICY_NO` ORDER BY `DATELASTUPDT` DESC NULLS FIRST) AS rk
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.TB_FLEXI_TRANSACTION
  WHERE
    (
      `DATELASTUPDT` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
) AS kk
WHERE
  rk = 1
"""), ['customer_id', 'application_id', 'application_number', 'policy_number', 'cont_no', 'cont_yymm', 'member_id', 'enrolment_mode', 'issue_date', 'next_paid_date', 'next_due_date', 'policy_status', 'payment_frequency', 'premium', 'enrolment_premium', 'enrollmentpremium_prediscount', 'enrollment_premium_discount', 'enrolment_gst', 'minimum_monthly_premium', 'minmonthlypremium_prediscount', 'min_monthly_premium_discount', 'minimum_monthly_premium_gst', 'paid_amount', 'tenure', 'discounted_percent', 'balance_premium', 'remarks', 'create_datetime_src', 'upd_datetime_src', 'status', 'brspayment_date', 'renew_year_no', 'bf_txn_doc_no', 'bf_txn_doc_status', 'adhoc_amount', 'term_date', 'termination_reason_code', 'gross_premium_received', 'refund_slab', 'prod_type', 'bill_cycle', 'maximus_emi_amount', 'emi_difference_amount', 'replicationdatetime'])
    df_flexi_transaction = talend_schema(df_flexi_transaction, [('customer_id', 'String'), ('application_id', 'String'), ('application_number', 'String'), ('policy_number', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('member_id', 'String'), ('enrolment_mode', 'String'), ('issue_date', 'Date'), ('next_paid_date', 'Date'), ('next_due_date', 'Date'), ('policy_status', 'String'), ('payment_frequency', 'String'), ('premium', 'BigDecimal'), ('enrolment_premium', 'BigDecimal'), ('enrollmentpremium_prediscount', 'BigDecimal'), ('enrollment_premium_discount', 'BigDecimal'), ('enrolment_gst', 'BigDecimal'), ('minimum_monthly_premium', 'BigDecimal'), ('minmonthlypremium_prediscount', 'BigDecimal'), ('min_monthly_premium_discount', 'BigDecimal'), ('minimum_monthly_premium_gst', 'BigDecimal'), ('paid_amount', 'BigDecimal'), ('tenure', 'BigDecimal'), ('discounted_percent', 'BigDecimal'), ('balance_premium', 'BigDecimal'), ('remarks', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('status', 'String'), ('brspayment_date', 'Date'), ('renew_year_no', 'String'), ('bf_txn_doc_no', 'String'), ('bf_txn_doc_status', 'String'), ('adhoc_amount', 'BigDecimal'), ('term_date', 'Date'), ('termination_reason_code', 'String'), ('gross_premium_received', 'BigDecimal'), ('refund_slab', 'BigDecimal'), ('prod_type', 'String'), ('bill_cycle', 'String'), ('maximus_emi_amount', 'BigDecimal'), ('emi_difference_amount', 'BigDecimal'), ('replicationdatetime', 'Date')])
    # --- tMap tMap_3
    _m = df_flexi_transaction.alias('flexi_transaction')
    df_out2 = _m.select(
    F.col("flexi_transaction.customer_id").alias('customer_id'),
    F.col("flexi_transaction.application_id").alias('application_id'),
    F.col("flexi_transaction.application_number").alias('application_number'),
    F.col("flexi_transaction.policy_number").alias('policy_number'),
    F.col("flexi_transaction.cont_no").alias('cont_no'),
    F.col("flexi_transaction.cont_yymm").alias('cont_yymm'),
    F.col("flexi_transaction.member_id").alias('member_id'),
    F.col("flexi_transaction.enrolment_mode").alias('enrolment_mode'),
    F.col("flexi_transaction.issue_date").alias('issue_date'),
    F.col("flexi_transaction.next_paid_date").alias('next_paid_date'),
    F.col("flexi_transaction.next_due_date").alias('next_due_date'),
    F.col("flexi_transaction.policy_status").alias('policy_status'),
    F.col("flexi_transaction.payment_frequency").alias('payment_frequency'),
    F.col("flexi_transaction.premium").alias('premium'),
    F.col("flexi_transaction.enrolment_premium").alias('enrolment_premium'),
    F.col("flexi_transaction.enrollmentpremium_prediscount").alias('enrollmentpremium_prediscount'),
    F.col("flexi_transaction.enrollment_premium_discount").alias('enrollment_premium_discount'),
    F.col("flexi_transaction.enrolment_gst").alias('enrolment_gst'),
    F.col("flexi_transaction.minimum_monthly_premium").alias('minimum_monthly_premium'),
    F.col("flexi_transaction.minmonthlypremium_prediscount").alias('minmonthlypremium_prediscount'),
    F.col("flexi_transaction.min_monthly_premium_discount").alias('min_monthly_premium_discount'),
    F.col("flexi_transaction.minimum_monthly_premium_gst").alias('minimum_monthly_premium_gst'),
    F.col("flexi_transaction.paid_amount").alias('paid_amount'),
    F.col("flexi_transaction.tenure").alias('tenure'),
    F.col("flexi_transaction.discounted_percent").alias('discounted_percent'),
    F.col("flexi_transaction.balance_premium").alias('balance_premium'),
    F.col("flexi_transaction.remarks").alias('remarks'),
    F.col("flexi_transaction.create_datetime_src").alias('create_datetime_src'),
    F.col("flexi_transaction.upd_datetime_src").alias('upd_datetime_src'),
    F.col("flexi_transaction.status").alias('status'),
    F.col("flexi_transaction.brspayment_date").alias('brspayment_date'),
    F.col("flexi_transaction.renew_year_no").alias('renew_year_no'),
    F.col("flexi_transaction.bf_txn_doc_no").alias('bf_txn_doc_no'),
    F.col("flexi_transaction.bf_txn_doc_status").alias('bf_txn_doc_status'),
    F.col("flexi_transaction.adhoc_amount").alias('adhoc_amount'),
    F.col("flexi_transaction.term_date").alias('term_date'),
    F.col("flexi_transaction.termination_reason_code").alias('termination_reason_code'),
    F.col("flexi_transaction.gross_premium_received").alias('gross_premium_received'),
    F.col("flexi_transaction.refund_slab").alias('refund_slab'),
    F.col("flexi_transaction.prod_type").alias('prod_type'),
    F.col("flexi_transaction.bill_cycle").alias('bill_cycle'),
    F.col("flexi_transaction.maximus_emi_amount").alias('maximus_emi_amount'),
    F.col("flexi_transaction.emi_difference_amount").alias('emi_difference_amount'),
    F.col("flexi_transaction.replicationdatetime").alias('replicationdatetime'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_8 (flexi_transaction)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("customer_id").alias("customer_id"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("policy_number").alias("policy_number"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("member_id").alias("member_id"), F.col("enrolment_mode").alias("enrolment_mode"), F.col("issue_date").alias("issue_date"), F.col("next_paid_date").alias("next_paid_date"), F.col("next_due_date").alias("next_due_date"), F.col("policy_status").alias("policy_status"), F.col("payment_frequency").alias("payment_frequency"), F.col("premium").alias("premium"), F.col("enrolment_premium").alias("enrolment_premium"), F.col("enrollmentpremium_prediscount").alias("enrollmentpremium_prediscount"), F.col("enrollment_premium_discount").alias("enrollment_premium_discount"), F.col("enrolment_gst").alias("enrolment_gst"), F.col("minimum_monthly_premium").alias("minimum_monthly_premium"), F.col("minmonthlypremium_prediscount").alias("minmonthlypremium_prediscount"), F.col("min_monthly_premium_discount").alias("min_monthly_premium_discount"), F.col("minimum_monthly_premium_gst").alias("minimum_monthly_premium_gst"), F.col("paid_amount").alias("paid_amount"), F.col("tenure").alias("tenure"), F.col("discounted_percent").alias("discounted_percent"), F.col("balance_premium").alias("balance_premium"), F.col("remarks").alias("remarks"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("status").alias("status"), F.col("brspayment_date").alias("brspayment_date"), F.col("renew_year_no").alias("renew_year_no"), F.col("bf_txn_doc_no").alias("bf_txn_doc_no"), F.col("bf_txn_doc_status").alias("bf_txn_doc_status"), F.col("adhoc_amount").alias("adhoc_amount"), F.col("term_date").alias("term_date"), F.col("termination_reason_code").alias("termination_reason_code"), F.col("gross_premium_received").alias("gross_premium_received"), F.col("refund_slab").alias("refund_slab"), F.col("prod_type").alias("prod_type"), F.col("bill_cycle").alias("bill_cycle"), F.col("maximus_emi_amount").alias("maximus_emi_amount"), F.col("emi_difference_amount").alias("emi_difference_amount"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT_OR_UPDATE', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    `PIVOTAL_ID` AS customer_id,
    `PIVOTAL_APP_ID` AS application_id,
    `APPLICATION_NUMBER` AS application_number,
    `POLICY_NO` AS policy_number,
    `CONTRACT_NO` AS cont_no,
    `CONT_YYMM` AS cont_yymm,
    `MEMBER_ID` AS member_id,
    `ENROLMENT_MODE` AS enrolment_mode,
    `ISSUE_DATE` AS issue_date,
    `NEXT_PAID_DATE` AS next_paid_date,
    `NEXT_DUE_DATE` AS next_due_date,
    `POLICY_STATUS` AS policy_status,
    `PAYMENT_FREQUENCY` AS payment_frequency,
    `PREMIUM` AS premium,
    `ENROLMENT_PREMIUM` AS enrolment_premium,
    `ENROLLMENTPREMIUM_PREDISCOUNT` AS enrollmentpremium_prediscount,
    `ENROLLMENT_PREMIUM_DISCOUNT` AS enrollment_premium_discount,
    `ENROLMENT_GST` AS enrolment_gst,
    `MINIMUM_MONTHLY_PREMIUM` AS minimum_monthly_premium,
    `MINMONTHLYPREMIUM_PREDISCOUNT` AS minmonthlypremium_prediscount,
    `MIN_MONTHLY_PREMIUM_DISCOUNT` AS min_monthly_premium_discount,
    `MINIMUM_MONTHLY_PREMIUM_GST` AS minimum_monthly_premium_gst,
    `PAID_AMOUNT` AS paid_amount,
    `TENURE` AS tenure,
    `DISCOUNTED_PERCENT` AS discounted_percent,
    `BALANCE_PREMIUM` AS balance_premium,
    `REMARKS` AS remarks,
    `CREATED_DATE` AS create_datetime_src,
    `DATELASTUPDT` AS upd_datetime_src,
    `STATUS` AS status,
    `BRSPAYMENT_DATE` AS brspayment_date,
    `RENEW_YEAR_NO` AS renew_year_no,
    `BF_TXN_DOC_NO` AS bf_txn_doc_no,
    `BF_TXN_DOC_STATUS` AS bf_txn_doc_status,
    `ADHOC_AMOUNT` AS adhoc_amount,
    `TERM_DATE` AS term_date,
    `TERMINATION_REASON_CODE` AS termination_reason_code,
    `GROSS_PREMIUM_RECEIVED` AS gross_premium_received,
    `REFUND_SLAB` AS refund_slab,
    `PROD_TYPE` AS prod_type,
    `BILL_CYCLE` AS bill_cycle,
    `MAXIMUS_EMI_AMOUNT` AS maximus_emi_amount,
    `EMI_DIFFERENCE_AMOUNT` AS emi_difference_amount,
    `REPLICATIONDATETIME` AS replicationdatetime,
    ROW_NUMBER() OVER (PARTITION BY `POLICY_NO` ORDER BY `DATELASTUPDT` DESC NULLS FIRST) AS rk
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.TB_FLEXI_TRANSACTION
) AS kk
WHERE
  rk = 1
"""), ['customer_id', 'application_id', 'application_number', 'policy_number', 'cont_no', 'cont_yymm', 'member_id', 'enrolment_mode', 'issue_date', 'next_paid_date', 'next_due_date', 'policy_status', 'payment_frequency', 'premium', 'enrolment_premium', 'enrollmentpremium_prediscount', 'enrollment_premium_discount', 'enrolment_gst', 'minimum_monthly_premium', 'minmonthlypremium_prediscount', 'min_monthly_premium_discount', 'minimum_monthly_premium_gst', 'paid_amount', 'tenure', 'discounted_percent', 'balance_premium', 'remarks', 'create_datetime_src', 'upd_datetime_src', 'status', 'brspayment_date', 'renew_year_no', 'bf_txn_doc_no', 'bf_txn_doc_status', 'adhoc_amount', 'term_date', 'termination_reason_code', 'gross_premium_received', 'refund_slab', 'prod_type', 'bill_cycle', 'maximus_emi_amount', 'emi_difference_amount', 'replicationdatetime'])
    df_row1 = talend_schema(df_row1, [('customer_id', 'String'), ('application_id', 'String'), ('application_number', 'String'), ('policy_number', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('member_id', 'String'), ('enrolment_mode', 'String'), ('issue_date', 'Date'), ('next_paid_date', 'Date'), ('next_due_date', 'Date'), ('policy_status', 'String'), ('payment_frequency', 'String'), ('premium', 'BigDecimal'), ('enrolment_premium', 'BigDecimal'), ('enrollmentpremium_prediscount', 'BigDecimal'), ('enrollment_premium_discount', 'BigDecimal'), ('enrolment_gst', 'BigDecimal'), ('minimum_monthly_premium', 'BigDecimal'), ('minmonthlypremium_prediscount', 'BigDecimal'), ('min_monthly_premium_discount', 'BigDecimal'), ('minimum_monthly_premium_gst', 'BigDecimal'), ('paid_amount', 'BigDecimal'), ('tenure', 'BigDecimal'), ('discounted_percent', 'BigDecimal'), ('balance_premium', 'BigDecimal'), ('remarks', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('status', 'String'), ('brspayment_date', 'Date'), ('renew_year_no', 'String'), ('bf_txn_doc_no', 'String'), ('bf_txn_doc_status', 'String'), ('adhoc_amount', 'BigDecimal'), ('term_date', 'Date'), ('termination_reason_code', 'String'), ('gross_premium_received', 'BigDecimal'), ('refund_slab', 'BigDecimal'), ('prod_type', 'String'), ('bill_cycle', 'String'), ('maximus_emi_amount', 'BigDecimal'), ('emi_difference_amount', 'BigDecimal'), ('replicationdatetime', 'Date')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.customer_id").alias('customer_id'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.cont_yymm").alias('cont_yymm'),
    F.col("row1.member_id").alias('member_id'),
    F.col("row1.enrolment_mode").alias('enrolment_mode'),
    F.col("row1.issue_date").alias('issue_date'),
    F.col("row1.next_paid_date").alias('next_paid_date'),
    F.col("row1.next_due_date").alias('next_due_date'),
    F.col("row1.policy_status").alias('policy_status'),
    F.col("row1.payment_frequency").alias('payment_frequency'),
    F.col("row1.premium").alias('premium'),
    F.col("row1.enrolment_premium").alias('enrolment_premium'),
    F.col("row1.enrollmentpremium_prediscount").alias('enrollmentpremium_prediscount'),
    F.col("row1.enrollment_premium_discount").alias('enrollment_premium_discount'),
    F.col("row1.enrolment_gst").alias('enrolment_gst'),
    F.col("row1.minimum_monthly_premium").alias('minimum_monthly_premium'),
    F.col("row1.minmonthlypremium_prediscount").alias('minmonthlypremium_prediscount'),
    F.col("row1.min_monthly_premium_discount").alias('min_monthly_premium_discount'),
    F.col("row1.minimum_monthly_premium_gst").alias('minimum_monthly_premium_gst'),
    F.col("row1.paid_amount").alias('paid_amount'),
    F.col("row1.tenure").alias('tenure'),
    F.col("row1.discounted_percent").alias('discounted_percent'),
    F.col("row1.balance_premium").alias('balance_premium'),
    F.col("row1.remarks").alias('remarks'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.status").alias('status'),
    F.col("row1.brspayment_date").alias('brspayment_date'),
    F.col("row1.renew_year_no").alias('renew_year_no'),
    F.col("row1.bf_txn_doc_no").alias('bf_txn_doc_no'),
    F.col("row1.bf_txn_doc_status").alias('bf_txn_doc_status'),
    F.col("row1.adhoc_amount").alias('adhoc_amount'),
    F.col("row1.term_date").alias('term_date'),
    F.col("row1.termination_reason_code").alias('termination_reason_code'),
    F.col("row1.gross_premium_received").alias('gross_premium_received'),
    F.col("row1.refund_slab").alias('refund_slab'),
    F.col("row1.prod_type").alias('prod_type'),
    F.col("row1.bill_cycle").alias('bill_cycle'),
    F.col("row1.maximus_emi_amount").alias('maximus_emi_amount'),
    F.col("row1.emi_difference_amount").alias('emi_difference_amount'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_1 (flexi_transaction)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("customer_id").alias("customer_id"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("policy_number").alias("policy_number"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("member_id").alias("member_id"), F.col("enrolment_mode").alias("enrolment_mode"), F.col("issue_date").alias("issue_date"), F.col("next_paid_date").alias("next_paid_date"), F.col("next_due_date").alias("next_due_date"), F.col("policy_status").alias("policy_status"), F.col("payment_frequency").alias("payment_frequency"), F.col("premium").alias("premium"), F.col("enrolment_premium").alias("enrolment_premium"), F.col("enrollmentpremium_prediscount").alias("enrollmentpremium_prediscount"), F.col("enrollment_premium_discount").alias("enrollment_premium_discount"), F.col("enrolment_gst").alias("enrolment_gst"), F.col("minimum_monthly_premium").alias("minimum_monthly_premium"), F.col("minmonthlypremium_prediscount").alias("minmonthlypremium_prediscount"), F.col("min_monthly_premium_discount").alias("min_monthly_premium_discount"), F.col("minimum_monthly_premium_gst").alias("minimum_monthly_premium_gst"), F.col("paid_amount").alias("paid_amount"), F.col("tenure").alias("tenure"), F.col("discounted_percent").alias("discounted_percent"), F.col("balance_premium").alias("balance_premium"), F.col("remarks").alias("remarks"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("status").alias("status"), F.col("brspayment_date").alias("brspayment_date"), F.col("renew_year_no").alias("renew_year_no"), F.col("bf_txn_doc_no").alias("bf_txn_doc_no"), F.col("bf_txn_doc_status").alias("bf_txn_doc_status"), F.col("adhoc_amount").alias("adhoc_amount"), F.col("term_date").alias("term_date"), F.col("termination_reason_code").alias("termination_reason_code"), F.col("gross_premium_received").alias("gross_premium_received"), F.col("refund_slab").alias("refund_slab"), F.col("prod_type").alias("prod_type"), F.col("bill_cycle").alias("bill_cycle"), F.col("maximus_emi_amount").alias("maximus_emi_amount"), F.col("emi_difference_amount").alias("emi_difference_amount"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (postgre_stg)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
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
