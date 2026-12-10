# Databricks notebook source
# Translated from Talend job policy_product_phoenix 1.9 (policy_product/process/policy_product_phoenix_1.9.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_product_phoenix'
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
 'endtime': 'Date',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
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
 'sourcedbserver': 'String',
 'sourcedbport': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'config_file_path': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String',
 'new1': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'maximus',
 'source_table_name': 'policy_master',
 'table_name': None,
 'target_table_name': 'policy_product',
 'context_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'endtime': None,
 'source_system2': 'phoenix',
 'sourcedbmainschema2': 'PHOENIX',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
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
 'targetdbmainschema': 'cur_sales',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'sourcedbserver': '172.23.119.185',
 'sourcedbport': '5432',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbdatabase': 'postgres',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'config_file_path': None,
 'incremental_end_datetime': None,
 'hist_table_name': 'policy_product_hist',
 'new1': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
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
    F.lit(context.source_system2).alias('sourcesystem'),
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
    sj_tJava_2()  # SUBJOB_OK tJava_3 -> tJava_2

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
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
) AS ab /* select '2025-05-15 16:00:00' as last_load_date */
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
    sj_tJava_4()  # COMPONENT_OK tJavaRow_2 -> tJava_4

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBRow_2()  # SUBJOB_OK tFixedFlowInput_1 -> tDBRow_2

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_9_NB_LINE_UPDATED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_15()  # COMPONENT_OK tJava_7 -> tDBInput_15
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_8 -> tDBInput_2
    sj_tSetGlobalVar_3()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_3

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tJava_1()  # SUBJOB_OK tJava_9 -> tJava_1

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (policy_product)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
/* SELECT max(updated_date_policy_master) as last_load_date FROM \"{context.targetdbmainschema}\".\"{context.target_table_name}\" */
SELECT
  MAX(`upd_datetime_src`) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  `source_application` = 'phoenix'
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

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_1 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_3 -> tJava_12
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBInput_7()  # SUBJOB_OK tDBConnection_4 -> tDBInput_7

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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    print(jstr(jconcat('Finished Job : ', jobName)))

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
    sj_tDie_1()  # COMPONENT_OK tSendMail_2 -> tDie_1

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_12 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # COMPONENT_OK tSendMail_3 -> tDie_2

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    try:
        # --- tPostgresqlInput tDBInput_7 (log_db)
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
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tDBInput_7 -> tDie_3
        raise

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') > 0):  # RunIf tJava_13 -> tDBInput_8
        sj_tDBInput_8()

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row17 = by_position(read_sql(f"""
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
    df_row17 = talend_schema(df_row17, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_8 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_2_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_1_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_10 (BT_PLAN_and_SY_SYS_CODE)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_bt_plan = by_position(read_sql(f"""
SELECT
  a.`ADULT_COVERED` AS adultcovered,
  a.`CHILD_COVERED` AS childcovered,
  b.`EDESC` AS name_of_the_product,
  c.`EDESC` AS card_type_variant,
  a.`PA_LIMIT` AS pa_limit,
  a.`PLAN_DESC` AS product_name_desc,
  a.`PLAN_ID` AS plan_id,
  a.`PLAN_LIMIT` AS plan_limit,
  a.`CI_LIMIT` AS ci_limit,
  a.`FLOATER_LIMIT` AS floater_limit,
  a.`GTRM_FLOATER_CAP` AS corp_floater_limit,
  a.`PLAN_TYPE` AS plan_type,
  CASE WHEN a.`FAMILY_FLOATER_IND` = 'Y' THEN 'Floater' ELSE 'Individual' END AS si_type,
  a.`PREEXIST_WAIT_PERIOD` AS preexist_wait_period,
  a.`PROD_TYPE` AS product_code,
  a.`VARIANT` AS plan_variant,
  a.`VER_NUM` AS product_version,
  CASE
    WHEN a.`PROD_TYPE` IN ('IIND', 'IFFT', 'IFMF')
    THEN 'Heartbeat'
    WHEN a.`PROD_TYPE` = 'IIPR'
    THEN 'Health Premia'
    WHEN a.`PROD_TYPE` LIKE 'IH%'
    THEN 'Health Companion'
    WHEN a.`PROD_TYPE` = 'IIHA'
    THEN 'Health Assurance'
    WHEN a.`PROD_TYPE` = 'IIHP'
    THEN 'Health Pulse'
    WHEN a.`PROD_TYPE` = 'IIHR'
    THEN 'Health Recharge'
    WHEN a.`PROD_TYPE` = 'IIGA'
    THEN 'GoActive'
    WHEN a.`PROD_TYPE` = 'IISP'
    THEN 'Arogya Sanjeevani'
    WHEN a.`PROD_TYPE` = 'IIRA'
    THEN 'Reassure'
    WHEN a.`PROD_TYPE` = 'GSTD'
    THEN 'Group Standard'
    WHEN a.`PROD_TYPE` = 'GTCC'
    THEN 'Group Criti Care'
    WHEN a.`PROD_TYPE` = 'GTRM'
    THEN 'Group Health Insurance'
    WHEN a.`PROD_TYPE` = 'GTPA'
    THEN 'Group Personal Accident'
    WHEN a.`PROD_TYPE` = 'IFSP'
    THEN 'Swasth Parivar'
    WHEN a.`PROD_TYPE` = 'IMED'
    THEN 'International Medical Emergency Evacuation Program'
    WHEN a.`PROD_TYPE` = 'IMEP'
    THEN 'International Medical Emergency Policy'
    WHEN a.`PROD_TYPE` = 'IPMH'
    THEN 'Insurance Policy Micro Health'
    WHEN a.`PROD_TYPE` = 'IRSB'
    THEN 'RSBY'
    WHEN a.`PROD_TYPE` = 'IISF'
    THEN 'SENIOR FIRST'
    WHEN a.`PROD_TYPE` = 'IIPA'
    THEN 'Personal Accident'
    WHEN a.`PROD_TYPE` = 'IIER'
    THEN 'Elixir'
    WHEN a.`PROD_TYPE` = 'IIRO'
    THEN 'ReAssure 2.0'
    WHEN a.`PROD_TYPE` = 'IIAS'
    THEN 'Aspire'
    ELSE e.`EDESC`
  END AS product_name,
  CASE WHEN a.`BED_TYPE` IS NULL THEN 'NA' ELSE a.`BED_TYPE` END AS roomcategory,
  a.`GL_PRODUCT`,
  a.`NO_CLAIM_WAIT_PERIOD`,
  a.`MATERNITY`,
  a.`ZONE`,
  f.`DEDUCT_AMT` AS deduct_amount,
  f.`DEDUCT_AMT_D` AS deduct_amount_d,
  f.`NETWORK_CAT` AS network_category,
  a.`LINE_OF_BUSINESS` AS line_of_business
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS b
  ON b.`SYS_CODE` = a.`GL_PRODUCT` AND LTRIM(RTRIM(b.`SYS_TYPE`)) = 'GL_PRODUCT'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS c
  ON c.`SYS_CODE` = a.`CARD_TYPE` AND LTRIM(RTRIM(c.`SYS_TYPE`)) = 'CARD_TYPE'
/* LEFT JOIN \"{context.sourcedbmainschema2}\".\"SY_SYS_CODE\" d ON d.\"SYS_CODE\" = a.\"PROD_TYPE\" and ltrim(rtrim(d.\"SYS_TYPE\")) = 'PLAN_TYPE' */
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS e
  ON e.`SYS_CODE` = a.`PROD_TYPE` AND LTRIM(RTRIM(e.`SYS_TYPE`)) = 'PRODUCT_TYPE'
LEFT JOIN (
  SELECT
    `PLAN_ID`,
    `DEDUCT_AMT`,
    `DEDUCT_AMT_D`,
    `NETWORK_CAT`,
    ROW_NUMBER() OVER (PARTITION BY `PLAN_ID` ORDER BY `UPD_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN_DEDUCT
) AS f
  ON a.`PLAN_ID` = f.`PLAN_ID` AND rn = 1
"""), ['adultcovered', 'childcovered', 'name_of_the_product', 'card_type_variant', 'pa_limit', 'product_name_desc', 'plan_id', 'plan_limit', 'ci_limit', 'floater_limit', 'corp_floater_limit', 'plan_type', 'si_type', 'preexist_wait_period', 'product_code', 'plan_variant', 'product_version', 'product_name', 'roomcategory', 'GL_PRODUCT', 'NO_CLAIM_WAIT_PERIOD', 'MATERNITY', 'ZONE', 'deduct_amount', 'deduct_amount_d', 'network_category', 'line_of_business'])
    df_bt_plan = talend_schema(df_bt_plan, [('adultcovered', 'Integer'), ('childcovered', 'Integer'), ('name_of_the_product', 'String'), ('card_type_variant', 'String'), ('pa_limit', 'BigDecimal'), ('product_name_desc', 'String'), ('plan_id', 'String'), ('plan_limit', 'BigDecimal'), ('ci_limit', 'BigDecimal'), ('floater_limit', 'BigDecimal'), ('corp_floater_limit', 'BigDecimal'), ('plan_type', 'String'), ('si_type', 'String'), ('preexist_wait_period', 'Short'), ('product_code', 'String'), ('plan_variant', 'BigDecimal'), ('product_version', 'String'), ('product_name', 'String'), ('roomcategory', 'String'), ('GL_PRODUCT', 'String'), ('NO_CLAIM_WAIT_PERIOD', 'String'), ('MATERNITY', 'String'), ('ZONE', 'String'), ('deduct_amount', 'BigDecimal'), ('deduct_amount_d', 'BigDecimal'), ('network_category', 'String'), ('line_of_business', 'String')])
    # --- tPostgresqlInput tDBInput_12 (ghpp_plan_id)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_ghpp_plan_id = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`PLAN_ID`,
  a.`GHPP_GL_PRODUCT`,
  a.`PROD_TYPE`,
  a.`CARD_TYPE`,
  b.`EDESC` AS edesc_gl_product,
  c.`EDESC` AS edesc_card_type, /* d.\"EDESC\" as edesc_product_type */
  a.`ADULT_COVERED`,
  a.`CHILD_COVERED`,
  a.`PA_LIMIT`,
  a.`PLAN_DESC`,
  a.`PLAN_LIMIT`,
  a.`CI_LIMIT`,
  a.`FLOATER_LIMIT`,
  a.`GTRM_FLOATER_CAP`,
  a.`PLAN_TYPE`,
  CASE WHEN a.`FAMILY_FLOATER_IND` = 'Y' THEN 'Floater' ELSE 'Individual' END AS `FAMILY_FLOATER_IND`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.GHPP_PLAN_ID AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS b
  ON b.`SYS_CODE` = a.`GHPP_GL_PRODUCT` AND b.`SYS_TYPE` = 'GL_PRODUCT'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS c
  ON c.`SYS_CODE` = a.`CARD_TYPE`
  AND c.`SYS_TYPE` = 'CARD_TYPE' /* left join \"{context.sourcedbmainschema2}\".\"SY_SYS_CODE\" d */ /* on d.\"SYS_CODE\" = a.\"PROD_TYPE\" AND d.\"SYS_TYPE\" = 'PRODUCT_TYPE' */
"""), ['CONT_NO', 'PLAN_ID', 'GHPP_GL_PRODUCT', 'PROD_TYPE', 'CARD_TYPE', 'edesc_gl_product', 'edesc_card_type', 'ADULT_COVERED', 'CHILD_COVERED', 'PA_LIMIT', 'PLAN_DESC', 'PLAN_LIMIT', 'CI_LIMIT', 'FLOATER_LIMIT', 'GTRM_FLOATER_CAP', 'PLAN_TYPE', 'FAMILY_FLOATER_IND'])
    df_ghpp_plan_id = talend_schema(df_ghpp_plan_id, [('CONT_NO', 'String'), ('PLAN_ID', 'String'), ('GHPP_GL_PRODUCT', 'String'), ('PROD_TYPE', 'String'), ('CARD_TYPE', 'String'), ('edesc_gl_product', 'String'), ('edesc_card_type', 'String'), ('ADULT_COVERED', 'Integer'), ('CHILD_COVERED', 'Integer'), ('PA_LIMIT', 'BigDecimal'), ('PLAN_DESC', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('CI_LIMIT', 'BigDecimal'), ('FLOATER_LIMIT', 'BigDecimal'), ('GTRM_FLOATER_CAP', 'BigDecimal'), ('PLAN_TYPE', 'String'), ('FAMILY_FLOATER_IND', 'String')])
    # --- tPostgresqlInput tDBInput_5 (mr_contract)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_mr_contract = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`CONT_YYMM`,
  a.`PROD_TYPE`,
  d.`EDESC` AS edesc_product_type
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS d
  ON d.`SYS_CODE` = a.`PROD_TYPE` AND d.`SYS_TYPE` = 'PRODUCT_TYPE'
"""), ['CONT_NO', 'CONT_YYMM', 'PROD_TYPE', 'edesc_product_type'])
    df_mr_contract = talend_schema(df_mr_contract, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('PROD_TYPE', 'String'), ('edesc_product_type', 'String')])
    # --- tPostgresqlInput tDBInput_9 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row13 = by_position(read_sql(f"""
SELECT
  policy_number,
  application_id,
  upd_date AS updated_date_policy_master,
  plan_id,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  cont_no,
  cont_yymm
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}`
WHERE
  source_application = 'PHOENIX'
  AND is_master_policy = 'N'
  AND (
    upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR plan_id IN (
      SELECT
        plan_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_product_lookup_phoenix
    )
  )
"""), ['policy_number', 'application_id', 'updated_date_policy_master', 'plan_id', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'cont_no', 'cont_yymm'])
    df_row13 = talend_schema(df_row13, [('policy_number', 'String'), ('application_id', 'String'), ('updated_date_policy_master', 'Date'), ('plan_id', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('cont_no', 'String'), ('cont_yymm', 'String')])
    globalMap["tDBInput_9_NB_LINE"] = df_row13.count()
    # --- tMap tMap_5
    _m = df_row13.alias('row13')
    _lk = df_mr_contract.alias('mr_contract')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.cont_no")).eqNullSafe(F.col("mr_contract.CONT_NO")) & (F.col("row13.cont_yymm")).eqNullSafe(F.col("mr_contract.CONT_YYMM")), 'left')
    _lk = df_bt_plan.alias('bt_plan')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.plan_id")).eqNullSafe(F.col("bt_plan.plan_id")), 'left')
    _lk = df_ghpp_plan_id.alias('ghpp_plan_id')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'PLAN_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.cont_no")).eqNullSafe(F.col("ghpp_plan_id.CONT_NO")) & (F.col("row13.plan_id")).eqNullSafe(F.col("ghpp_plan_id.PLAN_ID")), 'left')
    _m = _m.withColumn("__var_policy_number_flg", F.when(ISNULL(F.col("row13.policy_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_number_mess", F.when((F.col("__var_policy_number_flg") == F.lit(False)), F.lit('policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((F.col("__var_policy_number_flg") == F.lit(True)), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", F.when((F.col("__var_policy_number_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.lit(' ; '), F.col("__var_policy_number_mess")), F.lit(' is null'))))
    _m = _m.withColumn("__var_flg", F.when(F.col("__var_rejection_reason").contains(F.lit('is null')), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", F.when((F.col("__var_policy_number_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_policy_number_mess")))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_update_incremental = _m.filter(F.col("__var_identifier")).select(
    F.col("row13.policy_number").alias('policy_number'),
    F.col("row13.application_id").alias('application_id'),
    F.col("row13.updated_date_policy_master").alias('updated_date_policy_master'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.ADULT_COVERED"))), F.col("ghpp_plan_id.ADULT_COVERED")).otherwise(F.when((~ISNULL(F.col("bt_plan.adultcovered"))), F.col("bt_plan.adultcovered")).otherwise(F.lit(0)))).otherwise(F.when((~ISNULL(F.col("bt_plan.adultcovered"))), F.col("bt_plan.adultcovered")).otherwise(F.lit(0)))).otherwise(F.lit(0)).alias('adultcovered'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.CHILD_COVERED"))), F.col("ghpp_plan_id.CHILD_COVERED")).otherwise(F.when((~ISNULL(F.col("bt_plan.childcovered"))), F.col("bt_plan.childcovered")).otherwise(F.lit(0)))).otherwise(F.when((~ISNULL(F.col("bt_plan.childcovered"))), F.col("bt_plan.childcovered")).otherwise(F.lit(0)))).otherwise(F.lit(0)).alias('childcovered'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.edesc_gl_product"))), F.col("ghpp_plan_id.edesc_gl_product")).otherwise(F.col("bt_plan.name_of_the_product"))).otherwise(F.col("bt_plan.name_of_the_product"))).otherwise(F.lit(None)).alias('name_of_the_product'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.edesc_card_type"))), F.col("ghpp_plan_id.edesc_card_type")).otherwise(F.col("bt_plan.card_type_variant"))).otherwise(F.col("bt_plan.card_type_variant"))).otherwise(F.lit(None)).alias('card_type_variant'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.PA_LIMIT"))), F.col("ghpp_plan_id.PA_LIMIT")).otherwise(F.when((~ISNULL(F.col("bt_plan.pa_limit"))), F.col("bt_plan.pa_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.when((~ISNULL(F.col("bt_plan.pa_limit"))), F.col("bt_plan.pa_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.lit(Decimal(str(0)))).alias('pa_limit'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.PLAN_DESC"))), F.col("ghpp_plan_id.PLAN_DESC")).otherwise(F.col("bt_plan.product_name_desc"))).otherwise(F.col("bt_plan.product_name_desc"))).otherwise(F.lit(None)).alias('product_name_desc'),
    F.col("bt_plan.plan_id").alias('plan_id'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.PLAN_LIMIT"))), F.col("ghpp_plan_id.PLAN_LIMIT")).otherwise(F.when((~ISNULL(F.col("bt_plan.plan_limit"))), F.col("bt_plan.plan_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.when((~ISNULL(F.col("bt_plan.plan_limit"))), F.col("bt_plan.plan_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.lit(Decimal(str(0)))).alias('plan_limit'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.CI_LIMIT"))), F.col("ghpp_plan_id.CI_LIMIT")).otherwise(F.when((~ISNULL(F.col("bt_plan.ci_limit"))), F.col("bt_plan.ci_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.when((~ISNULL(F.col("bt_plan.ci_limit"))), F.col("bt_plan.ci_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.lit(Decimal(str(0)))).alias('ci_limit'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.FLOATER_LIMIT"))), F.col("ghpp_plan_id.FLOATER_LIMIT")).otherwise(F.when((~ISNULL(F.col("bt_plan.floater_limit"))), F.col("bt_plan.floater_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.when((~ISNULL(F.col("bt_plan.floater_limit"))), F.col("bt_plan.floater_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.lit(Decimal(str(0)))).alias('floater_limit'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.GTRM_FLOATER_CAP"))), F.col("ghpp_plan_id.GTRM_FLOATER_CAP")).otherwise(F.when((~ISNULL(F.col("bt_plan.corp_floater_limit"))), F.col("bt_plan.corp_floater_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.when((~ISNULL(F.col("bt_plan.corp_floater_limit"))), F.col("bt_plan.corp_floater_limit")).otherwise(F.lit(Decimal(str(0)))))).otherwise(F.lit(Decimal(str(0)))).alias('corp_floater_limit'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.PLAN_TYPE"))), F.col("ghpp_plan_id.PLAN_TYPE")).otherwise(F.col("bt_plan.plan_type"))).otherwise(F.col("bt_plan.plan_type"))).otherwise(F.lit(None)).alias('plan_type'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.FAMILY_FLOATER_IND"))), F.col("ghpp_plan_id.FAMILY_FLOATER_IND")).otherwise(F.col("bt_plan.si_type"))).otherwise(F.col("bt_plan.si_type"))).otherwise(F.lit(None)).alias('si_type'),
    F.col("bt_plan.preexist_wait_period").alias('preexist_wait_period'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.PROD_TYPE"))), F.col("ghpp_plan_id.PROD_TYPE")).otherwise(F.col("bt_plan.product_code"))).otherwise(F.col("bt_plan.product_code"))).otherwise(F.lit(None)).alias('product_code'),
    F.col("bt_plan.plan_variant").alias('plan_variant'),
    F.col("bt_plan.product_version").alias('product_version'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("mr_contract.edesc_product_type"))), F.col("mr_contract.edesc_product_type")).otherwise(F.col("bt_plan.product_name"))).otherwise(F.col("bt_plan.product_name"))).otherwise(F.lit(None)).alias('product_name'),
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system2).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("bt_plan.roomcategory").alias('roomcategory'),
    F.col("row13.create_datetime_src").alias('create_datetime_src'),
    F.col("row13.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row13.replicationdatetime").alias('replicationdatetime'),
    F.when((~ISNULL(F.col("mr_contract.PROD_TYPE"))), F.when(F.coalesce(F.lit('GHPP') == F.col("mr_contract.PROD_TYPE"), F.lit(False)), F.when((~ISNULL(F.col("ghpp_plan_id.GHPP_GL_PRODUCT"))), F.col("ghpp_plan_id.GHPP_GL_PRODUCT")).otherwise(F.col("bt_plan.GL_PRODUCT"))).otherwise(F.col("bt_plan.GL_PRODUCT"))).otherwise(F.lit(None)).alias('product_gl'),
    F.col("bt_plan.NO_CLAIM_WAIT_PERIOD").alias('waitingperiod'),
    F.col("bt_plan.MATERNITY").alias('maternity'),
    F.col("bt_plan.ZONE").alias('sales_zone'),
    F.col("bt_plan.deduct_amount").alias('deduct_amount'),
    F.col("bt_plan.deduct_amount_d").alias('deduct_amount_d'),
    F.col("bt_plan.network_category").alias('network_category'),
    F.col("bt_plan.line_of_business").alias('line_of_business')
)
    df_copyOfmandatory_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flg") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row13.policy_number").alias('policy_number')
)
    # --- tWriteJSONField tWriteJSONField_2 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row16 = write_json_field(df_copyOfmandatory_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('policy_number', 'policy_number', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('policy_number', 'policy_number')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'policy_number'])
    # --- tMap tMap_6
    _m = df_row16.alias('row16')
    df_copyOfout1_0 = _m.select(
    F.col("row16.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row16.source_field").alias('source_field'),
    F.col("row16.root").alias('rejected_record'),
    F.col("row16.rejection_reason").alias('rejection_reason'),
    F.lit('policy_product_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_12 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_9 (policy_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_update_incremental.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("updated_date_policy_master").alias("updated_date_policy_master"), F.col("adultcovered").alias("adultcovered"), F.col("childcovered").alias("childcovered"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("card_type_variant").alias("card_type_variant"), F.col("pa_limit").alias("pa_limit"), F.col("product_name_desc").alias("product_name_desc"), F.col("plan_id").alias("plan_id"), F.col("plan_limit").alias("plan_limit"), F.col("ci_limit").alias("ci_limit"), F.col("floater_limit").alias("floater_limit"), F.col("corp_floater_limit").alias("corp_floater_limit"), F.col("plan_type").alias("plan_type"), F.col("si_type").alias("si_type"), F.col("preexist_wait_period").alias("preexist_wait_period"), F.col("product_code").alias("product_code"), F.col("plan_variant").alias("plan_variant"), F.col("product_version").alias("product_version"), F.col("product_name").alias("product_name"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("roomcategory").alias("roomcategory"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("product_gl").alias("product_gl"), F.col("waitingperiod").alias("waitingperiod"), F.col("maternity").alias("maternity"), F.col("sales_zone").alias("sales_zone"), F.col("deduct_amount").alias("deduct_amount"), F.col("deduct_amount_d").alias("deduct_amount_d"), F.col("network_category").alias("network_category"), F.col("line_of_business").alias("line_of_business")), _t, 'UPDATE_OR_INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tJava_14()  # SUBJOB_OK tDBInput_9 -> tJava_14

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_12_NB_LINE_INSERTED') > 0):  # RunIf tJava_14 -> tDBInput_11
        sj_tDBInput_11()
    sj_tDBInput_6()  # SUBJOB_OK tJava_14 -> tDBInput_6

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row15 = by_position(read_sql(f"""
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
    df_row15 = talend_schema(df_row15, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row15.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row15 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_12_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_11 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_9_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_3_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  policy_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}`
WHERE
  source_application = 'PHOENIX'
  AND is_master_policy = 'N'
  AND deletion_status = 'Y'
  AND (
    upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['policy_number'])
    df_row8 = talend_schema(df_row8, [('policy_number', 'String')])
    # --- tMap tMap_3
    _m = df_row8.alias('row8')
    df_out2 = _m.select(
    F.col("row8.policy_number").alias('policy_number'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_11 (policy_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("policy_number").alias("policy_number"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2 (policy_product_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  policy_number,
  application_id,
  adultcovered,
  childcovered,
  name_of_the_product,
  card_type_variant,
  pa_limit,
  product_name_desc,
  plan_id,
  plan_limit,
  ci_limit,
  floater_limit,
  corp_floater_limit,
  plan_type,
  si_type,
  preexist_wait_period,
  product_code,
  product_version,
  product_name,
  policy_score,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  updated_date_policy_master,
  plan_variant,
  roomcategory,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  product_gl,
  waitingperiod,
  maternity,
  sales_zone,
  si_mandate,
  si_type_new_temp,
  deduct_amount,
  deduct_amount_d,
  network_category,
  line_of_business
)
SELECT
  policy_number,
  application_id,
  adultcovered,
  childcovered,
  name_of_the_product,
  card_type_variant,
  pa_limit,
  product_name_desc,
  plan_id,
  plan_limit,
  ci_limit,
  floater_limit,
  corp_floater_limit,
  plan_type,
  si_type,
  preexist_wait_period,
  product_code,
  product_version,
  product_name,
  policy_score,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  updated_date_policy_master,
  plan_variant,
  roomcategory,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  product_gl,
  waitingperiod,
  maternity,
  sales_zone,
  si_mandate,
  si_type_new_temp,
  deduct_amount,
  deduct_amount_d,
  network_category,
  line_of_business
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  source_application = 'phoenix' AND last_updated_date_and_time > '{context.last_load_date}'
""")

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('The job has failed due to a connection error', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('The job has failed due to a connection error', 4)

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('The job has failed due to a connection error', 4)

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row18 = by_position(read_sql(f"""
SELECT
  policy_number,
  application_id,
  upd_date AS updated_date_policy_master,
  plan_id,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  cont_no,
  cont_yymm
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}`
WHERE
  source_application = 'PHOENIX'
  AND is_master_policy = 'N'
  AND create_datetime_src >= '2024-04-01 00:00:00' /* and create_datetime_src<cast(now() as date) */
"""), ['policy_number', 'application_id', 'updated_date_policy_master', 'plan_id', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'cont_no', 'cont_yymm'])
    df_row18 = talend_schema(df_row18, [('policy_number', 'String'), ('application_id', 'String'), ('updated_date_policy_master', 'Date'), ('plan_id', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('cont_no', 'String'), ('cont_yymm', 'String')])
    # --- tPostgresqlInput tDBInput_16 (row19)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row19 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`CONT_YYMM`,
  a.`PROD_TYPE`,
  d.`EDESC` AS edesc_product_type
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS d
  ON d.`SYS_CODE` = a.`PROD_TYPE` AND d.`SYS_TYPE` = 'PRODUCT_TYPE'
"""), ['CONT_NO', 'CONT_YYMM', 'PROD_TYPE', 'edesc_product_type'])
    df_row19 = talend_schema(df_row19, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('PROD_TYPE', 'String'), ('edesc_product_type', 'String')])
    # --- tPostgresqlInput tDBInput_17 (BT_PLAN_and_SY_SYS_CODE)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row21 = by_position(read_sql(f"""
SELECT
  a.`ADULT_COVERED` AS adultcovered,
  a.`CHILD_COVERED` AS childcovered,
  b.`EDESC` AS name_of_the_product,
  c.`EDESC` AS card_type_variant,
  a.`PA_LIMIT` AS pa_limit,
  a.`PLAN_DESC` AS product_name_desc,
  a.`PLAN_ID` AS plan_id,
  a.`PLAN_LIMIT` AS plan_limit,
  a.`CI_LIMIT` AS ci_limit,
  a.`FLOATER_LIMIT` AS floater_limit,
  a.`GTRM_FLOATER_CAP` AS corp_floater_limit,
  a.`PLAN_TYPE` AS plan_type,
  CASE WHEN a.`FAMILY_FLOATER_IND` = 'Y' THEN 'Floater' ELSE 'Individual' END AS si_type,
  a.`PREEXIST_WAIT_PERIOD` AS preexist_wait_period,
  a.`PROD_TYPE` AS product_code,
  a.`VARIANT` AS plan_variant,
  a.`VER_NUM` AS product_version,
  CASE
    WHEN a.`PROD_TYPE` IN ('IIND', 'IFFT', 'IFMF')
    THEN 'Heartbeat'
    WHEN a.`PROD_TYPE` = 'IIPR'
    THEN 'Health Premia'
    WHEN a.`PROD_TYPE` LIKE 'IH%'
    THEN 'Health Companion'
    WHEN a.`PROD_TYPE` = 'IIHA'
    THEN 'Health Assurance'
    WHEN a.`PROD_TYPE` = 'IIHP'
    THEN 'Health Pulse'
    WHEN a.`PROD_TYPE` = 'IIHR'
    THEN 'Health Recharge'
    WHEN a.`PROD_TYPE` = 'IIGA'
    THEN 'GoActive'
    WHEN a.`PROD_TYPE` = 'IISP'
    THEN 'Arogya Sanjeevani'
    WHEN a.`PROD_TYPE` = 'IIRA'
    THEN 'Reassure'
    WHEN a.`PROD_TYPE` = 'GSTD'
    THEN 'Group Standard'
    WHEN a.`PROD_TYPE` = 'GTCC'
    THEN 'Group Criti Care'
    WHEN a.`PROD_TYPE` = 'GTRM'
    THEN 'Group Health Insurance'
    WHEN a.`PROD_TYPE` = 'GTPA'
    THEN 'Group Personal Accident'
    WHEN a.`PROD_TYPE` = 'IFSP'
    THEN 'Swasth Parivar'
    WHEN a.`PROD_TYPE` = 'IMED'
    THEN 'International Medical Emergency Evacuation Program'
    WHEN a.`PROD_TYPE` = 'IMEP'
    THEN 'International Medical Emergency Policy'
    WHEN a.`PROD_TYPE` = 'IPMH'
    THEN 'Insurance Policy Micro Health'
    WHEN a.`PROD_TYPE` = 'IRSB'
    THEN 'RSBY'
    WHEN a.`PROD_TYPE` = 'IISF'
    THEN 'SENIOR FIRST'
    WHEN a.`PROD_TYPE` = 'IIPA'
    THEN 'Personal Accident'
    WHEN a.`PROD_TYPE` = 'IIER'
    THEN 'Elixir'
    WHEN a.`PROD_TYPE` = 'IIRO'
    THEN 'ReAssure 2.0'
    WHEN a.`PROD_TYPE` = 'IIAS'
    THEN 'Aspire'
    ELSE e.`EDESC`
  END AS product_name,
  CASE WHEN a.`BED_TYPE` IS NULL THEN 'NA' ELSE a.`BED_TYPE` END AS roomcategory,
  a.`GL_PRODUCT`,
  a.`NO_CLAIM_WAIT_PERIOD`,
  a.`MATERNITY`,
  a.`ZONE`,
  f.`DEDUCT_AMT` AS deduct_amount,
  f.`DEDUCT_AMT_D` AS deduct_amount_d,
  f.`NETWORK_CAT` AS network_category,
  a.`LINE_OF_BUSINESS` AS line_of_business
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS b
  ON b.`SYS_CODE` = a.`GL_PRODUCT` AND LTRIM(RTRIM(b.`SYS_TYPE`)) = 'GL_PRODUCT'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS c
  ON c.`SYS_CODE` = a.`CARD_TYPE` AND LTRIM(RTRIM(c.`SYS_TYPE`)) = 'CARD_TYPE'
/* LEFT JOIN \"{context.sourcedbmainschema2}\".\"SY_SYS_CODE\" d ON d.\"SYS_CODE\" = a.\"PROD_TYPE\" and ltrim(rtrim(d.\"SYS_TYPE\")) = 'PLAN_TYPE' */
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS e
  ON e.`SYS_CODE` = a.`PROD_TYPE` AND LTRIM(RTRIM(e.`SYS_TYPE`)) = 'PRODUCT_TYPE'
LEFT JOIN (
  SELECT
    `PLAN_ID`,
    `DEDUCT_AMT`,
    `DEDUCT_AMT_D`,
    `NETWORK_CAT`,
    ROW_NUMBER() OVER (PARTITION BY `PLAN_ID` ORDER BY `UPD_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN_DEDUCT
) AS f
  ON a.`PLAN_ID` = f.`PLAN_ID` AND rn = 1
"""), ['adultcovered', 'childcovered', 'name_of_the_product', 'card_type_variant', 'pa_limit', 'product_name_desc', 'plan_id', 'plan_limit', 'ci_limit', 'floater_limit', 'corp_floater_limit', 'plan_type', 'si_type', 'preexist_wait_period', 'product_code', 'plan_variant', 'product_version', 'product_name', 'roomcategory', 'GL_PRODUCT', 'NO_CLAIM_WAIT_PERIOD', 'MATERNITY', 'ZONE', 'deduct_amount', 'deduct_amount_d', 'network_category', 'line_of_business'])
    df_row21 = talend_schema(df_row21, [('adultcovered', 'Integer'), ('childcovered', 'Integer'), ('name_of_the_product', 'String'), ('card_type_variant', 'String'), ('pa_limit', 'BigDecimal'), ('product_name_desc', 'String'), ('plan_id', 'String'), ('plan_limit', 'BigDecimal'), ('ci_limit', 'BigDecimal'), ('floater_limit', 'BigDecimal'), ('corp_floater_limit', 'BigDecimal'), ('plan_type', 'String'), ('si_type', 'String'), ('preexist_wait_period', 'Short'), ('product_code', 'String'), ('plan_variant', 'BigDecimal'), ('product_version', 'String'), ('product_name', 'String'), ('roomcategory', 'String'), ('GL_PRODUCT', 'String'), ('NO_CLAIM_WAIT_PERIOD', 'String'), ('MATERNITY', 'String'), ('ZONE', 'String'), ('deduct_amount', 'BigDecimal'), ('deduct_amount_d', 'BigDecimal'), ('network_category', 'String'), ('line_of_business', 'String')])
    # --- tPostgresqlInput tDBInput_18 (row22)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row22 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`PLAN_ID`,
  a.`GHPP_GL_PRODUCT`,
  a.`PROD_TYPE`,
  a.`CARD_TYPE`,
  b.`EDESC` AS edesc_gl_product,
  c.`EDESC` AS edesc_card_type, /* ,d.\"EDESC\" as edesc_product_type */
  a.`ADULT_COVERED`,
  a.`CHILD_COVERED`,
  a.`PA_LIMIT`,
  a.`PLAN_DESC`,
  a.`PLAN_LIMIT`,
  a.`CI_LIMIT`,
  a.`FLOATER_LIMIT`,
  a.`GTRM_FLOATER_CAP`,
  a.`PLAN_TYPE`,
  CASE WHEN a.`FAMILY_FLOATER_IND` = 'Y' THEN 'Floater' ELSE 'Individual' END AS `FAMILY_FLOATER_IND`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.GHPP_PLAN_ID AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS b
  ON b.`SYS_CODE` = a.`GHPP_GL_PRODUCT` AND b.`SYS_TYPE` = 'GL_PRODUCT'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS c
  ON c.`SYS_CODE` = a.`CARD_TYPE`
  AND c.`SYS_TYPE` = 'CARD_TYPE' /* left join \"{context.sourcedbmainschema2}\".\"SY_SYS_CODE\" d */ /* on d.\"SYS_CODE\" = a.\"PROD_TYPE\" AND d.\"SYS_TYPE\" = 'PRODUCT_TYPE' */
"""), ['CONT_NO', 'PLAN_ID', 'GHPP_GL_PRODUCT', 'PROD_TYPE', 'CARD_TYPE', 'edesc_gl_product', 'edesc_card_type', 'ADULT_COVERED', 'CHILD_COVERED', 'PA_LIMIT', 'PLAN_DESC', 'PLAN_LIMIT', 'CI_LIMIT', 'FLOATER_LIMIT', 'GTRM_FLOATER_CAP', 'PLAN_TYPE', 'FAMILY_FLOATER_IND'])
    df_row22 = talend_schema(df_row22, [('CONT_NO', 'String'), ('PLAN_ID', 'String'), ('GHPP_GL_PRODUCT', 'String'), ('PROD_TYPE', 'String'), ('CARD_TYPE', 'String'), ('edesc_gl_product', 'String'), ('edesc_card_type', 'String'), ('ADULT_COVERED', 'Integer'), ('CHILD_COVERED', 'Integer'), ('PA_LIMIT', 'BigDecimal'), ('PLAN_DESC', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('CI_LIMIT', 'BigDecimal'), ('FLOATER_LIMIT', 'BigDecimal'), ('GTRM_FLOATER_CAP', 'BigDecimal'), ('PLAN_TYPE', 'String'), ('FAMILY_FLOATER_IND', 'String')])
    # --- tMap tMap_7
    _m = df_row18.alias('row18')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row18.cont_no")).eqNullSafe(F.col("row19.CONT_NO")) & (F.col("row18.cont_yymm")).eqNullSafe(F.col("row19.CONT_YYMM")), 'left')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row18.plan_id")).eqNullSafe(F.col("row21.plan_id")), 'left')
    _lk = df_row22.alias('row22')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'PLAN_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row18.cont_no")).eqNullSafe(F.col("row22.CONT_NO")) & (F.col("row18.plan_id")).eqNullSafe(F.col("row22.PLAN_ID")), 'left')
    _m = _m.withColumn("__var_policy_number_flg", F.when(ISNULL(F.col("row18.policy_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_number_mess", F.when((F.col("__var_policy_number_flg") == F.lit(False)), F.lit('policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((F.col("__var_policy_number_flg") == F.lit(True)), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", F.when((F.col("__var_policy_number_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.lit(' ; '), F.col("__var_policy_number_mess")), F.lit(' is null'))))
    _m = _m.withColumn("__var_flg", F.when(F.col("__var_rejection_reason").contains(F.lit('is null')), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", F.when((F.col("__var_policy_number_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_policy_number_mess")))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_copyOfupdate_incremental = _m.filter(F.col("__var_identifier")).select(
    F.col("row18.policy_number").alias('policy_number'),
    F.col("row18.application_id").alias('application_id'),
    F.col("row18.updated_date_policy_master").alias('updated_date_policy_master'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.ADULT_COVERED")).otherwise(F.col("row21.adultcovered")).alias('adultcovered'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.CHILD_COVERED")).otherwise(F.col("row21.childcovered")).alias('childcovered'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.edesc_gl_product")).otherwise(F.col("row21.name_of_the_product")).alias('name_of_the_product'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.edesc_card_type")).otherwise(F.col("row21.card_type_variant")).alias('card_type_variant'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.PA_LIMIT")).otherwise(F.col("row21.pa_limit")).alias('pa_limit'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.PLAN_DESC")).otherwise(F.col("row21.product_name_desc")).alias('product_name_desc'),
    F.col("row21.plan_id").alias('plan_id'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.PLAN_LIMIT")).otherwise(F.col("row21.plan_limit")).alias('plan_limit'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.CI_LIMIT")).otherwise(F.col("row21.ci_limit")).alias('ci_limit'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.FLOATER_LIMIT")).otherwise(F.col("row21.floater_limit")).alias('floater_limit'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.GTRM_FLOATER_CAP")).otherwise(F.col("row21.corp_floater_limit")).alias('corp_floater_limit'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.PLAN_TYPE")).otherwise(F.col("row21.plan_type")).alias('plan_type'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.FAMILY_FLOATER_IND")).otherwise(F.col("row21.si_type")).alias('si_type'),
    F.col("row21.preexist_wait_period").alias('preexist_wait_period'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.PROD_TYPE")).otherwise(F.col("row21.product_code")).alias('product_code'),
    F.col("row21.plan_variant").alias('plan_variant'),
    F.col("row21.product_version").alias('product_version'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row19.edesc_product_type")).otherwise(F.col("row21.product_name")).alias('product_name'),
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system2).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row21.roomcategory").alias('roomcategory'),
    F.col("row18.create_datetime_src").alias('create_datetime_src'),
    F.col("row18.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row18.replicationdatetime").alias('replicationdatetime'),
    F.when(F.coalesce(F.col("row19.PROD_TYPE") == F.lit('GHPP'), F.lit(False)), F.col("row22.GHPP_GL_PRODUCT")).otherwise(F.col("row21.GL_PRODUCT")).alias('product_gl'),
    F.col("row21.NO_CLAIM_WAIT_PERIOD").alias('waitingperiod'),
    F.col("row21.MATERNITY").alias('maternity'),
    F.col("row21.ZONE").alias('sales_zone'),
    F.col("row21.deduct_amount").alias('deduct_amount'),
    F.col("row21.deduct_amount_d").alias('deduct_amount_d'),
    F.col("row21.network_category").alias('network_category'),
    F.col("row21.line_of_business").alias('line_of_business')
)
    df_copyOfcopyOfmandatory_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flg") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row18.policy_number").alias('policy_number')
)
    # --- tWriteJSONField tWriteJSONField_3 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row23 = write_json_field(df_copyOfcopyOfmandatory_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('policy_number', 'policy_number', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('policy_number', 'policy_number')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'policy_number'])
    # --- tMap tMap_8
    _m = df_row23.alias('row23')
    df_copyOfcopyOfout1_0 = _m.select(
    F.col("row23.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row23.source_field").alias('source_field'),
    F.col("row23.root").alias('rejected_record'),
    F.col("row23.rejection_reason").alias('rejection_reason'),
    F.lit('policy_product_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_13 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3 (policy_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfupdate_incremental.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("updated_date_policy_master").alias("updated_date_policy_master"), F.col("adultcovered").alias("adultcovered"), F.col("childcovered").alias("childcovered"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("card_type_variant").alias("card_type_variant"), F.col("pa_limit").alias("pa_limit"), F.col("product_name_desc").alias("product_name_desc"), F.col("plan_id").alias("plan_id"), F.col("plan_limit").alias("plan_limit"), F.col("ci_limit").alias("ci_limit"), F.col("floater_limit").alias("floater_limit"), F.col("corp_floater_limit").alias("corp_floater_limit"), F.col("plan_type").alias("plan_type"), F.col("si_type").alias("si_type"), F.col("preexist_wait_period").alias("preexist_wait_period"), F.col("product_code").alias("product_code"), F.col("plan_variant").alias("plan_variant"), F.col("product_version").alias("product_version"), F.col("product_name").alias("product_name"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("roomcategory").alias("roomcategory"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("product_gl").alias("product_gl"), F.col("waitingperiod").alias("waitingperiod"), F.col("maternity").alias("maternity"), F.col("sales_zone").alias("sales_zone"), F.col("deduct_amount").alias("deduct_amount"), F.col("deduct_amount_d").alias("deduct_amount_d"), F.col("network_category").alias("network_category"), F.col("line_of_business").alias("line_of_business")), _t, 'INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tJava_13()  # SUBJOB_OK tDBInput_15 -> tJava_13

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (BT_PLAN)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row1 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`PLAN_ID` AS plan_id
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN AS a
WHERE
  `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR `UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
"""), ['plan_id'])
    df_row1 = talend_schema(df_row1, [('plan_id', 'String')])
    globalMap["tDBInput_2_NB_LINE"] = df_row1.count()
    # --- tPostgresqlOutput tDBOutput_1 (plan_lookup)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.policy_product_lookup_phoenix"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row1.select(F.col("plan_id").alias("plan_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    sj_tDBInput_9()  # SUBJOB_OK tDBInput_2 -> tDBInput_9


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
