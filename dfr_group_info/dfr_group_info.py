# Databricks notebook source
# Translated from Talend job dfr_group_info 0.8 (dfr_group_info/process/dfr_group_info_0.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'dfr_group_info'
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
 'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'source_system2': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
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
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'incremental_end_datetime': 'String',
 'sourcedbmainschema1': 'String',
 'filepath': 'String',
 'target_table_name_hist': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1990-01-01 00:00:00',
 'source_system': 'PHOENIX',
 'source_table_name': 'GRP_DFR_AUTO_DATA',
 'table_name': None,
 'target_table_name': 'dfr_group_info',
 'context_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'source_system2': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'PHOENIX',
 'sourcedbmainschema2': None,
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
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'incremental_end_datetime': None,
 'sourcedbmainschema1': None,
 'filepath': '"/home/nivanewbi/context_dfr_group_info.txt"',
 'target_table_name_hist': 'dfr_group_info_hist'}  # non-secret values from the Talend context file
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
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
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
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_3_NB_LINE_UPDATED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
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
    # --- tPostgresqlInput tDBInput_4 (stg_tb_fl)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`upd_date_src`) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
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
    globalMap['tDBOutput_15_NB_LINE_INSERTED'] = int('0')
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
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (GRP_DFR_AUTO_DATA)
    df_row1 = by_position(read_sql(f"""
WITH cte AS (
  SELECT
    `STAFF_NO`,
    `POLICY_NO` AS `MR_MEMBER_POLICY_NO`,
    `COI`,
    `BANK_NAME`,
    `BRANCH_CODE`,
    `BRANCH_NAME`,
    `ALPHA_CODE`,
    `REGION`,
    `ZONE_NAME`,
    `ACH_FLAG`,
    `LG_CODE`,
    `LGNAME`,
    `MBRSHP_NO`,
    `POLICY_NO`,
    ROW_NUMBER() OVER (PARTITION BY `MBRSHP_NO`, `POLICY_NO` ORDER BY `CREATED_DATE` DESC NULLS FIRST) AS rwn
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_MEMBER_ADDITIONAL
)
SELECT
  a.`POLICY_NO` AS policy_number,
  a.`PLAN_ID` AS plan_id,
  a.`COI` AS certificate_no,
  a.`MBRSHP_NO` AS membership_no,
  a.`SUM_INSURED` AS sum_insured,
  a.`GCC_SUM_INSURED` AS gcc_sum_insured,
  a.`GPA_SUM_INSURED` AS gpa_sum_insured,
  a.`EXPIRY_DATE` AS expiry_date,
  a.`PREMIUM_WITH_TAX` AS premium_with_tax,
  a.`PREMIUM_WITHOUT_TAX` AS premium_without_tax,
  a.`CLS_ID` AS cls_id,
  a.`CRT_USER` AS crt_user_src,
  a.`CRT_DATE` AS crt_date_src,
  a.`UPD_USER` AS upd_user_src,
  a.`UPD_DATE` AS upd_date_src,
  a.`DOB` AS dob,
  a.`EFF_DATE` AS effective_date,
  a.`MBR_ENTITLE_PREM` AS mbr_entitle_prem,
  a.`EFF_PERIOD` AS effective_period,
  a.`MBR_TYPE` AS member_type,
  a.`SEX` AS sex,
  a.`PROCESS_DATE` AS process_date,
  a.`SOURCE_FLAG` AS source_flag,
  a.`STATUS` AS status,
  a.`SERIOUS_ILLNESS_SUM_INSURED` AS serious_illness_sum_insured,
  a.`PIVOTAL_ID` AS pivotal_id,
  a.`LOAN_AMT` AS loan_amt,
  a.`RECORD_ID` AS record_id,
  a.`REPLICATIONDATETIME` AS replicationdatetime,
  b.`STAFF_NO` AS staff_no,
  b.`MR_MEMBER_POLICY_NO` AS policy_no,
  b.`COI` AS coi,
  b.`BANK_NAME` AS bank_name,
  b.`BRANCH_CODE` AS branch_code,
  b.`BRANCH_NAME` AS branch_name,
  b.`ALPHA_CODE` AS alpha_code,
  b.`REGION` AS region,
  b.`ZONE_NAME` AS zone_name,
  b.`ACH_FLAG` AS ach_flag,
  b.`LG_CODE` AS lg_code,
  b.`LGNAME` AS lgname
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.GRP_DFR_AUTO_DATA AS a
LEFT JOIN cte AS b
  ON a.`MBRSHP_NO` = b.`MBRSHP_NO`
  AND a.`POLICY_NO` = b.`MR_MEMBER_POLICY_NO`
  AND b.rwn = 1
WHERE
  a.`UPD_DATE` >= '2020-04-01 00:00:00'
"""), ['policy_number', 'plan_id', 'certificate_no', 'membership_no', 'sum_insured', 'gcc_sum_insured', 'gpa_sum_insured', 'expiry_date', 'premium_with_tax', 'premium_without_tax', 'cls_id', 'crt_user_src', 'crt_date_src', 'upd_user_src', 'upd_date_src', 'dob', 'effective_date', 'mbr_entitle_prem', 'effective_period', 'member_type', 'sex', 'process_date', 'source_flag', 'status', 'serious_illness_sum_insured', 'pivotal_id', 'loan_amt', 'record_id', 'replicationdatetime', 'staff_no', 'policy_no', 'coi', 'bank_name', 'branch_code', 'branch_name', 'alpha_code', 'region', 'zone_name', 'ach_flag', 'lg_code', 'lgname'])
    df_row1 = talend_schema(df_row1, [('policy_number', 'String'), ('plan_id', 'String'), ('certificate_no', 'String'), ('membership_no', 'String'), ('sum_insured', 'BigDecimal'), ('gcc_sum_insured', 'BigDecimal'), ('gpa_sum_insured', 'BigDecimal'), ('expiry_date', 'Date'), ('premium_with_tax', 'BigDecimal'), ('premium_without_tax', 'BigDecimal'), ('cls_id', 'Integer'), ('crt_user_src', 'String'), ('crt_date_src', 'Date'), ('upd_user_src', 'String'), ('upd_date_src', 'Date'), ('dob', 'Date'), ('effective_date', 'Date'), ('mbr_entitle_prem', 'String'), ('effective_period', 'String'), ('member_type', 'String'), ('sex', 'String'), ('process_date', 'Date'), ('source_flag', 'String'), ('status', 'String'), ('serious_illness_sum_insured', 'BigDecimal'), ('pivotal_id', 'String'), ('loan_amt', 'BigDecimal'), ('record_id', 'BigDecimal'), ('replicationdatetime', 'Date'), ('staff_no', 'String'), ('policy_no', 'String'), ('coi', 'String'), ('bank_name', 'String'), ('branch_code', 'String'), ('branch_name', 'String'), ('alpha_code', 'String'), ('region', 'String'), ('zone_name', 'String'), ('ach_flag', 'String'), ('lg_code', 'String'), ('lgname', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_dfr_group_info_output = _m.select(
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.plan_id").alias('plan_id'),
    F.col("row1.certificate_no").alias('certificate_no'),
    F.col("row1.membership_no").alias('membership_no'),
    F.col("row1.sum_insured").alias('sum_insured'),
    F.col("row1.gcc_sum_insured").alias('gcc_sum_insured'),
    F.col("row1.gpa_sum_insured").alias('gpa_sum_insured'),
    F.col("row1.expiry_date").alias('expiry_date'),
    F.col("row1.premium_with_tax").alias('premium_with_tax'),
    F.col("row1.premium_without_tax").alias('premium_without_tax'),
    F.col("row1.cls_id").alias('cls_id'),
    F.col("row1.crt_user_src").alias('crt_user_src'),
    F.col("row1.crt_date_src").alias('crt_date_src'),
    F.col("row1.upd_user_src").alias('upd_user_src'),
    F.col("row1.upd_date_src").alias('upd_date_src'),
    F.col("row1.dob").alias('dob'),
    F.col("row1.effective_date").alias('effective_date'),
    F.col("row1.mbr_entitle_prem").alias('mbr_entitle_prem'),
    F.col("row1.effective_period").alias('effective_period'),
    F.col("row1.member_type").alias('member_type'),
    F.col("row1.sex").alias('sex'),
    F.col("row1.process_date").alias('process_date'),
    F.col("row1.source_flag").alias('source_flag'),
    F.col("row1.status").alias('status'),
    F.col("row1.serious_illness_sum_insured").alias('serious_illness_sum_insured'),
    F.col("row1.pivotal_id").alias('pivotal_id'),
    F.col("row1.loan_amt").alias('loan_amt'),
    F.col("row1.record_id").alias('record_id'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.staff_no").alias('staff_no'),
    F.col("row1.policy_no").alias('policy_no'),
    F.col("row1.coi").alias('coi'),
    F.col("row1.bank_name").alias('bank_name'),
    F.col("row1.branch_code").alias('branch_code'),
    F.col("row1.branch_name").alias('branch_name'),
    F.col("row1.alpha_code").alias('alpha_code'),
    F.col("row1.region").alias('region'),
    F.col("row1.zone_name").alias('zone_name'),
    F.col("row1.ach_flag").alias('ach_flag'),
    F.col("row1.lg_code").alias('lg_code'),
    F.col("row1.lgname").alias('lgname'),
    F.lit('N').alias('deletion_status'),
    F.lit('PHOENIX').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_1 (dfr_group_info)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_dfr_group_info_output.select(F.col("policy_number").alias("policy_number"), F.col("plan_id").alias("plan_id"), F.col("certificate_no").alias("certificate_no"), F.col("membership_no").alias("membership_no"), F.col("sum_insured").alias("sum_insured"), F.col("gcc_sum_insured").alias("gcc_sum_insured"), F.col("gpa_sum_insured").alias("gpa_sum_insured"), F.col("expiry_date").alias("expiry_date"), F.col("premium_with_tax").alias("premium_with_tax"), F.col("premium_without_tax").alias("premium_without_tax"), F.col("cls_id").alias("cls_id"), F.col("crt_user_src").alias("crt_user_src"), F.col("crt_date_src").alias("crt_date_src"), F.col("upd_user_src").alias("upd_user_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("dob").alias("dob"), F.col("effective_date").alias("effective_date"), F.col("mbr_entitle_prem").alias("mbr_entitle_prem"), F.col("effective_period").alias("effective_period"), F.col("member_type").alias("member_type"), F.col("sex").alias("sex"), F.col("process_date").alias("process_date"), F.col("source_flag").alias("source_flag"), F.col("status").alias("status"), F.col("serious_illness_sum_insured").alias("serious_illness_sum_insured"), F.col("pivotal_id").alias("pivotal_id"), F.col("loan_amt").alias("loan_amt"), F.col("record_id").alias("record_id"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("staff_no").alias("staff_no"), F.col("policy_no").alias("policy_no"), F.col("coi").alias("coi"), F.col("bank_name").alias("bank_name"), F.col("branch_code").alias("branch_code"), F.col("branch_name").alias("branch_name"), F.col("alpha_code").alias("alpha_code"), F.col("region").alias("region"), F.col("zone_name").alias("zone_name"), F.col("ach_flag").alias("ach_flag"), F.col("lg_code").alias("lg_code"), F.col("lgname").alias("lgname"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT', keys=['record_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (GRP_DFR_AUTO_DATA)
    df_row2 = by_position(read_sql(f"""
WITH cte AS (
  SELECT
    `STAFF_NO`,
    `POLICY_NO` AS `MR_MEMBER_POLICY_NO`,
    `COI`,
    `BANK_NAME`,
    `BRANCH_CODE`,
    `BRANCH_NAME`,
    `ALPHA_CODE`,
    `REGION`,
    `ZONE_NAME`,
    `ACH_FLAG`,
    `LG_CODE`,
    `LGNAME`,
    `MBRSHP_NO`,
    `POLICY_NO`,
    ROW_NUMBER() OVER (PARTITION BY `MBRSHP_NO`, `POLICY_NO` ORDER BY `CREATED_DATE` DESC NULLS FIRST) AS rwn
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_MEMBER_ADDITIONAL
)
SELECT
  a.`POLICY_NO` AS policy_number,
  a.`PLAN_ID` AS plan_id,
  a.`COI` AS certificate_no,
  a.`MBRSHP_NO` AS membership_no,
  a.`SUM_INSURED` AS sum_insured,
  a.`GCC_SUM_INSURED` AS gcc_sum_insured,
  a.`GPA_SUM_INSURED` AS gpa_sum_insured,
  a.`EXPIRY_DATE` AS expiry_date,
  a.`PREMIUM_WITH_TAX` AS premium_with_tax,
  a.`PREMIUM_WITHOUT_TAX` AS premium_without_tax,
  a.`CLS_ID` AS cls_id,
  a.`CRT_USER` AS crt_user_src,
  a.`CRT_DATE` AS crt_date_src,
  a.`UPD_USER` AS upd_user_src,
  a.`UPD_DATE` AS upd_date_src,
  a.`DOB` AS dob,
  a.`EFF_DATE` AS effective_date,
  a.`MBR_ENTITLE_PREM` AS mbr_entitle_prem,
  a.`EFF_PERIOD` AS effective_period,
  a.`MBR_TYPE` AS member_type,
  a.`SEX` AS sex,
  a.`PROCESS_DATE` AS process_date,
  a.`SOURCE_FLAG` AS source_flag,
  a.`STATUS` AS status,
  a.`SERIOUS_ILLNESS_SUM_INSURED` AS serious_illness_sum_insured,
  a.`PIVOTAL_ID` AS pivotal_id,
  a.`LOAN_AMT` AS loan_amt,
  a.`RECORD_ID` AS record_id,
  a.`REPLICATIONDATETIME` AS replicationdatetime,
  b.`STAFF_NO` AS staff_no,
  b.`MR_MEMBER_POLICY_NO` AS policy_no,
  b.`COI` AS coi,
  b.`BANK_NAME` AS bank_name,
  b.`BRANCH_CODE` AS branch_code,
  b.`BRANCH_NAME` AS branch_name,
  b.`ALPHA_CODE` AS alpha_code,
  b.`REGION` AS region,
  b.`ZONE_NAME` AS zone_name,
  b.`ACH_FLAG` AS ach_flag,
  b.`LG_CODE` AS lg_code,
  b.`LGNAME` AS lgname
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.GRP_DFR_AUTO_DATA AS a
LEFT JOIN cte AS b
  ON a.`MBRSHP_NO` = b.`MBRSHP_NO`
  AND a.`POLICY_NO` = b.`MR_MEMBER_POLICY_NO`
  AND b.rwn = 1
WHERE
  a.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
"""), ['policy_number', 'plan_id', 'certificate_no', 'membership_no', 'sum_insured', 'gcc_sum_insured', 'gpa_sum_insured', 'expiry_date', 'premium_with_tax', 'premium_without_tax', 'cls_id', 'crt_user_src', 'crt_date_src', 'upd_user_src', 'upd_date_src', 'dob', 'effective_date', 'mbr_entitle_prem', 'effective_period', 'member_type', 'sex', 'process_date', 'source_flag', 'status', 'serious_illness_sum_insured', 'pivotal_id', 'loan_amt', 'record_id', 'replicationdatetime', 'staff_no', 'policy_no', 'coi', 'bank_name', 'branch_code', 'branch_name', 'alpha_code', 'region', 'zone_name', 'ach_flag', 'lg_code', 'lgname'])
    df_row2 = talend_schema(df_row2, [('policy_number', 'String'), ('plan_id', 'String'), ('certificate_no', 'String'), ('membership_no', 'String'), ('sum_insured', 'BigDecimal'), ('gcc_sum_insured', 'BigDecimal'), ('gpa_sum_insured', 'BigDecimal'), ('expiry_date', 'Date'), ('premium_with_tax', 'BigDecimal'), ('premium_without_tax', 'BigDecimal'), ('cls_id', 'Integer'), ('crt_user_src', 'String'), ('crt_date_src', 'Date'), ('upd_user_src', 'String'), ('upd_date_src', 'Date'), ('dob', 'Date'), ('effective_date', 'Date'), ('mbr_entitle_prem', 'String'), ('effective_period', 'String'), ('member_type', 'String'), ('sex', 'String'), ('process_date', 'Date'), ('source_flag', 'String'), ('status', 'String'), ('serious_illness_sum_insured', 'BigDecimal'), ('pivotal_id', 'String'), ('loan_amt', 'BigDecimal'), ('record_id', 'BigDecimal'), ('replicationdatetime', 'Date'), ('staff_no', 'String'), ('policy_no', 'String'), ('coi', 'String'), ('bank_name', 'String'), ('branch_code', 'String'), ('branch_name', 'String'), ('alpha_code', 'String'), ('region', 'String'), ('zone_name', 'String'), ('ach_flag', 'String'), ('lg_code', 'String'), ('lgname', 'String')])
    # --- tMap tMap_4
    _m = df_row2.alias('row2')
    df_dfr_group_info_out = _m.select(
    F.col("row2.policy_number").alias('policy_number'),
    F.col("row2.plan_id").alias('plan_id'),
    F.col("row2.certificate_no").alias('certificate_no'),
    F.col("row2.membership_no").alias('membership_no'),
    F.col("row2.sum_insured").alias('sum_insured'),
    F.col("row2.gcc_sum_insured").alias('gcc_sum_insured'),
    F.col("row2.gpa_sum_insured").alias('gpa_sum_insured'),
    F.col("row2.expiry_date").alias('expiry_date'),
    F.col("row2.premium_with_tax").alias('premium_with_tax'),
    F.col("row2.premium_without_tax").alias('premium_without_tax'),
    F.col("row2.cls_id").alias('cls_id'),
    F.col("row2.crt_user_src").alias('crt_user_src'),
    F.col("row2.crt_date_src").alias('crt_date_src'),
    F.col("row2.upd_user_src").alias('upd_user_src'),
    F.col("row2.upd_date_src").alias('upd_date_src'),
    F.col("row2.dob").alias('dob'),
    F.col("row2.effective_date").alias('effective_date'),
    F.col("row2.mbr_entitle_prem").alias('mbr_entitle_prem'),
    F.col("row2.effective_period").alias('effective_period'),
    F.col("row2.member_type").alias('member_type'),
    F.col("row2.sex").alias('sex'),
    F.col("row2.process_date").alias('process_date'),
    F.col("row2.source_flag").alias('source_flag'),
    F.col("row2.status").alias('status'),
    F.col("row2.serious_illness_sum_insured").alias('serious_illness_sum_insured'),
    F.col("row2.pivotal_id").alias('pivotal_id'),
    F.col("row2.loan_amt").alias('loan_amt'),
    F.col("row2.record_id").alias('record_id'),
    F.col("row2.replicationdatetime").alias('replicationdatetime'),
    F.col("row2.staff_no").alias('staff_no'),
    F.col("row2.policy_no").alias('policy_no'),
    F.col("row2.coi").alias('coi'),
    F.col("row2.bank_name").alias('bank_name'),
    F.col("row2.branch_code").alias('branch_code'),
    F.col("row2.branch_name").alias('branch_name'),
    F.col("row2.alpha_code").alias('alpha_code'),
    F.col("row2.region").alias('region'),
    F.col("row2.zone_name").alias('zone_name'),
    F.col("row2.ach_flag").alias('ach_flag'),
    F.col("row2.lg_code").alias('lg_code'),
    F.col("row2.lgname").alias('lgname'),
    F.lit('N').alias('deletion_status'),
    F.lit('PHOENIX').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_3 (dfr_group_info)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_dfr_group_info_out.select(F.col("policy_number").alias("policy_number"), F.col("plan_id").alias("plan_id"), F.col("certificate_no").alias("certificate_no"), F.col("membership_no").alias("membership_no"), F.col("sum_insured").alias("sum_insured"), F.col("gcc_sum_insured").alias("gcc_sum_insured"), F.col("gpa_sum_insured").alias("gpa_sum_insured"), F.col("expiry_date").alias("expiry_date"), F.col("premium_with_tax").alias("premium_with_tax"), F.col("premium_without_tax").alias("premium_without_tax"), F.col("cls_id").alias("cls_id"), F.col("crt_user_src").alias("crt_user_src"), F.col("crt_date_src").alias("crt_date_src"), F.col("upd_user_src").alias("upd_user_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("dob").alias("dob"), F.col("effective_date").alias("effective_date"), F.col("mbr_entitle_prem").alias("mbr_entitle_prem"), F.col("effective_period").alias("effective_period"), F.col("member_type").alias("member_type"), F.col("sex").alias("sex"), F.col("process_date").alias("process_date"), F.col("source_flag").alias("source_flag"), F.col("status").alias("status"), F.col("serious_illness_sum_insured").alias("serious_illness_sum_insured"), F.col("pivotal_id").alias("pivotal_id"), F.col("loan_amt").alias("loan_amt"), F.col("record_id").alias("record_id"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("staff_no").alias("staff_no"), F.col("policy_no").alias("policy_no"), F.col("coi").alias("coi"), F.col("bank_name").alias("bank_name"), F.col("branch_code").alias("branch_code"), F.col("branch_name").alias("branch_name"), F.col("alpha_code").alias("alpha_code"), F.col("region").alias("region"), F.col("zone_name").alias("zone_name"), F.col("ach_flag").alias("ach_flag"), F.col("lg_code").alias("lg_code"), F.col("lgname").alias("lgname"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE_OR_INSERT', keys=['record_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2 (dfr_group_info_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name_hist}`
SELECT
  policy_number,
  plan_id,
  certificate_no,
  membership_no,
  sum_insured,
  gcc_sum_insured,
  gpa_sum_insured,
  expiry_date,
  premium_with_tax,
  premium_without_tax,
  cls_id,
  crt_user_src,
  crt_date_src,
  upd_user_src,
  upd_date_src,
  dob,
  effective_date,
  mbr_entitle_prem,
  effective_period,
  member_type,
  sex,
  process_date,
  source_flag,
  status,
  serious_illness_sum_insured,
  pivotal_id,
  loan_amt,
  record_id,
  replicationdatetime,
  staff_no,
  policy_no,
  coi,
  bank_name,
  branch_code,
  branch_name,
  alpha_code,
  region,
  zone_name,
  ach_flag,
  lg_code,
  lgname,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}'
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
