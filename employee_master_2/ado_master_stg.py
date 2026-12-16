# Databricks notebook source
# Translated from Talend job ado_master_stg 0.4 (employee_master_2/process/ado_master_stg_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ado_master_stg'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'file_name2': 'String',
 'stg_target_table_name2': 'String',
 'cn_ado': 'Integer',
 'ado_file_name': 'String',
 'hr_folder_path': 'String',
 'file_path': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1/1/1900 0:00',
 'source_system': 'Excel',
 'source_table_name': '',
 'table_name': '',
 'target_table_name': '',
 'context_file_path': '',
 'last_load_date': '',
 'saltkey': '',
 'dayscount': None,
 'enddateload': '',
 'endtime': None,
 'fromemail': '',
 'fullload': None,
 'incrementalload': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'File_Staging',
 'startdateload': '',
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'file_name2': 'ADO Master_03-10-2024.xlsx',
 'stg_target_table_name2': 'ado_master_stg',
 'cn_ado': None,
 'ado_file_name': '',
 'hr_folder_path': '/172.23.134.232/HR_Masters/',
 'file_path': '/Data/Employee_Incremental_Files/',
 'config_file_path': '',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.secretkey = get_secret(dbutils, 'secretkey', env)  # enable if a non-Delta source needs it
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
    context.incrementalload = False
    context.source_table_name = 'Excel_File'
    context.ado_file_name = jconcat(jconcat('ADO_DUMP_', TalendDate.formatDate('ddMMyyyy', TalendDate.addDate(TalendDate.getCurrentDate(), (-1), 'dd'))), '.xlsx')
    print(jstr(jconcat('Incremental ADO File Name: ', context.ado_file_name)))
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_7()  # COMPONENT_ERROR tDBConnection_1 -> tJava_7
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (log_db)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBInput_3()  # SUBJOB_OK tDBConnection_2 -> tDBInput_3

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_2 -> tFixedFlowInput_3
    sj_tJava_3()  # SUBJOB_OK tJava_2 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    print(jstr(jconcat('HR folder Path: ', context.hr_folder_path)))
    print(jstr(jconcat('Incremental ADO File Name: ', context.ado_file_name)))
    if context.incrementalload:  # RunIf tJava_3 -> tFileExist_1
        sj_tFileExist_1()
    if (not context.incrementalload):  # RunIf tJava_3 -> tJava_8
        sj_tJava_8()
    sj_tJava_4()  # SUBJOB_OK tJava_3 -> tJava_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_4 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_4()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_4
    sj_tJava_10()  # SUBJOB_OK tJava_5 -> tJava_10

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row17 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row17.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row14 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row14.alias('row14')
    df_out4 = _m.select(
    F.col("row14.moment").alias('moment'),
    F.col("row14.pid").alias('pid'),
    F.col("row14.root_pid").alias('root_pid'),
    F.col("row14.father_pid").alias('father_pid'),
    F.col("row14.project").alias('project'),
    F.col("row14.job").alias('job'),
    F.col("row14.context").alias('context'),
    F.col("row14.priority").alias('priority'),
    F.col("row14.type").alias('type'),
    F.col("row14.origin").alias('origin'),
    F.col("row14.message").alias('message'),
    F.col("row14.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row14.moment").alias('moment'),
    F.col("row14.job").alias('job_name'),
    F.col("row14.message").alias('message'),
    F.col("row14.root_pid").alias('root_pid')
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
    _res = write_delta(df_out4.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tJavaRow tJavaRow_2
    row14 = single_row(df_row14)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row14['message']
        job_name = row14['job']
        error_time = row14['moment']
        root_pid = row14['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in ['moment', 'job_name', 'message', 'root_pid']))
    df_row15 = fixed_flow([('moment', 'timestamp'), ('job_name', 'string'), ('message', 'string'), ('root_pid', 'string')], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row15.collect():  # Talend sends one mail per incoming row
        row15 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_6 -> tDBInput_2
    sj_tJava_2()  # SUBJOB_OK tJava_6 -> tJava_2

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_7 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFileInputExcel_1()  # COMPONENT_OK tJava_8 -> tFileInputExcel_1
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (ado_master_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MAX(insert_date_time) AS last_load_date
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.stg_target_table_name2}`
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row1 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.source_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row1 = talend_schema(df_row1, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row1.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row1 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
            context.incrementalload = True
        else:
            context.last_load_date = None
            context.incrementalload = False
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        print(jstr(jconcat('Incremental Flag: ', context.incrementalload)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tFileExist_1():
    """Talend subjob starting at tFileExist_1."""
    globalMap["__current_component"] = 'tFileExist_1'
    # --- tFileExist tFileExist_1
    # @@STUB:N195d3ed9e4@@ non_delta_source: tFileExist is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N195d3ed9e4: tFileExist tFileExist_1, see todo.json")
    if globalMap.get('tFileExist_1_EXISTS'):  # RunIf tFileExist_1 -> tJava_9
        sj_tJava_9()
    if (not globalMap.get('tFileExist_1_EXISTS')):  # RunIf tFileExist_1 -> tSendMail_2
        sj_tSendMail_2()

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: Source file is not available.</p>\r\n<p>File Name: '), context.ado_file_name), ' </p>\r\n<p>File Path: '), context.hr_folder_path), ' </p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tFixedFlowInput_4():
    """Talend subjob starting at tFixedFlowInput_4."""
    globalMap["__current_component"] = 'tFixedFlowInput_4'
    # --- tFixedFlowInput tFixedFlowInput_4
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (postgres_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row5 = by_position(read_sql(f"""
/* select coalesce(max(control_number),0) max_control_number from \"{context.sourcedbmainschema}\".\"{context.stg_target_table_name2}\" */
SELECT
  COALESCE(MAX(`control_number`), 0) AS `cn_ado`
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.stg_target_table_name2}`
"""), ['cn_ado'])
    df_row5 = talend_schema(df_row5, [('cn_ado', 'Integer')])
    # --- tJavaRow tJavaRow_3 (max_control_number)
    _rows_out = []
    for _r in df_row5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row5 = _r.asDict()
        output_row = {}
        context.cn_ado = input_row['cn_ado']
        print(jstr(jconcat('Maximus Control Number for ADO_Master: ', context.cn_ado)))
        context.cn_ado = (context.cn_ado + 1)
        _rows_out.append(tuple(output_row.get(c) for c in ['cn_emp', 'cn_ado', 'cn_cont']))

def sj_tFileInputExcel_1():
    """Talend subjob starting at tFileInputExcel_1."""
    globalMap["__current_component"] = 'tFileInputExcel_1'
    # --- tFileInputExcel tFileInputExcel_1 (ADO_Master)
    # @@STUB:N8961344a8a@@ non_delta_source: tFileInputExcel is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N8961344a8a: tFileInputExcel tFileInputExcel_1, see todo.json")
    # --- tMap tMap_2
    _m = df_row6.alias('row6')
    df_out2 = _m.select(
    getCurrentDate().alias('insert_date_time'),
    parseDate('yyyy-MM-dd', formatDate('yyyy-MM-dd', getFirstDayOfMonth(getCurrentDate()))).alias('effective_date'),
    F.lit(1).alias('control_number'),
    F.col("row6.e_code").alias('e_code'),
    F.col("row6.Employe_Name").alias('Employe_Name'),
    F.col("row6.Status").alias('Status'),
    F.when(((F.col("row6.DOJ").isNotNull() & (~(F.length(F.col("row6.DOJ")) == 0))) & (LEN(TRIM(F.col("row6.DOJ"))) > F.lit(10))), parseDate('EEE MMM dd HH:mm:ss z yyyy', F.col("row6.DOJ"))).otherwise(F.lit(None)).alias('DOJ'),
    F.col("row6.Gender").alias('Gender'),
    F.when(((F.col("row6.LWD").isNotNull() & (~(F.length(F.col("row6.LWD")) == 0))) & (LEN(TRIM(F.col("row6.LWD"))) > F.lit(10))), parseDate('EEE MMM dd HH:mm:ss z yyyy', F.col("row6.LWD"))).otherwise(F.lit(None)).alias('LWD'),
    F.col("row6.Designation").alias('Designation'),
    F.col("row6.ManagerID").alias('ManagerID'),
    F.col("row6.Manager_Name").alias('Manager_Name'),
    F.col("row6.Branch").alias('Branch'),
    F.col("row6.Department").alias('Department'),
    F.col("row6.Mobile_No").alias('Mobile_No'),
    F.col("row6.Email_Id").alias('Email_Id'),
    F.lit(None).alias('PAN'),
    F.col("row6.W1").alias('W1'),
    F.col("row6.W2").alias('W2'),
    F.col("row6.W3").alias('W3'),
    F.col("row6.AM_ADO").alias('AM_ADO'),
    F.col("row6.AM_Name").alias('AM_Name')
)
    # --- tPostgresqlOutput tDBOutput_7 (ado_master_stg)
    _t = f"nivabupa_{env}_staging_catalog.nivabupa_file_staging_staged.{context.stg_target_table_name2}"
    _res = write_delta(df_out2.select(F.col("insert_date_time").alias("insert_date_time"), F.col("effective_date").alias("effective_date"), F.col("control_number").alias("control_number"), F.col("e_code").alias("e_code"), F.col("Employe_Name").alias("Employe_Name"), F.col("Status").alias("Status"), F.col("DOJ").alias("DOJ"), F.col("Gender").alias("Gender"), F.col("LWD").alias("LWD"), F.col("Designation").alias("Designation"), F.col("ManagerID").alias("ManagerID"), F.col("Manager_Name").alias("Manager_Name"), F.col("Branch").alias("Branch"), F.col("Department").alias("Department"), F.col("Mobile_No").alias("Mobile_No"), F.col("Email_Id").alias("Email_Id"), F.col("PAN").alias("PAN"), F.col("W1").alias("W1"), F.col("W2").alias("W2"), F.col("W3").alias("W3"), F.col("AM_ADO").alias("AM_ADO"), F.col("AM_Name").alias("AM_Name")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFileInputExcel_2()  # COMPONENT_OK tJava_9 -> tFileInputExcel_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_8_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tFileInputExcel_2():
    """Talend subjob starting at tFileInputExcel_2."""
    globalMap["__current_component"] = 'tFileInputExcel_2'
    # --- tFileInputExcel tFileInputExcel_2 (ADO_Master)
    # @@STUB:N33269cd2d1@@ non_delta_source: tFileInputExcel is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N33269cd2d1: tFileInputExcel tFileInputExcel_2, see todo.json")
    # --- tMap tMap_3
    _m = df_row9.alias('row9')
    df_copyOfout2 = _m.select(
    getCurrentDate().alias('insert_date_time'),
    parseDate('yyyy-MM-dd', formatDate('yyyy-MM-dd', getFirstDayOfMonth(getCurrentDate()))).alias('effective_date'),
    F.lit(context.cn_ado).alias('control_number'),
    F.col("row9.e_code").alias('e_code'),
    F.col("row9.Employe_Name").alias('Employe_Name'),
    F.col("row9.Status").alias('Status'),
    F.when(((F.col("row9.DOJ").isNotNull() & (~(F.length(F.col("row9.DOJ")) == 0))) & (LEN(TRIM(F.col("row9.DOJ"))) > F.lit(8))), F.when(TRIM(F.col("row9.DOJ")).rlike("^(?:" + '\\d{5}' + ")$"), parseDate('yyyy-MM-dd', formatDate('yyyy-MM-dd', F.timestamp_millis((((TRIM(F.col("row9.DOJ")).cast("int") - F.lit(25569)).cast("long") * F.lit(86400)) * F.lit(1000)))))).otherwise(F.when(TRIM(F.col("row9.DOJ")).rlike("^(?:" + '\\d{1,2}-[A-Za-z]{3}-\\d{4}' + ")$"), parseDate('dd-MMM-yyyy', TRIM(F.col("row9.DOJ")))).otherwise(F.when(TRIM(F.col("row9.DOJ")).rlike("^(?:" + '\\d{1,2}-[A-Za-z]{3}-\\d{2}' + ")$"), parseDate('dd-MMM-yy', TRIM(F.col("row9.DOJ")))).otherwise(F.when(TRIM(F.col("row9.DOJ")).rlike("^(?:" + '\\d{1,2}/\\d{1,2}/\\d{4}' + ")$"), parseDate('M/d/yyyy', TRIM(F.col("row9.DOJ")))).otherwise(F.when(TRIM(F.col("row9.DOJ")).rlike("^(?:" + '[A-Za-z]{3}\\s[A-Za-z]{3}\\s\\d{1,2}\\s\\d{2}:\\d{2}:\\d{2}\\s[A-Z]{3}\\s\\d{4}' + ")$"), parseDate('EEE MMM dd HH:mm:ss zzz yyyy', TRIM(F.col("row9.DOJ")))).otherwise(F.lit(None))))))).otherwise(F.lit(None)).alias('DOJ'),
    F.lit(None).alias('Gender'),
    F.when(((F.col("row9.LWD").isNotNull() & (~(F.length(F.col("row9.LWD")) == 0))) & (LEN(TRIM(F.col("row9.LWD"))) > F.lit(8))), F.when(TRIM(F.col("row9.LWD")).rlike("^(?:" + '\\d{5}' + ")$"), parseDate('yyyy-MM-dd', formatDate('yyyy-MM-dd', F.timestamp_millis((((TRIM(F.col("row9.LWD")).cast("int") - F.lit(25569)).cast("long") * F.lit(86400)) * F.lit(1000)))))).otherwise(F.when(TRIM(F.col("row9.LWD")).rlike("^(?:" + '\\d{1,2}-[A-Za-z]{3}-\\d{4}' + ")$"), parseDate('dd-MMM-yyyy', TRIM(F.col("row9.LWD")))).otherwise(F.when(TRIM(F.col("row9.LWD")).rlike("^(?:" + '\\d{1,2}-[A-Za-z]{3}-\\d{2}' + ")$"), parseDate('dd-MMM-yy', TRIM(F.col("row9.LWD")))).otherwise(F.when(TRIM(F.col("row9.LWD")).rlike("^(?:" + '\\d{1,2}/\\d{1,2}/\\d{4}' + ")$"), parseDate('M/d/yyyy', TRIM(F.col("row9.LWD")))).otherwise(F.lit(None)))))).otherwise(F.lit(None)).alias('LWD'),
    F.col("row9.Designation").alias('Designation'),
    F.col("row9.ManagerID").alias('ManagerID'),
    F.col("row9.Manager_Name").alias('Manager_Name'),
    F.col("row9.Branch").alias('Branch'),
    F.col("row9.Department").alias('Department'),
    F.lit(None).alias('Mobile_No'),
    F.lit(None).alias('Email_Id'),
    F.lit(None).alias('PAN'),
    F.lit(None).alias('W1'),
    F.lit(None).alias('W2'),
    F.lit(None).alias('W3'),
    F.lit(None).alias('AM_ADO'),
    F.lit(None).alias('AM_Name')
)
    # --- tPostgresqlOutput tDBOutput_8 (ado_master_stg)
    _t = f"nivabupa_{env}_staging_catalog.nivabupa_file_staging_staged.{context.stg_target_table_name2}"
    _res = write_delta(df_copyOfout2.select(F.col("insert_date_time").alias("insert_date_time"), F.col("effective_date").alias("effective_date"), F.col("control_number").alias("control_number"), F.col("e_code").alias("e_code"), F.col("Employe_Name").alias("Employe_Name"), F.col("Status").alias("Status"), F.col("DOJ").alias("DOJ"), F.col("Gender").alias("Gender"), F.col("LWD").alias("LWD"), F.col("Designation").alias("Designation"), F.col("ManagerID").alias("ManagerID"), F.col("Manager_Name").alias("Manager_Name"), F.col("Branch").alias("Branch"), F.col("Department").alias("Department"), F.col("Mobile_No").alias("Mobile_No"), F.col("Email_Id").alias("Email_Id"), F.col("PAN").alias("PAN"), F.col("W1").alias("W1"), F.col("W2").alias("W2"), F.col("W3").alias("W3"), F.col("AM_ADO").alias("AM_ADO"), F.col("AM_Name").alias("AM_Name")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_1


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
