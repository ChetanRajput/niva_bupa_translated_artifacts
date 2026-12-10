# Databricks notebook source
# Translated from Talend job employee_master_stg 0.4 (employee_master_1/process/employee_master_stg_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'employee_master_stg'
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
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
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
 'file_path': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'cn_emp': 'Integer',
 'file_name1': 'String',
 'file_name2': 'String',
 'stg_target_table_name1': 'String',
 'stg_target_table_name2': 'String',
 'file_name3': 'String',
 'stg_target_table_name3': 'String',
 'file_name4': 'String',
 'sftp_file_path': 'String',
 'sftp_host': 'String',
 'sftp_port': 'Integer',
 'sftp_username': 'String',
 'cn_ado': 'Integer',
 'cn_cont': 'Integer',
 'ado_file_name': 'String',
 'hr_folder_path': 'String',
 'genius_master_file_name': 'String',
 'FLG': 'Integer',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1/1/1900 0:00',
 'source_system': 'Excel',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': None,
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
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'source_system2': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'File_Staging',
 'sourcedbmainschema2': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Nitu.Kumari4@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;Deepak.Pokhariyal@nivabupa.com;Vijay.Bhardwaj@nivabupa.com',
 'file_path': '/Data/Employee_Incremental_Files/',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'cn_emp': None,
 'file_name1': None,
 'file_name2': 'ADO Master_03-10-2024.xlsx',
 'stg_target_table_name1': 'employee_master_stg',
 'stg_target_table_name2': 'ado_master_stg',
 'file_name3': 'Genius master as on date- 4th Oct.xlsx',
 'stg_target_table_name3': 'contract_master_stg',
 'file_name4': 'EmployeeMaster-ITAnalytics_03-10-2024.csv',
 'sftp_file_path': '/EDW_AGENCY/HR/',
 'sftp_host': '172.23.136.58',
 'sftp_port': '2823',
 'sftp_username': '@@REDACTED@@',
 'cn_ado': None,
 'cn_cont': None,
 'ado_file_name': None,
 'hr_folder_path': '/172.23.134.232/HR_Masters/',
 'genius_master_file_name': None,
 'FLG': None,
 'config_file_path': None,
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sftp_password = get_secret(dbutils, 'sftp_password', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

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
    context.incrementalload = False
    context.source_table_name = 'Excel_File'
    context.file_name1 = jconcat(jconcat('Employee_', TalendDate.formatDate('ddMMyyyy', TalendDate.addDate(TalendDate.getCurrentDate(), (-1), 'dd'))), '.csv')
    print(jstr(jconcat('Incremental Employee File Name: ', context.file_name1)))
    sj_tDBConnection_3()  # COMPONENT_OK tJava_10 -> tDBConnection_3
    sj_tJava_6()  # SUBJOB_OK tJava_10 -> tJava_6

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_stg)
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
    sj_tFTPConnection_1()  # SUBJOB_OK tDBConnection_4 -> tFTPConnection_1

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # COMPONENT_OK tPostjob_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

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

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (postgres_stg)
    df_row5 = by_position(read_sql(f"""
/* select coalesce(max(control_number),0) max_control_number from \"{context.sourcedbmainschema}\".\"{context.stg_target_table_name2}\" */
SELECT
  SUM(`cn_emp`) AS `cn_emp`,
  SUM(`cn_ado`) AS `cn_ado`,
  SUM(`cn_cont`) AS `cn_cont`
FROM (
  SELECT
    MAX(`control_number`) AS `cn_emp`,
    0 AS `cn_ado`,
    0 AS `cn_cont`
  FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.employee_master_stg
  UNION ALL
  SELECT
    0 AS `cn_emp`,
    MAX(`control_number`) AS `cn_ado`,
    0 AS `cn_cont`
  FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ado_master_stg
  UNION ALL
  SELECT
    0 AS `cn_emp`,
    0 AS `cn_ado`,
    MAX(`control_number`) AS `cn_cont`
  FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.contract_master_stg
) AS ab
"""), ['cn_emp', 'cn_ado', 'cn_cont'])
    df_row5 = talend_schema(df_row5, [('cn_emp', 'Integer'), ('cn_ado', 'Integer'), ('cn_cont', 'Integer')])
    # --- tJavaRow tJavaRow_1 (max_control_number)
    _rows_out = []
    for _r in df_row5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row5 = _r.asDict()
        output_row = {}
        context.cn_emp = input_row['cn_emp']
        context.cn_ado = input_row['cn_ado']
        context.cn_cont = input_row['cn_cont']
        print(jstr(jconcat('Maximus Control Number for Employee_Master: ', context.cn_emp)))
        print(jstr(jconcat('Maximus Control Number for ADO_Master: ', context.cn_ado)))
        print(jstr(jconcat('Maximus Control Number for Contract_Master: ', context.cn_cont)))
        context.cn_emp = (context.cn_emp + 1)
        context.cn_ado = (context.cn_ado + 1)
        context.cn_cont = (context.cn_cont + 1)
        _rows_out.append(tuple(output_row.get(c) for c in ['cn_emp', 'cn_ado', 'cn_cont']))

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_3
        sj_tJava_3()
    if context.incrementalload:  # RunIf tJava_2 -> tFTPGet_1
        sj_tFTPGet_1()
    sj_tJava_4()  # SUBJOB_OK tJava_2 -> tJava_4

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tFileInputDelimited_3()  # COMPONENT_OK tJava_3 -> tFileInputDelimited_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_3 -> tSetGlobalVar_1

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_4 -> tDBInput_2
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_8()  # SUBJOB_OK tJava_5 -> tJava_8

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (employee_master_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MAX(insert_date_time) AS last_load_date
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.stg_target_table_name1}`
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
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
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row14 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_7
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
    # --- tPostgresqlOutput tDBOutput_11
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out4.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_12
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tJavaRow tJavaRow_4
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
    # --- tSendMail tSendMail_1
    for _r in df_row15.collect():  # Talend sends one mail per incoming row
        row15 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tFileInputDelimited_1():
    """Talend subjob starting at tFileInputDelimited_1."""
    globalMap["__current_component"] = 'tFileInputDelimited_1'
    # --- tFileInputDelimited tFileInputDelimited_1 (employee_master)
    # @@STUB:Nc1ab6705ad@@ non_delta_source: tFileInputDelimited is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nc1ab6705ad: tFileInputDelimited tFileInputDelimited_1, see todo.json")
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    df_row45 = _m.select(
    getCurrentDate().alias('insert_date_time'),
    parseDate('yyyy-MM-dd', formatDate('yyyy-MM-dd', getFirstDayOfMonth(getCurrentDate()))).alias('effective_date'),
    F.lit(context.cn_emp).alias('control_number'),
    F.col("row2.Employee_Id").alias('Employee_Id'),
    F.col("row2.Full_Name").alias('Full_Name'),
    F.col("row2.Employment_Status").alias('Employment_Status'),
    F.col("row2.Official_Email_Id").alias('Official_Email_Id'),
    F.col("row2.Current_Designation").alias('Current_Designation'),
    F.col("row2.Current_Department").alias('Current_Department'),
    F.col("row2.Department_Code").alias('Department_Code'),
    F.col("row2.Grade").alias('Grade'),
    F.col("row2.Current_Office_Area").alias('Current_Office_Area'),
    F.col("row2.Direct_Manager_Name").alias('Direct_Manager_Name'),
    F.col("row2.Direct_Manager_Employee_Id").alias('Direct_Manager_Employee_Id'),
    F.col("row2.Direct_Manager_Email_Id").alias('Direct_Manager_Email_Id'),
    F.col("row2.Office_Location_Code").alias('Office_Location_Code'),
    F.col("row2.Base_Location_Code").alias('Base_Location_Code'),
    F.when(ISNULL(F.col("row2.Date_Of_Joining")), F.lit(None)).otherwise(parseDate('dd-MM-yyyy', F.col("row2.Date_Of_Joining"))).alias('Date_Of_Joining'),
    F.when((LEN(F.col("row2.Date_Of_Exit")) > F.lit(3)), parseDate('dd-MM-yyyy', F.col("row2.Date_Of_Exit"))).otherwise(F.lit(None)).alias('Date_Of_Exit'),
    F.col("row2.Office_Mobile_Number").alias('Office_Mobile_Number'),
    F.col("row2.Hierarchy_Level1").alias('Hierarchy_Level1'),
    F.col("row2.Hierarchy_Level2").alias('Hierarchy_Level2'),
    F.col("row2.Hierarchy_Level3").alias('Hierarchy_Level3'),
    F.col("row2.Employee_Class").alias('Employee_Class'),
    F.col("row2.Role_Category").alias('Role_Category')
)
    # --- tPostgresqlOutput tDBOutput_4 (employee_master_stg)
    _t = f"nivabupa_{env}_staging_catalog.nivabupa_file_staging_staged.{context.stg_target_table_name1}"
    _res = write_delta(df_row45.select(F.col("insert_date_time").alias("insert_date_time"), F.col("effective_date").alias("effective_date"), F.col("control_number").alias("control_number"), F.col("Employee_Id").alias("Employee_Id"), F.col("Full_Name").alias("Full_Name"), F.col("Employment_Status").alias("Employment_Status"), F.col("Official_Email_Id").alias("Official_Email_Id"), F.col("Current_Designation").alias("Current_Designation"), F.col("Current_Department").alias("Current_Department"), F.col("Department_Code").alias("Department_Code"), F.col("Grade").alias("Grade"), F.col("Current_Office_Area").alias("Current_Office_Area"), F.col("Direct_Manager_Name").alias("Direct_Manager_Name"), F.col("Direct_Manager_Employee_Id").alias("Direct_Manager_Employee_Id"), F.col("Direct_Manager_Email_Id").alias("Direct_Manager_Email_Id"), F.col("Office_Location_Code").alias("Office_Location_Code"), F.col("Base_Location_Code").alias("Base_Location_Code"), F.col("Date_Of_Joining").alias("Date_Of_Joining"), F.col("Date_Of_Exit").alias("Date_Of_Exit"), F.col("Office_Mobile_Number").alias("Office_Mobile_Number"), F.col("Hierarchy_Level1").alias("Hierarchy_Level1"), F.col("Hierarchy_Level2").alias("Hierarchy_Level2"), F.col("Hierarchy_Level3").alias("Hierarchy_Level3"), F.col("Employee_Class").alias("Employee_Class"), F.col("Role_Category").alias("Role_Category")), _t, 'INSERT', keys=['Employee_Id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tFTPConnection_1():
    """Talend subjob starting at tFTPConnection_1."""
    globalMap["__current_component"] = 'tFTPConnection_1'
    try:
        # --- tFTPConnection tFTPConnection_1 (sftp_136.58)
        # @@STUB:N58b73d59cd@@ non_delta_source: tFTPConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N58b73d59cd: tFTPConnection tFTPConnection_1, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_9()  # SUBJOB_ERROR tFTPConnection_1 -> tJava_9
        raise
    sj_tDBInput_1()  # SUBJOB_OK tFTPConnection_1 -> tDBInput_1

def sj_tFTPGet_1():
    """Talend subjob starting at tFTPGet_1."""
    globalMap["__current_component"] = 'tFTPGet_1'
    # --- tFTPGet tFTPGet_1
    # @@STUB:N837c353430@@ non_delta_source: tFTPGet is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N837c353430: tFTPGet tFTPGet_1, see todo.json")
    sj_tFileExist_1()  # SUBJOB_OK tFTPGet_1 -> tFileExist_1

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    globalMap['message_src'] = jconcat('SFTP connectivity failed for : ', context.sftp_host)
    sj_tSendMail_2()  # COMPONENT_OK tJava_9 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tFileExist_1():
    """Talend subjob starting at tFileExist_1."""
    globalMap["__current_component"] = 'tFileExist_1'
    # --- tFileExist tFileExist_1
    # @@STUB:Naf22105f47@@ non_delta_source: tFileExist is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Naf22105f47: tFileExist tFileExist_1, see todo.json")
    if (not globalMap.get('tFileExist_1_EXISTS')):  # RunIf tFileExist_1 -> tSendMail_4
        sj_tSendMail_4()
    if globalMap.get('tFileExist_1_EXISTS'):  # RunIf tFileExist_1 -> tJava_7
        sj_tJava_7()

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: Source file is not available.</p>\r\n<p>File Name: '), context.file_name1), ' </p>\r\n<p>File Path: '), context.sftp_file_path), ' </p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tFileInputDelimited_3():
    """Talend subjob starting at tFileInputDelimited_3."""
    globalMap["__current_component"] = 'tFileInputDelimited_3'
    # --- tFileInputDelimited tFileInputDelimited_3 (employee_master)
    # @@STUB:N316e878a65@@ non_delta_source: tFileInputDelimited is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N316e878a65: tFileInputDelimited tFileInputDelimited_3, see todo.json")
    # --- tMap tMap_1
    _m = df_row4.alias('row4')
    df_out1 = _m.select(
    getCurrentDate().alias('insert_date_time'),
    F.lit(1).alias('control_number'),
    parseDate('yyyy-MM-dd', formatDate('yyyy-MM-dd', getFirstDayOfMonth(getCurrentDate()))).alias('effective_date'),
    F.col("row4.Employee_Id").alias('Employee_Id'),
    F.col("row4.Full_Name").alias('Full_Name'),
    F.col("row4.Employment_Status").alias('Employment_Status'),
    F.col("row4.Official_Email_Id").alias('Official_Email_Id'),
    F.col("row4.Current_Designation").alias('Current_Designation'),
    F.col("row4.Current_Department").alias('Current_Department'),
    F.col("row4.Department_Code").alias('Department_Code'),
    F.col("row4.Grade").alias('Grade'),
    F.col("row4.Current_Office_Area").alias('Current_Office_Area'),
    F.col("row4.Direct_Manager_Name").alias('Direct_Manager_Name'),
    F.col("row4.Direct_Manager_Employee_Id").alias('Direct_Manager_Employee_Id'),
    F.col("row4.Direct_Manager_Email_Id").alias('Direct_Manager_Email_Id'),
    F.col("row4.Office_Location_Code").alias('Office_Location_Code'),
    F.col("row4.Base_Location_Code").alias('Base_Location_Code'),
    F.when(ISNULL(F.col("row4.Date_Of_Joining")), F.lit(None)).otherwise(F.when((LEN(F.col("row4.Date_Of_Joining")) < F.lit(2)), F.lit(None)).otherwise(parseDate('dd-MM-yyyy', F.col("row4.Date_Of_Joining")))).alias('Date_Of_Joining'),
    F.when((LEN(F.col("row4.Date_Of_Exit")) > F.lit(3)), parseDate('dd-MM-yyyy', F.col("row4.Date_Of_Exit"))).otherwise(F.lit(None)).alias('Date_Of_Exit'),
    F.col("row4.Office_Mobile_Number").alias('Office_Mobile_Number'),
    F.col("row4.Hierarchy_Level1").alias('Hierarchy_Level1'),
    F.col("row4.Hierarchy_Level2").alias('Hierarchy_Level2'),
    F.col("row4.Hierarchy_Level3").alias('Hierarchy_Level3'),
    F.col("row4.Employee_Class").alias('Employee_Class'),
    F.lit(None).alias('Role_Category')
)
    # --- tPostgresqlOutput tDBOutput_2 (employee_master_stg)
    _t = f"nivabupa_{env}_staging_catalog.nivabupa_file_staging_staged.{context.stg_target_table_name1}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("insert_date_time").alias("insert_date_time"), F.col("control_number").alias("control_number"), F.col("effective_date").alias("effective_date"), F.col("Employee_Id").alias("Employee_Id"), F.col("Full_Name").alias("Full_Name"), F.col("Employment_Status").alias("Employment_Status"), F.col("Official_Email_Id").alias("Official_Email_Id"), F.col("Current_Designation").alias("Current_Designation"), F.col("Current_Department").alias("Current_Department"), F.col("Department_Code").alias("Department_Code"), F.col("Grade").alias("Grade"), F.col("Current_Office_Area").alias("Current_Office_Area"), F.col("Direct_Manager_Name").alias("Direct_Manager_Name"), F.col("Direct_Manager_Employee_Id").alias("Direct_Manager_Employee_Id"), F.col("Direct_Manager_Email_Id").alias("Direct_Manager_Email_Id"), F.col("Office_Location_Code").alias("Office_Location_Code"), F.col("Base_Location_Code").alias("Base_Location_Code"), F.col("Date_Of_Joining").alias("Date_Of_Joining"), F.col("Date_Of_Exit").alias("Date_Of_Exit"), F.col("Office_Mobile_Number").alias("Office_Mobile_Number"), F.col("Hierarchy_Level1").alias("Hierarchy_Level1"), F.col("Hierarchy_Level2").alias("Hierarchy_Level2"), F.col("Hierarchy_Level3").alias("Hierarchy_Level3"), F.col("Employee_Class").alias("Employee_Class"), F.col("Role_Category").alias("Role_Category")), _t, 'INSERT', keys=['Employee_Id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row1 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.source_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row1 = talend_schema(df_row1, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_6 -> tDBInput_3
    sj_tJava_1()  # SUBJOB_OK tJava_6 -> tJava_1

def sj_tFixedFlowInput_6():
    """Talend subjob starting at tFixedFlowInput_6."""
    globalMap["__current_component"] = 'tFixedFlowInput_6'
    # --- tFixedFlowInput tFixedFlowInput_6
    df_row17 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_14 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row17.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFileInputDelimited_1()  # COMPONENT_OK tJava_7 -> tFileInputDelimited_1
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_4_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_6()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_6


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
