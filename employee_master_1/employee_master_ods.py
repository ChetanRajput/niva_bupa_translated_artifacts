# Databricks notebook source
# Translated from Talend job employee_master_ods 0.4 (employee_master_1/process/employee_master_ods_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'employee_master_ods'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'ods_target_table_name': 'String',
 'context_file_path': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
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
 'targetdbserver': 'String',
 'toemail': 'String',
 'file_path': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'max_control_number': 'Integer',
 'file_name1': 'String',
 'file_name2': 'String',
 'stg_target_table_name1': 'String',
 'stg_target_table_name2': 'String',
 'last_load_date2': 'String',
 'last_load_date_emp_master': 'String',
 'last_load_date_ado_master': 'String',
 'last_load_date_cont_master': 'String',
 'source_table_name2': 'String',
 'source_table_name3': 'String',
 'last_load_date_emp_master2': 'String',
 'last_load_date_ado_master2': 'String',
 'last_load_date_cont_master2': 'String',
 'ods_target_table_name_hist': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'target_table_name': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1/1/1900 0:00',
 'source_system': 'Excel',
 'source_table_name': '',
 'table_name': '',
 'ods_target_table_name': 'employee_master',
 'context_file_path': '',
 'last_load_date': '',
 'saltkey': '',
 'dayscount': None,
 'enddateload': '',
 'endtime': None,
 'fromemail': '',
 'fullload': None,
 'incrementalload': None,
 'source_system2': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'File_Staging',
 'sourcedbmainschema2': '',
 'startdateload': '',
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'file_path': '/Data/Employee_Incremental_Files/',
 'max_rejection_id': None,
 'rejection_reason': '',
 'rejected_count': None,
 'max_control_number': None,
 'file_name1': '',
 'file_name2': 'ADO Master_03-10-2024.xlsx',
 'stg_target_table_name1': 'employee_master_stg',
 'stg_target_table_name2': 'ado_master_stg',
 'last_load_date2': '',
 'last_load_date_emp_master': '',
 'last_load_date_ado_master': '',
 'last_load_date_cont_master': '',
 'source_table_name2': '',
 'source_table_name3': '',
 'last_load_date_emp_master2': '',
 'last_load_date_ado_master2': '',
 'last_load_date_cont_master2': '',
 'ods_target_table_name_hist': 'employee_master_hist',
 'config_file_path': '',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'target_table_name': ''}  # non-secret values from the Talend context file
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
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'employee_master_stg'
    sj_tDBConnection_3()  # COMPONENT_OK tJava_10 -> tDBConnection_3
    sj_tJava_13()  # SUBJOB_OK tJava_10 -> tJava_13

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
    sj_tDBConnection_1()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_1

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
    sj_tJava_7()  # COMPONENT_OK tDBOutput_1 -> tJava_7

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_2 -> tJava_14
        sj_tJava_14()
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_3
        sj_tJava_3()
    sj_tJava_11()  # SUBJOB_OK tJava_2 -> tJava_11

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_3 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_2
    sj_tJava_8()  # SUBJOB_OK tJava_4 -> tJava_8

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row4 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row4.alias('row4')
    df_copyOfout1 = _m.select(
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
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_ods)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_6()  # COMPONENT_ERROR tDBConnection_1 -> tJava_6
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_4

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_6 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
"""), ['max_id'])
    df_row12 = talend_schema(df_row12, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_2 (max_rejection_id)
    _rows_out = []
    for _r in df_row12.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row12 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    print(jstr(jconcat('Finished Job : ', jobName)))
    if context.incrementalload:  # RunIf tJava_8 -> tJava_15
        sj_tJava_15()
    if (not context.incrementalload):  # RunIf tJava_8 -> tJava_5
        sj_tJava_5()

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (employee_master_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  `Employee_Id`,
  `Full_Name`,
  `Employment_Status`,
  `Current_Designation`,
  `Current_Department`,
  `Department_Code`,
  `Grade`,
  `Current_Office_Area`,
  `Direct_Manager_Employee_Id`,
  `Office_Location_Code`,
  `Base_Location_Code`,
  `Date_Of_Joining`,
  `Date_Of_Exit`
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.employee_master_stg
WHERE
  NOT `Employment_Status` IN ('Pending') AND `control_number` = 1
"""), ['Employee_Id', 'Full_Name', 'Employment_Status', 'Current_Designation', 'Current_Department', 'Department_Code', 'Grade', 'Current_Office_Area', 'Direct_Manager_Employee_Id', 'Office_Location_Code', 'Base_Location_Code', 'Date_Of_Joining', 'Date_Of_Exit'])
    df_row1 = talend_schema(df_row1, [('Employee_Id', 'String'), ('Full_Name', 'String'), ('Employment_Status', 'String'), ('Current_Designation', 'String'), ('Current_Department', 'String'), ('Department_Code', 'String'), ('Grade', 'String'), ('Current_Office_Area', 'String'), ('Direct_Manager_Employee_Id', 'String'), ('Office_Location_Code', 'String'), ('Base_Location_Code', 'String'), ('Date_Of_Joining', 'Date'), ('Date_Of_Exit', 'Date')])
    globalMap["tDBInput_1_NB_LINE"] = df_row1.count()
    # --- tMap tMap_2 (segregating_input)
    _m = df_row1.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row1')
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row1.Base_Location_Code")), F.lit(None)).otherwise(F.when((INDEX(F.col("row1.Base_Location_Code"), '-') == F.lit((-1))), TRIM(F.col("row1.Base_Location_Code"))).otherwise(LEFT(F.col("row1.Base_Location_Code"), INDEX(F.col("row1.Base_Location_Code"), '-')))))
    _m = _m.withColumn("__var_emp_code_flg", F.when(ISNULL(F.col("row1.Employee_Id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_name_flg", F.when(ISNULL(F.col("row1.Full_Name")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doj_flg", F.when(ISNULL(F.col("row1.Date_Of_Joining")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_emp_status_flg", F.when(ISNULL(F.col("row1.Employment_Status")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_role_flg", F.when(ISNULL(F.col("row1.Current_Designation")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_direct_mang_flg", F.when(ISNULL(F.col("row1.Direct_Manager_Employee_Id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_branch_cd_flg", F.when(ISNULL(F.col("row1.Office_Location_Code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doj_date_flg", isDate(F.coalesce(F.date_format(F.col("row1.Date_Of_Joining"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_exit_date_flg", F.when(ISNULL(F.col("row1.Date_Of_Exit")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row1.Date_Of_Exit"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_emp_code_msg", F.when((F.col("__var_emp_code_flg") == F.lit(False)), F.lit('Employee_Id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_name_msg", F.when((F.col("__var_name_flg") == F.lit(False)), F.lit('Full_Name')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_doj_msg", F.when((F.col("__var_doj_flg") == F.lit(False)), F.lit('Date_Of_Joining')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_emp_status_msg", F.when((F.col("__var_emp_status_flg") == F.lit(False)), F.lit('Employment_Status')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_role_msg", F.when((F.col("__var_role_flg") == F.lit(False)), F.lit('Current_Designation')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_direct_mang_msg", F.when((F.col("__var_direct_mang_flg") == F.lit(False)), F.lit('Direct_Manager_Employee_Id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_branch_cd_msg", F.when((F.col("__var_branch_cd_flg") == F.lit(False)), F.lit('Office_Location_Code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_doj_date_msg", F.when((F.col("__var_doj_date_flg") == F.lit(False)), F.lit('Date_Of_Joining')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_exit_date_msg", F.when((F.col("__var_exit_date_flg") == F.lit(False)), F.lit('Date_of_Exit')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((((((F.col("__var_emp_code_flg") == F.lit(True)) & (F.col("__var_name_flg") == F.lit(True))) & (F.col("__var_doj_flg") == F.lit(True))) & (F.col("__var_branch_cd_flg") == F.lit(True))) & (F.col("__var_direct_mang_flg") == F.lit(True))) & (F.col("__var_emp_status_flg") == F.lit(True))) & (F.col("__var_role_flg") == F.lit(True))) & (F.col("__var_doj_date_flg") == F.lit(True))) & (F.col("__var_exit_date_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doj_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doj_date_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_exit_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_exit_date_msg"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_emp_code_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_emp_code_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_doj_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doj_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_branch_cd_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_branch_cd_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_direct_mang_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_direct_mang_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_emp_status_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_emp_status_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_role_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_role_msg"), F.lit(' is null')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doj_date_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_doj_date_msg")), F.when((F.col("__var_exit_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_exit_date_msg")))), F.when((F.col("__var_emp_code_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_emp_code_msg")))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_name_msg")))), F.when((F.col("__var_doj_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_doj_msg")))), F.when((F.col("__var_branch_cd_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_branch_cd_msg")))), F.when((F.col("__var_direct_mang_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_direct_mang_msg")))), F.when((F.col("__var_emp_status_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_emp_status_msg")))), F.when((F.col("__var_role_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_role_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_out1 = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row1.Full_Name").alias('employe_name'),
    F.col("row1.Employee_Id").alias('employee_code'),
    F.col("row1.Date_Of_Exit").alias('employee_exit_date'),
    F.col("row1.Date_Of_Joining").alias('employee_joining_date'),
    F.lit(None).alias('employee_resignation_date'),
    F.col("row1.Current_Designation").alias('employee_role'),
    F.col("row1.Employment_Status").alias('employee_status'),
    F.col("row1.Direct_Manager_Employee_Id").alias('direct_manager_employee_id'),
    F.col("row1.Office_Location_Code").alias('emp_branch_code'),
    F.col("row1.Current_Office_Area").alias('i_branch_name'),
    F.col("__var_var1").alias('logical_unit_code'),
    F.lit(None).alias('logical_unit_name'),
    F.col("row1.Department_Code").alias('sub_channel_id'),
    F.lit('Permanent').alias('employee_type'),
    F.lit(None).alias('entity_id'),
    getCurrentDate().alias('insert_dt'),
    F.col("row1.Grade").alias('emp_h_level'),
    getCurrentDate().alias('update_dt'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.Current_Department").alias('current_department')
)
    df_mandatory_rejected1 = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("row1.Employee_Id").alias('Employee_Id'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_invalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row1.Employee_Id").alias('Employee_Id'),
    F.col("row1.Date_Of_Joining").alias('Date_Of_Joining'),
    F.col("row1.Date_Of_Exit").alias('Date_Of_Exit'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("__var_source_field").alias('source_field')
)
    # --- tPostgresqlOutput tDBOutput_2 (employee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name}"
    _res = write_delta(df_out1.select(F.col("employe_name").alias("employe_name"), F.col("employee_code").alias("employee_code"), F.col("employee_exit_date").alias("employee_exit_date"), F.col("employee_joining_date").alias("employee_joining_date"), F.col("employee_resignation_date").alias("employee_resignation_date"), F.col("employee_role").alias("employee_role"), F.col("employee_status").alias("employee_status"), F.col("direct_manager_employee_id").alias("direct_manager_employee_id"), F.col("emp_branch_code").alias("emp_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("logical_unit_name").alias("logical_unit_name"), F.col("sub_channel_id").alias("sub_channel_id"), F.col("employee_type").alias("employee_type"), F.col("entity_id").alias("entity_id"), F.col("insert_dt").alias("insert_dt"), F.col("emp_h_level").alias("emp_h_level"), F.col("update_dt").alias("update_dt"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("current_department").alias("current_department")), _t, 'INSERT', keys=['employee_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_invalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('Employee_Id', 'Employee_Id', True), ('Date_Of_Joining', 'Date_Of_Joining', False), ('Date_Of_Exit', 'Date_Of_Exit', False)], groups=[('rejection_id', 'rejection_id'), ('rejection_reason', 'rejection_reason'), ('source_field', 'source_field')]).select(['root', 'rejection_reason', 'rejection_id', 'source_field'])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_3 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row5 = write_json_field(df_mandatory_rejected1, 'root', root_tag='rootTag', remove_root=True, elements=[('Employee_Id', 'Employee_Id', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_4
    _m = df_row5.alias('row5')
    df_out3 = _m.select(
    F.col("row5.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row5.source_field").alias('source_field'),
    F.col("row5.root").alias('rejected_record'),
    F.col("row5.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_7 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out3.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_INSERTED')) > 0):  # RunIf tJava_5 -> tDBInput_7
        sj_tDBInput_7()

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row17 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row17 = talend_schema(df_row17, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        if (context.incrementalload == True):
            context.rejected_count = (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') + globalMap.get('tDBOutput_11_NB_LINE_INSERTED'))
        else:
            context.rejected_count = (globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_7 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_1_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_2_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_9 -> tDBInput_2

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3
    sj_tJava_4()  # SUBJOB_OK tJava_11 -> tJava_4

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (employee_master_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MAX(`insert_date_time`) AS last_load_date2
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.employee_master_stg
WHERE
  NOT `Employment_Status` IN ('Pending')
"""), ['last_load_date2'])
    df_row8 = talend_schema(df_row8, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
        output_row = {}
        context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date_emp_master', 'last_load_date_ado_master', 'last_load_date_cont_master']))

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_8 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_3 -> tDBRow_1

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_13 -> tDBInput_4
    sj_tJava_1()  # SUBJOB_OK tJava_13 -> tJava_1

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.source_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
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
    sj_tJava_9()  # COMPONENT_OK tJavaRow_5 -> tJava_9

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tDBInput_5()  # COMPONENT_OK tJava_14 -> tDBInput_5
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_14 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_24_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_9_NB_LINE_UPDATED')

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_16 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row31 = by_position(read_sql(f"""
SELECT DISTINCT
  `employee_code`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.ods_target_table_name}`
"""), ['employee_code'])
    df_row31 = talend_schema(df_row31, [('employee_code', 'String')])
    # --- tPostgresqlInput tDBInput_5 (employee_master_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  `Employee_Id`,
  `Full_Name`,
  `Employment_Status`,
  `Current_Designation`,
  `Current_Department`,
  `Department_Code`,
  `Grade`,
  `Current_Office_Area`,
  `Direct_Manager_Employee_Id`,
  `Office_Location_Code`,
  `Base_Location_Code`,
  `Date_Of_Joining`,
  `Date_Of_Exit`,
  `Official_Email_Id`
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.employee_master_stg
WHERE
  NOT `Employment_Status` IN ('Pending') AND `insert_date_time` > '{context.last_load_date}'
"""), ['Employee_Id', 'Full_Name', 'Employment_Status', 'Current_Designation', 'Current_Department', 'Department_Code', 'Grade', 'Current_Office_Area', 'Direct_Manager_Employee_Id', 'Office_Location_Code', 'Base_Location_Code', 'Date_Of_Joining', 'Date_Of_Exit', 'Official_Email_Id'])
    df_row9 = talend_schema(df_row9, [('Employee_Id', 'String'), ('Full_Name', 'String'), ('Employment_Status', 'String'), ('Current_Designation', 'String'), ('Current_Department', 'String'), ('Department_Code', 'String'), ('Grade', 'String'), ('Current_Office_Area', 'String'), ('Direct_Manager_Employee_Id', 'String'), ('Office_Location_Code', 'String'), ('Base_Location_Code', 'String'), ('Date_Of_Joining', 'Date'), ('Date_Of_Exit', 'Date'), ('Official_Email_Id', 'String')])
    globalMap["tDBInput_5_NB_LINE"] = df_row9.count()
    # --- tMap tMap_5 (segregating_input)
    _m = df_row9.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row9')
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row9.Base_Location_Code")), F.lit(None)).otherwise(F.when((INDEX(F.col("row9.Base_Location_Code"), '-') == F.lit((-1))), TRIM(F.col("row9.Base_Location_Code"))).otherwise(LEFT(F.col("row9.Base_Location_Code"), INDEX(F.col("row9.Base_Location_Code"), '-')))))
    _m = _m.withColumn("__var_emp_code_flg", F.when(ISNULL(F.col("row9.Employee_Id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_name_flg", F.when(ISNULL(F.col("row9.Full_Name")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doj_flg", F.when(ISNULL(F.col("row9.Date_Of_Joining")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_emp_status_flg", F.when(ISNULL(F.col("row9.Employment_Status")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_role_flg", F.when(ISNULL(F.col("row9.Current_Designation")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_direct_mang_flg", F.when(F.lit(False), F.lit(True)).otherwise(F.when(ISNULL(F.col("row9.Direct_Manager_Employee_Id")), F.lit(False)).otherwise(F.lit(True))))
    _m = _m.withColumn("__var_branch_cd_flg", F.when(ISNULL(F.col("row9.Office_Location_Code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doj_date_flg", isDate(F.coalesce(F.date_format(F.col("row9.Date_Of_Joining"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_exit_date_flg", F.when(ISNULL(F.col("row9.Date_Of_Exit")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row9.Date_Of_Exit"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_emp_code_msg", F.when((F.col("__var_emp_code_flg") == F.lit(False)), F.lit('Employee_Id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_name_msg", F.when((F.col("__var_name_flg") == F.lit(False)), F.lit('Full_Name')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_doj_msg", F.when((F.col("__var_doj_flg") == F.lit(False)), F.lit('Date_Of_Joining')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_emp_status_msg", F.when((F.col("__var_emp_status_flg") == F.lit(False)), F.lit('Employment_Status')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_role_msg", F.when((F.col("__var_role_flg") == F.lit(False)), F.lit('Current_Designation')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_direct_mang_msg", F.when((F.col("__var_direct_mang_flg") == F.lit(False)), F.lit('Direct_Manager_Employee_Id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_branch_cd_msg", F.when((F.col("__var_branch_cd_flg") == F.lit(False)), F.lit('Office_Location_Code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_doj_date_msg", F.when((F.col("__var_doj_date_flg") == F.lit(False)), F.lit('Date_Of_Joining')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_exit_date_msg", F.when((F.col("__var_exit_date_flg") == F.lit(False)), F.lit('Date_of_Exit')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((((((F.col("__var_emp_code_flg") == F.lit(True)) & (F.col("__var_name_flg") == F.lit(True))) & (F.col("__var_doj_flg") == F.lit(True))) & (F.col("__var_branch_cd_flg") == F.lit(True))) & (F.col("__var_direct_mang_flg") == F.lit(True))) & (F.col("__var_emp_status_flg") == F.lit(True))) & (F.col("__var_role_flg") == F.lit(True))) & (F.col("__var_doj_date_flg") == F.lit(True))) & (F.col("__var_exit_date_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doj_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doj_date_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_exit_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_exit_date_msg"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_emp_code_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_emp_code_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_doj_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doj_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_branch_cd_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_branch_cd_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_direct_mang_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_direct_mang_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_emp_status_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_emp_status_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_role_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_role_msg"), F.lit(' is null')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doj_date_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_doj_date_msg")), F.when((F.col("__var_exit_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_exit_date_msg")))), F.when((F.col("__var_emp_code_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_emp_code_msg")))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_name_msg")))), F.when((F.col("__var_doj_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_doj_msg")))), F.when((F.col("__var_branch_cd_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_branch_cd_msg")))), F.when((F.col("__var_direct_mang_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_direct_mang_msg")))), F.when((F.col("__var_emp_status_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_emp_status_msg")))), F.when((F.col("__var_role_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_role_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_out10 = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row9.Full_Name").alias('employe_name'),
    F.col("row9.Employee_Id").alias('employee_code'),
    F.col("row9.Date_Of_Exit").alias('employee_exit_date'),
    F.col("row9.Date_Of_Joining").alias('employee_joining_date'),
    F.lit(None).alias('employee_resignation_date'),
    F.col("row9.Current_Designation").alias('employee_role'),
    F.col("row9.Employment_Status").alias('employee_status'),
    F.col("row9.Direct_Manager_Employee_Id").alias('direct_manager_employee_id'),
    F.col("row9.Office_Location_Code").alias('emp_branch_code'),
    F.col("row9.Current_Office_Area").alias('i_branch_name'),
    F.col("__var_var1").alias('logical_unit_code'),
    F.lit(None).alias('logical_unit_name'),
    F.col("row9.Department_Code").alias('sub_channel_id'),
    F.lit('Permanent').alias('employee_type'),
    F.lit(None).alias('entity_id'),
    getCurrentDate().alias('insert_dt'),
    F.col("row9.Grade").alias('emp_h_level'),
    getCurrentDate().alias('update_dt'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row9.Current_Department").alias('Current_Department'),
    F.col("row9.Official_Email_Id").alias('Official_Email_Id')
)
    df_copyOfmandatory_rejected1 = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("row9.Employee_Id").alias('Employee_Id'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_copyOfinvalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row9.Employee_Id").alias('Employee_Id'),
    F.col("row9.Date_Of_Joining").alias('Date_Of_Joining'),
    F.col("row9.Date_Of_Exit").alias('Date_Of_Exit'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("__var_source_field").alias('source_field')
)
    # --- tWriteJSONField tWriteJSONField_3
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row13 = write_json_field(df_copyOfinvalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('Employee_Id', 'Employee_Id', True), ('Date_Of_Joining', 'Date_Of_Joining', False), ('Date_Of_Exit', 'Date_Of_Exit', False)], groups=[('rejection_id', 'rejection_id'), ('rejection_reason', 'rejection_reason'), ('source_field', 'source_field')]).select(['root', 'rejection_reason', 'rejection_id', 'source_field'])
    # --- tMap tMap_6
    _m = df_row13.alias('row13')
    df_copyOfout2 = _m.select(
    F.col("row13.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row13.source_field").alias('source_field'),
    F.col("row13.root").alias('rejected_record'),
    F.col("row13.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row14 = write_json_field(df_copyOfmandatory_rejected1, 'root', root_tag='rootTag', remove_root=True, elements=[('Employee_Id', 'Employee_Id', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_7
    _m = df_row14.alias('row14')
    df_copyOfout3 = _m.select(
    F.col("row14.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row14.source_field").alias('source_field'),
    F.col("row14.root").alias('rejected_record'),
    F.col("row14.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout3.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tMap tMap_20
    _m = df_out10.alias('out10')
    _lk = df_row31.alias('row31')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out10.employee_code")).eqNullSafe(F.col("row31.employee_code")), 'left')
    df_update_ = _m.filter(F.col("row31.employee_code").isNotNull()).select(
    F.col("out10.employe_name").alias('employe_name'),
    F.col("out10.employee_code").alias('employee_code'),
    F.col("out10.employee_exit_date").alias('employee_exit_date'),
    F.col("out10.employee_joining_date").alias('employee_joining_date'),
    F.col("out10.employee_resignation_date").alias('employee_resignation_date'),
    F.col("out10.employee_role").alias('employee_role'),
    F.col("out10.employee_status").alias('employee_status'),
    F.col("out10.direct_manager_employee_id").alias('direct_manager_employee_id'),
    F.col("out10.emp_branch_code").alias('emp_branch_code'),
    F.col("out10.i_branch_name").alias('i_branch_name'),
    F.col("out10.logical_unit_code").alias('logical_unit_code'),
    F.col("out10.logical_unit_name").alias('logical_unit_name'),
    F.col("out10.sub_channel_id").alias('sub_channel_id'),
    F.col("out10.employee_type").alias('employee_type'),
    F.col("out10.entity_id").alias('entity_id'),
    F.col("out10.emp_h_level").alias('emp_h_level'),
    F.col("out10.update_dt").alias('update_dt'),
    F.col("out10.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("out10.Current_Department").alias('current_department'),
    F.col("out10.Official_Email_Id").alias('email_id')
)
    df_insert_ = _m.filter(ISNULL(F.col("row31.employee_code"))).select(
    F.col("out10.employe_name").alias('employe_name'),
    F.col("out10.employee_code").alias('employee_code'),
    F.col("out10.employee_exit_date").alias('employee_exit_date'),
    F.col("out10.employee_joining_date").alias('employee_joining_date'),
    F.col("out10.employee_resignation_date").alias('employee_resignation_date'),
    F.col("out10.employee_role").alias('employee_role'),
    F.col("out10.employee_status").alias('employee_status'),
    F.col("out10.direct_manager_employee_id").alias('direct_manager_employee_id'),
    F.col("out10.emp_branch_code").alias('emp_branch_code'),
    F.col("out10.i_branch_name").alias('i_branch_name'),
    F.col("out10.logical_unit_code").alias('logical_unit_code'),
    F.col("out10.logical_unit_name").alias('logical_unit_name'),
    F.col("out10.sub_channel_id").alias('sub_channel_id'),
    F.col("out10.employee_type").alias('employee_type'),
    F.col("out10.entity_id").alias('entity_id'),
    F.col("out10.insert_dt").alias('insert_dt'),
    F.col("out10.emp_h_level").alias('emp_h_level'),
    F.col("out10.update_dt").alias('update_dt'),
    F.col("out10.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("out10.Current_Department").alias('current_department'),
    F.col("out10.Official_Email_Id").alias('email_id')
)
    # --- tPostgresqlOutput tDBOutput_24 (employee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name}"
    _res = write_delta(df_insert_.select(F.col("employe_name").alias("employe_name"), F.col("employee_code").alias("employee_code"), F.col("employee_exit_date").alias("employee_exit_date"), F.col("employee_joining_date").alias("employee_joining_date"), F.col("employee_resignation_date").alias("employee_resignation_date"), F.col("employee_role").alias("employee_role"), F.col("employee_status").alias("employee_status"), F.col("direct_manager_employee_id").alias("direct_manager_employee_id"), F.col("emp_branch_code").alias("emp_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("logical_unit_name").alias("logical_unit_name"), F.col("sub_channel_id").alias("sub_channel_id"), F.col("employee_type").alias("employee_type"), F.col("entity_id").alias("entity_id"), F.col("insert_dt").alias("insert_dt"), F.col("emp_h_level").alias("emp_h_level"), F.col("update_dt").alias("update_dt"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("current_department").alias("current_department"), F.col("email_id").alias("email_id")), _t, 'UPDATE_OR_INSERT', keys=['employee_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_24_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_9 (employee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name}"
    _res = write_delta(df_update_.select(F.col("employe_name").alias("employe_name"), F.col("employee_code").alias("employee_code"), F.col("employee_exit_date").alias("employee_exit_date"), F.col("employee_joining_date").alias("employee_joining_date"), F.col("employee_resignation_date").alias("employee_resignation_date"), F.col("employee_role").alias("employee_role"), F.col("employee_status").alias("employee_status"), F.col("direct_manager_employee_id").alias("direct_manager_employee_id"), F.col("emp_branch_code").alias("emp_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("logical_unit_name").alias("logical_unit_name"), F.col("sub_channel_id").alias("sub_channel_id"), F.col("employee_type").alias("employee_type"), F.col("entity_id").alias("entity_id"), F.col("emp_h_level").alias("emp_h_level"), F.col("update_dt").alias("update_dt"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("current_department").alias("current_department"), F.col("email_id").alias("email_id")), _t, 'UPDATE', keys=['employee_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row30 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row30 = talend_schema(df_row30, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row30.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row30 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        if (context.incrementalload == True):
            context.rejected_count = (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') + globalMap.get('tDBOutput_11_NB_LINE_INSERTED'))
        else:
            context.rejected_count = (globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_15 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_5_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), (globalMap.get('tDBOutput_24_NB_LINE_INSERTED') + globalMap.get('tDBOutput_9_NB_LINE_UPDATED'))), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_10_NB_LINE_INSERTED') + globalMap.get('tDBOutput_11_NB_LINE_INSERTED')) > 0):  # RunIf tJava_15 -> tDBInput_15
        sj_tDBInput_15()

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (employee_master_hist)
    run_sql(f"""
INSERT INTO `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master_hist (
  employe_name,
  employee_code,
  employee_exit_date,
  employee_joining_date,
  employee_resignation_date,
  employee_role,
  employee_status,
  direct_manager_employee_id,
  emp_branch_code,
  i_branch_name,
  logical_unit_code,
  logical_unit_name,
  sub_channel_id,
  employee_type,
  entity_id,
  insert_dt,
  emp_h_level,
  update_dt,
  last_updated_date_and_time,
  current_department
)
SELECT
  employe_name,
  employee_code,
  employee_exit_date,
  employee_joining_date,
  employee_resignation_date,
  employee_role,
  employee_status,
  direct_manager_employee_id,
  emp_branch_code,
  i_branch_name,
  logical_unit_code,
  logical_unit_name,
  sub_channel_id,
  employee_type,
  entity_id,
  insert_dt,
  emp_h_level,
  update_dt,
  last_updated_date_and_time,
  current_department
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
WHERE
  last_updated_date_and_time > '{context.last_load_date}' AND employee_type = 'Permanent'
""")

def sj_tDBOutput_29():
    """Talend subjob starting at tDBOutput_29."""
    globalMap["__current_component"] = 'tDBOutput_29'
    # --- tPostgresqlOutput tDBOutput_29 (employee_master_hist)
    # tPostgresqlOutput tDBOutput_29 is deactivated in Talend
    pass

def sj_tDBInput_19():
    """Talend subjob starting at tDBInput_19."""
    globalMap["__current_component"] = 'tDBInput_19'
    # --- tPostgresqlInput tDBInput_19 (employee_master)
    # tPostgresqlInput tDBInput_19 is deactivated in Talend
    pass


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
