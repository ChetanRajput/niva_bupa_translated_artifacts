# Databricks notebook source
# Translated from Talend job external_emp_hierarchy_ods 0.2 (external_employee_hierarchy/process/external_emp_hierarchy_ods_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'external_emp_hierarchy_ods'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'ods_target_table_name': 'String',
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
 'max_control_number': 'Integer',
 'file_name1': 'String',
 'file_name2': 'String',
 'stg_target_table_name1': 'String',
 'stg_target_table_name2': 'String',
 'flg': 'Integer',
 'ods_target_table_name_hist': 'String',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1/1/1900 0:00',
 'source_system': 'Excel',
 'source_table_name': None,
 'table_name': None,
 'ods_target_table_name': 'external_employee_hierarchy',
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
 'sourcedbmainschema': 'File_Staging',
 'sourcedbmainschema2': 'UNO',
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
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'file_path': '/home/nivanewbi',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'max_control_number': None,
 'file_name1': 'Axis Assets Branch Mapping Aug 2024.xlsx',
 'file_name2': 'Mapping Format 2.xlsx',
 'stg_target_table_name1': 'axis_assets_branch_mapping_stg',
 'stg_target_table_name2': 'mapping_format_stg',
 'flg': None,
 'ods_target_table_name_hist': None,
 'config_file_path': '"/home/nivanewbi/context_external_emp_hierachy_preprod.csv"'}  # non-secret values from the Talend context file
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
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'external_emp_hierarchy_staging'
    context.ods_target_table_name_hist = 'external_employee_hierarchy_hist'
    sj_tDBConnection_3()  # COMPONENT_OK tJava_10 -> tDBConnection_3
    sj_tDBInput_5()  # SUBJOB_OK tJava_10 -> tDBInput_5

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
    sj_tDBClose_2()  # COMPONENT_OK tPostjob_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (file_staging)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_2 -> tDBClose_4

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (log_db)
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
    sj_tJava_7()  # SUBJOB_OK tJava_1 -> tJava_7

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status_prod"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tJava_3()  # COMPONENT_OK tJava_2 -> tJava_3
    sj_tJava_4()  # SUBJOB_OK tJava_2 -> tJava_4

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_3 -> tDBInput_6
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_3 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = (globalMap.get('tDBOutput_2_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_INSERTED'))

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
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), None, TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status_prod"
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
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.error_logs"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status_prod"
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
    df_Main1 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_1
    for _r in df_Main1.collect():  # Talend sends one mail per incoming row
        Main1 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (axis_assets_branch_mapping_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row11 = by_position(read_sql(f"""
SELECT DISTINCT
  `LG_Code__Emp_Code__Bank_Employee`,
  `FOS_Name`,
  `Supervisor_Level_1_Employee_ID`,
  `Supervisor_Level_2_Employee_ID`,
  `Supervisor_Level_3_Employee_ID`,
  `Supervisor_Level_4_Employee_ID`
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.stg_target_table_name1}`
WHERE
  control_number IN (
    SELECT
      MAX(control_number)
    FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.stg_target_table_name1}`
  )
  AND `LG_Code__Emp_Code__Bank_Employee` IS NOT NULL
  AND LENGTH(`LG_Code__Emp_Code__Bank_Employee`) > 1
"""), ['LG_Code__Emp_Code__Bank_Employee', 'FOS_Name', 'Supervisor_Level_1_Employee_ID', 'Supervisor_Level_2_Employee_ID', 'Supervisor_Level_3_Employee_ID', 'Supervisor_Level_4_Employee_ID'])
    df_row11 = talend_schema(df_row11, [('LG_Code__Emp_Code__Bank_Employee', 'String'), ('FOS_Name', 'String'), ('Supervisor_Level_1_Employee_ID', 'String'), ('Supervisor_Level_2_Employee_ID', 'String'), ('Supervisor_Level_3_Employee_ID', 'String'), ('Supervisor_Level_4_Employee_ID', 'String')])
    globalMap["tDBInput_1_NB_LINE"] = df_row11.count()
    # --- tMap tMap_3
    _m = df_row11.alias('row11')
    df_out1 = _m.select(
    F.col("row11.LG_Code__Emp_Code__Bank_Employee").alias('partner_fls'),
    F.lit(None).alias('partner_fls_name'),
    F.lit(None).alias('e_emp_h_level_1'),
    F.lit(None).alias('e_emp_h_level_2'),
    F.lit(None).alias('e_emp_h_level_3'),
    F.lit(None).alias('e_emp_h_level_4'),
    F.lit(None).alias('e_emp_h_level_5'),
    F.col("row11.FOS_Name").alias('emp_h_level_1'),
    F.col("row11.Supervisor_Level_1_Employee_ID").alias('emp_h_level_2'),
    F.col("row11.Supervisor_Level_2_Employee_ID").alias('emp_h_level_3'),
    F.col("row11.Supervisor_Level_3_Employee_ID").alias('emp_h_level_4'),
    F.col("row11.Supervisor_Level_4_Employee_ID").alias('emp_h_level_5'),
    F.lit('Axis Assets').alias('bank_name')
)
    # --- tPostgresqlOutput tDBOutput_2 (external_employee_hierarchy)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("partner_fls").alias("partner_fls"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("e_emp_h_level_1").alias("e_emp_h_level_1"), F.col("e_emp_h_level_2").alias("e_emp_h_level_2"), F.col("e_emp_h_level_3").alias("e_emp_h_level_3"), F.col("e_emp_h_level_4").alias("e_emp_h_level_4"), F.col("e_emp_h_level_5").alias("e_emp_h_level_5"), F.col("emp_h_level_1").alias("emp_h_level_1"), F.col("emp_h_level_2").alias("emp_h_level_2"), F.col("emp_h_level_3").alias("emp_h_level_3"), F.col("emp_h_level_4").alias("emp_h_level_4"), F.col("emp_h_level_5").alias("emp_h_level_5"), F.col("bank_name").alias("bank_name")), _t, 'INSERT', keys=['partner_fls', 'bank_name'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    sj_tDBInput_2()  # SUBJOB_OK tDBInput_1 -> tDBInput_2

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

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (mapping_format_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  `Bank_Name`,
  `Month`,
  `BDRCode_LGCODE`,
  `SMCODE_MentorCode`,
  `LOCATION_HUB`,
  `STATE`,
  `RM_Code`,
  `Rm_Name`,
  `Sup_1_CRM_Code`,
  `Sup_1_CRM_Name`,
  `Sup_2_RSM_Code`,
  `Sup_3_ZSM_Code`
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.stg_target_table_name2}`
WHERE
  control_number IN (
    SELECT
      MAX(control_number)
    FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.stg_target_table_name2}`
  )
"""), ['Bank_Name', 'Month', 'BDRCode_LGCODE', 'SMCODE_MentorCode', 'LOCATION_HUB', 'STATE', 'RM_Code', 'Rm_Name', 'Sup_1_CRM_Code', 'Sup_1_CRM_Name', 'Sup_2_RSM_Code', 'Sup_3_ZSM_Code'])
    df_row1 = talend_schema(df_row1, [('Bank_Name', 'String'), ('Month', 'Date'), ('BDRCode_LGCODE', 'String'), ('SMCODE_MentorCode', 'String'), ('LOCATION_HUB', 'String'), ('STATE', 'String'), ('RM_Code', 'String'), ('Rm_Name', 'String'), ('Sup_1_CRM_Code', 'String'), ('Sup_1_CRM_Name', 'String'), ('Sup_2_RSM_Code', 'String'), ('Sup_3_ZSM_Code', 'String')])
    globalMap["tDBInput_2_NB_LINE"] = df_row1.count()
    # --- tMap tMap_4 (filter_out_null_values)
    _m = df_row1.alias('row1')
    _m = _m.withColumn("__var_flag1", F.when(ISNULL(F.col("row1.BDRCode_LGCODE")), F.lit(True)).otherwise(F.when((LEN(F.col("row1.BDRCode_LGCODE")) < F.lit(1)), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_flag2", F.when(ISNULL(F.col("row1.SMCODE_MentorCode")), F.lit(True)).otherwise(F.when((LEN(F.col("row1.SMCODE_MentorCode")) < F.lit(1)), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_identifier", (F.col("__var_flag1") & F.col("__var_flag2")))
    _m = _m.withColumn("__var_p_key", F.when(ISNULL(F.col("row1.BDRCode_LGCODE")), UPCASE(F.col("row1.SMCODE_MentorCode"))).otherwise(F.when((LEN(F.col("row1.BDRCode_LGCODE")) < F.lit(1)), UPCASE(F.col("row1.SMCODE_MentorCode"))).otherwise(UPCASE(F.col("row1.BDRCode_LGCODE")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Ee59db9feb0"))
    df_copyOfout1_0 = _m.filter((~F.col("__var_identifier"))).select(
    F.col("row1.Bank_Name").alias('Bank_Name'),
    F.col("row1.Month").alias('Month'),
    F.col("row1.RM_Code").alias('RM_Code'),
    F.col("row1.Sup_1_CRM_Code").alias('Sup_1_CRM_Code'),
    F.col("row1.Sup_2_RSM_Code").alias('Sup_2_RSM_Code'),
    F.col("row1.Sup_3_ZSM_Code").alias('Sup_3_ZSM_Code'),
    F.col("__var_p_key").alias('p_key')
)
    df_mandatory_rejected = _m.filter(F.col("__var_identifier")).select(
    F.col("row1.RM_Code").alias('RM_Code'),
    F.col("row1.Rm_Name").alias('Rm_Name'),
    F.col("row1.Sup_1_CRM_Code").alias('Sup_1_CRM_Code'),
    F.col("row1.Sup_1_CRM_Name").alias('Sup_1_CRM_Name'),
    F.col("row1.Bank_Name").alias('Bank_Name'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row7 = write_json_field(df_mandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('RM_Code', 'RM_Code', True), ('Rm_Name', 'Rm_Name', False), ('Sup_1_CRM_Code', 'Sup_1_CRM_Code', False), ('Sup_1_CRM_Name', 'Sup_1_CRM_Name', False), ('Bank_Name', 'Bank_Name', False)], groups=[('rejection_id', 'rejection_id')]).select(['root', 'rejection_id'])
    # --- tMap tMap_5
    _m = df_row7.alias('row7')
    df_out3 = _m.select(
    F.col("row7.rejection_id").alias('rejection_id'),
    F.lit('Excel-Mapping Format').alias('source_table'),
    F.lit('BDRCode-LGCODE ; SMCODE_MentorCode').alias('source_field'),
    F.col("row7.root").alias('rejected_record'),
    F.lit(jconcat(jconcat('BDRCode-LGCODE is null', ' ; '), 'SMCODE_MentorCode is null')).alias('rejection_reason'),
    F.lit('external_emp_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_3 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.rejected_records"
    _res = write_delta(df_out3.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT', keys=['source_field', 'rejected_record'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tSortRow tSortRow_1 (sorting desc)
    df_row9 = df_copyOfout1_0.orderBy(F.col("p_key").asc(), F.col("Month").desc())
    # --- tMap tMap_6
    _m = df_row9.alias('row9')
    _m = _m.withColumn("__var_partition_by", F.col("row9.p_key"))
    _m = _m.withColumn("__var_rwn", F.when(F.col("__var_previous_partition_by").isNull(), F.lit(1)).otherwise(F.when(F.coalesce(F.col("__var_partition_by") == F.col("__var_previous_partition_by"), F.lit(False)), (F.col("__var_rwn") + F.lit(1))).otherwise(F.lit(1))))
    _m = _m.withColumn("__var_previous_partition_by", F.col("row9.p_key"))
    df_out4 = _m.filter((F.col("__var_rwn") == F.lit(1))).select(
    F.col("row9.p_key").alias('partner_fls'),
    F.lit(None).alias('partner_fls_name'),
    F.lit(None).alias('e_emp_h_level_1'),
    F.col("row9.Sup_2_RSM_Code").alias('e_emp_h_level_2'),
    F.col("row9.Sup_3_ZSM_Code").alias('e_emp_h_level_3'),
    F.lit(None).alias('e_emp_h_level_4'),
    F.lit(None).alias('e_emp_h_level_5'),
    F.col("row9.RM_Code").alias('emp_h_level_1'),
    F.col("row9.Sup_1_CRM_Code").alias('emp_h_level_2'),
    F.col("row9.Sup_3_ZSM_Code").alias('emp_h_level_3'),
    F.lit(None).alias('emp_h_level_4'),
    F.lit(None).alias('emp_h_level_5'),
    F.col("row9.Bank_Name").alias('bank_name')
)
    # --- tPostgresqlOutput tDBOutput_7 (external_employee_hierarchy)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name}"
    _res = write_delta(df_out4.select(F.col("partner_fls").alias("partner_fls"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("e_emp_h_level_1").alias("e_emp_h_level_1"), F.col("e_emp_h_level_2").alias("e_emp_h_level_2"), F.col("e_emp_h_level_3").alias("e_emp_h_level_3"), F.col("e_emp_h_level_4").alias("e_emp_h_level_4"), F.col("e_emp_h_level_5").alias("e_emp_h_level_5"), F.col("emp_h_level_1").alias("emp_h_level_1"), F.col("emp_h_level_2").alias("emp_h_level_2"), F.col("emp_h_level_3").alias("emp_h_level_3"), F.col("emp_h_level_4").alias("emp_h_level_4"), F.col("emp_h_level_5").alias("emp_h_level_5"), F.col("bank_name").alias("bank_name")), _t, 'INSERT', keys=['partner_fls', 'bank_name'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3
    sj_tJava_2()  # SUBJOB_OK tJava_7 -> tJava_2

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (log_db)
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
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
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_3_NB_LINE_INSERTED') > 0):  # RunIf tJava_9 -> tDBInput_4
        sj_tDBInput_4()

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (log_db)
    df_row13 = by_position(read_sql(f"""
SELECT
  ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '') AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row13 = talend_schema(df_row13, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row13.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row13 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_4 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), (globalMap.get('tDBInput_1_NB_LINE') + globalMap.get('tDBInput_2_NB_LINE'))), '</p>\r\n<p>Target Loaded Count: '), (globalMap.get('tDBOutput_2_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_INSERTED'))), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (ods)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_4 -> tDBClose_3

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5
    df_row2 = by_position(read_sql(f"""
SELECT
  COUNT(DISTINCT `job_name`) AS flg
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ods_data_load_status_prod
WHERE
  `job_name` = 'external_emp_hierarchy_stg'
  AND `status` = 'success'
  AND CAST(`startdate` AS DATE) = CAST(CURRENT_TIMESTAMP() AS DATE)
"""), ['flg'])
    df_row2 = talend_schema(df_row2, [('flg', 'Integer')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        context.flg = input_row['flg']
        _rows_out.append(tuple(output_row.get(c) for c in ['flg']))
    if (context.flg == 1):  # RunIf tJavaRow_4 -> tJava_1
        sj_tJava_1()

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row5 = by_position(read_sql(f"""
SELECT
  row19.cont_no AS `partner_fls`,
  row19.cont_no AS `partner_fls_name`,
  row19.cont_no AS `e_emp_h_level_1`,
  row19.cont_no AS `e_emp_h_level_2`,
  row19.cont_no AS `e_emp_h_level_3`,
  row19.cont_no AS `e_emp_h_level_4`,
  row19.cont_no AS `e_emp_h_level_5`,
  row19.cont_no AS `emp_h_level_1`,
  row19.cont_no AS `emp_h_level_2`,
  row19.cont_no AS `emp_h_level_3`,
  row19.cont_no AS `emp_h_level_4`,
  row19.cont_no AS `emp_h_level_5`,
  row19.cont_no AS `bank_name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.ods_target_table_name_hist
"""), ['partner_fls', 'partner_fls_name', 'e_emp_h_level_1', 'e_emp_h_level_2', 'e_emp_h_level_3', 'e_emp_h_level_4', 'e_emp_h_level_5', 'emp_h_level_1', 'emp_h_level_2', 'emp_h_level_3', 'emp_h_level_4', 'emp_h_level_5', 'bank_name'])
    df_row5 = talend_schema(df_row5, [('partner_fls', 'String'), ('partner_fls_name', 'String'), ('e_emp_h_level_1', 'String'), ('e_emp_h_level_2', 'String'), ('e_emp_h_level_3', 'String'), ('e_emp_h_level_4', 'String'), ('e_emp_h_level_5', 'String'), ('emp_h_level_1', 'String'), ('emp_h_level_2', 'String'), ('emp_h_level_3', 'String'), ('emp_h_level_4', 'String'), ('emp_h_level_5', 'String'), ('bank_name', 'String')])
    # --- tMap tMap_2
    _m = df_row5.alias('row5')
    df_output = _m.select(
    F.col("row5.partner_fls").alias('partner_fls'),
    F.col("row5.partner_fls_name").alias('partner_fls_name'),
    F.col("row5.e_emp_h_level_1").alias('e_emp_h_level_1'),
    F.col("row5.e_emp_h_level_2").alias('e_emp_h_level_2'),
    F.col("row5.e_emp_h_level_3").alias('e_emp_h_level_3'),
    F.col("row5.e_emp_h_level_4").alias('e_emp_h_level_4'),
    F.col("row5.e_emp_h_level_5").alias('e_emp_h_level_5'),
    F.col("row5.emp_h_level_1").alias('emp_h_level_1'),
    F.col("row5.emp_h_level_2").alias('emp_h_level_2'),
    F.col("row5.emp_h_level_3").alias('emp_h_level_3'),
    F.col("row5.emp_h_level_4").alias('emp_h_level_4'),
    F.col("row5.emp_h_level_5").alias('emp_h_level_5'),
    F.col("row5.bank_name").alias('bank_name'),
    getCurrentDate().alias('hist_load_date')
)
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name_hist}"
    _res = write_delta(df_output.select(F.col("partner_fls").alias("partner_fls"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("e_emp_h_level_1").alias("e_emp_h_level_1"), F.col("e_emp_h_level_2").alias("e_emp_h_level_2"), F.col("e_emp_h_level_3").alias("e_emp_h_level_3"), F.col("e_emp_h_level_4").alias("e_emp_h_level_4"), F.col("e_emp_h_level_5").alias("e_emp_h_level_5"), F.col("emp_h_level_1").alias("emp_h_level_1"), F.col("emp_h_level_2").alias("emp_h_level_2"), F.col("emp_h_level_3").alias("emp_h_level_3"), F.col("emp_h_level_4").alias("emp_h_level_4"), F.col("emp_h_level_5").alias("emp_h_level_5"), F.col("bank_name").alias("bank_name"), F.col("hist_load_date").alias("hist_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    sj_tDBInput_1()  # SUBJOB_OK tDBInput_6 -> tDBInput_1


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
