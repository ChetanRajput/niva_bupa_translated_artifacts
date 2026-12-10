# Databricks notebook source
# Translated from Talend job external_emp_hierarchy_stg 0.2 (external_employee_hierarchy/process/external_emp_hierarchy_stg_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'external_emp_hierarchy_stg'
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
 'max_control_number': 'Integer',
 'file_name1': 'String',
 'file_name2': 'String',
 'stg_target_table_name1': 'String',
 'stg_target_table_name2': 'String',
 'config_file_path': 'String'}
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
    sj_tDBConnection_3()  # COMPONENT_OK tJava_10 -> tDBConnection_3
    sj_tFileExist_1()  # SUBJOB_OK tJava_10 -> tFileExist_1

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
    sj_tDBInput_1()  # SUBJOB_OK tDBConnection_4 -> tDBInput_1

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
    # @@STUB:Jce68e799ef@@ java_block: unknown name org.apache.poi.openxml4j.util.ZipSecureFile
    raise NotImplementedError("Jce68e799ef: tJava tJava_3, see todo.json")
    sj_tFileInputExcel_1()  # COMPONENT_OK tJava_3 -> tFileInputExcel_1
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_3 -> tSetGlobalVar_1

def sj_tFileInputExcel_1():
    """Talend subjob starting at tFileInputExcel_1."""
    globalMap["__current_component"] = 'tFileInputExcel_1'
    # --- tFileInputExcel tFileInputExcel_1 (Axis_Assets_Branch_Mapping)
    # @@STUB:N0b08d0a5cd@@ non_delta_source: tFileInputExcel is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N0b08d0a5cd: tFileInputExcel tFileInputExcel_1, see todo.json")
    # --- tMap tMap_3
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    getCurrentDate().alias('insert_date_time'),
    parseDate('yyyy-MM-dd', formatDate('yyyy-MM-dd', getFirstDayOfMonth(getCurrentDate()))).alias('effective_date'),
    F.lit(context.max_control_number).alias('control_number'),
    F.col("row1.Branch_Code_SOL_ID").alias('Branch_Code_SOL_ID'),
    F.col("row1.LG_Code__Emp_Code__Bank_Employee").alias('LG_Code__Emp_Code__Bank_Employee'),
    F.col("row1.Channel_Bank__Segment_Name__Mandatory").alias('Channel_Bank__Segment_Name__Mandatory'),
    F.col("row1.Channel_Bank__Segment_Code__if_applicable").alias('Channel_Bank__Segment_Code__if_applicable'),
    F.col("row1.FOS_Employee_ID").alias('FOS_Employee_ID'),
    F.col("row1.FOS_Name").alias('FOS_Name'),
    F.col("row1.Supervisor_Level_1_Employee_ID").alias('Supervisor_Level_1_Employee_ID'),
    F.col("row1.Supervisor_Level_2_Employee_ID").alias('Supervisor_Level_2_Employee_ID'),
    F.col("row1.Supervisor_Level_3_Employee_ID").alias('Supervisor_Level_3_Employee_ID'),
    F.col("row1.Supervisor_Level_4_Employee_ID").alias('Supervisor_Level_4_Employee_ID'),
    F.col("row1.RAC_SMS").alias('RAC_SMS')
)
    # --- tPostgresqlOutput tDBOutput_2 (axis_assets_branch_mapping_stg)
    _t = f"nivabupa_{env}_staging_catalog.nivabupa_file_staging_staged.{context.stg_target_table_name1}"
    _res = write_delta(df_out1.select(F.col("insert_date_time").alias("insert_date_time"), F.col("effective_date").alias("effective_date"), F.col("control_number").alias("control_number"), F.col("Branch_Code_SOL_ID").alias("Branch_Code_SOL_ID"), F.col("LG_Code__Emp_Code__Bank_Employee").alias("LG_Code__Emp_Code__Bank_Employee"), F.col("Channel_Bank__Segment_Name__Mandatory").alias("Channel_Bank__Segment_Name__Mandatory"), F.col("Channel_Bank__Segment_Code__if_applicable").alias("Channel_Bank__Segment_Code__if_applicable"), F.col("FOS_Employee_ID").alias("FOS_Employee_ID"), F.col("FOS_Name").alias("FOS_Name"), F.col("Supervisor_Level_1_Employee_ID").alias("Supervisor_Level_1_Employee_ID"), F.col("Supervisor_Level_2_Employee_ID").alias("Supervisor_Level_2_Employee_ID"), F.col("Supervisor_Level_3_Employee_ID").alias("Supervisor_Level_3_Employee_ID"), F.col("Supervisor_Level_4_Employee_ID").alias("Supervisor_Level_4_Employee_ID"), F.col("RAC_SMS").alias("RAC_SMS")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    sj_tFileInputExcel_2()  # SUBJOB_OK tFileInputExcel_1 -> tFileInputExcel_2

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = (globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_2_NB_LINE_INSERTED'))

def sj_tFileInputExcel_2():
    """Talend subjob starting at tFileInputExcel_2."""
    globalMap["__current_component"] = 'tFileInputExcel_2'
    # --- tFileInputExcel tFileInputExcel_2 (Mapping Format)
    # @@STUB:Naf75885b78@@ non_delta_source: tFileInputExcel is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Naf75885b78: tFileInputExcel tFileInputExcel_2, see todo.json")
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    getCurrentDate().alias('insert_date_time'),
    parseDate('yyyy-MM-dd', formatDate('yyyy-MM-dd', getFirstDayOfMonth(getCurrentDate()))).alias('effective_date'),
    F.lit(context.max_control_number).alias('control_number'),
    F.col("row2.Bank_Name").alias('Bank_Name'),
    F.col("row2.Month").alias('Month'),
    F.col("row2.PRODUCT").alias('PRODUCT'),
    F.col("row2.BDRCode_LGCODE").alias('BDRCode_LGCODE'),
    F.col("row2.SMCODE_MentorCode").alias('SMCODE_MentorCode'),
    F.col("row2.LOCATION_HUB").alias('LOCATION_HUB'),
    F.col("row2.STATE").alias('STATE'),
    F.col("row2.RM_Code").alias('RM_Code'),
    F.col("row2.Rm_Name").alias('Rm_Name'),
    F.col("row2.Sup_1_CRM_Code").alias('Sup_1_CRM_Code'),
    F.col("row2.Sup_1_CRM_Name").alias('Sup_1_CRM_Name'),
    F.col("row2.Sup_2_RSM_Code").alias('Sup_2_RSM_Code'),
    F.col("row2.Sup_2_RSM_Name").alias('Sup_2_RSM_Name'),
    F.col("row2.Sup_3_ZSM_Code").alias('Sup_3_ZSM_Code'),
    F.col("row2.Sup_3_ZSM_Name").alias('Sup_3_ZSM_Name')
)
    # --- tPostgresqlOutput tDBOutput_3 (hdfc_mapping_format_stg)
    _t = f"nivabupa_{env}_staging_catalog.nivabupa_file_staging_staged.{context.stg_target_table_name2}"
    _res = write_delta(df_out2.select(F.col("insert_date_time").alias("insert_date_time"), F.col("effective_date").alias("effective_date"), F.col("control_number").alias("control_number"), F.col("Bank_Name").alias("Bank_Name"), F.col("Month").alias("Month"), F.col("PRODUCT").alias("PRODUCT"), F.col("BDRCode_LGCODE").alias("BDRCode_LGCODE"), F.col("SMCODE_MentorCode").alias("SMCODE_MentorCode"), F.col("LOCATION_HUB").alias("LOCATION_HUB"), F.col("STATE").alias("STATE"), F.col("RM_Code").alias("RM_Code"), F.col("Rm_Name").alias("Rm_Name"), F.col("Sup_1_CRM_Code").alias("Sup_1_CRM_Code"), F.col("Sup_1_CRM_Name").alias("Sup_1_CRM_Name"), F.col("Sup_2_RSM_Code").alias("Sup_2_RSM_Code"), F.col("Sup_2_RSM_Name").alias("Sup_2_RSM_Name"), F.col("Sup_3_ZSM_Code").alias("Sup_3_ZSM_Code"), F.col("Sup_3_ZSM_Name").alias("Sup_3_ZSM_Name")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_2
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    print(jstr(jconcat('Finished Job : ', jobName)))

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
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_1
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (postgres_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row5 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(control_number), 0) AS max_control_number
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.stg_target_table_name1}` /* select 0 max_control_number */
"""), ['max_control_number'])
    df_row5 = talend_schema(df_row5, [('max_control_number', 'Integer')])
    # --- tJavaRow tJavaRow_2 (max_control_number)
    _rows_out = []
    for _r in df_row5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row5 = _r.asDict()
        output_row = {}
        context.max_control_number = input_row['max_control_number']
        context.max_control_number = (context.max_control_number + 1)
        print(jstr(jconcat('max_control_number :', context.max_control_number)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_control_number']))

def sj_tFileExist_1():
    """Talend subjob starting at tFileExist_1."""
    globalMap["__current_component"] = 'tFileExist_1'
    # --- tFileExist tFileExist_1
    # @@STUB:N2a6882a23d@@ non_delta_source: tFileExist is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N2a6882a23d: tFileExist tFileExist_1, see todo.json")
    if globalMap.get('tFileExist_1_EXISTS'):  # RunIf tFileExist_1 -> tFileExist_2
        sj_tFileExist_2()
    # RUN_IF -> tSendMail_2 is deactivated

def sj_tFileExist_2():
    """Talend subjob starting at tFileExist_2."""
    globalMap["__current_component"] = 'tFileExist_2'
    # --- tFileExist tFileExist_2
    # @@STUB:N6ab4816da0@@ non_delta_source: tFileExist is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N6ab4816da0: tFileExist tFileExist_2, see todo.json")
    if globalMap.get('tFileExist_2_EXISTS'):  # RunIf tFileExist_2 -> tJava_1
        sj_tJava_1()

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    # tSendMail tSendMail_2 is deactivated in Talend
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
