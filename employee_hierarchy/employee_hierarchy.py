# Databricks notebook source
# Translated from Talend job employee_hierarchy 1.0 (employee_hierarchy/process/employee_hierarchy_1.0.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'employee_hierarchy'
CONTEXT_TYPES = {'targetdbdatabase': 'String',
 'targetdbserver': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'enddateload': 'String',
 'dbservicename': 'String',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fromemail': 'String',
 'saltkey': 'String',
 'fullload': 'Boolean',
 'dayscount': 'Integer',
 'dbschema': 'String',
 'startdateload': 'String',
 'dbdatabase': 'String',
 'sourcedbserver': 'String',
 'toemail': 'String',
 'target_table_name': 'String',
 'load_from_date': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'last_load_date': 'String',
 'context_file_path': 'String',
 'source_system': 'String',
 'sourcedbmainschema': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'hist_table_name': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'property_filename': 'String',
 'run_flag': 'Integer',
 'pre_table_count': 'Integer',
 'target_table': 'String',
 'curr_bus_dt': 'Date',
 'temp_curr_dt': 'String',
 'prev_bus_dt': 'Date',
 'next_bus_dt': 'Date',
 'job_id': 'Integer',
 'job_run_id': 'String',
 'post_table_count': 'Integer',
 'update_count': 'Integer',
 'insert_count': 'Integer'}
CONTEXT_DEFAULTS = {'targetdbdatabase': 'postgres',
 'targetdbserver': '172.23.119.186',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdblogschema': 'log_db',
 'enddateload': '',
 'dbservicename': '',
 'starttime': None,
 'incrementalload': None,
 'fromemail': None,
 'saltkey': '',
 'fullload': None,
 'dayscount': None,
 'dbschema': '',
 'startdateload': '',
 'dbdatabase': '',
 'sourcedbserver': '172.23.119.185',
 'toemail': None,
 'target_table_name': 'employee_hierarchy',
 'load_from_date': '1/1/1900 0:00',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'last_load_date': '',
 'context_file_path': '"/home/nivanewbi/context_employee_hierarchy.csv"',
 'source_system': 'godseye',
 'sourcedbmainschema': 'godseye',
 'max_rejection_id': None,
 'rejection_reason': '',
 'rejected_count': None,
 'hist_table_name': 'employee_hierarchy_hist',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'property_filename': '',
 'run_flag': None,
 'pre_table_count': None,
 'target_table': '',
 'curr_bus_dt': None,
 'temp_curr_dt': '',
 'prev_bus_dt': None,
 'next_bus_dt': None,
 'job_id': None,
 'job_run_id': '',
 'post_table_count': None,
 'update_count': None,
 'insert_count': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.secretkey = get_secret(dbutils, 'secretkey', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_employee_m = by_position(read_sql(f"""
SELECT
  employee_code,
  emp_h_level,
  direct_manager_employee_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.source_table_name}`
"""), ['employee_code', 'emp_h_level', 'direct_manager_employee_id'])
    df_employee_m = talend_schema(df_employee_m, [('employee_code', 'String'), ('emp_h_level', 'String'), ('direct_manager_employee_id', 'String')])
    df_employee_m = java_trim(df_employee_m, ['employee_code', 'emp_h_level', 'direct_manager_employee_id'])  # Talend trims these on read
    globalMap["tDBInput_1_NB_LINE"] = df_employee_m.count()
    # --- tPostgresqlInput tDBInput_17 (ado_master_stg)
    df_row20 = by_position(read_sql(f"""
SELECT
  a.e_code,
  a.`ManagerID` AS ado_level_1,
  b.`ManagerID` AS ado_level_2
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ado_master_stg AS a
LEFT JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ado_master_stg AS b
  ON b.e_code = a.`ManagerID`
"""), ['e_code', 'ado_level_1', 'ado_level_2'])
    df_row20 = talend_schema(df_row20, [('e_code', 'String'), ('ado_level_1', 'String'), ('ado_level_2', 'String')])
    df_row20 = java_trim(df_row20, ['e_code', 'ado_level_1', 'ado_level_2'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_2 (branch_ra)
    # schema godseye resolved at translation time from context.sourcedbmainschema
    df_branch_ra = by_position(read_sql(f"""
SELECT
  `RM_Code`,
  `CRM_Code`,
  `RSM_Code`,
  `ZH_Code`,
  `NH_Code`
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.branch_ra
"""), ['RM_Code', 'CRM_Code', 'RSM_Code', 'ZH_Code', 'NH_Code'])
    df_branch_ra = talend_schema(df_branch_ra, [('RM_Code', 'String'), ('CRM_Code', 'String'), ('RSM_Code', 'String'), ('ZH_Code', 'String'), ('NH_Code', 'String')])
    df_branch_ra = java_trim(df_branch_ra, ['RM_Code', 'CRM_Code', 'RSM_Code', 'ZH_Code', 'NH_Code'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_5 (lg_ra)
    # schema godseye resolved at translation time from context.sourcedbmainschema
    df_lg_ra = by_position(read_sql(f"""
SELECT
  `Emp_Code`,
  `CH_Code`,
  `CRM_Code`,
  `RSM_Code`,
  `ZH_Code`,
  `NH_Code`
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.lg_ra
"""), ['Emp_Code', 'CH_Code', 'CRM_Code', 'RSM_Code', 'ZH_Code', 'NH_Code'])
    df_lg_ra = talend_schema(df_lg_ra, [('Emp_Code', 'String'), ('CH_Code', 'String'), ('CRM_Code', 'String'), ('RSM_Code', 'String'), ('ZH_Code', 'String'), ('NH_Code', 'String')])
    df_lg_ra = java_trim(df_lg_ra, ['Emp_Code', 'CH_Code', 'CRM_Code', 'RSM_Code', 'ZH_Code', 'NH_Code'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_6 (emp_hierarchy)
    df_emphierarchy = by_position(read_sql(f"""
SELECT
  l1.employee_code AS employee_code,
  l2.employee_code AS l1,
  l3.employee_code AS l2,
  l4.employee_code AS l3,
  l5.employee_code AS l4,
  l6.employee_code AS l5
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l1
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l2
  ON TRIM(REPLACE(l1.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l2.employee_code, CHR(  160), ''))
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l3
  ON TRIM(REPLACE(l2.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l3.employee_code, CHR(  160), ''))
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l4
  ON TRIM(REPLACE(l3.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l4.employee_code, CHR(  160), ''))
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l5
  ON TRIM(REPLACE(l4.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l5.employee_code, CHR(  160), ''))
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l6
  ON TRIM(REPLACE(l5.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l6.employee_code, CHR(  160), ''))
"""), ['employee_code', 'l1', 'l2', 'l3', 'l4', 'l5'])
    df_emphierarchy = talend_schema(df_emphierarchy, [('employee_code', 'String'), ('l1', 'String'), ('l2', 'String'), ('l3', 'String'), ('l4', 'String'), ('l5', 'String')])
    df_emphierarchy = java_trim(df_emphierarchy, ['employee_code', 'l1', 'l2', 'l3', 'l4', 'l5'])  # Talend trims these on read
    # --- tMap tMap_2 (segregating_input)
    _m = df_employee_m.withColumn("__flow_order", F.monotonically_increasing_id()).alias('employee_m')
    _lk = df_branch_ra.alias('branch_ra')
    _lk = dedupe_lookup(_lk, ['RM_Code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("employee_m.employee_code")).eqNullSafe(F.col("branch_ra.RM_Code")), 'left')
    _lk = df_lg_ra.alias('lg_ra')
    _lk = dedupe_lookup(_lk, ['Emp_Code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("employee_m.employee_code")).eqNullSafe(F.col("lg_ra.Emp_Code")), 'left')
    _lk = df_emphierarchy.alias('emphierarchy')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("employee_m.employee_code")).eqNullSafe(F.col("emphierarchy.employee_code")), 'left')
    _lk = df_row20.alias('row20')
    _lk = dedupe_lookup(_lk, ['e_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("employee_m.employee_code")).eqNullSafe(F.col("row20.e_code")), 'left')
    _m = _m.withColumn("__var_code_flg", F.when(ISNULL(F.col("employee_m.employee_code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_code_msg", F.when((F.col("__var_code_flg") == F.lit(False)), F.lit('employee_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((F.col("__var_code_flg") == F.lit(True)), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.col("__var_code_msg"), F.lit(' is null')))
    _m = _m.withColumn("__var_source_field", F.col("__var_code_msg"))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_out1 = _m.filter(F.col("__var_identifier")).select(
    F.col("employee_m.employee_code").alias('employee_code'),
    F.col("employee_m.emp_h_level").alias('emp_h_level'),
    F.when((~ISNULL(F.col("branch_ra.CRM_Code"))), F.col("branch_ra.CRM_Code")).otherwise(F.when((~ISNULL(F.col("lg_ra.CH_Code"))), F.col("lg_ra.CH_Code")).otherwise(F.col("employee_m.direct_manager_employee_id"))).alias('employee_supervisor_code'),
    F.when((~ISNULL(F.col("branch_ra.RSM_Code"))), F.col("branch_ra.RSM_Code")).otherwise(F.when((~ISNULL(F.col("lg_ra.CRM_Code"))), F.col("lg_ra.CRM_Code")).otherwise(F.col("emphierarchy.l1"))).alias('h_level_1'),
    F.when((~ISNULL(F.col("branch_ra.ZH_Code"))), F.col("branch_ra.ZH_Code")).otherwise(F.when((~ISNULL(F.col("lg_ra.RSM_Code"))), F.col("lg_ra.RSM_Code")).otherwise(F.col("emphierarchy.l2"))).alias('h_level_2'),
    F.when((~ISNULL(F.col("branch_ra.NH_Code"))), F.col("branch_ra.NH_Code")).otherwise(F.when((~ISNULL(F.col("lg_ra.ZH_Code"))), F.col("lg_ra.ZH_Code")).otherwise(F.col("emphierarchy.l3"))).alias('h_level_3'),
    F.when((~ISNULL(F.col("lg_ra.NH_Code"))), F.col("lg_ra.NH_Code")).otherwise(F.col("emphierarchy.l4")).alias('h_level_4'),
    F.col("emphierarchy.l5").alias('h_level_5'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('deletion_status'),
    F.col("row20.ado_level_1").alias('ado_level_1'),
    F.col("row20.ado_level_2").alias('ado_level_2')
)
    df_out3 = _m.filter((~F.col("__var_identifier"))).select(
    F.col("employee_m.employee_code").alias('employee_code'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tPostgresqlOutput tDBOutput_3 (employee_hierarchy)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("employee_code").alias("employee_code"), F.col("emp_h_level").alias("emp_h_level"), F.col("employee_supervisor_code").alias("employee_supervisor_code"), F.col("h_level_1").alias("h_level_1"), F.col("h_level_2").alias("h_level_2"), F.col("h_level_3").alias("h_level_3"), F.col("h_level_4").alias("h_level_4"), F.col("h_level_5").alias("h_level_5"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("ado_level_1").alias("ado_level_1"), F.col("ado_level_2").alias("ado_level_2")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row12 = write_json_field(df_out3, 'root', root_tag='rootTag', remove_root=True, elements=[('employee_code', 'employee_code', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_4
    _m = df_row12.alias('row12')
    df_out4 = _m.select(
    F.col("row12.rejection_id").alias('rejection_id'),
    F.lit('employee_master').alias('source_table'),
    F.col("row12.source_field").alias('source_field'),
    F.col("row12.root").alias('rejected_record'),
    F.col("row12.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out4.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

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
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_6_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_6_NB_LINE_INSERTED'] = int('0')
    context.source_table_name = 'employee_master'
    context.target_table_name = 'employee_hierarchy'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_1 -> tJava_3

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

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_3 -> tDBInput_3
    sj_tJava_13()  # SUBJOB_OK tJava_3 -> tJava_13

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row3 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.source_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row3 = talend_schema(df_row3, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row3.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row3 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_5()  # COMPONENT_OK tJavaRow_1 -> tJava_5

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_4 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    print(jstr(jconcat('Incremental Flag: ', context.incrementalload)))
    print(jstr(jconcat('last_load_date: ', context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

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
    sj_tDBInput_1()  # COMPONENT_OK tJava_7 -> tDBInput_1
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_8 -> tDBInput_7
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_11_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_2_NB_LINE_UPDATED')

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
    df_row4 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row4.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_10 -> tDBInput_4
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (employee_h)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(update_dt) AS last_load_date
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12
    # SUBJOB_OK -> tDBRow_1 is deactivated

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    print(jstr(jconcat('Finished Job : ', jobName)))
    if (not context.incrementalload):  # RunIf tJava_12 -> tJava_14
        sj_tJava_14()
    if context.incrementalload:  # RunIf tJava_12 -> tJava_15
        sj_tJava_15()

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_10 (emp_hierarchy)
    df_row9 = by_position(read_sql(f"""
SELECT
  l1.employee_code AS employee_code,
  l2.employee_code AS l1,
  l3.employee_code AS l2,
  l4.employee_code AS l3,
  l5.employee_code AS l4,
  l6.employee_code AS l5
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l1
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l2
  ON TRIM(REPLACE(l1.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l2.employee_code, CHR(  160), ''))
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l3
  ON TRIM(REPLACE(l2.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l3.employee_code, CHR(  160), ''))
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l4
  ON TRIM(REPLACE(l3.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l4.employee_code, CHR(  160), ''))
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l5
  ON TRIM(REPLACE(l4.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l5.employee_code, CHR(  160), ''))
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master AS l6
  ON TRIM(REPLACE(l5.direct_manager_employee_id, CHR(  160), '')) = TRIM(REPLACE(l6.employee_code, CHR(  160), ''))
"""), ['employee_code', 'l1', 'l2', 'l3', 'l4', 'l5'])
    df_row9 = talend_schema(df_row9, [('employee_code', 'String'), ('l1', 'String'), ('l2', 'String'), ('l3', 'String'), ('l4', 'String'), ('l5', 'String')])
    df_row9 = java_trim(df_row9, ['employee_code', 'l1', 'l2', 'l3', 'l4', 'l5'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_12 (ado_master_stg)
    df_row18 = by_position(read_sql(f"""
SELECT
  a.e_code,
  a.`ManagerID` AS ado_level_1,
  b.`ManagerID` AS ado_level_2
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ado_master_stg AS a
LEFT JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ado_master_stg AS b
  ON b.e_code = a.`ManagerID`
"""), ['e_code', 'ado_level_1', 'ado_level_2'])
    df_row18 = talend_schema(df_row18, [('e_code', 'String'), ('ado_level_1', 'String'), ('ado_level_2', 'String')])
    df_row18 = java_trim(df_row18, ['e_code', 'ado_level_1', 'ado_level_2'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_15 (employee_hierarchy)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row15 = by_position(read_sql(f"""
SELECT
  `employee_code`,
  `emp_h_level`,
  `employee_supervisor_code`,
  `h_level_1`,
  `h_level_2`,
  `h_level_3`,
  `h_level_4`,
  `h_level_5`,
  `last_updated_date_and_time`,
  `deletion_status`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_hierarchy
"""), ['employee_code', 'emp_h_level', 'employee_supervisor_code', 'h_level_1', 'h_level_2', 'h_level_3', 'h_level_4', 'h_level_5', 'last_updated_date_and_time', 'deletion_status'])
    df_row15 = talend_schema(df_row15, [('employee_code', 'String'), ('emp_h_level', 'String'), ('employee_supervisor_code', 'String'), ('h_level_1', 'String'), ('h_level_2', 'String'), ('h_level_3', 'String'), ('h_level_4', 'String'), ('h_level_5', 'String'), ('last_updated_date_and_time', 'Date'), ('deletion_status', 'String')])
    # --- tPostgresqlInput tDBInput_7 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row2 = by_position(read_sql(f"""
SELECT
  employee_code,
  emp_h_level,
  direct_manager_employee_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.source_table_name}`
WHERE
  `update_dt` > '{context.last_load_date}'
"""), ['employee_code', 'emp_h_level', 'direct_manager_employee_id'])
    df_row2 = talend_schema(df_row2, [('employee_code', 'String'), ('emp_h_level', 'String'), ('direct_manager_employee_id', 'String')])
    df_row2 = java_trim(df_row2, ['employee_code', 'emp_h_level', 'direct_manager_employee_id'])  # Talend trims these on read
    globalMap["tDBInput_7_NB_LINE"] = df_row2.count()
    # --- tPostgresqlInput tDBInput_8 (branch_ra)
    # schema godseye resolved at translation time from context.sourcedbmainschema
    df_row6 = by_position(read_sql(f"""
SELECT
  `RM_Code`,
  `CRM_Code`,
  `RSM_Code`,
  `ZH_Code`,
  `NH_Code`
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.branch_ra /* limit 100 */
"""), ['RM_Code', 'CRM_Code', 'RSM_Code', 'ZH_Code', 'NH_Code'])
    df_row6 = talend_schema(df_row6, [('RM_Code', 'String'), ('CRM_Code', 'String'), ('RSM_Code', 'String'), ('ZH_Code', 'String'), ('NH_Code', 'String')])
    df_row6 = java_trim(df_row6, ['RM_Code', 'CRM_Code', 'RSM_Code', 'ZH_Code', 'NH_Code'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_9 (lg_ra)
    # schema godseye resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  `Emp_Code`,
  `CH_Code`,
  `CRM_Code`,
  `RSM_Code`,
  `ZH_Code`,
  `NH_Code`
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.lg_ra /* limit 100 */
"""), ['Emp_Code', 'CH_Code', 'CRM_Code', 'RSM_Code', 'ZH_Code', 'NH_Code'])
    df_row8 = talend_schema(df_row8, [('Emp_Code', 'String'), ('CH_Code', 'String'), ('CRM_Code', 'String'), ('RSM_Code', 'String'), ('ZH_Code', 'String'), ('NH_Code', 'String')])
    df_row8 = java_trim(df_row8, ['Emp_Code', 'CH_Code', 'CRM_Code', 'RSM_Code', 'ZH_Code', 'NH_Code'])  # Talend trims these on read
    # --- tMap tMap_1 (segregating_input)
    _m = df_row2.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row2')
    _lk = df_row6.alias('row6')
    _lk = dedupe_lookup(_lk, ['RM_Code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.employee_code")).eqNullSafe(F.col("row6.RM_Code")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['Emp_Code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.employee_code")).eqNullSafe(F.col("row8.Emp_Code")), 'left')
    _lk = df_row9.alias('row9')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.employee_code")).eqNullSafe(F.col("row9.employee_code")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['e_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.employee_code")).eqNullSafe(F.col("row18.e_code")), 'left')
    _m = _m.withColumn("__var_code_flg", F.when(ISNULL(F.col("row2.employee_code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_code_msg", F.when((F.col("__var_code_flg") == F.lit(False)), F.lit('employee_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((F.col("__var_code_flg") == F.lit(True)), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.col("__var_code_msg"), F.lit(' is null')))
    _m = _m.withColumn("__var_source_field", F.col("__var_code_msg"))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_out2 = _m.filter(F.col("__var_identifier")).select(
    F.col("row2.employee_code").alias('employee_code'),
    F.col("row2.emp_h_level").alias('emp_h_level'),
    F.when((~ISNULL(F.col("row2.direct_manager_employee_id"))), F.col("row2.direct_manager_employee_id")).otherwise(F.when((~ISNULL(F.col("row6.CRM_Code"))), F.col("row6.CRM_Code")).otherwise(F.col("row8.CH_Code"))).alias('employee_supervisor_code'),
    F.when((~ISNULL(F.col("row9.l1"))), F.col("row9.l1")).otherwise(F.when((~ISNULL(F.col("row6.RSM_Code"))), F.col("row6.RSM_Code")).otherwise(F.col("row8.CRM_Code"))).alias('h_level_1'),
    F.when((~ISNULL(F.col("row9.l2"))), F.col("row9.l2")).otherwise(F.when((~ISNULL(F.col("row6.ZH_Code"))), F.col("row6.ZH_Code")).otherwise(F.col("row8.RSM_Code"))).alias('h_level_2'),
    F.when((~ISNULL(F.col("row9.l3"))), F.col("row9.l3")).otherwise(F.when((~ISNULL(F.col("row6.NH_Code"))), F.col("row6.NH_Code")).otherwise(F.col("row8.ZH_Code"))).alias('h_level_3'),
    F.when((~ISNULL(F.col("row9.l4"))), F.col("row9.l4")).otherwise(F.col("row8.NH_Code")).alias('h_level_4'),
    F.col("row9.l5").alias('h_level_5'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('deletion_status'),
    F.col("row18.ado_level_1").alias('ado_level_1'),
    F.col("row18.ado_level_2").alias('ado_level_2')
)
    df_out6 = _m.filter((~F.col("__var_identifier"))).select(
    F.col("row2.employee_code").alias('employee_code'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tWriteJSONField tWriteJSONField_3 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row14 = write_json_field(df_out6, 'root', root_tag='rootTag', remove_root=True, elements=[('employee_code', 'employee_code', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_5
    _m = df_row14.alias('row14')
    df_out7 = _m.select(
    F.col("row14.rejection_id").alias('rejection_id'),
    F.lit('employee_master').alias('source_table'),
    F.col("row14.source_field").alias('source_field'),
    F.col("row14.root").alias('rejected_record'),
    F.col("row14.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.rejected_records"
    _res = write_delta(df_out7.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tMap tMap_6
    _m = df_out2.alias('out2')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out2.employee_code")).eqNullSafe(F.col("row15.employee_code")), 'left')
    df_update_ = _m.filter(F.col("row15.employee_code").isNotNull()).select(
    F.col("out2.employee_code").alias('employee_code'),
    F.col("out2.emp_h_level").alias('emp_h_level'),
    F.col("out2.employee_supervisor_code").alias('employee_supervisor_code'),
    F.col("out2.h_level_1").alias('h_level_1'),
    F.col("out2.h_level_2").alias('h_level_2'),
    F.col("out2.h_level_3").alias('h_level_3'),
    F.col("out2.h_level_4").alias('h_level_4'),
    F.col("out2.h_level_5").alias('h_level_5'),
    F.col("out2.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("out2.deletion_status").alias('deletion_status'),
    F.col("out2.ado_level_1").alias('ado_level_1'),
    F.col("out2.ado_level_2").alias('ado_level_2')
)
    df_insert_ = _m.filter(F.col("row15.employee_code").isNull()).select(
    F.col("out2.employee_code").alias('employee_code'),
    F.col("out2.emp_h_level").alias('emp_h_level'),
    F.col("out2.employee_supervisor_code").alias('employee_supervisor_code'),
    F.col("out2.h_level_1").alias('h_level_1'),
    F.col("out2.h_level_2").alias('h_level_2'),
    F.col("out2.h_level_3").alias('h_level_3'),
    F.col("out2.h_level_4").alias('h_level_4'),
    F.col("out2.h_level_5").alias('h_level_5'),
    F.col("out2.creation_date_and_time").alias('creation_date_and_time'),
    F.col("out2.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("out2.deletion_status").alias('deletion_status'),
    F.col("out2.ado_level_1").alias('ado_level_1'),
    F.col("out2.ado_level_2").alias('ado_level_2')
)
    df_out11 = _m.filter(F.col("row15.employee_code").isNotNull()).select(
    F.col("row15.employee_code").alias('employee_code'),
    F.col("row15.emp_h_level").alias('emp_h_level'),
    F.col("row15.employee_supervisor_code").alias('employee_supervisor_code'),
    F.col("row15.h_level_1").alias('h_level_1'),
    F.col("row15.h_level_2").alias('h_level_2'),
    F.col("row15.h_level_3").alias('h_level_3'),
    F.col("row15.h_level_4").alias('h_level_4'),
    F.col("row15.h_level_5").alias('h_level_5'),
    F.col("row15.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("row15.deletion_status").alias('deletion_status'),
    getCurrentDate().alias('hist_load_date'),
    F.col("out2.ado_level_1").alias('ado_level_1'),
    F.col("out2.ado_level_2").alias('ado_level_2')
)
    # --- tPostgresqlOutput tDBOutput_11 (employee_hierarchy)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_insert_.select(F.col("employee_code").alias("employee_code"), F.col("emp_h_level").alias("emp_h_level"), F.col("employee_supervisor_code").alias("employee_supervisor_code"), F.col("h_level_1").alias("h_level_1"), F.col("h_level_2").alias("h_level_2"), F.col("h_level_3").alias("h_level_3"), F.col("h_level_4").alias("h_level_4"), F.col("h_level_5").alias("h_level_5"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("ado_level_1").alias("ado_level_1"), F.col("ado_level_2").alias("ado_level_2")), _t, 'INSERT', keys=['employee_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_12 (hist_table)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.hist_table_name}"
    _res = write_delta(df_out11.select(F.col("employee_code").alias("employee_code"), F.col("emp_h_level").alias("emp_h_level"), F.col("employee_supervisor_code").alias("employee_supervisor_code"), F.col("h_level_1").alias("h_level_1"), F.col("h_level_2").alias("h_level_2"), F.col("h_level_3").alias("h_level_3"), F.col("h_level_4").alias("h_level_4"), F.col("h_level_5").alias("h_level_5"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("hist_load_date").alias("hist_load_date"), F.col("ado_level_1").alias("ado_level_1"), F.col("ado_level_2").alias("ado_level_2")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_2 (employee_hierarchy)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_update_.select(F.col("employee_code").alias("employee_code"), F.col("emp_h_level").alias("emp_h_level"), F.col("employee_supervisor_code").alias("employee_supervisor_code"), F.col("h_level_1").alias("h_level_1"), F.col("h_level_2").alias("h_level_2"), F.col("h_level_3").alias("h_level_3"), F.col("h_level_4").alias("h_level_4"), F.col("h_level_5").alias("h_level_5"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("ado_level_1").alias("ado_level_1"), F.col("ado_level_2").alias("ado_level_2")), _t, 'UPDATE', keys=['employee_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row1 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_3
    _m = df_row1.alias('row1')
    df_out10 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.pid").alias('pid'),
    F.col("row1.root_pid").alias('root_pid'),
    F.col("row1.father_pid").alias('father_pid'),
    F.col("row1.project").alias('project'),
    F.col("row1.job").alias('job'),
    F.col("row1.context").alias('context'),
    F.col("row1.priority").alias('priority'),
    F.col("row1.type").alias('type'),
    F.col("row1.origin").alias('origin'),
    F.col("row1.message").alias('message'),
    F.col("row1.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.job").alias('job_name'),
    F.col("row1.message").alias('message'),
    F.col("row1.root_pid").alias('root_pid')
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
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tJavaRow tJavaRow_3
    row1 = single_row(df_row1)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row1['message']
        job_name = row1['job']
        error_time = row1['moment']
        root_pid = row1['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row11 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row11.collect():  # Talend sends one mail per incoming row
        row11 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    # --- tPostgresqlClose tDBClose_1 (postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (postgres_ods)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11 (log_db)
    df_row13 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
    df_row13 = talend_schema(df_row13, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_4 (max_rejection_id)
    _rows_out = []
    for _r in df_row13.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row13 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_11()  # COMPONENT_OK tJava_13 -> tDBInput_11
    sj_tJava_6()  # SUBJOB_OK tJava_13 -> tJava_6

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_9_NB_LINE_INSERTED') > 0):  # RunIf tJava_14 -> tDBInput_13
        sj_tDBInput_13()

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') > 0):  # RunIf tJava_15 -> tDBInput_14
        sj_tDBInput_14()

def sj_tDBInput_13():
    """Talend subjob starting at tDBInput_13."""
    globalMap["__current_component"] = 'tDBInput_13'
    # --- tPostgresqlInput tDBInput_13 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row16 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row16 = talend_schema(df_row16, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row16.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row16 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_9_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_13 -> tSendMail_5

def sj_tDBInput_14():
    """Talend subjob starting at tDBInput_14."""
    globalMap["__current_component"] = 'tDBInput_14'
    # --- tPostgresqlInput tDBInput_14 (log_db)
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
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row17 = talend_schema(df_row17, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_7
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_6()  # SUBJOB_OK tDBInput_14 -> tSendMail_6

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_1_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_3_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tSendMail_6():
    """Talend subjob starting at tSendMail_6."""
    globalMap["__current_component"] = 'tSendMail_6'
    # --- tSendMail tSendMail_6
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_7_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_2_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (audit_Script)
    # tPostgresqlRow tDBRow_1 is deactivated in Talend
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
