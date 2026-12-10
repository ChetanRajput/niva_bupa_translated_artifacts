# Databricks notebook source
# Translated from Talend job internal_external_branchemployee_infinity_1_new 0.19 (internal_external_branchemployee_infinity_1_new/process/internal_external_branchemployee_infinity_1_new_0.19.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'internal_external_branchemployee_infinity_1_new'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_system2': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'last_load_date': 'String',
 'last_load_date2': 'String',
 'targetdbmainschema2': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'sourcedbmainschema3': 'String',
 'source_system3': 'String',
 'sourcedbmainschema4': 'String',
 'incremental_day_count': 'Integer',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'load_from_date': None,
 'source_system': 'INFINITY',
 'source_system2': 'PHOENIX',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'WDMS',
 'sourcedbmainschema2': 'OTC',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'internal_external_branchemployee_infinity',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'last_load_date': '2024-12-14 00:00:00',
 'last_load_date2': None,
 'targetdbmainschema2': 'cur_mdm_master',
 'config_file_path': '"/home/nivanewbi/context_internal_external_branch_employee_infinity.csv"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'sourcedbmainschema3': 'CTP',
 'source_system3': 'INFINITY',
 'sourcedbmainschema4': 'INFINITY',
 'incremental_day_count': '1',
 'incremental_end_datetime': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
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
    context.source_table_name = 'infinity_app_merged_tbl'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_5()  # SUBJOB_OK tJava_1 -> tJava_5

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
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_4

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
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
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_1 -> tDBClose_4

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

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (postgre_stg)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_4 -> tJava_4
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_4 -> tDBConnection_2

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_4 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_4 -> tDBClose_2

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_5 -> tDBInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
/* select max(last_load_date) as last_load_date from \"{context.targetdblogschema}\".\"{context.control_table}\" */
/* where \"job_name\" = '{jobName}' and \"status\" = 'success' */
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
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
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
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_1
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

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

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_8
        sj_tJava_8()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_12
        sj_tJava_12()
    sj_tJava_9()  # SUBJOB_OK tJava_7 -> tJava_9

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_8 -> tDBInput_2
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (infinity_app_merged_tbl)
    df_row1 = by_position(read_sql(f"""
SELECT
  *,
  CASE
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND (
      TRIM(UPPER(sourcing_sub_segment_name)) IN (
        'RETAIL AGRI',
        'GOLD LOAN',
        'TWO WHEELER',
        'AUTO LOAN',
        'RETAIL ASSET',
        'BUSINESS LOAN',
        'PERSONAL LOAN',
        'IFB',
        'EEG',
        'CREDIT CARDS',
        'VEHICLE LOAN',
        'CRB',
        'PAYMENTS & CARDS',
        'PL BL',
        'GL'
      )
      OR UPPER(hdfc_segment) LIKE '%LOAN%'
    )
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%TELE%'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%ME_IFB%'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%TELE BATA%'
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%BRANCH%'
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%CUST%'
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'AXISBANK'
    AND UPPER(TRIM(is_tele_sales_log)) = 'TRUE'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND (
      TRIM(UPPER(sourcing_sub_segment_name)) IN (
        'RETAIL AGRI',
        'GOLD LOAN',
        'TWO WHEELER',
        'AUTO LOAN',
        'RETAIL ASSET',
        'BUSINESS LOAN',
        'PERSONAL LOAN',
        'IFB',
        'EEG',
        'CREDIT CARDS',
        'VEHICLE LOAN',
        'CRB',
        'PAYMENTS & CARDS',
        'PL BL',
        'GL'
      )
      OR UPPER(hdfc_segment) LIKE '%LOAN%'
    )
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%TELE%'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%ME_IFB%'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%TELE BATA%'
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%BRANCH%'
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%CUST%'
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'BOB' AND infinity_wmscodesme IS NOT NULL
    THEN 'SME'
    WHEN UPPER(TRIM(partner_code)) = 'BOB' AND infinity_wmscodesms IS NOT NULL
    THEN 'SMS'
    WHEN UPPER(TRIM(partner_code)) = 'BOB'
    AND infinity_wmscodesme IS NULL
    AND infinity_wmscodesms IS NULL
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'IDBI'
    AND (
      source_type IS NULL OR NOT UPPER(source_type) IN ('DSA', 'DST')
    )
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'IDBI' AND source_type IS NOT NULL
    THEN source_type
    WHEN UPPER(TRIM(partner_code)) = 'BOB'
    AND UPPER(TRIM(sourcing_sub_segment_name)) = 'GOLD LOAN'
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'BOB'
    AND UPPER(TRIM(sourcing_sub_segment_name)) LIKE '%SME%'
    THEN 'SME'
    WHEN UPPER(TRIM(partner_code)) = 'IDBI'
    AND UPPER(TRIM(sourcing_sub_segment_name)) LIKE '%SALARY%'
    THEN 'Salary Segment'
    ELSE 'Branch Banking'
  END AS sourcing_segment_name,
  CASE
    WHEN UPPER(TRIM(source_application)) IN ('INFINITYCORPORATESALARY', 'INFINITYLMS')
    THEN UPPER(COALESCE(hdfclms_createdby, infinity_sp_code))
    ELSE UPPER(infinity_sp_code)
  END AS branch_code,
  CASE
    WHEN UPPER(TRIM(source_application)) IN ('INFINITYCORPORATESALARY', 'INFINITYLMS')
    THEN (
      CASE
        WHEN TRIM(bancaotclive_g_createduserrole) IN (
          'HDFC Tele VRM',
          'HDFC_CUST_GL',
          'HDFC_CUST_AL',
          'HDFC_CUST_BB',
          'HDFC_CUST_BBG',
          'HDFC_CUST_CC'
        )
        THEN UPPER(bancaotclive_assignedtouser)
        WHEN (
          TRIM(bancaotclive_g_createduserrole) IS NULL
          OR bancaotclive_assignedtouser IS NULL
          OR TRIM(bancaotclive_assignedtouser) = ''
          OR TRIM(bancaotclive_g_createduserrole) = ''
        )
        AND (
          hccl_subchannel IN (
            'HDFC Tele VRM',
            'HDFC_CUST_GL',
            'HDFC_CUST_AL',
            'HDFC_CUST_BB',
            'HDFC_CUST_BBG',
            'HDFC_CUST_CC'
          )
          OR hccl2_subchannel IN (
            'HDFC Tele VRM',
            'HDFC_CUST_GL',
            'HDFC_CUST_AL',
            'HDFC_CUST_BB',
            'HDFC_CUST_BBG',
            'HDFC_CUST_CC'
          )
        )
        THEN UPPER(COALESCE(hdfclms_bankverifierid, hdfclms2_bankverifierid))
        WHEN (
          TRIM(bancaotclive_g_createduserrole) IS NULL
          OR bancaotclive_assignedtouser IS NULL
          OR hdfclms_bankverifierid IS NULL
          OR TRIM(hdfclms_bankverifierid) = ''
        )
        OR TRIM(bancaotclive_g_createduserrole) = ''
        AND (
          NOT hccl_subchannel IN (
            'HDFC Tele VRM',
            'HDFC_CUST_GL',
            'HDFC_CUST_AL',
            'HDFC_CUST_BB',
            'HDFC_CUST_BBG',
            'HDFC_CUST_CC'
          )
          OR NOT hccl2_subchannel IN (
            'HDFC Tele VRM',
            'HDFC_CUST_GL',
            'HDFC_CUST_AL',
            'HDFC_CUST_BB',
            'HDFC_CUST_BBG',
            'HDFC_CUST_CC'
          )
        )
        THEN UPPER(COALESCE(hccl_tsebdrcode, hccl2_tsebdrcode))
        WHEN (
          TRIM(bancaotclive_g_createduserrole) IS NULL
          OR hccl_tsebdrcode IS NULL
          OR TRIM(hccl_tsebdrcode) = ''
          OR TRIM(bancaotclive_g_createduserrole) = ''
        )
        AND (
          hccl_subchannel IS NULL
          OR hdfclms_bankverifierid IS NULL
          OR hccl_tsebdrcode IS NULL
        )
        THEN UPPER(employeecode)
        ELSE COALESCE(UPPER(infinity_lg_code), employeecode) /* --removed infinity_Partner_FLS---- */
      END
    )
    ELSE COALESCE(UPPER(infinity_lg_code), employeecode) /* --removed infinity_Partner_FLS---- */
  END AS assigned_user_or_partner
FROM (
  SELECT
    *,
    CASE
      WHEN UPPER(TRIM(partner_code)) IN ('CORPORATESALARY', 'LMS')
      AND `sourcing_sub_segment_name_inner` IS NOT NULL
      THEN `sourcing_sub_segment_name_inner`
      WHEN UPPER(TRIM(partner_code)) IN ('CORPORATESALARY', 'LMS')
      AND (
        `sourcing_sub_segment_name_inner` IS NULL
        OR TRIM(`sourcing_sub_segment_name_inner`) = ''
      )
      AND TRIM(UPPER(bancaotclive_g_createduserrole)) IN ('HDFC_CUST_AL', 'HDFC_CUST_BB', 'HDFC_CUST_BBG')
      THEN 'HDFC_CUST_GL'
      ELSE COALESCE(`bancaotclive_g_createduserrole`, 'NA')
    END AS `sourcing_sub_segment_name`
  FROM (
    SELECT
      'NA' AS application_form_id,
      iamt.application_identifier,
      COALESCE(iamt.application_id, 'NA') AS application_id,
      COALESCE(iamt.application_number, 'NA') AS application_no,
      iamt.create_datetime_src AS application_logged_date,
      CASE
        WHEN iamt.COInumber IS NULL OR TRIM(iamt.COInumber) = ''
        THEN 'NA'
        ELSE iamt.COInumber
      END AS certificate_number,
      iamt.is_renewal_signup AS infinity_is_renewal_signup,
      iamt.lg_code AS infinity_lg_code,
      iamt.lg_name AS infinity_lg_name,
      iamt.lc_code AS infinity_lc_code,
      iamt.sp_code AS infinity_sp_code,
      iamt.sp_name AS infinity_sp_name,
      iamt.rmcode AS infinity_rm_code,
      iamt.rm_name AS infinity_rm_name,
      iamt.dsacode AS infinity_dsacode,
      iamt.dstcode AS infinity_dstcode,
      iamt.dsaname AS infinity_dsaname,
      iamt.dstname AS infinity_dstname,
      iamt.sourcing_remarksms AS infinity_sourcingremarksms,
      iamt.wmscodesme AS infinity_wmscodesme,
      iamt.wmscodesms AS infinity_wmscodesms,
      wms_code AS infinity_wmscode,
      iamt.source_type AS infinity_sourcetype,
      iamt.ipot_date AS infinity_ipot_date,
      iamt.Ipot_number AS infinity_ipot_number,
      iamt.department_name AS infinity_departmentname,
      iamt.subdepartment_name AS infinity_subdepartmentname,
      iamt.rm_department AS infinity_rmdepartment,
      iamt.partner_fls AS infinity_Partner_FLS,
      CASE WHEN RIGHT(iamt.master_policy_number, 2) = '00' THEN 'New' ELSE 'Renewal' END AS business_type,
      iamt.partner_id,
      COALESCE(
        CAST(iamt.e_branch_code AS STRING),
        CAST(iamt.alpha AS STRING),
        CAST(ctp.`Branch_Code` AS STRING)
      ) AS e_branch_code,
      CASE
        WHEN TRIM(REGEXP_REPLACE(iamt.`e_branch_code`, '\\\\D', '')) = ''
        THEN NULL
        WHEN LENGTH(REGEXP_REPLACE(iamt.`e_branch_code`, '\\\\D', '')) > 8
        THEN NULL
        ELSE CAST(CAST(REGEXP_REPLACE(iamt.`e_branch_code`, '\\\\D', '') AS INT) AS STRING)
      END AS `bank_numeric_code`,
      iamt.partner_fls,
      iamt.create_datetime_src,
      iamt.upd_datetime_src,
      iamt.replicationdatetime,
      CONCAT('Infinity', COALESCE(COALESCE(iamt.partner_code, 'NA'), '')) AS source_application,
      BCCP.`Channel` AS bancaotc_channel,
      HCCP.`CreatedBy` AS hdfclms_createdby,
      BCCP.`AssignedToUser` AS bancaotclive_assignedtouser,
      CASE
        WHEN TRIM(BCCP.`G_CreatedUserRole`) = ''
        THEN NULL
        ELSE BCCP.`G_CreatedUserRole`
      END AS bancaotclive_g_createduserrole,
      BCCP.`G_SourcingType` AS bancaotclive_g_sourcingtype,
      CASE WHEN TRIM(HCCL.`BankVerifierID`) = '' THEN NULL ELSE HCCL.`BankVerifierID` END AS hdfclms_bankverifierid,
      CASE
        WHEN TRIM(HCCL2.`BankVerifierID`) = ''
        THEN NULL
        ELSE HCCL2.`BankVerifierID`
      END AS hdfclms2_bankverifierid,
      BCRD.`Referrer_Id` AS bancaotc_referrer_id,
      BCRD.`Referrer_IdLG` AS bancaotclive_referrer_idlg,
      BCRD.`Referrer_IdRM` AS bancaotclive_referrer_idrm,
      iamt.`partner_code`,
      iamt.`alpha`, /* ----------new column alpha-- */
      iamt.`lgalpha`,
      iamt.`is_tele_sales_log`,
      CASE WHEN TRIM(HCCL.`SubChannel`) = '' THEN NULL ELSE HCCL.`SubChannel` END AS hccl_subchannel,
      CASE WHEN TRIM(HCCL.`TSEBDRCode`) = '' THEN NULL ELSE HCCL.`TSEBDRCode` END AS hccl_tsebdrcode,
      CASE WHEN TRIM(HCCL2.`SubChannel`) = '' THEN NULL ELSE HCCL2.`SubChannel` END AS hccl2_subchannel,
      CASE WHEN TRIM(HCCL2.`TSEBDRCode`) = '' THEN NULL ELSE HCCL2.`TSEBDRCode` END AS hccl2_tsebdrcode,
      ctp.`Employee_Code` AS employeecode,
      iamt.`dsadstcode` AS infinity_dsadstcode,
      CASE WHEN TRIM(iamt.`source_type`) <> '' THEN NULL ELSE TRIM(iamt.`source_type`) END AS `source_type`,
      CASE
        WHEN iamt.subdepartment_name IS NOT NULL
        THEN TRIM(iamt.subdepartment_name)
        WHEN iamt.subdepartment_name IS NULL
        THEN TRIM(iamt.department_name)
      END AS hdfc_segment,
      CASE
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND iamt.subdepartment_name IS NOT NULL
        THEN iamt.subdepartment_name
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND iamt.subdepartment_name IS NULL
        AND TRIM(UPPER(iamt.rm_department)) LIKE '%GOLD'
        THEN 'HDFC_CUST_GL'
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND iamt.subdepartment_name IS NULL
        AND TRIM(UPPER(iamt.rm_department)) NOT LIKE '%GOLD'
        THEN iamt.rm_department
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND TRIM(UPPER(HCCL.`SubChannel`)) IN ('HDFC_CUST_AL', 'HDFC_CUST_BB', 'HDFC_CUST_BBG')
        THEN 'HDFC_CUST_GL'
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND NOT TRIM(UPPER(HCCL.`SubChannel`)) IN ('HDFC_CUST_AL', 'HDFC_CUST_BB', 'HDFC_CUST_BBG')
        THEN HCCL.`SubChannel`
        ELSE NULL
      END AS `sourcing_sub_segment_name_inner`,
      iamt.branch_code AS branch_code1,
      iamt.branch_name,
      iamt.mbhibranchid,
      iamt.parentapplicationnumber,
      iamt.dsadstname,
      iamt.thanosjourneyid
    FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl AS iamt
    LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS BCCP
      ON TRIM(iamt.COInumber) = TRIM(BCCP.`PolicyNumber`)
    LEFT JOIN (
      SELECT
        `Referrer_IdLG`,
        `Referrer_Id`,
        `Referrer_IdRM`,
        `ClientCode`,
        ROW_NUMBER() OVER (PARTITION BY `ClientCode` ORDER BY `Id` DESC NULLS FIRST) AS `RWN`
      FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Referrer_Detail
    ) AS BCRD
      ON BCCP.`ClientCode` = BCRD.`ClientCode` AND BCRD.`RWN` = 1
    LEFT JOIN (
      SELECT
        `ApplicationNumber`,
        `PolicyNumber`,
        `CreatedBy`,
        ROW_NUMBER() OVER (PARTITION BY `PolicyNumber` ORDER BY `CreatedDate` DESC NULLS FIRST) AS rwn
      FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Policy
    ) AS HCCP
      ON TRIM(iamt.COInumber) = TRIM(HCCP.`PolicyNumber`) AND HCCP.`rwn` = 1
    LEFT JOIN (
      SELECT
        `TSEBDRCode`,
        `SubChannel`,
        `Channel`,
        `BankVerifierID`,
        `MaxAppNo`,
        ROW_NUMBER() OVER (PARTITION BY `MaxAppNo` ORDER BY `CreatedDate` DESC NULLS FIRST) AS `RWN`
      FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Lead
    ) AS HCCL
      ON HCCP.`ApplicationNumber` = HCCL.`MaxAppNo` AND HCCL.`RWN` = 1
    /* --- new join */
    LEFT JOIN (
      SELECT
        `TSEBDRCode`,
        `SubChannel`,
        `Channel`,
        `BankVerifierID`,
        `MaxAppNo1`,
        ROW_NUMBER() OVER (PARTITION BY `MaxAppNo1` ORDER BY `CreatedDate` DESC NULLS FIRST) AS `RWN`
      FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Lead
    ) AS HCCL2
      ON HCCP.`ApplicationNumber` = HCCL2.`MaxAppNo1` AND HCCL2.`RWN` = 1
    LEFT JOIN (
      SELECT
        `Application_No`,
        `Policy_Number`,
        `Employee_Code`,
        `Branch_Code`,
        ROW_NUMBER() OVER (
          PARTITION BY CASE WHEN `Application_No` = '0' THEN `Policy_Number` ELSE `Application_No` END
          ORDER BY `CreatedOn` DESC NULLS FIRST
        ) AS ct
      FROM `nivabupa_{env}_ctp_catalog`.nivabupa_ctp_raw.CTP_Records
    ) AS ctp
      ON CAST(COALESCE(REGEXP_REPLACE(iamt.application_number, '[^0-9]', ''), 'NA') AS STRING) = CAST((
        CASE
          WHEN ctp.`Application_No` = '0'
          THEN ctp.`Policy_Number`
          ELSE ctp.`Application_No`
        END
      ) AS STRING)
      AND ctp.ct = 1
    WHERE
      CAST(iamt.create_datetime_src AS DATE) >= '2020-04-01'
      AND iamt.application_number IS NOT NULL
  ) AS ab
) AS pq
"""), ['application_form_id', 'application_identifier', 'application_id', 'application_no', 'application_logged_date', 'certificate_number', 'infinity_is_renewal_signup', 'infinity_lg_code', 'infinity_lg_name', 'infinity_lc_code', 'infinity_sp_code', 'infinity_sp_name', 'infinity_rm_code', 'infinity_rm_name', 'infinity_dsacode', 'infinity_dstcode', 'infinity_dsaname', 'infinity_dstname', 'infinity_sourcingremarksms', 'infinity_wmscodesme', 'infinity_wmscodesms', 'infinity_wmscode', 'infinity_sourcetype', 'infinity_ipot_date', 'infinity_ipot_number', 'infinity_departmentname', 'infinity_subdepartmentname', 'infinity_rmdepartment', 'infinity_partner_fls', 'business_type', 'partner_id', 'e_branch_code', 'bank_numeric_code', 'partner_fls', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'source_application', 'bancaotc_channel', 'hdfclms_createdby', 'bancaotclive_assignedtouser', 'bancaotclive_g_createduserrole', 'bancaotclive_g_sourcingtype', 'hdfclms_bankverifierid', 'hdfclms2_bankverifierid', 'bancaotc_referrer_id', 'bancaotclive_referrer_idlg', 'bancaotclive_referrer_idrm', 'partner_code', 'alpha', 'lgalpha', 'is_tele_sales_log', 'hccl_subchannel', 'hccl_tsebdrcode', 'hccl2_subchannel', 'hccl2_tsebdrcode', 'employeecode', 'infinity_dsadstcode', 'source_type', 'hdfc_segment', 'sourcing_sub_segment_name_inner', 'branch_code1', 'branch_name', 'mbhibranchid', 'parentapplicationnumber', 'dsadstname', 'thanosjourneyid', 'sourcing_sub_segment_name', 'sourcing_segment_name', 'branch_code', 'assigned_user_or_partner'])
    df_row1 = talend_schema(df_row1, [('application_form_id', 'String'), ('application_identifier', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('application_logged_date', 'Date'), ('certificate_number', 'String'), ('infinity_is_renewal_signup', 'Boolean'), ('infinity_lg_code', 'String'), ('infinity_lg_name', 'String'), ('infinity_lc_code', 'String'), ('infinity_sp_code', 'String'), ('infinity_sp_name', 'String'), ('infinity_rm_code', 'String'), ('infinity_rm_name', 'String'), ('infinity_dsacode', 'String'), ('infinity_dstcode', 'String'), ('infinity_dsaname', 'String'), ('infinity_dstname', 'String'), ('infinity_sourcingremarksms', 'String'), ('infinity_wmscodesme', 'String'), ('infinity_wmscodesms', 'String'), ('infinity_wmscode', 'String'), ('infinity_sourcetype', 'String'), ('infinity_ipot_date', 'Date'), ('infinity_ipot_number', 'String'), ('infinity_departmentname', 'String'), ('infinity_subdepartmentname', 'String'), ('infinity_rmdepartment', 'String'), ('infinity_partner_fls', 'String'), ('business_type', 'String'), ('partner_id', 'String'), ('e_branch_code', 'String'), ('bank_numeric_code', 'String'), ('partner_fls', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('source_application', 'String'), ('bancaotc_channel', 'String'), ('hdfclms_createdby', 'String'), ('bancaotclive_assignedtouser', 'String'), ('bancaotclive_g_createduserrole', 'String'), ('bancaotclive_g_sourcingtype', 'String'), ('hdfclms_bankverifierid', 'String'), ('hdfclms2_bankverifierid', 'String'), ('bancaotc_referrer_id', 'String'), ('bancaotclive_referrer_idlg', 'String'), ('bancaotclive_referrer_idrm', 'String'), ('partner_code', 'String'), ('alpha', 'String'), ('lgalpha', 'String'), ('is_tele_sales_log', 'String'), ('hccl_subchannel', 'String'), ('hccl_tsebdrcode', 'String'), ('hccl2_subchannel', 'String'), ('hccl2_tsebdrcode', 'String'), ('employeecode', 'String'), ('infinity_dsadstcode', 'String'), ('source_type', 'String'), ('hdfc_segment', 'String'), ('sourcing_sub_segment_name_inner', 'String'), ('branch_code1', 'String'), ('branch_name', 'String'), ('mbhibranchid', 'String'), ('parentapplicationnumber', 'String'), ('dsadstname', 'String'), ('thanosjourneyid', 'String'), ('sourcing_sub_segment_name', 'String'), ('sourcing_segment_name', 'String'), ('branch_code', 'String'), ('assigned_user_or_partner', 'String')])
    # --- tPostgresqlInput tDBInput_3 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row2 = by_position(read_sql(f"""
SELECT DISTINCT
  `parameter`,
  `name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  `key` = 'Bank Short Name' AND `lookup` = 'Agent Code'
"""), ['parameter', 'name'])
    df_row2 = talend_schema(df_row2, [('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_5 (partner_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row3 = by_position(read_sql(f"""
SELECT
  `customer_id`,
  `agent_code`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.partner_master /* limit 5 */
"""), ['customer_id', 'agent_code'])
    df_row3 = talend_schema(df_row3, [('customer_id', 'String'), ('agent_code', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row3.alias('row3')
    _lk = dedupe_lookup(_lk, ['customer_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row1.partner_id")), F.lit('')).otherwise(F.col("row1.partner_id"))).eqNullSafe(F.col("row3.customer_id")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row3.agent_code")), F.lit('')).otherwise(F.col("row3.agent_code"))).eqNullSafe(F.col("row2.parameter")), 'left')
    df_out1 = _m.select(
    F.col("row1.application_form_id").alias('application_form_id'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_no").alias('application_no'),
    F.col("row1.application_logged_date").alias('application_logged_date'),
    F.col("row1.certificate_number").alias('certificate_number'),
    F.lit(None).alias('source_channel'),
    F.lit(None).alias('source_sub_channel'),
    F.lit(None).alias('banca_sub_channel'),
    F.col("row3.agent_code").alias('agent_code'),
    F.lit(None).alias('wdms_dst_code'),
    F.lit(None).alias('wdms_telesales_code'),
    F.lit(None).alias('wdms_am_rm_code'),
    F.lit(None).alias('wdms_mb_rm_code'),
    F.lit(None).alias('wdms_am_rm_code_lookup'),
    F.lit(None).alias('wdms_banca_rm_code'),
    F.lit(None).alias('wdms_banca_av_code'),
    F.lit(None).alias('wdms_bm_code'),
    F.lit(None).alias('wdms_lg_code'),
    F.lit(None).alias('wdms_posp_code'),
    F.lit(None).alias('wdms_sp_code'),
    F.lit(None).alias('wdms_branch'),
    F.lit(None).alias('wdms_am_rm'),
    F.lit(None).alias('wdms_rm_code'),
    F.lit(None).alias('wdms_sp_name'),
    F.lit(None).alias('wdms_lg_name'),
    F.lit(None).alias('wdms_banca_branch'),
    F.lit(None).alias('wdms_am_mobile_number'),
    F.lit(None).alias('wdms_am_email'),
    F.lit(None).alias('wdms_banca_branch_code'),
    F.col("row1.bancaotc_referrer_id").alias('bancaotc_referrer_id'),
    F.col("row1.bancaotc_channel").alias('bancaotc_channel'),
    F.col("row1.hdfclms_createdby").alias('hdfclms_createdby'),
    F.lit(None).alias('hdfclms_tsebdrcode'),
    F.lit(None).alias('hdfclms_sub_channel'),
    F.lit(None).alias('hdfclms_channel'),
    F.col("row1.bancaotclive_referrer_idlg").alias('bancaotclive_referrer_idlg'),
    F.col("row1.bancaotclive_referrer_idrm").alias('bancaotclive_referrer_idrm'),
    F.col("row1.bancaotclive_assignedtouser").alias('bancaotclive_assignedtouser'),
    F.col("row1.bancaotclive_g_createduserrole").alias('bancaotclive_g_createduserrole'),
    F.col("row1.bancaotclive_g_sourcingtype").alias('bancaotclive_g_sourcingtype'),
    F.col("row1.hdfclms_bankverifierid").alias('hdfclms_bankverifierid'),
    F.lit(context.source_system3).alias('source_system'),
    F.col("row1.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("row1.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.when(ISNULL(F.col("row1.e_branch_code")), F.lit('')).otherwise(F.col("row1.e_branch_code")).alias('e_branch_code'),
    F.col("row2.name").alias('bankshortname'),
    F.col("row1.bank_numeric_code").alias('banknumericcode'),
    F.lit('').alias('sub_channel_name'),
    F.lit('').alias('channel_name'),
    F.col("row1.branch_code").alias('sp_code'),
    F.when((F.col("row1.source_application").isNotNull() & (F.coalesce(F.lower(TRIM(F.col("row1.source_application"))) == F.lower(F.lit('INFINITYCORPORATESALARY')), F.lit(False)) | F.coalesce(F.lower(TRIM(F.col("row1.source_application"))) == F.lower(F.lit('INFINITYLMS')), F.lit(False)))), F.when((F.col("row1.assigned_user_or_partner").isNotNull() & (~(F.length(TRIM(F.col("row1.assigned_user_or_partner"))) == 0))), F.col("row1.assigned_user_or_partner")).otherwise(F.when((F.col("row1.employeecode").isNotNull() & (~(F.length(TRIM(F.col("row1.employeecode"))) == 0))), F.col("row1.employeecode")).otherwise(F.col("row1.infinity_partner_fls")))).otherwise(F.when((F.col("row1.infinity_partner_fls").isNotNull() & (~(F.length(TRIM(F.col("row1.infinity_partner_fls"))) == 0))), F.col("row1.infinity_partner_fls")).otherwise(F.col("row1.employeecode"))).alias('partner_fls'),
    F.lit('').alias('emp_code'),
    F.lit('').alias('i_branch_name'),
    F.lit('').alias('i_branch_code'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    UPCASE(F.col("row1.source_application")).alias('source_application'),
    F.lit(None).alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.business_type").alias('business_type'),
    F.lit(None).alias('wdms_branch_name'),
    F.col("row1.application_identifier").alias('application_identifier'),
    F.lit(None).alias('cypher_lg_code'),
    F.lit(None).alias('cypher_lg_name'),
    F.lit(None).alias('cypher_rm_code'),
    F.lit(None).alias('cypher_rm_name'),
    F.lit(None).alias('cypher_sm_code'),
    F.lit(None).alias('cypher_bdr_code'),
    F.col("row1.infinity_is_renewal_signup").alias('infinity_is_renewal_signup'),
    F.col("row1.infinity_lg_code").alias('infinity_lg_code'),
    F.col("row1.infinity_lg_name").alias('infinity_lg_name'),
    F.col("row1.infinity_lc_code").alias('infinity_lc_code'),
    F.col("row1.infinity_sp_code").alias('infinity_sp_code'),
    F.col("row1.infinity_sp_name").alias('infinity_sp_name'),
    F.col("row1.infinity_rm_code").alias('infinity_rm_code'),
    F.col("row1.infinity_rm_name").alias('infinity_rm_name'),
    F.col("row1.infinity_dsacode").alias('infinity_dsacode'),
    F.col("row1.infinity_dstcode").alias('infinity_dstcode'),
    F.col("row1.infinity_dsaname").alias('infinity_dsaname'),
    F.col("row1.infinity_dstname").alias('infinity_dstname'),
    F.col("row1.infinity_sourcingremarksms").alias('infinity_sourcingremarksms'),
    F.col("row1.infinity_wmscodesme").alias('infinity_wmscodesme'),
    F.col("row1.infinity_wmscodesms").alias('infinity_wmscodesms'),
    F.col("row1.infinity_wmscode").alias('infinity_wmscode'),
    F.col("row1.infinity_sourcetype").alias('infinity_sourcetype'),
    F.col("row1.infinity_ipot_date").alias('infinity_ipot_date'),
    F.col("row1.infinity_ipot_number").alias('infinity_ipot_number'),
    F.col("row1.infinity_departmentname").alias('infinity_departmentname'),
    F.col("row1.infinity_subdepartmentname").alias('infinity_subdepartmentname'),
    F.col("row1.infinity_rmdepartment").alias('infinity_rmdepartment'),
    F.col("row1.infinity_dsadstcode").alias('infinity_dsadstcode'),
    F.col("row1.infinity_partner_fls").alias('infinity_partner_fls'),
    F.col("row1.employeecode").alias('employeecode'),
    F.col("row1.alpha").alias('alpha'),
    F.col("row1.lgalpha").alias('lgalpha'),
    F.col("row1.branch_code1").alias('branch_code'),
    F.col("row1.branch_name").alias('branch_name'),
    F.col("row1.mbhibranchid").alias('mbhibranchid'),
    F.col("row1.parentapplicationnumber").alias('parentapplicationnumber'),
    F.col("row1.dsadstname").alias('dsadstname'),
    F.col("row1.thanosjourneyid").alias('thanosjourneyid')
)
    # --- tPostgresqlOutput tDBOutput_2 (internal_external_branchemployee)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("application_form_id").alias("application_form_id"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("application_logged_date").alias("application_logged_date"), F.col("certificate_number").alias("certificate_number"), F.col("source_channel").alias("source_channel"), F.col("source_sub_channel").alias("source_sub_channel"), F.col("banca_sub_channel").alias("banca_sub_channel"), F.col("agent_code").alias("agent_code"), F.col("wdms_dst_code").alias("wdms_dst_code"), F.col("wdms_telesales_code").alias("wdms_telesales_code"), F.col("wdms_am_rm_code").alias("wdms_am_rm_code"), F.col("wdms_mb_rm_code").alias("wdms_mb_rm_code"), F.col("wdms_am_rm_code_lookup").alias("wdms_am_rm_code_lookup"), F.col("wdms_banca_rm_code").alias("wdms_banca_rm_code"), F.col("wdms_banca_av_code").alias("wdms_banca_av_code"), F.col("wdms_bm_code").alias("wdms_bm_code"), F.col("wdms_lg_code").alias("wdms_lg_code"), F.col("wdms_posp_code").alias("wdms_posp_code"), F.col("wdms_sp_code").alias("wdms_sp_code"), F.col("wdms_branch").alias("wdms_branch"), F.col("wdms_am_rm").alias("wdms_am_rm"), F.col("wdms_rm_code").alias("wdms_rm_code"), F.col("wdms_sp_name").alias("wdms_sp_name"), F.col("wdms_lg_name").alias("wdms_lg_name"), F.col("wdms_banca_branch").alias("wdms_banca_branch"), F.col("wdms_am_mobile_number").alias("wdms_am_mobile_number"), F.col("wdms_am_email").alias("wdms_am_email"), F.col("wdms_banca_branch_code").alias("wdms_banca_branch_code"), F.col("bancaotc_referrer_id").alias("bancaotc_referrer_id"), F.col("bancaotc_channel").alias("bancaotc_channel"), F.col("hdfclms_createdby").alias("hdfclms_createdby"), F.col("hdfclms_tsebdrcode").alias("hdfclms_tsebdrcode"), F.col("hdfclms_sub_channel").alias("hdfclms_sub_channel"), F.col("hdfclms_channel").alias("hdfclms_channel"), F.col("bancaotclive_referrer_idlg").alias("bancaotclive_referrer_idlg"), F.col("bancaotclive_referrer_idrm").alias("bancaotclive_referrer_idrm"), F.col("bancaotclive_assignedtouser").alias("bancaotclive_assignedtouser"), F.col("bancaotclive_g_createduserrole").alias("bancaotclive_g_createduserrole"), F.col("bancaotclive_g_sourcingtype").alias("bancaotclive_g_sourcingtype"), F.col("hdfclms_bankverifierid").alias("hdfclms_bankverifierid"), F.col("source_system").alias("source_system"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("e_branch_code").alias("e_branch_code"), F.col("bankshortname").alias("bankshortname"), F.col("banknumericcode").alias("banknumericcode"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("channel_name").alias("channel_name"), F.col("sp_code").alias("sp_code"), F.col("partner_fls").alias("partner_fls"), F.col("emp_code").alias("emp_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("i_branch_code").alias("i_branch_code"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("business_type").alias("business_type"), F.col("wdms_branch_name").alias("wdms_branch_name"), F.col("application_identifier").alias("application_identifier"), F.col("cypher_lg_code").alias("cypher_lg_code"), F.col("cypher_lg_name").alias("cypher_lg_name"), F.col("cypher_rm_code").alias("cypher_rm_code"), F.col("cypher_rm_name").alias("cypher_rm_name"), F.col("cypher_sm_code").alias("cypher_sm_code"), F.col("cypher_bdr_code").alias("cypher_bdr_code"), F.col("infinity_is_renewal_signup").alias("infinity_is_renewal_signup"), F.col("infinity_lg_code").alias("infinity_lg_code"), F.col("infinity_lg_name").alias("infinity_lg_name"), F.col("infinity_lc_code").alias("infinity_lc_code"), F.col("infinity_sp_code").alias("infinity_sp_code"), F.col("infinity_sp_name").alias("infinity_sp_name"), F.col("infinity_rm_code").alias("infinity_rm_code"), F.col("infinity_rm_name").alias("infinity_rm_name"), F.col("infinity_dsacode").alias("infinity_dsacode"), F.col("infinity_dstcode").alias("infinity_dstcode"), F.col("infinity_dsaname").alias("infinity_dsaname"), F.col("infinity_dstname").alias("infinity_dstname"), F.col("infinity_sourcingremarksms").alias("infinity_sourcingremarksms"), F.col("infinity_wmscodesme").alias("infinity_wmscodesme"), F.col("infinity_wmscodesms").alias("infinity_wmscodesms"), F.col("infinity_wmscode").alias("infinity_wmscode"), F.col("infinity_sourcetype").alias("infinity_sourcetype"), F.col("infinity_ipot_date").alias("infinity_ipot_date"), F.col("infinity_ipot_number").alias("infinity_ipot_number"), F.col("infinity_departmentname").alias("infinity_departmentname"), F.col("infinity_subdepartmentname").alias("infinity_subdepartmentname"), F.col("infinity_rmdepartment").alias("infinity_rmdepartment"), F.col("infinity_dsadstcode").alias("infinity_dsadstcode"), F.col("infinity_partner_fls").alias("infinity_partner_fls"), F.col("employeecode").alias("employeecode"), F.col("alpha").alias("alpha"), F.col("lgalpha").alias("lgalpha"), F.col("branch_code").alias("branch_code"), F.col("branch_name").alias("branch_name"), F.col("mbhibranchid").alias("mbhibranchid"), F.col("parentapplicationnumber").alias("parentapplicationnumber"), F.col("dsadstname").alias("dsadstname"), F.col("thanosjourneyid").alias("thanosjourneyid")), _t, 'INSERT', keys=['application_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_9 -> tDBInput_7
        sj_tDBInput_7()
    if (not context.incrementalload):  # RunIf tJava_9 -> tDBInput_4
        sj_tDBInput_4()
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (internal_external_branchemployee)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`create_datetime_src`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  `source_application` LIKE 'INFINITY%' /* and \"business_type\"='NEW APPLICATION' */
"""), ['last_load_date2'])
    df_row9 = talend_schema(df_row9, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_2
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system3, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row17 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row17.alias('row17')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row17.moment").alias('moment'),
    F.col("row17.pid").alias('pid'),
    F.col("row17.root_pid").alias('root_pid'),
    F.col("row17.father_pid").alias('father_pid'),
    F.col("row17.project").alias('project'),
    F.col("row17.job").alias('job'),
    F.col("row17.context").alias('context'),
    F.col("row17.priority").alias('priority'),
    F.col("row17.type").alias('type'),
    F.col("row17.origin").alias('origin'),
    F.col("row17.message").alias('message'),
    F.col("row17.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row17.moment").alias('moment'),
    F.col("row17.job").alias('job_name'),
    F.col("row17.message").alias('message'),
    F.col("row17.root_pid").alias('root_pid')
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
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tJavaRow tJavaRow_3
    row17 = single_row(df_row17)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row17['message']
        job_name = row17['job']
        error_time = row17['moment']
        root_pid = row17['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row18 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_4
    for _r in df_row18.collect():  # Talend sends one mail per incoming row
        row18 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (internal_external_branchemployee)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row5 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`upd_datetime_src`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}` /* where \"source_application\" like 'INFINITY%' */
"""), ['last_load_date2'])
    df_row5 = talend_schema(df_row5, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row5 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_12 -> tDBInput_6
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_12 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_7_NB_LINE_UPDATED')

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (infinity_app_merged_tbl)
    df_row4 = by_position(read_sql(f"""
SELECT
  *,
  CASE
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND (
      TRIM(UPPER(sourcing_sub_segment_name)) IN (
        'RETAIL AGRI',
        'GOLD LOAN',
        'TWO WHEELER',
        'AUTO LOAN',
        'RETAIL ASSET',
        'BUSINESS LOAN',
        'PERSONAL LOAN',
        'IFB',
        'EEG',
        'CREDIT CARDS',
        'VEHICLE LOAN',
        'CRB',
        'PAYMENTS & CARDS',
        'PL BL',
        'GL'
      )
      OR UPPER(hdfc_segment) LIKE '%LOAN%'
    )
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%TELE%'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%ME_IFB%'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%TELE BATA%'
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%BRANCH%'
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'CORPORATESALARY'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%CUST%'
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'AXISBANK'
    AND UPPER(TRIM(is_tele_sales_log)) = 'TRUE'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND (
      TRIM(UPPER(sourcing_sub_segment_name)) IN (
        'RETAIL AGRI',
        'GOLD LOAN',
        'TWO WHEELER',
        'AUTO LOAN',
        'RETAIL ASSET',
        'BUSINESS LOAN',
        'PERSONAL LOAN',
        'IFB',
        'EEG',
        'CREDIT CARDS',
        'VEHICLE LOAN',
        'CRB',
        'PAYMENTS & CARDS',
        'PL BL',
        'GL'
      )
      OR UPPER(hdfc_segment) LIKE '%LOAN%'
    )
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%TELE%'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%ME_IFB%'
    THEN 'Telesales'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%TELE BATA%'
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%BRANCH%'
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'LMS'
    AND TRIM(UPPER(sourcing_sub_segment_name)) LIKE '%CUST%'
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'BOB' AND infinity_wmscodesme IS NOT NULL
    THEN 'SME'
    WHEN UPPER(TRIM(partner_code)) = 'BOB' AND infinity_wmscodesms IS NOT NULL
    THEN 'SMS'
    WHEN UPPER(TRIM(partner_code)) = 'BOB'
    AND infinity_wmscodesme IS NULL
    AND infinity_wmscodesms IS NULL
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'IDBI'
    AND (
      source_type IS NULL OR NOT UPPER(source_type) IN ('DSA', 'DST')
    )
    THEN 'Branch Banking'
    WHEN UPPER(TRIM(partner_code)) = 'IDBI' AND source_type IS NOT NULL
    THEN source_type
    WHEN UPPER(TRIM(partner_code)) = 'BOB'
    AND UPPER(TRIM(sourcing_sub_segment_name)) = 'GOLD LOAN'
    THEN 'Assets'
    WHEN UPPER(TRIM(partner_code)) = 'BOB'
    AND UPPER(TRIM(sourcing_sub_segment_name)) LIKE '%SME%'
    THEN 'SME'
    WHEN UPPER(TRIM(partner_code)) = 'IDBI'
    AND UPPER(TRIM(sourcing_sub_segment_name)) LIKE '%SALARY%'
    THEN 'Salary Segment'
    ELSE 'Branch Banking'
  END AS sourcing_segment_name,
  CASE
    WHEN UPPER(TRIM(source_application)) IN ('INFINITYCORPORATESALARY', 'INFINITYLMS')
    THEN UPPER(COALESCE(hdfclms_createdby, infinity_sp_code))
    ELSE UPPER(infinity_sp_code)
  END AS branch_code,
  CASE
    WHEN UPPER(TRIM(source_application)) IN ('INFINITYCORPORATESALARY', 'INFINITYLMS')
    THEN (
      CASE
        WHEN TRIM(bancaotclive_g_createduserrole) IN (
          'HDFC Tele VRM',
          'HDFC_CUST_GL',
          'HDFC_CUST_AL',
          'HDFC_CUST_BB',
          'HDFC_CUST_BBG',
          'HDFC_CUST_CC'
        )
        THEN UPPER(bancaotclive_assignedtouser)
        WHEN (
          TRIM(bancaotclive_g_createduserrole) IS NULL
          OR bancaotclive_assignedtouser IS NULL
          OR TRIM(bancaotclive_assignedtouser) = ''
          OR TRIM(bancaotclive_g_createduserrole) = ''
        )
        AND (
          hccl_subchannel IN (
            'HDFC Tele VRM',
            'HDFC_CUST_GL',
            'HDFC_CUST_AL',
            'HDFC_CUST_BB',
            'HDFC_CUST_BBG',
            'HDFC_CUST_CC'
          )
          OR hccl2_subchannel IN (
            'HDFC Tele VRM',
            'HDFC_CUST_GL',
            'HDFC_CUST_AL',
            'HDFC_CUST_BB',
            'HDFC_CUST_BBG',
            'HDFC_CUST_CC'
          )
        )
        THEN UPPER(COALESCE(hdfclms_bankverifierid, hdfclms2_bankverifierid))
        WHEN (
          TRIM(bancaotclive_g_createduserrole) IS NULL
          OR bancaotclive_assignedtouser IS NULL
          OR hdfclms_bankverifierid IS NULL
          OR TRIM(hdfclms_bankverifierid) = ''
        )
        OR TRIM(bancaotclive_g_createduserrole) = ''
        AND (
          NOT hccl_subchannel IN (
            'HDFC Tele VRM',
            'HDFC_CUST_GL',
            'HDFC_CUST_AL',
            'HDFC_CUST_BB',
            'HDFC_CUST_BBG',
            'HDFC_CUST_CC'
          )
          OR NOT hccl2_subchannel IN (
            'HDFC Tele VRM',
            'HDFC_CUST_GL',
            'HDFC_CUST_AL',
            'HDFC_CUST_BB',
            'HDFC_CUST_BBG',
            'HDFC_CUST_CC'
          )
        )
        THEN UPPER(COALESCE(hccl_tsebdrcode, hccl2_tsebdrcode))
        WHEN (
          TRIM(bancaotclive_g_createduserrole) IS NULL
          OR hccl_tsebdrcode IS NULL
          OR TRIM(hccl_tsebdrcode) = ''
          OR TRIM(bancaotclive_g_createduserrole) = ''
        )
        AND (
          hccl_subchannel IS NULL
          OR hdfclms_bankverifierid IS NULL
          OR hccl_tsebdrcode IS NULL
        )
        THEN UPPER(employeecode)
        ELSE COALESCE(UPPER(infinity_lg_code), employeecode) /* --removed infinity_Partner_FLS---- */
      END
    )
    ELSE COALESCE(UPPER(infinity_lg_code), employeecode) /* --removed infinity_Partner_FLS---- */
  END AS assigned_user_or_partner
FROM (
  SELECT
    *,
    CASE
      WHEN UPPER(TRIM(partner_code)) IN ('CORPORATESALARY', 'LMS')
      AND `sourcing_sub_segment_name_inner` IS NOT NULL
      THEN `sourcing_sub_segment_name_inner`
      WHEN UPPER(TRIM(partner_code)) IN ('CORPORATESALARY', 'LMS')
      AND (
        `sourcing_sub_segment_name_inner` IS NULL
        OR TRIM(`sourcing_sub_segment_name_inner`) = ''
      )
      AND TRIM(UPPER(bancaotclive_g_createduserrole)) IN ('HDFC_CUST_AL', 'HDFC_CUST_BB', 'HDFC_CUST_BBG')
      THEN 'HDFC_CUST_GL'
      ELSE COALESCE(`bancaotclive_g_createduserrole`, 'NA')
    END AS `sourcing_sub_segment_name`
  FROM (
    SELECT
      'NA' AS application_form_id,
      iamt.application_identifier,
      COALESCE(iamt.application_id, 'NA') AS application_id,
      COALESCE(iamt.application_number, 'NA') AS application_no,
      iamt.create_datetime_src AS application_logged_date,
      CASE
        WHEN iamt.COInumber IS NULL OR TRIM(iamt.COInumber) = ''
        THEN 'NA'
        ELSE iamt.COInumber
      END AS certificate_number,
      iamt.is_renewal_signup AS infinity_is_renewal_signup,
      iamt.lg_code AS infinity_lg_code,
      iamt.lg_name AS infinity_lg_name,
      iamt.lc_code AS infinity_lc_code,
      iamt.sp_code AS infinity_sp_code,
      iamt.sp_name AS infinity_sp_name,
      iamt.rmcode AS infinity_rm_code,
      iamt.rm_name AS infinity_rm_name,
      iamt.dsacode AS infinity_dsacode,
      iamt.dstcode AS infinity_dstcode,
      iamt.dsaname AS infinity_dsaname,
      iamt.dstname AS infinity_dstname,
      iamt.sourcing_remarksms AS infinity_sourcingremarksms,
      iamt.wmscodesme AS infinity_wmscodesme,
      iamt.wmscodesms AS infinity_wmscodesms,
      wms_code AS infinity_wmscode,
      iamt.source_type AS infinity_sourcetype,
      iamt.ipot_date AS infinity_ipot_date,
      iamt.Ipot_number AS infinity_ipot_number,
      iamt.department_name AS infinity_departmentname,
      iamt.subdepartment_name AS infinity_subdepartmentname,
      iamt.rm_department AS infinity_rmdepartment,
      iamt.partner_fls AS infinity_Partner_FLS,
      CASE WHEN RIGHT(iamt.master_policy_number, 2) = '00' THEN 'New' ELSE 'Renewal' END AS business_type,
      iamt.partner_id,
      COALESCE(
        CAST(iamt.branch_code AS STRING),
        CAST(iamt.e_branch_code AS STRING),
        CAST(iamt.alpha AS STRING),
        CAST(ctp.`Branch_Code` AS STRING)
      ) AS e_branch_code,
      CASE
        WHEN TRIM(REGEXP_REPLACE(iamt.`e_branch_code`, '\\\\D', '')) = ''
        THEN NULL
        WHEN LENGTH(REGEXP_REPLACE(iamt.`e_branch_code`, '\\\\D', '')) > 8
        THEN NULL
        ELSE CAST(CAST(REGEXP_REPLACE(iamt.`e_branch_code`, '\\\\D', '') AS INT) AS STRING)
      END AS `bank_numeric_code`,
      iamt.partner_fls,
      iamt.create_datetime_src,
      iamt.upd_datetime_src,
      iamt.replicationdatetime,
      CONCAT('Infinity', COALESCE(COALESCE(iamt.partner_code, 'NA'), '')) AS source_application,
      BCCP.`Channel` AS bancaotc_channel,
      HCCP.`CreatedBy` AS hdfclms_createdby,
      BCCP.`AssignedToUser` AS bancaotclive_assignedtouser,
      CASE
        WHEN TRIM(BCCP.`G_CreatedUserRole`) = ''
        THEN NULL
        ELSE BCCP.`G_CreatedUserRole`
      END AS bancaotclive_g_createduserrole,
      BCCP.`G_SourcingType` AS bancaotclive_g_sourcingtype,
      CASE WHEN TRIM(HCCL.`BankVerifierID`) = '' THEN NULL ELSE HCCL.`BankVerifierID` END AS hdfclms_bankverifierid,
      CASE
        WHEN TRIM(HCCL2.`BankVerifierID`) = ''
        THEN NULL
        ELSE HCCL2.`BankVerifierID`
      END AS hdfclms2_bankverifierid,
      BCRD.`Referrer_Id` AS bancaotc_referrer_id,
      BCRD.`Referrer_IdLG` AS bancaotclive_referrer_idlg,
      BCRD.`Referrer_IdRM` AS bancaotclive_referrer_idrm,
      iamt.`partner_code`,
      iamt.`alpha`, /* ----------new column alpha-- */
      iamt.`lgalpha`,
      iamt.`is_tele_sales_log`,
      CASE WHEN TRIM(HCCL.`SubChannel`) = '' THEN NULL ELSE HCCL.`SubChannel` END AS hccl_subchannel,
      CASE WHEN TRIM(HCCL.`TSEBDRCode`) = '' THEN NULL ELSE HCCL.`TSEBDRCode` END AS hccl_tsebdrcode,
      CASE WHEN TRIM(HCCL2.`SubChannel`) = '' THEN NULL ELSE HCCL2.`SubChannel` END AS hccl2_subchannel,
      CASE WHEN TRIM(HCCL2.`TSEBDRCode`) = '' THEN NULL ELSE HCCL2.`TSEBDRCode` END AS hccl2_tsebdrcode,
      ctp.`Employee_Code` AS employeecode,
      iamt.`dsadstcode` AS infinity_dsadstcode,
      CASE WHEN TRIM(iamt.`source_type`) <> '' THEN NULL ELSE TRIM(iamt.`source_type`) END AS `source_type`,
      CASE
        WHEN iamt.subdepartment_name IS NOT NULL
        THEN TRIM(iamt.subdepartment_name)
        WHEN iamt.subdepartment_name IS NULL
        THEN TRIM(iamt.department_name)
      END AS hdfc_segment,
      CASE
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND iamt.subdepartment_name IS NOT NULL
        THEN iamt.subdepartment_name
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND iamt.subdepartment_name IS NULL
        AND TRIM(UPPER(iamt.rm_department)) LIKE '%GOLD'
        THEN 'HDFC_CUST_GL'
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND iamt.subdepartment_name IS NULL
        AND TRIM(UPPER(iamt.rm_department)) NOT LIKE '%GOLD'
        THEN iamt.rm_department
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND TRIM(UPPER(HCCL.`SubChannel`)) IN ('HDFC_CUST_AL', 'HDFC_CUST_BB', 'HDFC_CUST_BBG')
        THEN 'HDFC_CUST_GL'
        WHEN UPPER(TRIM(iamt.partner_code)) IN ('CORPORATESALARY', 'LMS')
        AND NOT TRIM(UPPER(HCCL.`SubChannel`)) IN ('HDFC_CUST_AL', 'HDFC_CUST_BB', 'HDFC_CUST_BBG')
        THEN HCCL.`SubChannel`
        ELSE NULL
      END AS `sourcing_sub_segment_name_inner`,
      iamt.branch_code AS branch_code1,
      iamt.branch_name,
      iamt.mbhibranchid,
      iamt.parentapplicationnumber,
      iamt.dsadstname,
      iamt.thanosjourneyid
    FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl AS iamt
    LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS BCCP
      ON TRIM(iamt.COInumber) = TRIM(BCCP.`PolicyNumber`)
    LEFT JOIN (
      SELECT
        `Referrer_IdLG`,
        `Referrer_Id`,
        `Referrer_IdRM`,
        `ClientCode`,
        ROW_NUMBER() OVER (PARTITION BY `ClientCode` ORDER BY `Id` DESC NULLS FIRST) AS `RWN`
      FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Referrer_Detail
    ) AS BCRD
      ON BCCP.`ClientCode` = BCRD.`ClientCode` AND BCRD.`RWN` = 1
    LEFT JOIN (
      SELECT
        `ApplicationNumber`,
        `PolicyNumber`,
        `CreatedBy`,
        ROW_NUMBER() OVER (PARTITION BY `PolicyNumber` ORDER BY `CreatedDate` DESC NULLS FIRST) AS rwn
      FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Policy
    ) AS HCCP
      ON TRIM(iamt.COInumber) = TRIM(HCCP.`PolicyNumber`) AND HCCP.`rwn` = 1
    LEFT JOIN (
      SELECT
        `TSEBDRCode`,
        `SubChannel`,
        `Channel`,
        `BankVerifierID`,
        `MaxAppNo`,
        ROW_NUMBER() OVER (PARTITION BY `MaxAppNo` ORDER BY `CreatedDate` DESC NULLS FIRST) AS `RWN`
      FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Lead
    ) AS HCCL
      ON HCCP.`ApplicationNumber` = HCCL.`MaxAppNo` AND HCCL.`RWN` = 1
    /* --- new join */
    LEFT JOIN (
      SELECT
        `TSEBDRCode`,
        `SubChannel`,
        `Channel`,
        `BankVerifierID`,
        `MaxAppNo1`,
        ROW_NUMBER() OVER (PARTITION BY `MaxAppNo1` ORDER BY `CreatedDate` DESC NULLS FIRST) AS `RWN`
      FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Lead
    ) AS HCCL2
      ON HCCP.`ApplicationNumber` = HCCL2.`MaxAppNo1` AND HCCL2.`RWN` = 1
    LEFT JOIN (
      SELECT
        `Application_No`,
        `Policy_Number`,
        `Employee_Code`,
        `Branch_Code`,
        ROW_NUMBER() OVER (
          PARTITION BY CASE WHEN `Application_No` = '0' THEN `Policy_Number` ELSE `Application_No` END
          ORDER BY `CreatedOn` DESC NULLS FIRST
        ) AS ct
      FROM `nivabupa_{env}_ctp_catalog`.nivabupa_ctp_raw.CTP_Records
    ) AS ctp
      ON CAST(COALESCE(REGEXP_REPLACE(iamt.application_number, '[^0-9]', ''), 'NA') AS STRING) = CAST((
        CASE
          WHEN ctp.`Application_No` = '0'
          THEN ctp.`Policy_Number`
          ELSE ctp.`Application_No`
        END
      ) AS STRING)
      AND ctp.ct = 1
    WHERE
      iamt.application_number IS NOT NULL
      AND (
        iamt.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
        OR iamt.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
        OR iamt.creation_date_and_time BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      )
  ) AS ab
) AS pq
"""), ['application_form_id', 'application_identifier', 'application_id', 'application_no', 'application_logged_date', 'certificate_number', 'infinity_is_renewal_signup', 'infinity_lg_code', 'infinity_lg_name', 'infinity_lc_code', 'infinity_sp_code', 'infinity_sp_name', 'infinity_rm_code', 'infinity_rm_name', 'infinity_dsacode', 'infinity_dstcode', 'infinity_dsaname', 'infinity_dstname', 'infinity_sourcingremarksms', 'infinity_wmscodesme', 'infinity_wmscodesms', 'infinity_wmscode', 'infinity_sourcetype', 'infinity_ipot_date', 'infinity_ipot_number', 'infinity_departmentname', 'infinity_subdepartmentname', 'infinity_rmdepartment', 'infinity_partner_fls', 'business_type', 'partner_id', 'e_branch_code', 'bank_numeric_code', 'partner_fls', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'source_application', 'bancaotc_channel', 'hdfclms_createdby', 'bancaotclive_assignedtouser', 'bancaotclive_g_createduserrole', 'bancaotclive_g_sourcingtype', 'hdfclms_bankverifierid', 'hdfclms2_bankverifierid', 'bancaotc_referrer_id', 'bancaotclive_referrer_idlg', 'bancaotclive_referrer_idrm', 'partner_code', 'alpha', 'lgalpha', 'is_tele_sales_log', 'hccl_subchannel', 'hccl_tsebdrcode', 'hccl2_subchannel', 'hccl2_tsebdrcode', 'employeecode', 'infinity_dsadstcode', 'source_type', 'hdfc_segment', 'sourcing_sub_segment_name_inner', 'branch_code1', 'branch_name', 'mbhibranchid', 'parentapplicationnumber', 'dsadstname', 'thanosjourneyid', 'sourcing_sub_segment_name', 'sourcing_segment_name', 'branch_code', 'assigned_user_or_partner'])
    df_row4 = talend_schema(df_row4, [('application_form_id', 'String'), ('application_identifier', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('application_logged_date', 'Date'), ('certificate_number', 'String'), ('infinity_is_renewal_signup', 'Boolean'), ('infinity_lg_code', 'String'), ('infinity_lg_name', 'String'), ('infinity_lc_code', 'String'), ('infinity_sp_code', 'String'), ('infinity_sp_name', 'String'), ('infinity_rm_code', 'String'), ('infinity_rm_name', 'String'), ('infinity_dsacode', 'String'), ('infinity_dstcode', 'String'), ('infinity_dsaname', 'String'), ('infinity_dstname', 'String'), ('infinity_sourcingremarksms', 'String'), ('infinity_wmscodesme', 'String'), ('infinity_wmscodesms', 'String'), ('infinity_wmscode', 'String'), ('infinity_sourcetype', 'String'), ('infinity_ipot_date', 'Date'), ('infinity_ipot_number', 'String'), ('infinity_departmentname', 'String'), ('infinity_subdepartmentname', 'String'), ('infinity_rmdepartment', 'String'), ('infinity_partner_fls', 'String'), ('business_type', 'String'), ('partner_id', 'String'), ('e_branch_code', 'String'), ('bank_numeric_code', 'String'), ('partner_fls', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('source_application', 'String'), ('bancaotc_channel', 'String'), ('hdfclms_createdby', 'String'), ('bancaotclive_assignedtouser', 'String'), ('bancaotclive_g_createduserrole', 'String'), ('bancaotclive_g_sourcingtype', 'String'), ('hdfclms_bankverifierid', 'String'), ('hdfclms2_bankverifierid', 'String'), ('bancaotc_referrer_id', 'String'), ('bancaotclive_referrer_idlg', 'String'), ('bancaotclive_referrer_idrm', 'String'), ('partner_code', 'String'), ('alpha', 'String'), ('lgalpha', 'String'), ('is_tele_sales_log', 'String'), ('hccl_subchannel', 'String'), ('hccl_tsebdrcode', 'String'), ('hccl2_subchannel', 'String'), ('hccl2_tsebdrcode', 'String'), ('employeecode', 'String'), ('infinity_dsadstcode', 'String'), ('source_type', 'String'), ('hdfc_segment', 'String'), ('sourcing_sub_segment_name_inner', 'String'), ('branch_code1', 'String'), ('branch_name', 'String'), ('mbhibranchid', 'String'), ('parentapplicationnumber', 'String'), ('dsadstname', 'String'), ('thanosjourneyid', 'String'), ('sourcing_sub_segment_name', 'String'), ('sourcing_segment_name', 'String'), ('branch_code', 'String'), ('assigned_user_or_partner', 'String')])
    # --- tPostgresqlInput tDBInput_8 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row6 = by_position(read_sql(f"""
SELECT DISTINCT
  `parameter`,
  `name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  `key` = 'Bank Short Name' AND `lookup` = 'Agent Code'
"""), ['parameter', 'name'])
    df_row6 = talend_schema(df_row6, [('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_9 (partner_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row7 = by_position(read_sql(f"""
SELECT
  `customer_id`,
  `agent_code`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.partner_master /* limit 5 */
"""), ['customer_id', 'agent_code'])
    df_row7 = talend_schema(df_row7, [('customer_id', 'String'), ('agent_code', 'String')])
    # --- tMap tMap_3
    _m = df_row4.alias('row4')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['customer_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row4.partner_id")), F.lit('')).otherwise(F.col("row4.partner_id"))).eqNullSafe(F.col("row7.customer_id")), 'left')
    _lk = df_row6.alias('row6')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row7.agent_code")), F.lit('')).otherwise(F.col("row7.agent_code"))).eqNullSafe(F.col("row6.parameter")), 'left')
    df_copyOfout1 = _m.select(
    F.col("row4.application_form_id").alias('application_form_id'),
    F.col("row4.application_id").alias('application_id'),
    F.col("row4.application_no").alias('application_no'),
    F.col("row4.application_logged_date").alias('application_logged_date'),
    F.col("row4.certificate_number").alias('certificate_number'),
    F.lit(None).alias('source_channel'),
    F.lit(None).alias('source_sub_channel'),
    F.lit(None).alias('banca_sub_channel'),
    F.col("row7.agent_code").alias('agent_code'),
    F.lit(None).alias('wdms_dst_code'),
    F.lit(None).alias('wdms_telesales_code'),
    F.lit(None).alias('wdms_am_rm_code'),
    F.lit(None).alias('wdms_mb_rm_code'),
    F.lit(None).alias('wdms_am_rm_code_lookup'),
    F.lit(None).alias('wdms_banca_rm_code'),
    F.lit(None).alias('wdms_banca_av_code'),
    F.lit(None).alias('wdms_bm_code'),
    F.lit(None).alias('wdms_lg_code'),
    F.lit(None).alias('wdms_posp_code'),
    F.lit(None).alias('wdms_sp_code'),
    F.lit(None).alias('wdms_branch'),
    F.lit(None).alias('wdms_am_rm'),
    F.lit(None).alias('wdms_rm_code'),
    F.lit(None).alias('wdms_sp_name'),
    F.lit(None).alias('wdms_lg_name'),
    F.lit(None).alias('wdms_banca_branch'),
    F.lit(None).alias('wdms_am_mobile_number'),
    F.lit(None).alias('wdms_am_email'),
    F.lit(None).alias('wdms_banca_branch_code'),
    F.col("row4.bancaotc_referrer_id").alias('bancaotc_referrer_id'),
    F.col("row4.bancaotc_channel").alias('bancaotc_channel'),
    F.col("row4.hdfclms_createdby").alias('hdfclms_createdby'),
    F.lit(None).alias('hdfclms_tsebdrcode'),
    F.lit(None).alias('hdfclms_sub_channel'),
    F.lit(None).alias('hdfclms_channel'),
    F.col("row4.bancaotclive_referrer_idlg").alias('bancaotclive_referrer_idlg'),
    F.col("row4.bancaotclive_referrer_idrm").alias('bancaotclive_referrer_idrm'),
    F.col("row4.bancaotclive_assignedtouser").alias('bancaotclive_assignedtouser'),
    F.col("row4.bancaotclive_g_createduserrole").alias('bancaotclive_g_createduserrole'),
    F.col("row4.bancaotclive_g_sourcingtype").alias('bancaotclive_g_sourcingtype'),
    F.col("row4.hdfclms_bankverifierid").alias('hdfclms_bankverifierid'),
    F.lit(context.source_system3).alias('source_system'),
    F.col("row4.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("row4.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.when(ISNULL(F.col("row4.e_branch_code")), F.lit('')).otherwise(F.col("row4.e_branch_code")).alias('e_branch_code'),
    F.col("row6.name").alias('bankshortname'),
    F.col("row4.bank_numeric_code").alias('banknumericcode'),
    F.lit('').alias('sub_channel_name'),
    F.lit('').alias('channel_name'),
    F.col("row4.branch_code").alias('sp_code'),
    F.when((F.col("row4.source_application").isNotNull() & (F.coalesce(F.lower(TRIM(F.col("row4.source_application"))) == F.lower(F.lit('INFINITYCORPORATESALARY')), F.lit(False)) | F.coalesce(F.lower(TRIM(F.col("row4.source_application"))) == F.lower(F.lit('INFINITYLMS')), F.lit(False)))), F.when((F.col("row4.assigned_user_or_partner").isNotNull() & (~(F.length(TRIM(F.col("row4.assigned_user_or_partner"))) == 0))), F.col("row4.assigned_user_or_partner")).otherwise(F.when((F.col("row4.employeecode").isNotNull() & (~(F.length(TRIM(F.col("row4.employeecode"))) == 0))), F.col("row4.employeecode")).otherwise(F.col("row4.infinity_partner_fls")))).otherwise(F.when((F.col("row4.infinity_partner_fls").isNotNull() & (~(F.length(TRIM(F.col("row4.infinity_partner_fls"))) == 0))), F.col("row4.infinity_partner_fls")).otherwise(F.col("row4.employeecode"))).alias('partner_fls'),
    F.lit('').alias('emp_code'),
    F.lit('').alias('i_branch_name'),
    F.lit('').alias('i_branch_code'),
    F.col("row4.create_datetime_src").alias('create_datetime_src'),
    F.col("row4.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row4.replicationdatetime").alias('replicationdatetime'),
    UPCASE(F.col("row4.source_application")).alias('source_application'),
    F.lit(None).alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row4.business_type").alias('business_type'),
    F.lit(None).alias('wdms_branch_name'),
    F.col("row4.application_identifier").alias('application_identifier'),
    F.lit(None).alias('cypher_lg_code'),
    F.lit(None).alias('cypher_lg_name'),
    F.lit(None).alias('cypher_rm_code'),
    F.lit(None).alias('cypher_rm_name'),
    F.lit(None).alias('cypher_sm_code'),
    F.lit(None).alias('cypher_bdr_code'),
    F.col("row4.infinity_is_renewal_signup").alias('infinity_is_renewal_signup'),
    F.col("row4.infinity_lg_code").alias('infinity_lg_code'),
    F.col("row4.infinity_lg_name").alias('infinity_lg_name'),
    F.col("row4.infinity_lc_code").alias('infinity_lc_code'),
    F.col("row4.infinity_sp_code").alias('infinity_sp_code'),
    F.col("row4.infinity_sp_name").alias('infinity_sp_name'),
    F.col("row4.infinity_rm_code").alias('infinity_rm_code'),
    F.col("row4.infinity_rm_name").alias('infinity_rm_name'),
    F.col("row4.infinity_dsacode").alias('infinity_dsacode'),
    F.col("row4.infinity_dstcode").alias('infinity_dstcode'),
    F.col("row4.infinity_dsaname").alias('infinity_dsaname'),
    F.col("row4.infinity_dstname").alias('infinity_dstname'),
    F.col("row4.infinity_sourcingremarksms").alias('infinity_sourcingremarksms'),
    F.col("row4.infinity_wmscodesme").alias('infinity_wmscodesme'),
    F.col("row4.infinity_wmscodesms").alias('infinity_wmscodesms'),
    F.col("row4.infinity_wmscode").alias('infinity_wmscode'),
    F.col("row4.infinity_sourcetype").alias('infinity_sourcetype'),
    F.col("row4.infinity_ipot_date").alias('infinity_ipot_date'),
    F.col("row4.infinity_ipot_number").alias('infinity_ipot_number'),
    F.col("row4.infinity_departmentname").alias('infinity_departmentname'),
    F.col("row4.infinity_subdepartmentname").alias('infinity_subdepartmentname'),
    F.col("row4.infinity_rmdepartment").alias('infinity_rmdepartment'),
    F.col("row4.infinity_dsadstcode").alias('infinity_dsadstcode'),
    F.col("row4.partner_fls").alias('infinity_partner_fls'),
    F.col("row4.employeecode").alias('employeecode'),
    F.col("row4.alpha").alias('alpha'),
    F.col("row4.lgalpha").alias('lgalpha'),
    F.col("row4.branch_code1").alias('branch_code'),
    F.col("row4.branch_name").alias('branch_name'),
    F.col("row4.mbhibranchid").alias('mbhibranchid'),
    F.col("row4.parentapplicationnumber").alias('parentapplicationnumber'),
    F.col("row4.dsadstname").alias('dsadstname'),
    F.col("row4.thanosjourneyid").alias('thanosjourneyid')
)
    # --- tPostgresqlOutput tDBOutput_7 (internal_external_branchemployee)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("application_form_id").alias("application_form_id"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("application_logged_date").alias("application_logged_date"), F.col("certificate_number").alias("certificate_number"), F.col("source_channel").alias("source_channel"), F.col("source_sub_channel").alias("source_sub_channel"), F.col("banca_sub_channel").alias("banca_sub_channel"), F.col("agent_code").alias("agent_code"), F.col("wdms_dst_code").alias("wdms_dst_code"), F.col("wdms_telesales_code").alias("wdms_telesales_code"), F.col("wdms_am_rm_code").alias("wdms_am_rm_code"), F.col("wdms_mb_rm_code").alias("wdms_mb_rm_code"), F.col("wdms_am_rm_code_lookup").alias("wdms_am_rm_code_lookup"), F.col("wdms_banca_rm_code").alias("wdms_banca_rm_code"), F.col("wdms_banca_av_code").alias("wdms_banca_av_code"), F.col("wdms_bm_code").alias("wdms_bm_code"), F.col("wdms_lg_code").alias("wdms_lg_code"), F.col("wdms_posp_code").alias("wdms_posp_code"), F.col("wdms_sp_code").alias("wdms_sp_code"), F.col("wdms_branch").alias("wdms_branch"), F.col("wdms_am_rm").alias("wdms_am_rm"), F.col("wdms_rm_code").alias("wdms_rm_code"), F.col("wdms_sp_name").alias("wdms_sp_name"), F.col("wdms_lg_name").alias("wdms_lg_name"), F.col("wdms_banca_branch").alias("wdms_banca_branch"), F.col("wdms_am_mobile_number").alias("wdms_am_mobile_number"), F.col("wdms_am_email").alias("wdms_am_email"), F.col("wdms_banca_branch_code").alias("wdms_banca_branch_code"), F.col("bancaotc_referrer_id").alias("bancaotc_referrer_id"), F.col("bancaotc_channel").alias("bancaotc_channel"), F.col("hdfclms_createdby").alias("hdfclms_createdby"), F.col("hdfclms_tsebdrcode").alias("hdfclms_tsebdrcode"), F.col("hdfclms_sub_channel").alias("hdfclms_sub_channel"), F.col("hdfclms_channel").alias("hdfclms_channel"), F.col("bancaotclive_referrer_idlg").alias("bancaotclive_referrer_idlg"), F.col("bancaotclive_referrer_idrm").alias("bancaotclive_referrer_idrm"), F.col("bancaotclive_assignedtouser").alias("bancaotclive_assignedtouser"), F.col("bancaotclive_g_createduserrole").alias("bancaotclive_g_createduserrole"), F.col("bancaotclive_g_sourcingtype").alias("bancaotclive_g_sourcingtype"), F.col("hdfclms_bankverifierid").alias("hdfclms_bankverifierid"), F.col("source_system").alias("source_system"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("e_branch_code").alias("e_branch_code"), F.col("bankshortname").alias("bankshortname"), F.col("banknumericcode").alias("banknumericcode"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("channel_name").alias("channel_name"), F.col("sp_code").alias("sp_code"), F.col("partner_fls").alias("partner_fls"), F.col("emp_code").alias("emp_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("i_branch_code").alias("i_branch_code"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("business_type").alias("business_type"), F.col("wdms_branch_name").alias("wdms_branch_name"), F.col("application_identifier").alias("application_identifier"), F.col("cypher_lg_code").alias("cypher_lg_code"), F.col("cypher_lg_name").alias("cypher_lg_name"), F.col("cypher_rm_code").alias("cypher_rm_code"), F.col("cypher_rm_name").alias("cypher_rm_name"), F.col("cypher_sm_code").alias("cypher_sm_code"), F.col("cypher_bdr_code").alias("cypher_bdr_code"), F.col("infinity_is_renewal_signup").alias("infinity_is_renewal_signup"), F.col("infinity_lg_code").alias("infinity_lg_code"), F.col("infinity_lg_name").alias("infinity_lg_name"), F.col("infinity_lc_code").alias("infinity_lc_code"), F.col("infinity_sp_code").alias("infinity_sp_code"), F.col("infinity_sp_name").alias("infinity_sp_name"), F.col("infinity_rm_code").alias("infinity_rm_code"), F.col("infinity_rm_name").alias("infinity_rm_name"), F.col("infinity_dsacode").alias("infinity_dsacode"), F.col("infinity_dstcode").alias("infinity_dstcode"), F.col("infinity_dsaname").alias("infinity_dsaname"), F.col("infinity_dstname").alias("infinity_dstname"), F.col("infinity_sourcingremarksms").alias("infinity_sourcingremarksms"), F.col("infinity_wmscodesme").alias("infinity_wmscodesme"), F.col("infinity_wmscodesms").alias("infinity_wmscodesms"), F.col("infinity_wmscode").alias("infinity_wmscode"), F.col("infinity_sourcetype").alias("infinity_sourcetype"), F.col("infinity_ipot_date").alias("infinity_ipot_date"), F.col("infinity_ipot_number").alias("infinity_ipot_number"), F.col("infinity_departmentname").alias("infinity_departmentname"), F.col("infinity_subdepartmentname").alias("infinity_subdepartmentname"), F.col("infinity_rmdepartment").alias("infinity_rmdepartment"), F.col("infinity_dsadstcode").alias("infinity_dsadstcode"), F.col("infinity_partner_fls").alias("infinity_partner_fls"), F.col("employeecode").alias("employeecode"), F.col("alpha").alias("alpha"), F.col("lgalpha").alias("lgalpha"), F.col("branch_code").alias("branch_code"), F.col("branch_name").alias("branch_name"), F.col("mbhibranchid").alias("mbhibranchid"), F.col("parentapplicationnumber").alias("parentapplicationnumber"), F.col("dsadstname").alias("dsadstname"), F.col("thanosjourneyid").alias("thanosjourneyid")), _t, 'UPDATE_OR_INSERT', keys=['application_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v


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
