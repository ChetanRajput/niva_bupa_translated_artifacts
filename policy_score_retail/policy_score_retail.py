# Databricks notebook source
# Translated from Talend job policy_score_retail 0.8 (policy_score_retail/process/policy_score_retail_0.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_score_retail'
CONTEXT_TYPES = {'control_table': 'String',
 'endtime': 'Date',
 'error_logs_table': 'String',
 'logdbdatabase': 'String',
 'logdbport': 'String',
 'logdbschema': 'String',
 'logdbserver': 'String',
 'logdbusername': 'String',
 'logjavaurl': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'dayscount': 'Integer',
 'dbclass': 'String',
 'dbdatabase': 'String',
 'dbdriver': 'String',
 'dbport': 'String',
 'dbschema': 'String',
 'dbserver': 'String',
 'dbservicename': 'String',
 'dbusername': 'String',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'javaurl': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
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
 'last_load_date': 'String',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbmainschema3': 'String',
 'targetdbmainschema2': 'String',
 'incremental_end_datetime': 'String',
 'config_file_path': 'String',
 'delta_table_name': 'String',
 'last_load_date2': 'String'}
CONTEXT_DEFAULTS = {'control_table': 'control_prod',
 'endtime': None,
 'error_logs_table': 'error_logs',
 'logdbdatabase': None,
 'logdbport': None,
 'logdbschema': None,
 'logdbserver': None,
 'logdbusername': None,
 'logjavaurl': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'source_system2': None,
 'sourcedbmainschema2': None,
 'dayscount': None,
 'dbclass': None,
 'dbdatabase': None,
 'dbdriver': None,
 'dbport': None,
 'dbschema': None,
 'dbserver': None,
 'dbservicename': None,
 'dbusername': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'javaurl': None,
 'saltkey': None,
 'secretkey': None,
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
 'last_load_date': None,
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': 'policy_master',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'policy_score',
 'targetdbmainschema3': None,
 'targetdbmainschema2': 'cur_mdm_master',
 'incremental_end_datetime': None,
 'config_file_path': '"/home/nivanewbi/context_policy_score.csv"',
 'delta_table_name': 'policy_score_b2c_delta',
 'last_load_date2': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.logdbpassword = get_secret(dbutils, 'logdbpassword', env)  # enable if a non-Delta source needs it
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
    context.source_table_name = 'policy_master'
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
    sj_tDBConnection_5()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_5

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_3 -> tJava_4
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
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

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (log_db)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_4 -> tJava_3
        raise

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_5 -> tDBInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_1
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_7 -> tJava_13
        sj_tJava_13()
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_11
        sj_tJava_11()
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tJava_10()  # SUBJOB_OK tJava_8 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tJava_14()  # SUBJOB_OK tJava_10 -> tJava_14

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_1 -> tDBClose_3

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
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
) AS ab /* select '2025-04-18 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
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
    sj_tJava_9()  # COMPONENT_OK tJavaRow_2 -> tJava_9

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

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_11 -> tDBInput_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_11 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_6_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_13 (application_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_application_master = by_position(read_sql(f"""
WITH cte AS (
  SELECT
    application_number,
    CASE WHEN UPPER(TRIM(port_flag)) IN ('YES', 'Y') THEN TRUE ELSE FALSE END AS port_flag,
    ROW_NUMBER() OVER (PARTITION BY application_number ORDER BY create_datetime_src ASC NULLS LAST) AS rwn
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
  WHERE
    source_application <> 'OHI'
)
SELECT
  application_number,
  port_flag
FROM cte
WHERE
  rwn = 1
"""), ['application_number', 'port_flag'])
    df_application_master = talend_schema(df_application_master, [('application_number', 'String'), ('port_flag', 'Boolean')])
    # --- tPostgresqlInput tDBInput_3 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_policy_master = by_position(read_sql(f"""
SELECT
  pm.policy_number,
  pm.business_type,
  pm.master_policy_number,
  pm.application_id,
  pm.application_no,
  pm.business_model,
  CASE WHEN pp.si_type = 'Family First' THEN 'Family_First' ELSE pp.si_type END AS si_type,
  'RETAIL' AS product_type,
  pm.customer_id,
  pm.cont_no,
  pm.cont_yymm,
  pm.renew_year_no,
  pm.product_code,
  pp.product_name,
  pm.policy_issuance_date,
  TRIM(UPPER(pm.channel_name)) AS channel_name,
  pm.sub_channel_name,
  pm.source_application,
  pm.entity_name,
  pm.net_premium,
  pm.create_datetime_src AS create_datetime_src,
  pm.upd_datetime_src,
  pm.replicationdatetime,
  CASE WHEN pm.policy_si > 100000000 THEN 0 ELSE COALESCE(pm.policy_si, 0) END AS policy_si,
  pm.plan_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
INNER JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS pp
  ON pm.policy_number = pp.policy_number
WHERE
  pm.business_model = 'B2C'
  AND CAST(pm.create_datetime_src AS DATE) >= '2020-04-01'
  AND pm.source_application <> 'OHI'
"""), ['policy_number', 'business_type', 'master_policy_number', 'application_id', 'application_no', 'business_model', 'si_type', 'product_type', 'customer_id', 'cont_no', 'cont_yymm', 'renew_year_no', 'product_code', 'product_name', 'policy_issuance_date', 'channel_name', 'sub_channel_name', 'source_application', 'entity_name', 'net_premium', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'policy_si', 'plan_id'])
    df_policy_master = talend_schema(df_policy_master, [('policy_number', 'String'), ('business_type', 'String'), ('master_policy_number', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('business_model', 'String'), ('si_type', 'String'), ('product_type', 'String'), ('customer_id', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('renew_year_no', 'String'), ('product_code', 'String'), ('product_name', 'String'), ('policy_issuance_date', 'Date'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('source_application', 'String'), ('entity_name', 'String'), ('net_premium', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('policy_si', 'BigDecimal'), ('plan_id', 'String')])
    # --- tPostgresqlInput tDBInput_4 (MR_CUSTOMER_TBL)
    df_MR_CUSTOMER_TBL = by_position(read_sql(f"""
SELECT
  cust.`CONT_NO` AS cont_no,
  cust.`CORR_CCITY_CODE` AS corr_ccity_code,
  cust.`CORR_CSTATE_CODE` AS corr_cstate_code,
  dc.`EDESC` AS city_name,
  sys.`EDESC` AS state_name
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL AS cust
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DC_CITY AS dc
  ON TRIM(UPPER(cust.`CORR_CCITY_CODE`)) = TRIM(UPPER(dc.`CITY_CODE`))
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS sys
  ON TRIM(UPPER(cust.`CORR_CSTATE_CODE`)) = TRIM(UPPER(sys.`SYS_CODE`))
  AND UPPER(TRIM(sys.`SYS_TYPE`)) = 'STATE'
"""), ['cont_no', 'corr_ccity_code', 'corr_cstate_code', 'city_name', 'state_name'])
    df_MR_CUSTOMER_TBL = talend_schema(df_MR_CUSTOMER_TBL, [('cont_no', 'String'), ('corr_ccity_code', 'String'), ('corr_cstate_code', 'String'), ('city_name', 'String'), ('state_name', 'String')])
    # --- tPostgresqlInput tDBInput_5 (BT_PLAN)
    df_BT_PLAN = by_position(read_sql(f"""
SELECT
  plan.`PLAN_ID` AS plan_id,
  plan.`PROD_TYPE` AS prod_type,
  COALESCE(plan.`DEDUCT_AMOUNT`, 0) AS deduct_amount,
  COALESCE(plan.`ACUTE_CARE_OPTED`, 'N') AS acure_care_opted,
  CASE
    WHEN `PROD_TYPE` = 'IFMF'
    THEN 'Family_First'
    WHEN `PROD_TYPE` = 'IIPR' AND `PLAN_TYPE` = 'IFMF'
    THEN 'Family_First'
    WHEN `PROD_TYPE` LIKE 'IH%' AND `PLAN_TYPE` = 'IFMF'
    THEN 'Family_First'
    WHEN `CARD_TYPE` = 'F'
    THEN 'Floater'
    WHEN (
      `ADULT_COVERED` + `CHILD_COVERED`
    ) > 1
    THEN 'Floater'
    ELSE 'Individual'
  END AS si_type
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN AS plan
"""), ['plan_id', 'prod_type', 'deduct_amount', 'acure_care_opted', 'si_type'])
    df_BT_PLAN = talend_schema(df_BT_PLAN, [('plan_id', 'String'), ('prod_type', 'String'), ('deduct_amount', 'BigDecimal'), ('acure_care_opted', 'String'), ('si_type', 'String')])
    # --- tPostgresqlInput tDBInput_6 (geography_mapping)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_geography_mapping = by_position(read_sql(f"""
SELECT
  geography_rating,
  TRIM(UPPER(geography_key)) AS geography_key
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.geography_mapping
"""), ['geography_rating', 'geography_key'])
    df_geography_mapping = talend_schema(df_geography_mapping, [('geography_rating', 'String'), ('geography_key', 'String')])
    # --- tMap tMap_2
    _m = df_policy_master.alias('policy_master')
    _lk = df_MR_CUSTOMER_TBL.alias('MR_CUSTOMER_TBL')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_master.cont_no")).eqNullSafe(F.col("MR_CUSTOMER_TBL.cont_no")), 'left')
    _lk = df_BT_PLAN.alias('BT_PLAN')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_master.plan_id")).eqNullSafe(F.col("BT_PLAN.plan_id")), 'left')
    _lk = df_geography_mapping.alias('geography_mapping')
    _lk = dedupe_lookup(_lk, ['geography_key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(((((~ISNULL(F.col("BT_PLAN.prod_type"))) & F.coalesce(UPCASE(TRIM(F.col("BT_PLAN.prod_type"))) == F.lit('GTPA'), F.lit(False))) | ((~ISNULL(F.col("BT_PLAN.prod_type"))) & F.coalesce(UPCASE(TRIM(F.col("BT_PLAN.prod_type"))) == F.lit('GTRM'), F.lit(False)))) | ((~ISNULL(F.col("BT_PLAN.prod_type"))) & F.coalesce(UPCASE(TRIM(F.col("BT_PLAN.prod_type"))) == F.lit('GTCC'), F.lit(False)))), concat_java(F.when(ISNULL(F.col("MR_CUSTOMER_TBL.corr_ccity_code")), F.lit('')).otherwise(UPCASE(TRIM(F.col("MR_CUSTOMER_TBL.corr_ccity_code")))), F.when(ISNULL(F.col("MR_CUSTOMER_TBL.corr_cstate_code")), F.lit('')).otherwise(UPCASE(TRIM(F.col("MR_CUSTOMER_TBL.corr_cstate_code")))))).otherwise(concat_java(F.when(ISNULL(F.col("MR_CUSTOMER_TBL.city_name")), F.lit('')).otherwise(UPCASE(TRIM(F.col("MR_CUSTOMER_TBL.city_name")))), F.when(ISNULL(F.col("MR_CUSTOMER_TBL.state_name")), F.lit('')).otherwise(UPCASE(TRIM(F.col("MR_CUSTOMER_TBL.state_name"))))))).eqNullSafe(F.col("geography_mapping.geography_key")), 'left')
    _lk = df_application_master.alias('application_master')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_master.application_no")).eqNullSafe(F.col("application_master.application_number")), 'left')
    df_out1 = _m.select(
    F.col("policy_master.policy_number").alias('policy_number'),
    F.col("policy_master.business_type").alias('business_type'),
    F.col("policy_master.master_policy_number").alias('master_policy_number'),
    F.col("policy_master.application_id").alias('application_id'),
    F.col("policy_master.application_no").alias('application_no'),
    F.col("policy_master.business_model").alias('business_model'),
    F.col("BT_PLAN.si_type").alias('si_type'),
    F.col("policy_master.product_type").alias('product_type'),
    F.col("policy_master.customer_id").alias('customer_id'),
    F.col("policy_master.cont_no").alias('cont_no'),
    F.col("policy_master.cont_yymm").alias('cont_yymm'),
    F.col("policy_master.renew_year_no").alias('renew_year_no'),
    F.col("policy_master.product_code").alias('product_code'),
    F.col("policy_master.product_name").alias('product_name'),
    F.col("policy_master.policy_issuance_date").alias('policy_issuance_date'),
    F.when(ISNULL(F.col("application_master.port_flag")), F.lit(False)).otherwise(F.col("application_master.port_flag")).alias('port_flag'),
    F.col("policy_master.channel_name").alias('channel_name'),
    F.col("policy_master.sub_channel_name").alias('sub_channel_name'),
    F.col("policy_master.source_application").alias('source_application'),
    F.col("policy_master.entity_name").alias('entity_name'),
    F.col("policy_master.net_premium").alias('net_premium'),
    F.col("policy_master.create_datetime_src").alias('create_datetime_src'),
    F.col("policy_master.upd_datetime_src").alias('upd_datetime_src'),
    F.col("policy_master.replicationdatetime").alias('replicationdatetime'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('N').alias('deletion_status'),
    F.when(ISNULL(F.col("geography_mapping.geography_rating")), F.lit('ROI')).otherwise(F.col("geography_mapping.geography_rating")).alias('geography_rating'),
    F.col("BT_PLAN.deduct_amount").alias('deduct_amount'),
    F.col("policy_master.policy_si").alias('policy_si'),
    F.col("BT_PLAN.acure_care_opted").alias('acure_care_opted'),
    F.col("MR_CUSTOMER_TBL.city_name").alias('city_name'),
    F.col("MR_CUSTOMER_TBL.state_name").alias('state_name')
)
    # --- tPostgresqlOutput tDBOutput_6 (policy_score_b2c_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("policy_number").alias("policy_number"), F.col("business_type").alias("business_type"), F.col("master_policy_number").alias("master_policy_number"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("business_model").alias("business_model"), F.col("si_type").alias("si_type"), F.col("product_type").alias("product_type"), F.col("customer_id").alias("customer_id"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("renew_year_no").alias("renew_year_no"), F.col("product_code").alias("product_code"), F.col("product_name").alias("product_name"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("port_flag").alias("port_flag"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("source_application").alias("source_application"), F.col("entity_name").alias("entity_name"), F.col("net_premium").alias("net_premium"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("geography_rating").alias("geography_rating"), F.col("deduct_amount").alias("deduct_amount"), F.col("policy_si").alias("policy_si"), F.col("acure_care_opted").alias("acure_care_opted"), F.col("city_name").alias("city_name"), F.col("state_name").alias("state_name")), _t, 'INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    sj_tDBInput_2()  # SUBJOB_OK tDBInput_3 -> tDBInput_2

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_6()  # SUBJOB_OK tDBClose_4 -> tDBClose_6

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_5()  # COMPONENT_OK tJava_12 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    try:
        # --- tPostgresqlConnection tDBConnection_5 (postgre_ods)
        # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_5 -> tJava_12
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_5 -> tDBConnection_3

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_6():
    """Talend subjob starting at tDBClose_6."""
    globalMap["__current_component"] = 'tDBClose_6'
    # --- tPostgresqlClose tDBClose_6 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_6: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_16()  # COMPONENT_OK tJava_9 -> tDBInput_16

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_14 -> tFixedFlowInput_2
    sj_tJava_15()  # SUBJOB_OK tJava_14 -> tJava_15

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tDBInput_16():
    """Talend subjob starting at tDBInput_16."""
    globalMap["__current_component"] = 'tDBInput_16'
    # --- tPostgresqlInput tDBInput_16 (policy_score)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  MAX(b.creation_date_and_time) AS last_load_date2
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
INNER JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS b
  ON a.policy_number = b.policy_number
WHERE
  a.business_model = 'B2C' AND a.source_application <> 'OHI'
"""), ['last_load_date2'])
    df_row9 = talend_schema(df_row9, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        else:
            context.last_load_date2 = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row12 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row12.alias('row12')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row12.moment").alias('moment'),
    F.col("row12.pid").alias('pid'),
    F.col("row12.root_pid").alias('root_pid'),
    F.col("row12.father_pid").alias('father_pid'),
    F.col("row12.project").alias('project'),
    F.col("row12.job").alias('job'),
    F.col("row12.context").alias('context'),
    F.col("row12.priority").alias('priority'),
    F.col("row12.type").alias('type'),
    F.col("row12.origin").alias('origin'),
    F.col("row12.message").alias('message'),
    F.col("row12.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row12.moment").alias('moment'),
    F.col("row12.job").alias('job_name'),
    F.col("row12.message").alias('message'),
    F.col("row12.root_pid").alias('root_pid')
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
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tJavaRow tJavaRow_1
    row12 = single_row(df_row12)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row12['message']
        job_name = row12['job']
        error_time = row12['moment']
        root_pid = row12['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row14 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_4
    for _r in df_row14.collect():  # Talend sends one mail per incoming row
        row14 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (policy_score_b2c_delta)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row1 = by_position(read_sql(f"""
WITH subchannel_channel AS (
  SELECT
    UPPER(TRIM(product_ma)) AS product_ma,
    CAST(deductible_min_limit AS DECIMAL) AS deductible_min_limit,
    CAST(deductible_max_limit AS DECIMAL) AS deductible_max_limit,
    UPPER(TRIM(plan_type)) AS plan_type,
    COALESCE(CAST(si_min_limit AS DECIMAL), 0) AS si_min_limit,
    COALESCE(CAST(si_max_limit AS DECIMAL), 0) AS si_max_limit,
    CASE WHEN port_flag = 'Y' THEN TRUE ELSE FALSE END AS port_flag,
    UPPER(TRIM(city_ma)) AS city_ma,
    UPPER(TRIM(channel)) AS channel,
    score
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.policy_score_grid
  WHERE
    TRIM(UPPER(channel)) <> 'OTHERS'
), others AS (
  SELECT
    UPPER(TRIM(product_ma)) AS product_ma,
    CAST(deductible_min_limit AS DECIMAL) AS deductible_min_limit,
    CAST(deductible_max_limit AS DECIMAL) AS deductible_max_limit,
    UPPER(TRIM(plan_type)) AS plan_type,
    COALESCE(CAST(si_min_limit AS DECIMAL), 0) AS si_min_limit,
    COALESCE(CAST(si_max_limit AS DECIMAL), 0) AS si_max_limit,
    CASE WHEN port_flag = 'Y' THEN TRUE ELSE FALSE END AS port_flag,
    UPPER(TRIM(city_ma)) AS city_ma,
    UPPER(TRIM(channel)) AS channel,
    score
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.policy_score_grid
  WHERE
    TRIM(UPPER(channel)) = 'OTHERS'
)
SELECT
  a.business_type,
  a.policy_number,
  a.master_policy_number,
  a.application_id,
  a.application_no,
  a.business_model,
  a.si_type,
  a.product_type,
  a.customer_id,
  a.cont_no,
  a.cont_yymm,
  a.renew_year_no,
  a.product_code,
  a.product_name,
  a.policy_issuance_date,
  a.port_flag,
  a.channel_name,
  a.sub_channel_name,
  a.net_premium,
  CASE
    WHEN a.acure_care_opted = 'Y'
    THEN '1'
    WHEN b.score IS NOT NULL
    THEN b.score
    WHEN c.score IS NOT NULL
    THEN c.score
    WHEN d.score IS NOT NULL
    THEN d.score
    ELSE '-1'
  END AS policy_score,
  a.create_datetime_src,
  a.upd_datetime_src,
  a.replicationdatetime,
  a.entity_name,
  a.deletion_status,
  a.source_application,
  a.geography_rating,
  a.deduct_amount,
  a.policy_si,
  a.acure_care_opted,
  a.city_name,
  a.state_name,
  a.creation_date_and_time,
  a.last_updated_date_and_time
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_score_b2c_delta AS a
LEFT JOIN subchannel_channel AS b
  ON UPPER(TRIM(a.product_name)) = b.product_ma
  AND TRIM(UPPER(a.si_type)) = b.plan_type
  AND a.port_flag = b.port_flag
  AND UPPER(TRIM(a.geography_rating)) = b.city_ma
  AND UPPER(TRIM(a.sub_channel_name)) = b.channel
  AND b.si_min_limit <= a.policy_si
  AND b.si_max_limit >= a.policy_si
  AND b.deductible_min_limit <= a.deduct_amount
  AND b.deductible_max_limit >= a.deduct_amount
LEFT JOIN subchannel_channel AS c
  ON UPPER(TRIM(a.product_name)) = c.product_ma
  AND TRIM(UPPER(a.si_type)) = c.plan_type
  AND a.port_flag = c.port_flag
  AND UPPER(TRIM(a.geography_rating)) = c.city_ma
  AND UPPER(TRIM(a.channel_name)) = c.channel
  AND c.si_min_limit <= a.policy_si
  AND c.si_max_limit >= a.policy_si
  AND c.deductible_min_limit <= a.deduct_amount
  AND c.deductible_max_limit >= a.deduct_amount
LEFT JOIN others AS d
  ON UPPER(TRIM(a.product_name)) = d.product_ma
  AND TRIM(UPPER(a.si_type)) = d.plan_type
  AND a.port_flag = d.port_flag
  AND UPPER(TRIM(a.geography_rating)) = d.city_ma
  AND d.si_min_limit <= a.policy_si
  AND d.si_max_limit >= a.policy_si
  AND d.deductible_min_limit <= a.deduct_amount
  AND d.deductible_max_limit >= a.deduct_amount
"""), ['business_type', 'policy_number', 'master_policy_number', 'application_id', 'application_no', 'business_model', 'si_type', 'product_type', 'customer_id', 'cont_no', 'cont_yymm', 'renew_year_no', 'product_code', 'product_name', 'policy_issuance_date', 'port_flag', 'channel_name', 'sub_channel_name', 'net_premium', 'policy_score', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'entity_name', 'deletion_status', 'source_application', 'geography_rating', 'deduct_amount', 'policy_si', 'acure_care_opted', 'city_name', 'state_name', 'creation_date_and_time', 'last_updated_date_and_time'])
    df_row1 = talend_schema(df_row1, [('business_type', 'String'), ('policy_number', 'String'), ('master_policy_number', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('business_model', 'String'), ('si_type', 'String'), ('product_type', 'String'), ('customer_id', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('renew_year_no', 'String'), ('product_code', 'String'), ('product_name', 'String'), ('policy_issuance_date', 'Date'), ('port_flag', 'Boolean'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('net_premium', 'BigDecimal'), ('policy_score', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('entity_name', 'String'), ('deletion_status', 'String'), ('source_application', 'String'), ('geography_rating', 'String'), ('deduct_amount', 'BigDecimal'), ('policy_si', 'BigDecimal'), ('acure_care_opted', 'String'), ('city_name', 'String'), ('state_name', 'String'), ('creation_date_and_time', 'Date'), ('last_updated_date_and_time', 'Date')])
    # --- tMap tMap_3
    _m = df_row1.alias('row1')
    df_out2 = _m.select(
    F.col("row1.business_type").alias('business_type'),
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.master_policy_number").alias('master_policy_number'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_no").alias('application_no'),
    F.col("row1.business_model").alias('business_model'),
    F.col("row1.si_type").alias('si_type'),
    F.col("row1.product_type").alias('product_type'),
    F.col("row1.customer_id").alias('customer_id'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.cont_yymm").alias('cont_yymm'),
    F.col("row1.renew_year_no").alias('renew_year_no'),
    F.col("row1.product_code").alias('product_code'),
    F.col("row1.product_name").alias('product_name'),
    F.col("row1.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row1.port_flag").alias('port_flag'),
    F.col("row1.channel_name").alias('channel_name'),
    F.col("row1.sub_channel_name").alias('sub_channel_name'),
    F.col("row1.net_premium").alias('net_premium'),
    F.col("row1.policy_score").alias('policy_score'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.entity_name").alias('entity_name'),
    F.col("row1.deletion_status").alias('deletion_status'),
    F.col("row1.source_application").alias('source_application'),
    F.col("row1.geography_rating").alias('geography_rating'),
    F.col("row1.deduct_amount").alias('deduct_amount'),
    F.col("row1.policy_si").alias('policy_si'),
    F.col("row1.acure_care_opted").alias('acure_care_opted'),
    F.col("row1.city_name").alias('city_name'),
    F.col("row1.state_name").alias('state_name'),
    F.col("row1.creation_date_and_time").alias('creation_date_and_time'),
    F.col("row1.last_updated_date_and_time").alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_7 (policy_score)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("business_type").alias("business_type"), F.col("policy_number").alias("policy_number"), F.col("master_policy_number").alias("master_policy_number"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("business_model").alias("business_model"), F.col("si_type").alias("si_type"), F.col("product_type").alias("product_type"), F.col("customer_id").alias("customer_id"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("renew_year_no").alias("renew_year_no"), F.col("product_code").alias("product_code"), F.col("product_name").alias("product_name"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("port_flag").alias("port_flag"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("net_premium").alias("net_premium"), F.col("policy_score").alias("policy_score"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("entity_name").alias("entity_name"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("geography_rating").alias("geography_rating"), F.col("deduct_amount").alias("deduct_amount"), F.col("policy_si").alias("policy_si"), F.col("acure_care_opted").alias("acure_care_opted"), F.col("city_name").alias("city_name"), F.col("state_name").alias("state_name"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_8()  # COMPONENT_OK tJava_13 -> tDBInput_8
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_13 -> tSetGlobalVar_2

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_11 (BT_PLAN)
    df_row6 = by_position(read_sql(f"""
SELECT
  plan.`PLAN_ID` AS plan_id,
  plan.`PROD_TYPE` AS prod_type,
  COALESCE(plan.`DEDUCT_AMOUNT`, 0) AS deduct_amount,
  COALESCE(plan.`ACUTE_CARE_OPTED`, 'N') AS acure_care_opted,
  CASE
    WHEN `PROD_TYPE` = 'IFMF'
    THEN 'Family_First'
    WHEN `PROD_TYPE` = 'IIPR' AND `PLAN_TYPE` = 'IFMF'
    THEN 'Family_First'
    WHEN `PROD_TYPE` LIKE 'IH%' AND `PLAN_TYPE` = 'IFMF'
    THEN 'Family_First'
    WHEN `CARD_TYPE` = 'F'
    THEN 'Floater'
    WHEN (
      `ADULT_COVERED` + `CHILD_COVERED`
    ) > 1
    THEN 'Floater'
    ELSE 'Individual'
  END AS si_type
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN AS plan
"""), ['plan_id', 'prod_type', 'deduct_amount', 'acure_care_opted', 'si_type'])
    df_row6 = talend_schema(df_row6, [('plan_id', 'String'), ('prod_type', 'String'), ('deduct_amount', 'BigDecimal'), ('acure_care_opted', 'String'), ('si_type', 'String')])
    # --- tPostgresqlInput tDBInput_12 (application_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
WITH cte AS (
  SELECT
    application_number,
    CASE WHEN UPPER(TRIM(port_flag)) IN ('YES', 'Y') THEN TRUE ELSE FALSE END AS port_flag,
    ROW_NUMBER() OVER (PARTITION BY application_number ORDER BY create_datetime_src ASC NULLS LAST) AS rwn
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
  WHERE
    source_application <> 'OHI'
)
SELECT
  application_number,
  port_flag
FROM cte
WHERE
  rwn = 1
"""), ['application_number', 'port_flag'])
    df_row7 = talend_schema(df_row7, [('application_number', 'String'), ('port_flag', 'Boolean')])
    # --- tPostgresqlInput tDBInput_7 (MR_CUSTOMER_TBL)
    df_row2 = by_position(read_sql(f"""
SELECT
  cust.`CONT_NO` AS cont_no,
  cust.`CORR_CCITY_CODE` AS corr_ccity_code,
  cust.`CORR_CSTATE_CODE` AS corr_cstate_code,
  dc.`EDESC` AS city_name,
  sys.`EDESC` AS state_name
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL AS cust
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DC_CITY AS dc
  ON TRIM(UPPER(cust.`CORR_CCITY_CODE`)) = TRIM(UPPER(dc.`CITY_CODE`))
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS sys
  ON TRIM(UPPER(cust.`CORR_CSTATE_CODE`)) = TRIM(UPPER(sys.`SYS_CODE`))
  AND UPPER(TRIM(sys.`SYS_TYPE`)) = 'STATE'
"""), ['cont_no', 'corr_ccity_code', 'corr_cstate_code', 'city_name', 'state_name'])
    df_row2 = talend_schema(df_row2, [('cont_no', 'String'), ('corr_ccity_code', 'String'), ('corr_cstate_code', 'String'), ('city_name', 'String'), ('state_name', 'String')])
    # --- tPostgresqlInput tDBInput_8 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row3 = by_position(read_sql(f"""
SELECT
  pm.policy_number,
  pm.business_type,
  pm.master_policy_number,
  pm.application_id,
  pm.application_no,
  pm.business_model,
  CASE WHEN pp.si_type = 'Family First' THEN 'Family_First' ELSE pp.si_type END AS si_type,
  'RETAIL' AS product_type,
  pm.customer_id,
  pm.cont_no,
  pm.cont_yymm,
  pm.renew_year_no,
  pm.product_code,
  pp.product_name,
  pm.policy_issuance_date,
  TRIM(UPPER(pm.channel_name)) AS channel_name,
  pm.sub_channel_name,
  pm.source_application,
  pm.entity_name,
  pm.net_premium,
  pm.create_datetime_src AS create_datetime_src,
  pm.upd_datetime_src,
  pm.replicationdatetime,
  CASE WHEN pm.policy_si > 100000000 THEN 0 ELSE COALESCE(pm.policy_si, 0) END AS policy_si,
  pm.plan_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
INNER JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS pp
  ON pm.policy_number = pp.policy_number
WHERE
  pm.business_model = 'B2C'
  AND pm.source_application <> 'OHI'
  AND (
    pp.creation_date_and_time BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR pp.last_updated_date_and_time BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['policy_number', 'business_type', 'master_policy_number', 'application_id', 'application_no', 'business_model', 'si_type', 'product_type', 'customer_id', 'cont_no', 'cont_yymm', 'renew_year_no', 'product_code', 'product_name', 'policy_issuance_date', 'channel_name', 'sub_channel_name', 'source_application', 'entity_name', 'net_premium', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'policy_si', 'plan_id'])
    df_row3 = talend_schema(df_row3, [('policy_number', 'String'), ('business_type', 'String'), ('master_policy_number', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('business_model', 'String'), ('si_type', 'String'), ('product_type', 'String'), ('customer_id', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('renew_year_no', 'String'), ('product_code', 'String'), ('product_name', 'String'), ('policy_issuance_date', 'Date'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('source_application', 'String'), ('entity_name', 'String'), ('net_premium', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('policy_si', 'BigDecimal'), ('plan_id', 'String')])
    # --- tPostgresqlInput tDBInput_9 (geography_mapping)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row4 = by_position(read_sql(f"""
SELECT
  geography_rating,
  TRIM(UPPER(geography_key)) AS geography_key
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.geography_mapping
"""), ['geography_rating', 'geography_key'])
    df_row4 = talend_schema(df_row4, [('geography_rating', 'String'), ('geography_key', 'String')])
    # --- tMap tMap_4
    _m = df_row3.alias('row3')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row3.cont_no")).eqNullSafe(F.col("row2.cont_no")), 'left')
    _lk = df_row6.alias('row6')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row3.plan_id")).eqNullSafe(F.col("row6.plan_id")), 'left')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['geography_key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(((((~ISNULL(F.col("row6.prod_type"))) & F.coalesce(UPCASE(TRIM(F.col("row6.prod_type"))) == F.lit('GTPA'), F.lit(False))) | ((~ISNULL(F.col("row6.prod_type"))) & F.coalesce(UPCASE(TRIM(F.col("row6.prod_type"))) == F.lit('GTRM'), F.lit(False)))) | ((~ISNULL(F.col("row6.prod_type"))) & F.coalesce(UPCASE(TRIM(F.col("row6.prod_type"))) == F.lit('GTCC'), F.lit(False)))), concat_java(F.when(ISNULL(F.col("row2.corr_ccity_code")), F.lit('')).otherwise(UPCASE(TRIM(F.col("row2.corr_ccity_code")))), F.when(ISNULL(F.col("row2.corr_cstate_code")), F.lit('')).otherwise(UPCASE(TRIM(F.col("row2.corr_cstate_code")))))).otherwise(concat_java(F.when(ISNULL(F.col("row2.city_name")), F.lit('')).otherwise(UPCASE(TRIM(F.col("row2.city_name")))), F.when(ISNULL(F.col("row2.state_name")), F.lit('')).otherwise(UPCASE(TRIM(F.col("row2.state_name"))))))).eqNullSafe(F.col("row4.geography_key")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row3.application_no")).eqNullSafe(F.col("row7.application_number")), 'left')
    df_copyOfout1 = _m.select(
    F.col("row3.policy_number").alias('policy_number'),
    F.col("row3.business_type").alias('business_type'),
    F.col("row3.master_policy_number").alias('master_policy_number'),
    F.col("row3.application_id").alias('application_id'),
    F.col("row3.application_no").alias('application_no'),
    F.col("row3.business_model").alias('business_model'),
    F.col("row6.si_type").alias('si_type'),
    F.col("row3.product_type").alias('product_type'),
    F.col("row3.customer_id").alias('customer_id'),
    F.col("row3.cont_no").alias('cont_no'),
    F.col("row3.cont_yymm").alias('cont_yymm'),
    F.col("row3.renew_year_no").alias('renew_year_no'),
    F.col("row3.product_code").alias('product_code'),
    F.col("row3.product_name").alias('product_name'),
    F.col("row3.policy_issuance_date").alias('policy_issuance_date'),
    F.when(ISNULL(F.col("row7.port_flag")), F.lit(False)).otherwise(F.col("row7.port_flag")).alias('port_flag'),
    F.col("row3.channel_name").alias('channel_name'),
    F.col("row3.sub_channel_name").alias('sub_channel_name'),
    F.col("row3.source_application").alias('source_application'),
    F.col("row3.entity_name").alias('entity_name'),
    F.col("row3.net_premium").alias('net_premium'),
    F.col("row3.create_datetime_src").alias('create_datetime_src'),
    F.col("row3.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row3.replicationdatetime").alias('replicationdatetime'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('N').alias('deletion_status'),
    F.when(ISNULL(F.col("row4.geography_rating")), F.lit('ROI')).otherwise(F.col("row4.geography_rating")).alias('geography_rating'),
    F.col("row6.deduct_amount").alias('deduct_amount'),
    F.col("row3.policy_si").alias('policy_si'),
    F.col("row6.acure_care_opted").alias('acure_care_opted'),
    F.col("row2.city_name").alias('city_name'),
    F.col("row2.state_name").alias('state_name')
)
    # --- tPostgresqlOutput tDBOutput_9 (policy_score_b2c_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_copyOfout1.select(F.col("policy_number").alias("policy_number"), F.col("business_type").alias("business_type"), F.col("master_policy_number").alias("master_policy_number"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("business_model").alias("business_model"), F.col("si_type").alias("si_type"), F.col("product_type").alias("product_type"), F.col("customer_id").alias("customer_id"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("renew_year_no").alias("renew_year_no"), F.col("product_code").alias("product_code"), F.col("product_name").alias("product_name"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("port_flag").alias("port_flag"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("source_application").alias("source_application"), F.col("entity_name").alias("entity_name"), F.col("net_premium").alias("net_premium"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("geography_rating").alias("geography_rating"), F.col("deduct_amount").alias("deduct_amount"), F.col("policy_si").alias("policy_si"), F.col("acure_care_opted").alias("acure_care_opted"), F.col("city_name").alias("city_name"), F.col("state_name").alias("state_name")), _t, 'INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_10()  # SUBJOB_OK tDBInput_8 -> tDBInput_10

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_9_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_9_NB_LINE_UPDATED')

def sj_tDBInput_10():
    """Talend subjob starting at tDBInput_10."""
    globalMap["__current_component"] = 'tDBInput_10'
    # --- tPostgresqlInput tDBInput_10 (policy_score_b2c_delta)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row5 = by_position(read_sql(f"""
WITH subchannel_channel AS (
  SELECT
    UPPER(TRIM(product_ma)) AS product_ma,
    CAST(deductible_min_limit AS DECIMAL) AS deductible_min_limit,
    CAST(deductible_max_limit AS DECIMAL) AS deductible_max_limit,
    UPPER(TRIM(plan_type)) AS plan_type,
    COALESCE(CAST(si_min_limit AS DECIMAL), 0) AS si_min_limit,
    COALESCE(CAST(si_max_limit AS DECIMAL), 0) AS si_max_limit,
    CASE WHEN port_flag = 'Y' THEN TRUE ELSE FALSE END AS port_flag,
    UPPER(TRIM(city_ma)) AS city_ma,
    UPPER(TRIM(channel)) AS channel,
    score
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.policy_score_grid
  WHERE
    TRIM(UPPER(channel)) <> 'OTHERS'
), others AS (
  SELECT
    UPPER(TRIM(product_ma)) AS product_ma,
    CAST(deductible_min_limit AS DECIMAL) AS deductible_min_limit,
    CAST(deductible_max_limit AS DECIMAL) AS deductible_max_limit,
    UPPER(TRIM(plan_type)) AS plan_type,
    COALESCE(CAST(si_min_limit AS DECIMAL), 0) AS si_min_limit,
    COALESCE(CAST(si_max_limit AS DECIMAL), 0) AS si_max_limit,
    CASE WHEN port_flag = 'Y' THEN TRUE ELSE FALSE END AS port_flag,
    UPPER(TRIM(city_ma)) AS city_ma,
    UPPER(TRIM(channel)) AS channel,
    score
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.policy_score_grid
  WHERE
    TRIM(UPPER(channel)) = 'OTHERS'
)
SELECT
  a.business_type,
  a.policy_number,
  a.master_policy_number,
  a.application_id,
  a.application_no,
  a.business_model,
  a.si_type,
  a.product_type,
  a.customer_id,
  a.cont_no,
  a.cont_yymm,
  a.renew_year_no,
  a.product_code,
  a.product_name,
  a.policy_issuance_date,
  a.port_flag,
  a.channel_name,
  a.sub_channel_name,
  a.net_premium,
  CASE
    WHEN a.acure_care_opted = 'Y'
    THEN '1'
    WHEN b.score IS NOT NULL
    THEN b.score
    WHEN c.score IS NOT NULL
    THEN c.score
    WHEN d.score IS NOT NULL
    THEN d.score
    ELSE '-1'
  END AS policy_score,
  a.create_datetime_src,
  a.upd_datetime_src,
  a.replicationdatetime,
  a.entity_name,
  a.deletion_status,
  a.source_application,
  a.geography_rating,
  a.deduct_amount,
  a.policy_si,
  a.acure_care_opted,
  a.city_name,
  a.state_name,
  a.creation_date_and_time,
  a.last_updated_date_and_time
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_score_b2c_delta AS a
LEFT JOIN subchannel_channel AS b
  ON UPPER(TRIM(a.product_name)) = b.product_ma
  AND TRIM(UPPER(a.si_type)) = b.plan_type
  AND a.port_flag = b.port_flag
  AND UPPER(TRIM(a.geography_rating)) = b.city_ma
  AND UPPER(TRIM(a.sub_channel_name)) = b.channel
  AND b.si_min_limit <= a.policy_si
  AND b.si_max_limit >= a.policy_si
  AND b.deductible_min_limit <= a.deduct_amount
  AND b.deductible_max_limit >= a.deduct_amount
LEFT JOIN subchannel_channel AS c
  ON UPPER(TRIM(a.product_name)) = c.product_ma
  AND TRIM(UPPER(a.si_type)) = c.plan_type
  AND a.port_flag = c.port_flag
  AND UPPER(TRIM(a.geography_rating)) = c.city_ma
  AND UPPER(TRIM(a.channel_name)) = c.channel
  AND c.si_min_limit <= a.policy_si
  AND c.si_max_limit >= a.policy_si
  AND c.deductible_min_limit <= a.deduct_amount
  AND c.deductible_max_limit >= a.deduct_amount
LEFT JOIN others AS d
  ON UPPER(TRIM(a.product_name)) = d.product_ma
  AND TRIM(UPPER(a.si_type)) = d.plan_type
  AND a.port_flag = d.port_flag
  AND UPPER(TRIM(a.geography_rating)) = d.city_ma
  AND d.si_min_limit <= a.policy_si
  AND d.si_max_limit >= a.policy_si
  AND d.deductible_min_limit <= a.deduct_amount
  AND d.deductible_max_limit >= a.deduct_amount
"""), ['business_type', 'policy_number', 'master_policy_number', 'application_id', 'application_no', 'business_model', 'si_type', 'product_type', 'customer_id', 'cont_no', 'cont_yymm', 'renew_year_no', 'product_code', 'product_name', 'policy_issuance_date', 'port_flag', 'channel_name', 'sub_channel_name', 'net_premium', 'policy_score', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'entity_name', 'deletion_status', 'source_application', 'geography_rating', 'deduct_amount', 'policy_si', 'acure_care_opted', 'city_name', 'state_name', 'creation_date_and_time', 'last_updated_date_and_time'])
    df_row5 = talend_schema(df_row5, [('business_type', 'String'), ('policy_number', 'String'), ('master_policy_number', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('business_model', 'String'), ('si_type', 'String'), ('product_type', 'String'), ('customer_id', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('renew_year_no', 'String'), ('product_code', 'String'), ('product_name', 'String'), ('policy_issuance_date', 'Date'), ('port_flag', 'Boolean'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('net_premium', 'BigDecimal'), ('policy_score', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('entity_name', 'String'), ('deletion_status', 'String'), ('source_application', 'String'), ('geography_rating', 'String'), ('deduct_amount', 'BigDecimal'), ('policy_si', 'BigDecimal'), ('acure_care_opted', 'String'), ('city_name', 'String'), ('state_name', 'String'), ('creation_date_and_time', 'Date'), ('last_updated_date_and_time', 'Date')])
    # --- tMap tMap_5
    _m = df_row5.alias('row5')
    df_copyOfout2 = _m.select(
    F.col("row5.business_type").alias('business_type'),
    F.col("row5.policy_number").alias('policy_number'),
    F.col("row5.master_policy_number").alias('master_policy_number'),
    F.col("row5.application_id").alias('application_id'),
    F.col("row5.application_no").alias('application_no'),
    F.col("row5.business_model").alias('business_model'),
    F.col("row5.si_type").alias('si_type'),
    F.col("row5.product_type").alias('product_type'),
    F.col("row5.customer_id").alias('customer_id'),
    F.col("row5.cont_no").alias('cont_no'),
    F.col("row5.cont_yymm").alias('cont_yymm'),
    F.col("row5.renew_year_no").alias('renew_year_no'),
    F.col("row5.product_code").alias('product_code'),
    F.col("row5.product_name").alias('product_name'),
    F.col("row5.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row5.port_flag").alias('port_flag'),
    F.col("row5.channel_name").alias('channel_name'),
    F.col("row5.sub_channel_name").alias('sub_channel_name'),
    F.col("row5.net_premium").alias('net_premium'),
    F.col("row5.policy_score").alias('policy_score'),
    F.col("row5.create_datetime_src").alias('create_datetime_src'),
    F.col("row5.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row5.replicationdatetime").alias('replicationdatetime'),
    F.col("row5.entity_name").alias('entity_name'),
    F.col("row5.deletion_status").alias('deletion_status'),
    F.col("row5.source_application").alias('source_application'),
    F.col("row5.geography_rating").alias('geography_rating'),
    F.col("row5.deduct_amount").alias('deduct_amount'),
    F.col("row5.policy_si").alias('policy_si'),
    F.col("row5.acure_care_opted").alias('acure_care_opted'),
    F.col("row5.city_name").alias('city_name'),
    F.col("row5.state_name").alias('state_name'),
    F.col("row5.last_updated_date_and_time").alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_10 (policy_score)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout2.select(F.col("business_type").alias("business_type"), F.col("policy_number").alias("policy_number"), F.col("master_policy_number").alias("master_policy_number"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("business_model").alias("business_model"), F.col("si_type").alias("si_type"), F.col("product_type").alias("product_type"), F.col("customer_id").alias("customer_id"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("renew_year_no").alias("renew_year_no"), F.col("product_code").alias("product_code"), F.col("product_name").alias("product_name"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("port_flag").alias("port_flag"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("net_premium").alias("net_premium"), F.col("policy_score").alias("policy_score"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("entity_name").alias("entity_name"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("geography_rating").alias("geography_rating"), F.col("deduct_amount").alias("deduct_amount"), F.col("policy_si").alias("policy_si"), F.col("acure_care_opted").alias("acure_care_opted"), F.col("city_name").alias("city_name"), F.col("state_name").alias("state_name"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE_OR_INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v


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
