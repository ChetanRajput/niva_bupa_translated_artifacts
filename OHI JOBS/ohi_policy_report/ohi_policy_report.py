# Databricks notebook source
# Translated from Talend job ohi_policy_report 1.2 (OHI JOBS/ohi_policy_report/process/ohi_policy_report_1.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ohi_policy_report'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'dbclass': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'saltkey': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'toemail': 'String',
 'last_load_date': 'String',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'incremental_end_datetime': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String',
 'environment': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'dbclass': '',
 'dbdatabase': '',
 'dbschema': '',
 'dbservicename': '',
 'enddateload': '',
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'saltkey': '',
 'startdateload': '',
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_ohi',
 'toemail': None,
 'last_load_date': '',
 'load_from_date': '',
 'source_system': 'OHI_POLICY',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'OHI_POLICY',
 'table_name': '',
 'target_table_name': 'ohi_policy_report',
 'incremental_end_datetime': '',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_ohi_policy_report.csv"',
 'environment': 'prod'}  # non-secret values from the Talend context file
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
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    context.source_table_name = 'mbh_policyBase'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_4()  # SUBJOB_OK tJava_1 -> tJava_4

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (data_lake)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # SUBJOB_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_1()  # COMPONENT_OK tSendMail_1 -> tDie_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # SUBJOB_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # COMPONENT_OK tSendMail_2 -> tDie_2

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_4 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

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
) AS ab /* select '2025-08-20 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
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

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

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
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tJavaRow tJavaRow_3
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
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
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

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('connection failed', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('connection failed', 4)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (ohi_policy_member)
    df_row1 = by_position(read_sql(f"""
WITH `PREMIUM_TRANSACTION` AS (
  SELECT
    `POLICY_NUMBER`,
    `INSURABLE_ENTITY_CODE`,
    SUM(`AMOUNT`) AS `SUM_of_GROSSPREMIUMAMOUNT`,
    SUM(CASE WHEN `COMPONENT_CODE` = 'ADJ_PERSONAL_ACCIDENT' THEN `AMOUNT` ELSE 0 END) AS `SUM_of_PA_PREMIUM`,
    SUM(CASE WHEN `INSURABLE_ENTITY_CODE` IS NOT NULL THEN `AMOUNT` ELSE 0 END) AS `SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN`
  FROM `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_policy_premium_transaction
  WHERE
    `GENERAL_LEDGER_ACCOUNT` IN (90191080, 61011010)
    AND /* AND \"INSURABLE_ENTITY_CODE\" IS NOT NULL */ `FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_MESSAGE_HANDLED_DATETIME` < CURRENT_DATE
  GROUP BY
    `POLICY_NUMBER`,
    `INSURABLE_ENTITY_CODE`
)
SELECT
  CAST(pm.`POLICY_NUMBER` AS STRING) AS `POLICYNO`,
  CAST(pm.`MEMBER_ID` AS STRING) AS `MEMBERSHIPNO`,
  CASE pm.`POLICY_TERM`
    WHEN '1-Year'
    THEN 'Yearly'
    WHEN '2-Year'
    THEN '2Yrs'
    WHEN '3-Year'
    THEN '3Yrs'
    WHEN '4-Year'
    THEN '4Yrs'
    WHEN '5-Year'
    THEN '5Yrs'
    ELSE pm.`POLICY_TERM`
  END AS `BILLCYCLE`,
  CAST(pm.`Policy_START_DATE` AS DATE) AS `p_st_date`,
  CASE
    WHEN pm.`POLICY_STATUS` = 'CANCELLED'
    THEN CAST(pm.policy_cancellation_effective_date AS DATE)
    ELSE CAST(pm.`Policy_END_DATE` AS DATE)
  END AS `p_end_date`, /*    pm.\"Policy_END_DATE\"::DATE AS \"p_end_date\", */
  CAST(pm.`Policy_START_DATE` AS DATE) AS `RCD`,
  CASE
    WHEN pm.`Memb_End_DT` IS NOT NULL
    THEN pm.`Memb_End_DT`
    ELSE CAST(pm.`Policy_END_DATE` AS DATE)
  END AS `m_end_date_adj`, /* pm.\"Policy_END_DATE\"::DATE AS \"m_end_date_adj\", */
  pm.new_product_name AS `PRODUCT`, /*    'RA3.0' AS \"PRODUCT\", */ /*    SUBSTRING(pm.\"PRODUCT_NAME\", 14, 8) AS \"PLAN_SGP\", */
  pm.`PRODUCT_NAME` AS `PLAN_SGP`,
  CASE
    WHEN pm.`PRODUCT_NAME` LIKE '%DIAMOND%'
    THEN 'DIAMOND'
    WHEN pm.`PRODUCT_NAME` LIKE '%GOLD%'
    THEN 'GOLD'
    WHEN pm.`PRODUCT_NAME` LIKE '%PLATINUM%'
    THEN 'PLATINUM'
    WHEN pm.`PRODUCT_NAME` LIKE '%TITANIUM%'
    THEN 'TITANIUM'
  END AS `PLAN_SGP2`,
  CASE
    WHEN EXTRACT(MONTH FROM pm.`Policy_START_DATE`) > 3
    THEN DATE_FORMAT(pm.`Policy_START_DATE`, 'yy') || '-' || DATE_FORMAT(pm.`Policy_START_DATE` + INTERVAL '1' YEAR, 'yy')
    ELSE DATE_FORMAT(pm.`Policy_START_DATE` - INTERVAL '1' YEAR, 'yy') || '-' || DATE_FORMAT(pm.`Policy_START_DATE`, 'yy')
  END AS `UW_YEAR_rcd`,
  DATE_FORMAT(pm.`Policy_START_DATE`, 'MM') AS `UW_MONTH`,
  CASE
    WHEN EXTRACT(MONTH FROM pm.`Policy_START_DATE`) > 3
    THEN DATE_FORMAT(pm.`Policy_START_DATE`, 'yy') || '-' || DATE_FORMAT(pm.`Policy_START_DATE` + INTERVAL '1' YEAR, 'yy')
    ELSE DATE_FORMAT(pm.`Policy_START_DATE` - INTERVAL '1' YEAR, 'yy') || '-' || DATE_FORMAT(pm.`Policy_START_DATE`, 'yy')
  END AS `UW_YEAR_p`,
  CAST((
    CASE
      WHEN CAST(pm.`Policy_START_DATE` AS DATE) >= LEAST(CAST(pm.`DOB` AS DATE), CAST(pm.`Policy_START_DATE` AS DATE))
      THEN YEAR(CAST(pm.`Policy_START_DATE` AS DATE)) - YEAR(LEAST(CAST(pm.`DOB` AS DATE), CAST(pm.`Policy_START_DATE` AS DATE))) - CASE
        WHEN DATE_FORMAT(CAST(pm.`Policy_START_DATE` AS DATE), 'MMddHHmmss') < DATE_FORMAT(LEAST(CAST(pm.`DOB` AS DATE), CAST(pm.`Policy_START_DATE` AS DATE)), 'MMddHHmmss')
        THEN 1
        ELSE 0
      END
      ELSE -(
        YEAR(LEAST(CAST(pm.`DOB` AS DATE), CAST(pm.`Policy_START_DATE` AS DATE))) - YEAR(CAST(pm.`Policy_START_DATE` AS DATE)) - CASE
          WHEN DATE_FORMAT(LEAST(CAST(pm.`DOB` AS DATE), CAST(pm.`Policy_START_DATE` AS DATE)), 'MMddHHmmss') < DATE_FORMAT(CAST(pm.`Policy_START_DATE` AS DATE), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
      )
    END
  ) AS INT) AS `AGE_ON_PI`,
  ld.`SOURCE_DESCR`,
  ld.`AGENT_CODE`,
  ld.`Agent_NAME`,
  ld.`POLICY_FREQUENCY_DESCR`,
  COALESCE(ld.`PORTABILITY_OPTED_DESCR`, 'No') AS `port_flag`,
  UPPER(TRIM(ld.`POLICYHOLDER_CITY`)) AS `CITY`,
  ld.`COVERAGETYPE` AS `Family_Type`,
  'B2C' AS `LOB_INT`,
  ld.`AM_RM_CODE` AS `Sales_person`,
  ld.`AM_RM_NAME` AS `Sales_person_name`,
  ps.`SUM_INSURED` AS `PLAN_LIMIT`,
  pm.`DOB` AS `DATEOFBIRTH`, /*    ld.\"POLICYHOLDER_DOB\" AS \"DATEOFBIRTH\", */
  COALESCE(pt.`SUM_of_GROSSPREMIUMAMOUNT`, 0) AS `SUM_of_GROSSPREMIUMAMOUNT`,
  COALESCE(pt.`SUM_of_PA_PREMIUM`, 0) AS `SUM_of_PA_PREMIUM`,
  COALESCE(pm.`PA_SI`, 0) AS `PA_BENEFIT_LIMIT`,
  pm.`CODE` AS `CONTRACTNO`,
  ROUND(
    CAST(GREATEST(0, (
      (
        pm.`PA_SI` * 0.96
      ) - 5000000
    ) / NULLIF(pm.`PA_SI`, 0)) AS DECIMAL),
    2
  ) AS `FACTOR`,
  ld.`ADULTS_COVERED` || 'A' || CASE WHEN ld.`CHILD_COVERED` > 0 THEN ld.`CHILD_COVERED` || 'C' ELSE '' END AS `FAMILY_COMINATION`,
  CASE WHEN pm.`PA_SI` > 0 THEN 'Y' ELSE 'N' END AS `PA_OPTED_FLAG`,
  ld.channel_name,
  ld.sub_channel_name,
  ld.`ROOM_RENT_MODIFICATION` AS `BED_TYPE`,
  ROW_NUMBER() OVER (PARTITION BY pm.`POLICY_NUMBER` ORDER BY CAST(pm.`DOB` AS DATE) ASC NULLS LAST) AS `RN`,
  pm.`Memb_Start_DT` AS m_st_date,
  pm.`Memb_End_DT` AS m_end_date,
  COALESCE(pt.`SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN`, 0) AS `SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN`,
  CURRENT_TIMESTAMP() AS `LAST_UPDATED_DATE_AND_TIME`
FROM `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_policy_member AS pm
LEFT JOIN `PREMIUM_TRANSACTION` AS pt
  ON pm.`POLICY_NUMBER` = pt.`POLICY_NUMBER`
  AND pm.`MEMBER_ID` = pt.`INSURABLE_ENTITY_CODE`
LEFT JOIN `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_login_data AS ld
  ON CAST(pm.`POLICY_NUMBER` AS STRING) = CAST(ld.`POLICY_NUMBER` AS STRING)
LEFT JOIN `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_policy_suminsured AS ps
  ON pm.`POLICY_NUMBER` = ps.`POLICY_NUMBER`
WHERE
  pm.`POLICY_NUMBER` IS NOT NULL /* AND pm.\"Policy_START_DATE\"< CURRENT_DATE */
"""), ['POLICYNO', 'MEMBERSHIPNO', 'BILLCYCLE', 'p_st_date', 'p_end_date', 'RCD', 'm_end_date_adj', 'PRODUCT', 'PLAN_SGP', 'PLAN_SGP2', 'UW_YEAR_rcd', 'UW_MONTH', 'UW_YEAR_p', 'AGE_ON_PI', 'SOURCE_DESCR', 'AGENT_CODE', 'Agent_NAME', 'POLICY_FREQUENCY_DESCR', 'port_flag', 'CITY', 'Family_Type', 'LOB_INT', 'Sales_person', 'Sales_person_name', 'PLAN_LIMIT', 'DATEOFBIRTH', 'SUM_of_GROSSPREMIUMAMOUNT', 'SUM_of_PA_PREMIUM', 'PA_BENEFIT_LIMIT', 'CONTRACTNO', 'FACTOR', 'FAMILY_COMINATION', 'PA_OPTED_FLAG', 'channel_name', 'sub_channel_name', 'BED_TYPE', 'RN', 'm_st_date', 'm_end_date', 'SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN', 'LAST_UPDATED_DATE_AND_TIME'])
    df_row1 = talend_schema(df_row1, [('POLICYNO', 'String'), ('MEMBERSHIPNO', 'String'), ('BILLCYCLE', 'String'), ('p_st_date', 'Date'), ('p_end_date', 'Date'), ('RCD', 'Date'), ('m_end_date_adj', 'Date'), ('PRODUCT', 'String'), ('PLAN_SGP', 'String'), ('PLAN_SGP2', 'String'), ('UW_YEAR_rcd', 'String'), ('UW_MONTH', 'String'), ('UW_YEAR_p', 'String'), ('AGE_ON_PI', 'Integer'), ('SOURCE_DESCR', 'String'), ('AGENT_CODE', 'String'), ('Agent_NAME', 'String'), ('POLICY_FREQUENCY_DESCR', 'String'), ('port_flag', 'String'), ('CITY', 'String'), ('Family_Type', 'String'), ('LOB_INT', 'String'), ('Sales_person', 'String'), ('Sales_person_name', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('DATEOFBIRTH', 'Date'), ('SUM_of_GROSSPREMIUMAMOUNT', 'BigDecimal'), ('SUM_of_PA_PREMIUM', 'BigDecimal'), ('PA_BENEFIT_LIMIT', 'BigDecimal'), ('CONTRACTNO', 'BigDecimal'), ('FACTOR', 'BigDecimal'), ('FAMILY_COMINATION', 'String'), ('PA_OPTED_FLAG', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('BED_TYPE', 'String'), ('RN', 'Integer'), ('m_st_date', 'Date'), ('m_end_date', 'Date'), ('SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN', 'BigDecimal'), ('LAST_UPDATED_DATE_AND_TIME', 'Date')])
    # --- tPostgresqlInput tDBInput_3 (CN_DN_PREMIUM)
    df_row5 = by_position(read_sql(f"""
SELECT
  `POLICY_NUMBER`,
  SUM(`AMOUNT`) AS `SUM_of_GROSSPREMIUMAMOUNT`
FROM `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_policy_premium_transaction
WHERE
  `GENERAL_LEDGER_ACCOUNT` IN (90191080, 61011010)
  AND `INSURABLE_ENTITY_CODE` IS NULL
/* AND \"POLICY_NUMBER\"='60000364202500' */
GROUP BY
  `POLICY_NUMBER`
"""), ['POLICY_NUMBER', 'SUM_of_GROSSPREMIUMAMOUNT'])
    df_row5 = talend_schema(df_row5, [('POLICY_NUMBER', 'String'), ('SUM_of_GROSSPREMIUMAMOUNT', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_4 (policy_master)
    df_row7 = by_position(read_sql(f"""
SELECT
  policy_number,
  sourcing_segment_name,
  sourcing_sub_segment_name
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'OHI'
  AND (
    sourcing_segment_name IS NOT NULL OR sourcing_sub_segment_name IS NOT NULL
  ) /* and policy_number='60000364202500' */
"""), ['policy_number', 'sourcing_segment_name', 'sourcing_sub_segment_name'])
    df_row7 = talend_schema(df_row7, [('policy_number', 'String'), ('sourcing_segment_name', 'String'), ('sourcing_sub_segment_name', 'String')])
    # --- tPostgresqlInput tDBInput_5 (ohi_city_master)
    df_row8 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(city)) AS city,
  zone
FROM `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_city_master
"""), ['city', 'zone'])
    df_row8 = talend_schema(df_row8, [('city', 'String'), ('zone', 'Integer')])
    # --- tPostgresqlInput tDBInput_6 (ohi_policy_score_grid)
    df_row11 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(`KEY`)) AS key,
  `SCORE`
FROM `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_policy_score_grid
"""), ['key', 'SCORE'])
    df_row11 = talend_schema(df_row11, [('key', 'String'), ('SCORE', 'Integer')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['city'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.CITY")).eqNullSafe(F.col("row8.city")), 'left')
    _lk = df_row5.alias('row5')
    _lk = dedupe_lookup(_lk, ['POLICY_NUMBER'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.POLICYNO")).eqNullSafe(F.col("row5.POLICY_NUMBER")) & F.coalesce((F.col("row1.RN") == F.lit(1)), F.lit(False)), 'left')
    _m = _m.withColumn("__var_SI", F.when((F.col("row1.PLAN_LIMIT").isNotNull() & (jcompare_col(F.col("row1.PLAN_LIMIT"), F.lit(Decimal(str('500000')))) == F.lit(0))), F.lit('5L')).otherwise(F.when((F.col("row1.PLAN_LIMIT").isNotNull() & (jcompare_col(F.col("row1.PLAN_LIMIT"), F.lit(Decimal(str('1000000')))) == F.lit(0))), F.lit('10L')).otherwise(F.when((F.col("row1.PLAN_LIMIT").isNotNull() & (jcompare_col(F.col("row1.PLAN_LIMIT"), F.lit(Decimal(str('999999999')))) == F.lit(0))), F.lit('ULT')).otherwise(F.lit(None)))))
    _m = _m.withColumn("__var_AGE_BAND", F.when(F.col("row1.AGE_ON_PI").isNull(), F.lit(None)).otherwise(F.when(((F.col("row1.AGE_ON_PI") >= F.lit(0)) & (F.col("row1.AGE_ON_PI") <= F.lit(2))), F.lit('0-2 yrs')).otherwise(F.when(((F.col("row1.AGE_ON_PI") >= F.lit(3)) & (F.col("row1.AGE_ON_PI") <= F.lit(17))), F.lit('3-17 yrs')).otherwise(F.when(((F.col("row1.AGE_ON_PI") >= F.lit(18)) & (F.col("row1.AGE_ON_PI") <= F.lit(25))), F.lit('18-25 yrs')).otherwise(F.when(((F.col("row1.AGE_ON_PI") >= F.lit(26)) & (F.col("row1.AGE_ON_PI") <= F.lit(35))), F.lit('26-35 yrs')).otherwise(F.when(((F.col("row1.AGE_ON_PI") >= F.lit(36)) & (F.col("row1.AGE_ON_PI") <= F.lit(45))), F.lit('36-45 yrs')).otherwise(F.when(((F.col("row1.AGE_ON_PI") >= F.lit(46)) & (F.col("row1.AGE_ON_PI") <= F.lit(60))), F.lit('46-60 yrs')).otherwise(F.when(((F.col("row1.AGE_ON_PI") >= F.lit(61)) & (F.col("row1.AGE_ON_PI") <= F.lit(70))), F.lit('61-70 yrs')).otherwise(F.when((F.col("row1.AGE_ON_PI") > F.lit(70)), F.lit('Above 70 yrs')).otherwise(F.lit('Unknown')))))))))))
    _m = _m.withColumn("__var_score_channel", F.when((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('ADVISOR'), F.lit(False)) | F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('AGENCY'), F.lit(False))), F.lit('Agency')).otherwise(F.when((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('BANCA'), F.lit(False)) & F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('IDFC'), F.lit(False))), F.lit('Other Banca')).otherwise(F.when((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('NBFC'), F.lit(False)) & F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('BAJAJ'), F.lit(False))), F.lit('Other Banca')).otherwise(F.when((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('BANCA'), F.lit(False)) & F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('SHIVALIK BANK'), F.lit(False))), F.lit('Other Banca')).otherwise(F.when((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('DIGITAL PARTNERSHIPS'), F.lit(False)) & F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('WEB AGGREGATOR(POLICY BAAZAR)'), F.lit(False))), F.lit('Digital Partnership')).otherwise(F.when((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('BANCA'), F.lit(False)) & F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('DB'), F.lit(False))), F.lit('Other Banca')).otherwise(F.when((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('BANCA'), F.lit(False)) & F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('HDFC'), F.lit(False))), F.lit('HDFC')).otherwise(F.when((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('BANCA'), F.lit(False)) & F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('AXIS'), F.lit(False))), F.lit('Axis')).otherwise(F.when(((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('BANCA'), F.lit(False)) & (~F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('AXIS'), F.lit(False)))) & (~F.coalesce(F.when(F.col("row1.sub_channel_name").isNotNull(), F.upper(TRIM(F.col("row1.sub_channel_name")))).otherwise(F.lit('')) == F.lit('HDFC'), F.lit(False)))), F.lit('Other Banca')).otherwise(F.when(F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('NBFC'), F.lit(False)), F.lit('Other Banca')).otherwise(F.when(F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('DIGITAL PARTNERSHIPS'), F.lit(False)), F.lit('Digital Partnership')).otherwise(F.when(((F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('TELESALES'), F.lit(False)) | F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('ONLINE'), F.lit(False))) | F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('DST'), F.lit(False))), F.lit('SBU')).otherwise(F.when(F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('TPD'), F.lit(False)), F.lit('TPD')).otherwise(F.when(F.coalesce(F.when(F.col("row1.channel_name").isNotNull(), F.upper(TRIM(F.col("row1.channel_name")))).otherwise(F.lit('')) == F.lit('WEB AGGREGATOR'), F.lit(False)), F.lit('Digital Partnership')).otherwise(F.lit(None))))))))))))))))
    df_out1 = _m.select(
    F.col("row1.POLICYNO").alias('POLICYNO'),
    F.col("row1.MEMBERSHIPNO").alias('MEMBERSHIPNO'),
    F.col("row1.BILLCYCLE").alias('BILLCYCLE'),
    F.col("row1.p_st_date").alias('p_st_date'),
    F.col("row1.p_end_date").alias('p_end_date'),
    F.col("row1.RCD").alias('RCD'),
    F.col("row1.m_end_date_adj").alias('m_end_date_adj'),
    F.col("row1.PRODUCT").alias('PRODUCT'),
    F.col("row1.PLAN_SGP").alias('PLAN_SGP'),
    F.col("row1.UW_YEAR_rcd").alias('UW_YEAR_rcd'),
    F.col("row1.UW_MONTH").alias('UW_MONTH'),
    F.col("row1.UW_YEAR_p").alias('UW_YEAR_p'),
    F.col("row1.AGE_ON_PI").alias('AGE_ON_PI'),
    F.col("row1.SOURCE_DESCR").alias('SOURCE_DESCR'),
    F.col("row1.AGENT_CODE").alias('AGENT_CODE'),
    F.col("row1.Agent_NAME").alias('Agent_NAME'),
    F.col("row1.POLICY_FREQUENCY_DESCR").alias('POLICY_FREQUENCY_DESCR'),
    F.col("row1.port_flag").alias('port_flag'),
    F.col("row1.CITY").alias('CITY'),
    F.col("row1.Family_Type").alias('Family_Type'),
    F.col("row1.LOB_INT").alias('LOB_INT'),
    F.col("row1.Sales_person").alias('Sales_person'),
    F.col("row1.Sales_person_name").alias('Sales_person_name'),
    F.col("row1.PLAN_LIMIT").alias('PLAN_LIMIT'),
    F.col("row1.DATEOFBIRTH").alias('DATEOFBIRTH'),
    (F.when(ISNULL(F.col("row1.SUM_of_GROSSPREMIUMAMOUNT")), F.lit(Decimal(0))).otherwise(F.col("row1.SUM_of_GROSSPREMIUMAMOUNT")) + F.when(ISNULL(F.col("row5.SUM_of_GROSSPREMIUMAMOUNT")), F.lit(Decimal(0))).otherwise(F.col("row5.SUM_of_GROSSPREMIUMAMOUNT"))).alias('SUM_of_GROSSPREMIUMAMOUNT'),
    F.col("row1.SUM_of_PA_PREMIUM").alias('SUM_of_PA_PREMIUM'),
    F.col("row5.SUM_of_GROSSPREMIUMAMOUNT").alias('CN_DN_PREMIUM'),
    F.col("row1.PA_BENEFIT_LIMIT").alias('PA_BENEFIT_LIMIT'),
    F.col("row1.CONTRACTNO").alias('CONTRACTNO'),
    F.col("row1.FACTOR").alias('FACTOR'),
    F.col("row1.FAMILY_COMINATION").alias('FAMILY_COMINATION'),
    F.col("row1.PA_OPTED_FLAG").alias('PA_OPTED_FLAG'),
    F.col("row1.channel_name").alias('channel_name'),
    F.col("row1.sub_channel_name").alias('sub_channel_name'),
    F.when(ISNULL(F.col("row8.zone")), F.lit(8)).otherwise(F.col("row8.zone")).alias('zone'),
    F.col("__var_SI").alias('SI'),
    F.col("__var_AGE_BAND").alias('AGE_BAND'),
    F.col("__var_score_channel").alias('score_channel'),
    F.col("row1.BED_TYPE").alias('BED_TYPE'),
    F.col("row1.m_st_date").alias('m_st_date'),
    F.col("row1.m_end_date").alias('m_end_date'),
    F.col("row1.SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN").alias('SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN'),
    F.col("row1.PLAN_SGP2").alias('PLAN_SGP2'),
    F.col("row1.LAST_UPDATED_DATE_AND_TIME").alias('LAST_UPDATED_DATE_AND_TIME')
)
    # --- tMap tMap_3
    _m = df_out1.alias('out1')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (concat_java(concat_java(concat_java(F.when(F.col("out1.score_channel").isNotNull(), F.upper(TRIM(F.col("out1.score_channel")))).otherwise(F.lit('')), F.when(F.col("out1.zone").isNotNull(), F.coalesce(F.col("out1.zone").cast("string"), F.lit("null"))).otherwise(F.lit(''))), F.when(F.col("out1.SI").isNotNull(), F.upper(TRIM(F.col("out1.SI")))).otherwise(F.lit(''))), F.when(F.col("out1.PLAN_SGP2").isNotNull(), F.upper(TRIM(F.col("out1.PLAN_SGP2")))).otherwise(F.lit('')))).eqNullSafe(F.col("row11.key")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.POLICYNO")).eqNullSafe(F.col("row7.policy_number")), 'left')
    df_out2 = _m.select(
    F.col("out1.POLICYNO").alias('POLICYNO'),
    F.col("out1.MEMBERSHIPNO").alias('MEMBERSHIPNO'),
    F.col("out1.BILLCYCLE").alias('BILLCYCLE'),
    F.col("out1.p_st_date").alias('p_st_date'),
    F.col("out1.p_end_date").alias('p_end_date'),
    F.col("out1.RCD").alias('RCD'),
    F.col("out1.m_end_date_adj").alias('m_end_date_adj'),
    F.col("out1.PRODUCT").alias('PRODUCT'),
    F.col("out1.PLAN_SGP").alias('PLAN_SGP'),
    F.col("out1.UW_YEAR_rcd").alias('UW_YEAR_rcd'),
    F.col("out1.UW_MONTH").alias('UW_MONTH'),
    F.col("out1.UW_YEAR_p").alias('UW_YEAR_p'),
    F.col("out1.AGE_ON_PI").alias('AGE_ON_PI'),
    F.col("out1.AGE_BAND").alias('AGE_BAND'),
    F.col("out1.SOURCE_DESCR").alias('SOURCE_DESCR'),
    F.col("out1.AGENT_CODE").alias('AGENT_CODE'),
    F.col("out1.Agent_NAME").alias('Agent_NAME'),
    F.col("out1.POLICY_FREQUENCY_DESCR").alias('POLICY_FREQUENCY_DESCR'),
    F.col("out1.port_flag").alias('port_flag'),
    F.col("out1.CITY").alias('CITY'),
    F.col("out1.Family_Type").alias('Family_Type'),
    F.col("out1.LOB_INT").alias('LOB_INT'),
    F.col("out1.channel_name").alias('channel'),
    F.col("out1.sub_channel_name").alias('sub_channel'),
    F.col("out1.Sales_person").alias('Sales_person'),
    F.col("out1.Sales_person_name").alias('Sales_person_name'),
    F.col("out1.PLAN_LIMIT").alias('PLAN_LIMIT'),
    F.col("out1.DATEOFBIRTH").alias('DATEOFBIRTH'),
    F.col("out1.SUM_of_GROSSPREMIUMAMOUNT").alias('SUM_of_GROSSPREMIUMAMOUNT'),
    F.col("out1.SUM_of_PA_PREMIUM").alias('SUM_of_PA_PREMIUM'),
    F.when(ISNULL(F.col("out1.CN_DN_PREMIUM")), F.lit(Decimal(str('0.0')))).otherwise(F.col("out1.CN_DN_PREMIUM")).alias('CN_DN_PREMIUM'),
    F.col("out1.PA_BENEFIT_LIMIT").alias('PA_BENEFIT_LIMIT'),
    F.col("out1.FACTOR").alias('FACTOR'),
    F.col("out1.CONTRACTNO").alias('CONTRACTNO'),
    F.col("out1.FAMILY_COMINATION").alias('FAMILY_COMINATION'),
    F.col("out1.PA_OPTED_FLAG").alias('PA_OPTED_FLAG'),
    F.col("row11.SCORE").alias('POLICY_SCORE'),
    F.col("out1.BED_TYPE").alias('BED_TYPE'),
    F.col("out1.m_st_date").alias('m_st_date'),
    F.col("out1.m_end_date").alias('m_end_date'),
    F.col("out1.SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN").alias('SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN'),
    F.col("row7.sourcing_segment_name").alias('segment'),
    F.col("row7.sourcing_sub_segment_name").alias('sub_segment'),
    F.col("out1.LAST_UPDATED_DATE_AND_TIME").alias('LAST_UPDATED_DATE_AND_TIME')
)
    # --- tPostgresqlOutput tDBOutput_2 (ohi_policy_report)
    _t = f"nivabupa_{env}_ohi_catalog.nivabupa_ohi_curated.ohi_policy_report_1"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out2.select(F.col("POLICYNO").alias("POLICYNO"), F.col("MEMBERSHIPNO").alias("MEMBERSHIPNO"), F.col("BILLCYCLE").alias("BILLCYCLE"), F.col("p_st_date").alias("p_st_date"), F.col("p_end_date").alias("p_end_date"), F.col("RCD").alias("RCD"), F.col("m_end_date_adj").alias("m_end_date_adj"), F.col("PRODUCT").alias("PRODUCT"), F.col("PLAN_SGP").alias("PLAN_SGP"), F.col("UW_YEAR_rcd").alias("UW_YEAR_rcd"), F.col("UW_MONTH").alias("UW_MONTH"), F.col("UW_YEAR_p").alias("UW_YEAR_p"), F.col("AGE_ON_PI").alias("AGE_ON_PI"), F.col("AGE_BAND").alias("AGE_BAND"), F.col("SOURCE_DESCR").alias("SOURCE_DESCR"), F.col("AGENT_CODE").alias("AGENT_CODE"), F.col("Agent_NAME").alias("Agent_NAME"), F.col("POLICY_FREQUENCY_DESCR").alias("POLICY_FREQUENCY_DESCR"), F.col("port_flag").alias("port_flag"), F.col("CITY").alias("CITY"), F.col("Family_Type").alias("Family_Type"), F.col("LOB_INT").alias("LOB_INT"), F.col("channel").alias("channel"), F.col("sub_channel").alias("sub_channel"), F.col("Sales_person").alias("Sales_person"), F.col("Sales_person_name").alias("Sales_person_name"), F.col("PLAN_LIMIT").alias("PLAN_LIMIT"), F.col("DATEOFBIRTH").alias("DATEOFBIRTH"), F.col("SUM_of_GROSSPREMIUMAMOUNT").alias("SUM_of_GROSSPREMIUMAMOUNT"), F.col("SUM_of_PA_PREMIUM").alias("SUM_of_PA_PREMIUM"), F.col("CN_DN_PREMIUM").alias("CN_DN_PREMIUM"), F.col("PA_BENEFIT_LIMIT").alias("PA_BENEFIT_LIMIT"), F.col("FACTOR").alias("FACTOR"), F.col("CONTRACTNO").alias("CONTRACTNO"), F.col("FAMILY_COMINATION").alias("FAMILY_COMINATION"), F.col("PA_OPTED_FLAG").alias("PA_OPTED_FLAG"), F.col("POLICY_SCORE").alias("POLICY_SCORE"), F.col("BED_TYPE").alias("BED_TYPE"), F.col("m_st_date").alias("m_st_date"), F.col("m_end_date").alias("m_end_date"), F.col("SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN").alias("SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN"), F.col("segment").alias("segment"), F.col("sub_segment").alias("sub_segment"), F.col("LAST_UPDATED_DATE_AND_TIME").alias("LAST_UPDATED_DATE_AND_TIME")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    sj_tDBRow_2()  # SUBJOB_OK tDBInput_2 -> tDBRow_2

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tJava_7()  # COMPONENT_OK tJava_6 -> tJava_7
    sj_tJava_11()  # SUBJOB_OK tJava_6 -> tJava_11

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBRow_3()  # COMPONENT_OK tJava_7 -> tDBRow_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_4()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_4
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12

def sj_tFixedFlowInput_4():
    """Talend subjob starting at tFixedFlowInput_4."""
    globalMap["__current_component"] = 'tFixedFlowInput_4'
    # --- tFixedFlowInput tFixedFlowInput_4
    df_row2 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_8 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row2.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tFixedFlowInput_5()  # COMPONENT_OK tJava_12 -> tFixedFlowInput_5

def sj_tFixedFlowInput_5():
    """Talend subjob starting at tFixedFlowInput_5."""
    globalMap["__current_component"] = 'tFixedFlowInput_5'
    # --- tFixedFlowInput tFixedFlowInput_5
    df_row12 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.incremental_end_datetime),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_9 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row12.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1
    # @@STUB:S577e334d6a@@ sql: postgres-only statement: REFRESH
    raise NotImplementedError("S577e334d6a: tPostgresqlRow tDBRow_1, see todo.json")
    sj_tJava_8()  # SUBJOB_OK tDBRow_1 -> tJava_8

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    print(jstr('MATERIALIZED VIEW REFRESHED:'))

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # @@STUB:Se2cfcb3d92@@ sql: postgres-only statement: REFRESH
    raise NotImplementedError("Se2cfcb3d92: tPostgresqlRow tDBRow_2, see todo.json")
    sj_tDBRow_1()  # COMPONENT_OK tDBRow_2 -> tDBRow_1

def sj_tDBRow_3():
    """Talend subjob starting at tDBRow_3."""
    globalMap["__current_component"] = 'tDBRow_3'
    # --- tPostgresqlRow tDBRow_3
    # 2 statements, run in order
    run_sql(f"""
DELETE FROM `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_policy_report
""")
    run_sql(f"""
WITH keys AS (
  SELECT
    policy_number AS policy_no,
    member_no
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master
  WHERE
    source_application = 'OHI'
), pa_prem AS (
  SELECT
    mbp.policy_number,
    mbp.member_no,
    SUM(mbp.benefit_premium) AS sum_pa
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.member_benefit_premium AS mbp
  JOIN keys AS k
    ON mbp.policy_number = k.policy_no AND mbp.member_no = k.member_no
  WHERE
    mbp.benefit_name = 'Personal Accident'
  GROUP BY
    mbp.policy_number,
    mbp.member_no
), pa_lim AS (
  SELECT
    mbl.policy_number,
    mbl.member_no,
    MAX(CAST(NULLIF(TRIM(mbl.benefit_limit), '') AS DECIMAL)) AS pa_benefit_limit
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.member_benefit_limit AS mbl
  JOIN keys AS k
    ON mbl.policy_number = k.policy_no AND mbl.member_no = k.member_no
  WHERE
    mbl.benefit_name = 'Personal Accident'
  GROUP BY
    mbl.policy_number,
    mbl.member_no
)
INSERT INTO `nivabupa_{env}_ohi_catalog`.nivabupa_ohi_curated.ohi_policy_report
SELECT
  pmm.policy_number AS `POLICYNO`,
  pmm.member_no AS `MEMBERSHIPNO`,
  CASE bill_cycle
    WHEN '1'
    THEN 'Yearly'
    WHEN '2'
    THEN '2Yrs'
    WHEN '3'
    THEN '3Yrs'
    WHEN '4'
    THEN '4Yrs'
    WHEN '5'
    THEN '5Yrs'
    ELSE bill_cycle
  END AS `BILLCYCLE`,
  pm.policy_start_date AS p_st_date,
  CASE
    WHEN UPPER(pm.policy_status) = 'CANCELLED'
    THEN pm.policy_cancellation_effective_date
    ELSE policy_end_date
  END AS p_end_date,
  pm.policy_start_date AS `RCD`,
  COALESCE(pmm.member_end_date, policy_end_date) AS m_end_date_adj,
  c.product_name_desc AS `PRODUCT`,
  c.name_of_the_product AS `PLAN_SGP`,
  CASE
    WHEN EXTRACT(MONTH FROM pm.policy_start_date) > 3
    THEN DATE_FORMAT(pm.policy_start_date, 'yy') || '-' || DATE_FORMAT(pm.policy_start_date + INTERVAL '1' YEAR, 'yy')
    ELSE DATE_FORMAT(pm.policy_start_date - INTERVAL '1' YEAR, 'yy') || '-' || DATE_FORMAT(pm.policy_start_date, 'yy')
  END AS `UW_YEAR_rcd`,
  DATE_FORMAT(pm.policy_start_date, 'MM') AS `UW_MONTH`,
  CASE
    WHEN EXTRACT(MONTH FROM pm.policy_start_date) > 3
    THEN DATE_FORMAT(pm.policy_start_date, 'yy') || '-' || DATE_FORMAT(pm.policy_start_date + INTERVAL '1' YEAR, 'yy')
    ELSE DATE_FORMAT(pm.policy_start_date - INTERVAL '1' YEAR, 'yy') || '-' || DATE_FORMAT(pm.policy_start_date, 'yy')
  END AS `UW_YEAR_p`,
  CAST((
    CASE
      WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
      THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
        WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
        THEN 1
        ELSE 0
      END
      ELSE -(
        YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
          WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
      )
    END
  ) AS INT) AS `AGE_ON_PI`,
  CASE
    WHEN CAST((
      CASE
        WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
        THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
          WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
            WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) IS NULL
    THEN NULL
    WHEN CAST((
      CASE
        WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
        THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
          WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
            WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) <= 2
    THEN '0-2 yrs'
    WHEN CAST((
      CASE
        WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
        THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
          WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
            WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) <= 17
    THEN '3-17 yrs'
    WHEN CAST((
      CASE
        WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
        THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
          WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
            WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) <= 25
    THEN '18-25 yrs'
    WHEN CAST((
      CASE
        WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
        THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
          WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
            WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) <= 35
    THEN '26-35 yrs'
    WHEN CAST((
      CASE
        WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
        THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
          WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
            WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) <= 45
    THEN '36-45 yrs'
    WHEN CAST((
      CASE
        WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
        THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
          WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
            WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) <= 60
    THEN '46-60 yrs'
    WHEN CAST((
      CASE
        WHEN pm.policy_start_date >= LEAST(dob, pm.policy_start_date)
        THEN YEAR(pm.policy_start_date) - YEAR(LEAST(dob, pm.policy_start_date)) - CASE
          WHEN DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss') < DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(LEAST(dob, pm.policy_start_date)) - YEAR(pm.policy_start_date) - CASE
            WHEN DATE_FORMAT(LEAST(dob, pm.policy_start_date), 'MMddHHmmss') < DATE_FORMAT(pm.policy_start_date, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) <= 70
    THEN '61-70 yrs'
    ELSE 'Above 70 yrs'
  END AS `AGE_BAND`,
  CAST(NULL AS STRING) AS `SOURCE_DESCR`,
  agent_code AS `AGENT_CODE`,
  CAST(NULL AS STRING) AS `Agent_NAME`,
  payment_frequency AS `POLICY_FREQUENCY_DESCR`,
  port_flag AS port_flag,
  branch_location AS `CITY`,
  pm.si_type AS `Family_Type`,
  lob AS `LOB_INT`,
  channel_name AS channel,
  sub_channel_name AS sub_channel,
  emp_code AS `Sales_person`,
  CAST(NULL AS STRING) AS `Sales_person_name`,
  plan_limit AS `PLAN_LIMIT`,
  dob AS `DATEOFBIRTH`,
  COALESCE(a.net_premium, 0) AS `SUM_of_GROSSPREMIUMAMOUNT`,
  COALESCE(pp.sum_pa, 0) AS `SUM_of_PA_PREMIUM`,
  CAST(NULL AS DECIMAL) AS `CN_DN_PREMIUM`,
  COALESCE(pl.pa_benefit_limit, 0) AS `PA_BENEFIT_LIMIT`,
  ROUND(
    CAST(GREATEST(
      0,
      (
        (
          pl.pa_benefit_limit * 0.96
        ) - 5000000
      ) / NULLIF(pl.pa_benefit_limit, 0)
    ) AS DECIMAL),
    2
  ) AS `FACTOR`,
  CAST(pm.cont_no AS DECIMAL) AS `CONTRACTNO`,
  c.adultcovered || 'A' || CASE WHEN c.childcovered > 0 THEN c.childcovered || 'C' ELSE '' END AS `FAMILY_COMINATION`,
  CASE WHEN pl.pa_benefit_limit > 0 THEN 'Y' ELSE 'N' END AS `PA_OPTED_FLAG`,
  CAST(NULL AS INT) AS `POLICY_SCORE`,
  roomcategory AS `BED_TYPE`,
  pmm.member_start_date AS m_st_date,
  pmm.member_end_date AS m_end_date,
  COALESCE(a.net_premium, 0) AS `SUM_of_GROSSPREMIUMAMOUNT_WITHOUT_CN_DN`,
  pm.sourcing_segment_name AS segment,
  pm.sourcing_sub_segment_name AS sub_segment,
  CAST(CURRENT_DATE AS TIMESTAMP) AS `LAST_UPDATED_DATE_AND_TIME`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master AS pmm
LEFT JOIN (
  SELECT
    policy_no,
    member_no,
    SUM(net_premium) AS net_premium
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    source_application = 'OHI' AND transaction_date < CURRENT_DATE
  GROUP BY
    policy_no,
    member_no
) AS a
  ON a.policy_no = pmm.policy_number AND a.member_no = pmm.member_no
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
  ON pm.policy_number = pmm.policy_number
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS c
  ON c.policy_number = pmm.policy_number
LEFT JOIN pa_prem AS pp
  ON pp.policy_number = pmm.policy_number AND pp.member_no = pmm.member_no
LEFT JOIN pa_lim AS pl
  ON pl.policy_number = pmm.policy_number AND pl.member_no = pmm.member_no
WHERE
  pmm.source_application = 'OHI' AND pmm.create_date_src < CURRENT_DATE
""")
    sj_tDBInput_2()  # COMPONENT_OK tDBRow_3 -> tDBInput_2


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
