# Databricks notebook source
# Translated from Talend job dfr_offering 0.8 (dfr_offering/process/dfr_offering_0.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'dfr_offering'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'javaurl': 'String',
 'dbusername': 'String',
 'dbdriver': 'String',
 'dbclass': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'secretkey': 'String',
 'saltkey': 'String',
 'dbserver': 'String',
 'dbport': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'tmp_start_dt': 'Date',
 'tmp_end_dt': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'last_load_date': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'backsize': 'Integer',
 'out': 'String',
 'max_rejection_id': 'Integer',
 'rejected_count': 'Integer',
 'rejection_reason': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema3': 'String',
 'targetdbmainschema2': 'String',
 'sourcedbmainschema4': 'String',
 'hist_table_name': 'String',
 'incremental_end_datetime': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'error_logs_table': 'String',
 'config_file_path': 'String',
 'delta': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'javaurl': None,
 'dbusername': None,
 'dbdriver': None,
 'dbclass': None,
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_sales',
 'targetdblogschema': 'log_db',
 'secretkey': None,
 'saltkey': None,
 'dbserver': None,
 'dbport': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'tmp_start_dt': None,
 'tmp_end_dt': None,
 'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'maximus',
 'source_table_name': 'MR_MRREWNXLS01_HIST',
 'table_name': None,
 'target_table_name': 'dfr_offering',
 'context_file_path': None,
 'last_load_date': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'backsize': None,
 'out': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': None,
 'source_system2': None,
 'sourcedbmainschema2': None,
 'endtime': None,
 'sourcedbmainschema3': None,
 'targetdbmainschema2': None,
 'sourcedbmainschema4': None,
 'hist_table_name': 'dfr_offering_hist',
 'incremental_end_datetime': None,
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'error_logs_table': 'error_logs',
 'config_file_path': '"/home/nivanewbi/context_dfr_offering.csv"',
 'delta': 'dfr_offering_delta'}  # non-secret values from the Talend context file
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
    sj_tJava_2()  # COMPONENT_OK tPrejob_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_INSERTED'] = int('0')
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_2 -> tDBConnection_1
    sj_tJava_1()  # SUBJOB_OK tJava_2 -> tJava_1

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_1 -> tJava_3
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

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

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
SELECT
  MIN(ab.last_load_date) AS last_load_date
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
) AS ab /* select '2025-08-18 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row2 = talend_schema(df_row2, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_5()  # COMPONENT_OK tJavaRow_2 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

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
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_1 -> tDBInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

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

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_12 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row18 = by_position(read_sql(f"""
SELECT
  a.policy_number,
  a.application_no,
  a.application_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}` AS b
  ON a.policy_number = b.policy_number
WHERE
  COALESCE(a.deletion_status, 'N') = 'N'
"""), ['policy_number', 'application_no', 'application_id'])
    df_row18 = talend_schema(df_row18, [('policy_number', 'String'), ('application_no', 'String'), ('application_id', 'String')])
    # --- tPostgresqlInput tDBInput_3 (MR_MRREWNXLS01_HIST)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
WITH ranked_policies AS (
  SELECT
    `POLICY_NUMBER` AS due_policy_number,
    `APP_NO` AS due_application_number,
    `PIVOTAL_APP_ID` AS due_application_id,
    `UPSELL_FLAG` AS upsell_eligibility_flag,
    `GROSS_PREM` AS offered_gross_premium_one_year,
    `NET_PREM` AS offered_net_premium_one_year,
    `GROSS_PREM_THREE_YEAR` AS offered_gross_premium_three_year,
    `GROSS_PREM_TWO_YEAR` AS offered_gross_premium_two_year,
    `NET_PREM_THREE_YEAR` AS offered_net_premium_three_year,
    `NET_PREM_TWO_YEAR` AS offered_net_premium_two_year,
    `UPSELL_NET_PREMIUM_1Y` AS offered_upsell_netpremium,
    `UPSELL_INDIVIDUAL_SI` AS offered_upsell_individual_si,
    `UPSELL_FLOATER_SI` AS offered_upsell_floater_si,
    `CRT_DATE` AS create_datetime_src,
    `UPD_DATE` AS upd_datetime_src,
    `REPLICATIONDATETIME` AS replication_date,
    ROW_NUMBER() OVER (
      PARTITION BY `POLICY_NUMBER`
      ORDER BY (
        CASE WHEN `PROPOSER_RELATION` = 'Self' THEN 1 ELSE 0 END
      ) DESC NULLS FIRST, `CRT_DATE` DESC NULLS FIRST
    ) AS rn_latest,
    ROW_NUMBER() OVER (PARTITION BY `POLICY_NUMBER` ORDER BY `CRT_DATE` ASC NULLS LAST) AS rn_oldest
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.`{context.source_table_name}`
  /* where \"POLICY_NUMBER\" in (select due_policy_number from log_db.dfr_offering_missing) */
  /* WHERE \"PROPOSER_RELATION\"='Self' */
  WHERE
    `CRT_DATE` >= '2020-04-01'
)
SELECT
  rp_latest.due_policy_number,
  rp_latest.due_application_number,
  rp_latest.due_application_id,
  rp_latest.upsell_eligibility_flag,
  rp_latest.offered_gross_premium_one_year,
  rp_latest.offered_net_premium_one_year,
  rp_latest.offered_gross_premium_three_year,
  rp_latest.offered_gross_premium_two_year,
  rp_latest.offered_net_premium_three_year,
  rp_latest.offered_net_premium_two_year,
  rp_latest.offered_upsell_netpremium,
  rp_latest.offered_upsell_individual_si,
  rp_latest.offered_upsell_floater_si,
  rp_oldest.create_datetime_src,
  rp_latest.upd_datetime_src,
  rp_latest.replication_date
FROM ranked_policies AS rp_latest
JOIN ranked_policies AS rp_oldest
  ON rp_latest.due_policy_number = rp_oldest.due_policy_number
WHERE
  rp_latest.rn_latest = 1 AND rp_oldest.rn_oldest = 1
"""), ['due_policy_number', 'due_application_number', 'due_application_id', 'upsell_eligibility_flag', 'offered_gross_premium_one_year', 'offered_net_premium_one_year', 'offered_gross_premium_three_year', 'offered_gross_premium_two_year', 'offered_net_premium_three_year', 'offered_net_premium_two_year', 'offered_upsell_netpremium', 'offered_upsell_individual_si', 'offered_upsell_floater_si', 'create_datetime_src', 'upd_datetime_src', 'replication_date'])
    df_row1 = talend_schema(df_row1, [('due_policy_number', 'String'), ('due_application_number', 'String'), ('due_application_id', 'String'), ('upsell_eligibility_flag', 'String'), ('offered_gross_premium_one_year', 'String'), ('offered_net_premium_one_year', 'String'), ('offered_gross_premium_three_year', 'String'), ('offered_gross_premium_two_year', 'String'), ('offered_net_premium_three_year', 'String'), ('offered_net_premium_two_year', 'String'), ('offered_upsell_netpremium', 'String'), ('offered_upsell_individual_si', 'String'), ('offered_upsell_floater_si', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replication_date', 'Date')])
    globalMap["tDBInput_3_NB_LINE"] = df_row1.count()
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.due_policy_number")).eqNullSafe(F.col("row18.policy_number")), 'left')
    _m = _m.withColumn("__var_due_policy_number_flg", F.when(ISNULL(F.col("row1.due_policy_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_due_application_number_flg", F.when(ISNULL(F.col("row1.due_application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_due_application_id_flg", F.when(ISNULL(F.col("row1.due_application_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_create_datetime_src_flg", F.when(ISNULL(F.col("row1.create_datetime_src")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_upd_datetime_src_flg", F.when(ISNULL(F.col("row1.upd_datetime_src")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_due_policy_number_mess", F.when((F.col("__var_due_policy_number_flg") == F.lit(False)), F.lit('due_policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_due_application_number_mess", F.when((F.col("__var_due_application_number_flg") == F.lit(False)), F.lit('due_application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_due_application_id_mess", F.when((F.col("__var_due_application_id_flg") == F.lit(False)), F.lit('due_application_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_create_datetime_src_mess", F.when((F.col("__var_create_datetime_src_flg") == F.lit(False)), F.lit('create_datetime_src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_upd_datetime_src_mess", F.when((F.col("__var_upd_datetime_src_flg") == F.lit(False)), F.lit('upd_datetime_src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((F.col("__var_due_policy_number_flg") == F.lit(True)) & (F.col("__var_due_application_number_flg") == F.lit(True))) & (F.col("__var_due_application_id_flg") == F.lit(True))) & (F.col("__var_create_datetime_src_flg") == F.lit(True))) & (F.col("__var_upd_datetime_src_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_due_policy_number_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_due_policy_number_mess"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_due_application_number_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_due_application_number_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_due_application_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_due_application_id_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_create_datetime_src_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_create_datetime_src_mess"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_upd_datetime_src_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_upd_datetime_src_mess"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when(F.col("__var_rejection_reason").contains(F.lit('is null')), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_due_policy_number_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_due_policy_number_mess")), F.when((F.col("__var_due_application_number_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_due_application_number_mess")))), F.when((F.col("__var_due_application_id_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_due_application_id_mess")))), F.when((F.col("__var_create_datetime_src_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_create_datetime_src_mess")))), F.when((F.col("__var_upd_datetime_src_mess") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_upd_datetime_src_mess")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_main_flow = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.due_policy_number").alias('due_policy_number'),
    F.col("row18.application_no").alias('due_application_number'),
    F.col("row18.application_id").alias('due_application_id'),
    F.col("row1.upsell_eligibility_flag").alias('upsell_eligibility_flag'),
    F.col("row1.offered_gross_premium_one_year").alias('offered_gross_premium_one_year'),
    F.col("row1.offered_net_premium_one_year").alias('offered_net_premium_one_year'),
    F.col("row1.offered_gross_premium_three_year").alias('offered_gross_premium_three_year'),
    F.col("row1.offered_gross_premium_two_year").alias('offered_gross_premium_two_year'),
    F.col("row1.offered_net_premium_three_year").alias('offered_net_premium_three_year'),
    F.col("row1.offered_net_premium_two_year").alias('offered_net_premium_two_year'),
    F.col("row1.offered_upsell_netpremium").alias('offered_upsell_netpremium'),
    F.col("row1.offered_upsell_individual_si").alias('offered_upsell_individual_si'),
    F.col("row1.offered_upsell_floater_si").alias('offered_upsell_floater_si'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replication_date").alias('replication_date')
)
    df_mandatory_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.when((F.col("row1.due_policy_number").isNull() | F.coalesce(F.col("row1.due_policy_number") == F.lit(''), F.lit(False))), F.lit('0')).otherwise(F.col("row1.due_policy_number")).alias('due_policy_number')
)
    # --- tPostgresqlOutput tDBOutput_1 (dfr_offering)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("due_policy_number").alias("due_policy_number"), F.col("due_application_number").alias("due_application_number"), F.col("due_application_id").alias("due_application_id"), F.col("upsell_eligibility_flag").alias("upsell_eligibility_flag"), F.col("offered_gross_premium_one_year").alias("offered_gross_premium_one_year"), F.col("offered_net_premium_one_year").alias("offered_net_premium_one_year"), F.col("offered_gross_premium_three_year").alias("offered_gross_premium_three_year"), F.col("offered_gross_premium_two_year").alias("offered_gross_premium_two_year"), F.col("offered_net_premium_three_year").alias("offered_net_premium_three_year"), F.col("offered_net_premium_two_year").alias("offered_net_premium_two_year"), F.col("offered_upsell_netpremium").alias("offered_upsell_netpremium"), F.col("offered_upsell_individual_si").alias("offered_upsell_individual_si"), F.col("offered_upsell_floater_si").alias("offered_upsell_floater_si"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replication_date").alias("replication_date")), _t, 'INSERT', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row8 = write_json_field(df_mandatory_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('due_policy_number', 'due_policy_number', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('due_policy_number', 'due_policy_number'), ('root', 'rejection_reason')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'due_policy_number'])
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_mandatory_rejected_record = _m.select(
    F.col("row8.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row8.source_field").alias('source_field'),
    F.col("row8.root").alias('rejected_record'),
    F.col("row8.rejection_reason").alias('rejection_reason'),
    F.lit('due_offering_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_mandatory_rejected_record.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    sj_tJava_13()  # SUBJOB_OK tDBInput_3 -> tJava_13

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_8()  # COMPONENT_OK tJava_8 -> tDBInput_8
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_8_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_8_NB_LINE_UPDATED')

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_10 -> tDBInput_2
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (stg_tb_fl)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(upd_datetime_src) AS last_load_date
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

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_3 -> tDBRow_1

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
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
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

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_11_NB_LINE_INSERTED') > 0):  # RunIf tJava_13 -> tDBInput_6
        sj_tDBInput_6()

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row14 = by_position(read_sql(f"""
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
    df_row14 = talend_schema(df_row14, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row14.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row14 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_11_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_6 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_3_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_1_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_10 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row13 = by_position(read_sql(f"""
SELECT
  a.policy_number,
  a.application_no,
  a.application_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}` AS b
  ON a.policy_number = b.policy_number
WHERE
  COALESCE(a.deletion_status, 'N') = 'N'
"""), ['policy_number', 'application_no', 'application_id'])
    df_row13 = talend_schema(df_row13, [('policy_number', 'String'), ('application_no', 'String'), ('application_id', 'String')])
    # --- tPostgresqlInput tDBInput_7 (MR_MRREWNXLS01_HIST)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row11 = by_position(read_sql(f"""
WITH ranked_policies AS (
  SELECT
    `POLICY_NUMBER` AS due_policy_number,
    `UPSELL_FLAG` AS upsell_eligibility_flag, /*		\"APP_NO\" AS due_application_number, */ /*		\"PIVOTAL_APP_ID\" AS due_application_id, */
    `GROSS_PREM` AS offered_gross_premium_one_year,
    `NET_PREM` AS offered_net_premium_one_year,
    `GROSS_PREM_THREE_YEAR` AS offered_gross_premium_three_year,
    `GROSS_PREM_TWO_YEAR` AS offered_gross_premium_two_year,
    `NET_PREM_THREE_YEAR` AS offered_net_premium_three_year,
    `NET_PREM_TWO_YEAR` AS offered_net_premium_two_year,
    `UPSELL_NET_PREMIUM_1Y` AS offered_upsell_netpremium,
    `UPSELL_INDIVIDUAL_SI` AS offered_upsell_individual_si,
    `UPSELL_FLOATER_SI` AS offered_upsell_floater_si,
    `CRT_DATE` AS create_datetime_src,
    `UPD_DATE` AS upd_datetime_src,
    `REPLICATIONDATETIME` AS replication_date,
    ROW_NUMBER() OVER (
      PARTITION BY `POLICY_NUMBER`
      ORDER BY (
        CASE WHEN `PROPOSER_RELATION` = 'Self' THEN 1 ELSE 0 END
      ) DESC NULLS FIRST, `CRT_DATE` DESC NULLS FIRST
    ) AS rn_latest,
    ROW_NUMBER() OVER (PARTITION BY `POLICY_NUMBER` ORDER BY `CRT_DATE` ASC NULLS LAST) AS rn_oldest
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.`{context.source_table_name}`
  /* WHERE \"MR_MRREWNXLS01_HIST\".\"CRT_DATE\" >= '2020-04-01' */
  /* WHERE \"PROPOSER_RELATION\"='Self' */
  /* WHERE (\"MR_MRREWNXLS01_HIST\".\"UPD_DATE\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' */
  /* or \"MR_MRREWNXLS01_HIST\".\"REPLICATIONDATETIME\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' ) */
  WHERE
    `MR_MRREWNXLS01_HIST`.`POLICY_NUMBER` IN (
      SELECT
        policy_number
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta}`
    )
)
SELECT
  rp_latest.due_policy_number,
  rp_latest.upsell_eligibility_flag, /*    rp_latest.due_application_number, */ /*    rp_latest.due_application_id, */
  rp_latest.offered_gross_premium_one_year,
  rp_latest.offered_net_premium_one_year,
  rp_latest.offered_gross_premium_three_year,
  rp_latest.offered_gross_premium_two_year,
  rp_latest.offered_net_premium_three_year,
  rp_latest.offered_net_premium_two_year,
  rp_latest.offered_upsell_netpremium,
  rp_latest.offered_upsell_individual_si,
  rp_latest.offered_upsell_floater_si,
  rp_oldest.create_datetime_src,
  rp_latest.upd_datetime_src,
  rp_latest.replication_date
FROM ranked_policies AS rp_latest
JOIN ranked_policies AS rp_oldest
  ON rp_latest.due_policy_number = rp_oldest.due_policy_number
WHERE
  rp_latest.rn_latest = 1 AND rp_oldest.rn_oldest = 1
"""), ['due_policy_number', 'upsell_eligibility_flag', 'offered_gross_premium_one_year', 'offered_net_premium_one_year', 'offered_gross_premium_three_year', 'offered_gross_premium_two_year', 'offered_net_premium_three_year', 'offered_net_premium_two_year', 'offered_upsell_netpremium', 'offered_upsell_individual_si', 'offered_upsell_floater_si', 'create_datetime_src', 'upd_datetime_src', 'replication_date'])
    df_row11 = talend_schema(df_row11, [('due_policy_number', 'String'), ('upsell_eligibility_flag', 'String'), ('offered_gross_premium_one_year', 'String'), ('offered_net_premium_one_year', 'String'), ('offered_gross_premium_three_year', 'String'), ('offered_gross_premium_two_year', 'String'), ('offered_net_premium_three_year', 'String'), ('offered_net_premium_two_year', 'String'), ('offered_upsell_netpremium', 'String'), ('offered_upsell_individual_si', 'String'), ('offered_upsell_floater_si', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replication_date', 'Date')])
    # --- tMap tMap_5
    _m = df_row11.alias('row11')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.due_policy_number")).eqNullSafe(F.col("row13.policy_number")), 'left')
    df_incremental_update = _m.select(
    F.col("row11.due_policy_number").alias('due_policy_number'),
    F.col("row13.application_no").alias('due_application_number'),
    F.col("row13.application_id").alias('due_application_id'),
    F.col("row11.upsell_eligibility_flag").alias('upsell_eligibility_flag'),
    F.col("row11.offered_gross_premium_one_year").alias('offered_gross_premium_one_year'),
    F.col("row11.offered_net_premium_one_year").alias('offered_net_premium_one_year'),
    F.col("row11.offered_gross_premium_three_year").alias('offered_gross_premium_three_year'),
    F.col("row11.offered_gross_premium_two_year").alias('offered_gross_premium_two_year'),
    F.col("row11.offered_net_premium_three_year").alias('offered_net_premium_three_year'),
    F.col("row11.offered_net_premium_two_year").alias('offered_net_premium_two_year'),
    F.col("row11.offered_upsell_netpremium").alias('offered_upsell_netpremium'),
    F.col("row11.offered_upsell_individual_si").alias('offered_upsell_individual_si'),
    F.col("row11.offered_upsell_floater_si").alias('offered_upsell_floater_si'),
    F.col("row11.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row11.replication_date").alias('replication_date'),
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_8 (dfr_offering)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_incremental_update.select(F.col("due_policy_number").alias("due_policy_number"), F.col("due_application_number").alias("due_application_number"), F.col("due_application_id").alias("due_application_id"), F.col("upsell_eligibility_flag").alias("upsell_eligibility_flag"), F.col("offered_gross_premium_one_year").alias("offered_gross_premium_one_year"), F.col("offered_net_premium_one_year").alias("offered_net_premium_one_year"), F.col("offered_gross_premium_three_year").alias("offered_gross_premium_three_year"), F.col("offered_gross_premium_two_year").alias("offered_gross_premium_two_year"), F.col("offered_net_premium_three_year").alias("offered_net_premium_three_year"), F.col("offered_net_premium_two_year").alias("offered_net_premium_two_year"), F.col("offered_upsell_netpremium").alias("offered_upsell_netpremium"), F.col("offered_upsell_individual_si").alias("offered_upsell_individual_si"), F.col("offered_upsell_floater_si").alias("offered_upsell_floater_si"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replication_date").alias("replication_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT_OR_UPDATE', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_7 -> tDBInput_5

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row20 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
    df_row20 = talend_schema(df_row20, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_6 (max_rejection_id)
    _rows_out = []
    for _r in df_row20.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row20 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (dfr_offering)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row4 = by_position(read_sql(f"""
SELECT
  due_policy_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  deletion_status = 'no'
"""), ['due_policy_number'])
    df_row4 = talend_schema(df_row4, [('due_policy_number', 'String')])
    # --- tPostgresqlInput tDBInput_9 (MR_MRREWNXLS01_HIST)
    df_row21 = by_position(read_sql(f"""
SELECT DISTINCT
  `POLICY_NUMBER` AS policy_number
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MRREWNXLS01_HIST
"""), ['policy_number'])
    df_row21 = talend_schema(df_row21, [('policy_number', 'String')])
    # --- tMap tMap_3
    _m = df_row4.alias('row4')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.due_policy_number")).eqNullSafe(F.col("row21.policy_number")), 'left')
    df_out4 = _m.filter(F.col("row21.policy_number").isNull()).select(
    F.col("row4.due_policy_number").alias('due_policy_number'),
    F.lit('yes').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_9 (dfr_offering)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out4.select(F.col("due_policy_number").alias("due_policy_number"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (dfr_offering_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  due_policy_number,
  due_application_number,
  due_application_id,
  upsell_eligibility_flag,
  offered_gross_premium_one_year,
  offered_net_premium_one_year,
  offered_gross_premium_three_year,
  offered_gross_premium_two_year,
  offered_net_premium_three_year,
  offered_net_premium_two_year,
  offered_upsell_netpremium,
  offered_upsell_individual_si,
  offered_upsell_floater_si,
  create_datetime_src,
  upd_datetime_src,
  replication_date,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time
)
SELECT
  due_policy_number,
  due_application_number,
  due_application_id,
  upsell_eligibility_flag,
  offered_gross_premium_one_year,
  offered_net_premium_one_year,
  offered_gross_premium_three_year,
  offered_gross_premium_two_year,
  offered_net_premium_three_year,
  offered_net_premium_two_year,
  offered_upsell_netpremium,
  offered_upsell_individual_si,
  offered_upsell_floater_si,
  create_datetime_src,
  upd_datetime_src,
  replication_date,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}'
""")

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_11 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row15 = by_position(read_sql(f"""
SELECT
  a.policy_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
WHERE
  (
    a.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['policy_number'])
    df_row15 = talend_schema(df_row15, [('policy_number', 'String')])
    # --- tPostgresqlInput tDBInput_8 (MR_MRREWNXLS01_HIST)
    df_row12 = by_position(read_sql(f"""
SELECT DISTINCT
  `POLICY_NUMBER` AS policy_number
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MRREWNXLS01_HIST
WHERE
  (
    `UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['policy_number'])
    df_row12 = talend_schema(df_row12, [('policy_number', 'String')])
    # --- tUnite tUnite_1
    df_row16 = df_row12.select(['policy_number']).unionByName(df_row15.select(['policy_number']))
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_row16, ['policy_number'], case_sensitive=False)
    df_row17 = _uniq
    # --- tMap tMap_6
    _m = df_row17.alias('row17')
    df_out3 = _m.select(
    F.col("row17.policy_number").alias('policy_number'),
    getCurrentDate().alias('load_date')
)
    df_out1 = _m.select(
    F.col("row17.policy_number").alias('policy_number'),
    getCurrentDate().alias('load_date')
)
    # --- tPostgresqlOutput tDBOutput_10 (dfr_offering_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out3.select(F.col("policy_number").alias("policy_number"), F.col("load_date").alias("load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_12 (dfr_offering_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("policy_number").alias("policy_number"), F.col("load_date").alias("load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    sj_tDBInput_7()  # SUBJOB_OK tDBInput_8 -> tDBInput_7

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (postgre_src_log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBInput_4()  # SUBJOB_OK tDBConnection_4 -> tDBInput_4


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
