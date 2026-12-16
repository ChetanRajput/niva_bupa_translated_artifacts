# Databricks notebook source
# Translated from Talend job claims_cashless_main_mv 0.2 (claims_cashless_main_mv/process/claims_cashless_main_mv_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_cashless_main_mv'
CONTEXT_TYPES = {'config_file_path': 'String',
 'targetdbserver': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'control_table': 'String',
 'targetdbmainschema': 'String',
 'starttime': 'Date',
 'toemail': 'String',
 'fromemail': 'String',
 'ods_data_load_status_table': 'String',
 'last_load_date': 'String',
 'target_table_name': 'String',
 'source_system': 'String',
 'incrementalload': 'Boolean',
 'incremental_end_datetime': 'String',
 'load_from_date': 'String',
 'source_table_name': 'String',
 'root_pid': 'String',
 'error_logs_table': 'String',
 'schemaname': 'String',
 'viewname': 'String',
 'labelname': 'String'}
CONTEXT_DEFAULTS = {'config_file_path': '"/home/nivanewbi/context_claims_cashless_main_mv.csv"',
 'targetdbserver': '172.23.119.186',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'control_table': 'control_prod',
 'targetdbmainschema': 'cur_claims',
 'starttime': None,
 'toemail': None,
 'fromemail': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'last_load_date': '',
 'target_table_name': 'claims_cashless_main_mv',
 'source_system': '',
 'incrementalload': None,
 'incremental_end_datetime': '',
 'load_from_date': '',
 'source_table_name': '',
 'root_pid': '',
 'error_logs_table': '',
 'schemaname': '"cur_claims"',
 'viewname': '"claims_cashless_main_mv"',
 'labelname': ''}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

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
    # --- tPostgresqlClose tDBClose_1 (postgre_ods)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # COMPONENT_OK tDBClose_1 -> tDBClose_2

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
    context.source_table_name = 'cur_claims.claims_cashless_main_mv'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    context.source_system = 'ods'
    sj_tDBConnection_2()  # COMPONENT_OK tJava_1 -> tDBConnection_2
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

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
    sj_tDie_1()  # COMPONENT_OK tSendMail_2 -> tDie_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('the end is near', 4)

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (log_db)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_2 -> tFixedFlowInput_1
    sj_tDBRow_1()  # SUBJOB_OK tJava_2 -> tDBRow_1

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row6 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_5
    _m = df_row6.alias('row6')
    df_copyOfcopyOfcopyOfout1 = _m.select(
    F.col("row6.moment").alias('moment'),
    F.col("row6.pid").alias('pid'),
    F.col("row6.root_pid").alias('root_pid'),
    F.col("row6.father_pid").alias('father_pid'),
    F.col("row6.project").alias('project'),
    F.col("row6.job").alias('job'),
    F.col("row6.context").alias('context'),
    F.col("row6.priority").alias('priority'),
    F.col("row6.type").alias('type'),
    F.col("row6.origin").alias('origin'),
    F.col("row6.message").alias('message'),
    F.col("row6.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row6.moment").alias('moment'),
    F.col("row6.job").alias('job_name'),
    F.col("row6.message").alias('message'),
    F.col("row6.root_pid").alias('root_pid')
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
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = out5['message']
        job_name = out5['job_name']
        error_time = out5['moment']
        root_pid = out5['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row7 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_1
    for _r in df_row7.collect():  # Talend sends one mail per incoming row
        row7 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1
    # 6 statements, run in order
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.preauth1_temp
""")
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.deductions_temp
""")
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_final_payment_temp
""")
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_payment_reference_temp
""")
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_processing_detail_temp
""")
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_processing_payment_temp
""")
    sj_tJava_6()  # COMPONENT_OK tDBRow_1 -> tJava_6
    sj_tDBRow_2()  # SUBJOB_OK tDBRow_1 -> tDBRow_2

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    print(jstr('all temp tables are tuncated'))

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # 6 statements, run in order
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.preauth1_temp
SELECT
  MAX(claims_preauth.episode_order) AS episode_order,
  SUM(claims_preauth.preauth_reqeust_amt) AS preauth_reqeust_amt,
  SUM(
    CASE
      WHEN CAST(claims_preauth.cashless_reimbursement_status AS STRING) <> ALL(ARRAY(CAST(CAST('R' AS STRING) AS STRING), CAST(CAST('K' AS STRING) AS STRING)))
      THEN claims_preauth.preauth_discharge_approved_amt
      ELSE CAST(NULL AS DECIMAL)
    END
  ) AS preauth_approved_amt,
  SUM(
    CASE
      WHEN CAST(claims_preauth.cashless_reimbursement_status AS STRING) <> ALL(ARRAY(CAST(CAST('R' AS STRING) AS STRING), CAST(CAST('K' AS STRING) AS STRING)))
      THEN claims_preauth.preauth_reqeust_amt
      ELSE CAST(NULL AS DECIMAL)
    END
  ) AS preauth_present_amt,
  SUM(
    CASE
      WHEN CAST(claims_preauth.work_type_description AS STRING) <> CAST('Discharge Pre-Auth' AS STRING)
      AND (
        CAST(claims_preauth.cashless_reimbursement_status AS STRING) <> ALL(ARRAY(CAST(CAST('R' AS STRING) AS STRING), CAST(CAST('K' AS STRING) AS STRING)))
      )
      THEN claims_preauth.preauth_discharge_approved_amt
      ELSE CAST(NULL AS DECIMAL)
    END
  ) AS preauth_initial_approved_amt,
  SUM(
    CASE
      WHEN CAST(claims_preauth.work_type_description AS STRING) = CAST('Discharge Pre-Auth' AS STRING)
      AND (
        CAST(claims_preauth.cashless_reimbursement_status AS STRING) <> ALL(ARRAY(CAST(CAST('R' AS STRING) AS STRING), CAST(CAST('K' AS STRING) AS STRING)))
      )
      THEN claims_preauth.preauth_discharge_approved_amt
      ELSE CAST(NULL AS DECIMAL)
    END
  ) AS preauth_discharge_approved_amt,
  SUM(
    CASE
      WHEN CAST(claims_preauth.work_type_description AS STRING) <> CAST('Discharge Pre-Auth' AS STRING)
      AND (
        CAST(claims_preauth.cashless_reimbursement_status AS STRING) <> ALL(ARRAY(CAST(CAST('R' AS STRING) AS STRING), CAST(CAST('K' AS STRING) AS STRING)))
      )
      THEN claims_preauth.preauth_reqeust_amt
      ELSE CAST(NULL AS DECIMAL)
    END
  ) AS preauth_initial_request_amt,
  SUM(
    CASE
      WHEN CAST(claims_preauth.work_type_description AS STRING) = CAST('Discharge Pre-Auth' AS STRING)
      AND (
        CAST(claims_preauth.cashless_reimbursement_status AS STRING) <> ALL(ARRAY(CAST(CAST('R' AS STRING) AS STRING), CAST(CAST('K' AS STRING) AS STRING)))
      )
      THEN claims_preauth.preauth_reqeust_amt
      ELSE CAST(NULL AS DECIMAL)
    END
  ) AS preauth_discharge_request_amt,
  MAX(
    CASE
      WHEN CAST(claims_preauth.cashless_reimbursement_status AS STRING) = ALL(ARRAY(CAST(CAST('A' AS STRING) AS STRING), CAST(CAST('P' AS STRING) AS STRING)))
      THEN claims_preauth.create_datetime_src
      ELSE CAST(NULL AS TIMESTAMP)
    END
  ) AS final_decision_date,
  MAX(claims_preauth.first_enhancement_date) AS first_enhancement_date,
  MAX(claims_preauth.second_enhancement_date) AS second_enhancement_date,
  MAX(claims_preauth.third_enhancement_date) AS third_enhancement_date,
  MAX(claims_preauth.fourth_enhancement_date) AS fourth_enhancement_date,
  MAX(claims_preauth.first_approval_date) AS first_approval_date,
  claims_preauth.preauth_id,
  claims_preauth.source_application
FROM (
  SELECT
    claims_preauth_1.provider_id,
    claims_preauth_1.preauth_id,
    claims_preauth_1.policy_no,
    claims_preauth_1.patient_id,
    claims_preauth_1.treatment_type,
    claims_preauth_1.admission_date,
    claims_preauth_1.proposed_discharge_date,
    claims_preauth_1.los,
    claims_preauth_1.room_type,
    claims_preauth_1.primary_disease_condition_code_icd,
    claims_preauth_1.cashless_reimbursement_status,
    claims_preauth_1.preauth_reqeust_amt,
    claims_preauth_1.preauth_discharge_claimed_amt,
    claims_preauth_1.preauth_discharge_approved_amt,
    claims_preauth_1.initial_preauth_request_date,
    claims_preauth_1.initial_preauth_approval_date,
    claims_preauth_1.discharge_request_date,
    claims_preauth_1.discharge_approval_date,
    claims_preauth_1.preauth_approved_amt,
    claims_preauth_1.source_application,
    claims_preauth_1.replicationdatetime,
    claims_preauth_1.creation_date_and_time,
    claims_preauth_1.create_datetime_src,
    claims_preauth_1.upd_datetime_src,
    claims_preauth_1.last_updated_date_and_time,
    claims_preauth_1.deletion_status,
    claims_preauth_1.ep_fax_notes,
    claims_preauth_1.episode_order,
    claims_preauth_1.episode_order_create_date,
    claims_preauth_1.non_disclosure,
    claims_preauth_1.episode_order_amended_by,
    claims_preauth_1.surgery_date,
    claims_preauth_1.cont_no,
    claims_preauth_1.cont_yymm,
    claims_preauth_1.member_no,
    claims_preauth_1.diagnosis_note,
    claims_preauth_1.balance_si_after_claim,
    claims_preauth_1.icd_description,
    claims_preauth_1.corp_floater_flag,
    claims_preauth_1.work_type_description,
    claims_preauth_1.free_form_quotation,
    claims_preauth_1.available_si,
    CASE
      WHEN claims_preauth_1.episode_order = 2
      THEN claims_preauth_1.episode_order_create_date
      ELSE CAST(NULL AS TIMESTAMP)
    END AS first_enhancement_date,
    CASE
      WHEN claims_preauth_1.episode_order = 3
      THEN claims_preauth_1.episode_order_create_date
      ELSE CAST(NULL AS TIMESTAMP)
    END AS second_enhancement_date,
    CASE
      WHEN claims_preauth_1.episode_order = 4
      THEN claims_preauth_1.episode_order_create_date
      ELSE CAST(NULL AS TIMESTAMP)
    END AS third_enhancement_date,
    CASE
      WHEN claims_preauth_1.episode_order = 5
      THEN claims_preauth_1.episode_order_create_date
      ELSE CAST(NULL AS TIMESTAMP)
    END AS fourth_enhancement_date,
    CASE
      WHEN claims_preauth_1.episode_order = 1
      AND CAST(claims_preauth_1.cashless_reimbursement_status AS STRING) = CAST('A' AS STRING)
      THEN claims_preauth_1.episode_order_create_date
      ELSE CAST(NULL AS TIMESTAMP)
    END AS first_approval_date
  FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_preauth AS claims_preauth_1
  WHERE
    claims_preauth_1.deletion_status = 'no'
) AS claims_preauth
GROUP BY
  claims_preauth.preauth_id,
  claims_preauth.source_application
""")
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.deductions_temp
SELECT
  claim_deductions.claim_id,
  claim_deductions.source_application,
  MIN(CAST(claim_deductions.rejection_description AS STRING)) AS rejection_description,
  SUM(claim_deductions.rejection_amount) AS rejection_amount
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claim_deductions
GROUP BY
  claim_deductions.claim_id,
  claim_deductions.source_application
""")
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_final_payment_temp
SELECT
  claims_payment.claim_id,
  MAX(claims_payment.payment_sequence_no) AS payment_sequence_no,
  SUM(claims_payment.final_payment) AS final_payment
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_payment
WHERE
  CAST(COALESCE(claims_payment.deletion_status, CAST('' AS STRING)) AS STRING) <> CAST('YES' AS STRING)
GROUP BY
  claims_payment.claim_id
""")
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_payment_reference_temp
SELECT
  a.claim_id,
  a.source_application,
  b.final_payment,
  a.payment_mode,
  a.payment_date,
  a.reference_id
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_payment AS a
JOIN `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_final_payment_temp AS b
  ON CAST(a.claim_id AS STRING) = CAST(b.claim_id AS STRING)
  AND a.payment_sequence_no = b.payment_sequence_no
  AND CAST(COALESCE(a.deletion_status, CAST('' AS STRING)) AS STRING) <> CAST('YES' AS STRING)
""")
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_processing_detail_temp
SELECT
  claims_processing_detail.claim_id,
  claims_processing_detail.preauth_id,
  claims_processing_detail.source_application,
  MAX(CAST(claims_processing_detail.deduction_reasons AS STRING)) AS deduction_reasons,
  MAX(claims_processing_detail.claim_reported_date) AS claim_reported_date,
  MAX(claims_processing_detail.discharge_date) AS discharge_date,
  SUM(claims_processing_detail.final_approved_amount) AS final_approved_amount,
  SUM(claims_processing_detail.billed_amount) AS billed_amount
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_processing_detail
GROUP BY
  claims_processing_detail.claim_id,
  claims_processing_detail.preauth_id,
  claims_processing_detail.source_application
""")
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_processing_payment_temp
SELECT
  claims_1.claim_id,
  claims_1.preauth_id,
  claims_1.source_application,
  claims_1.deduction_reasons,
  claims_1.claim_reported_date,
  claims_1.discharge_date,
  claims_1.final_approved_amount,
  claims_1.billed_amount,
  payment.final_payment,
  payment.payment_mode,
  payment.payment_date,
  payment.reference_id
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_processing_detail_temp AS claims_1
LEFT JOIN `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_payment_reference_temp AS payment
  ON CAST(payment.claim_id AS STRING) = CAST(claims_1.claim_id AS STRING)
  AND CAST(payment.source_application AS STRING) = CAST(claims_1.source_application AS STRING)
""")
    sj_tJava_5()  # COMPONENT_OK tDBRow_2 -> tJava_5
    sj_tJava_8()  # SUBJOB_OK tDBRow_2 -> tJava_8

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    print(jstr('data inserted into all temp tables'))

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBRow_3()  # COMPONENT_OK tJava_8 -> tDBRow_3

def sj_tDBRow_3():
    """Talend subjob starting at tDBRow_3."""
    globalMap["__current_component"] = 'tDBRow_3'
    try:
        # --- tPostgresqlRow tDBRow_3 (mv_refresh)
        # @@STUB:S1023988bf1@@ sql: postgres-only statement: REFRESH
        raise NotImplementedError("S1023988bf1: tPostgresqlRow tDBRow_3, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tFixedFlowInput_5()  # SUBJOB_ERROR tDBRow_3 -> tFixedFlowInput_5
        sj_tDie_2()  # COMPONENT_ERROR tDBRow_3 -> tDie_2
        raise
    sj_tJava_10()  # SUBJOB_OK tDBRow_3 -> tJava_10
    sj_tFixedFlowInput_4()  # SUBJOB_OK tDBRow_3 -> tFixedFlowInput_4

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('the end is near', 4)

def sj_tFixedFlowInput_4():
    """Talend subjob starting at tFixedFlowInput_4."""
    globalMap["__current_component"] = 'tFixedFlowInput_4'
    # --- tFixedFlowInput tFixedFlowInput_4
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp')], [(context.labelname, pid, rootPid, fatherPid, jconcat(jconcat(context.schemaname, '.'), context.viewname), 'success', context.starttime, TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date")), _t, 'UPDATE', keys=['job_name', 'created_date'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    foo = 'bar'
    print(jstr(jconcat(jconcat(jconcat('mv refresh done:', context.schemaname), '.'), context.viewname)))

def sj_tFixedFlowInput_5():
    """Talend subjob starting at tFixedFlowInput_5."""
    globalMap["__current_component"] = 'tFixedFlowInput_5'
    # --- tFixedFlowInput tFixedFlowInput_5
    df_row1 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp')], [(context.labelname, pid, rootPid, fatherPid, jconcat(jconcat(context.schemaname, '.'), context.viewname), 'failed', context.starttime, TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row1.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date")), _t, 'UPDATE', keys=['job_name', 'created_date'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row2 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp')], [(context.labelname, pid, rootPid, fatherPid, jconcat(jconcat(context.schemaname, '.'), context.viewname), 'running', context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row2.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v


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
