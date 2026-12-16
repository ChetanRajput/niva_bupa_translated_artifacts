# Databricks notebook source
# Translated from Talend job policy_member_master_phoenix 2.19 (policy_member_master_phoenix/process/policy_member_master_phoenix_2.19.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_member_master_phoenix'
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
 'dbclass': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'toemail': 'String',
 'max_rejection_id': 'Integer',
 'last_load_date': 'String',
 'last_load_date2': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String',
 'incremental_end_datetime': 'String',
 'environment': 'String',
 'lookup_table2': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': '',
 'endtime': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'MAXIMUS',
 'source_system2': 'PHOENIX',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
 'dbclass': '',
 'startdateload': '',
 'starttime': None,
 'table_name': '',
 'target_table_name': 'policy_member_master',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'toemail': None,
 'max_rejection_id': None,
 'last_load_date': '',
 'last_load_date2': '',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_policy_member_master_preprod.csv"',
 'incremental_end_datetime': '',
 'environment': 'Preprod',
 'lookup_table2': 'policy_member_master_phoenix_lookup',
 'hist_table_name': 'policy_member_master_hist'}  # non-secret values from the Talend context file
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
    sj_tJava_1()  # COMPONENT_OK tPrejob_1 -> tJava_1

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'policy_member_premium'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg_phoenix)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # SUBJOB_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods_cur_sales)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # SUBJOB_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    # --- tPostgresqlClose tDBClose_1
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_4 -> tJava_8
        sj_tJava_8()
    if context.incrementalload:  # RunIf tJava_4 -> tJava_9
        sj_tJava_9()
    sj_tJava_10()  # SUBJOB_OK tJava_4 -> tJava_10

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row1 = by_position(read_sql(f"""
WITH status_map AS (
  SELECT
    policy_no,
    member_no,
    CASE
      WHEN COUNT(*) FILTER(WHERE
        COALESCE(transaction_status, 'F') = 'F') > 0
      THEN 'F'
      ELSE MAX(transaction_status)
    END AS resolved_status
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    source_application = 'Phoenix'
  /* and coalesce(deletion_status,'no') <> 'Y' */
  GROUP BY
    policy_no,
    member_no
), all_column_rwn AS (
  SELECT
    p.membership_id,
    p.transaction_id,
    p.member_no,
    p.mbr_risk_startdate,
    p.mbr_risk_enddate,
    p.policy_no,
    p.cont_no,
    p.cont_yymm,
    p.create_date_src,
    p.upd_date_src,
    p.replicationdatetime,
    p.last_upd_date,
    CASE
      WHEN LENGTH(p.member_no) < 10
      THEN CAST(SUBSTRING(LPAD(p.member_no, 10, '0'), 1, 7) AS STRING)
      ELSE CAST(SUBSTRING(p.member_no, 1, 7) AS STRING)
    END AS family_id, /* family_id logic */
    SUM(p.policy_gwp) OVER (PARTITION BY p.policy_no, p.member_no) AS net_premium, /* net premium */
    p.transaction_status,
    s.resolved_status AS transaction_status_upd,
    ROW_NUMBER() OVER (
      PARTITION BY p.policy_no, p.member_no
      ORDER BY p.create_date_src DESC NULLS FIRST, p.upd_date_src DESC NULLS FIRST, p.last_upd_date DESC NULLS FIRST
    ) AS rwn /* rank rows to keep only the latest */
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium AS p
  JOIN status_map AS s
    ON p.policy_no = s.policy_no
    AND p.member_no = s.member_no
    AND p.source_application = 'Phoenix'
    AND COALESCE(p.deletion_status, 'no') <> 'Y'
)
/* final filter to get one row per policy_no + member_no */
SELECT
  *
FROM all_column_rwn
WHERE
  rwn = 1 /*
SELECT DISTINCT ON (member_no, policy_no)
\"membership_id\",\"transaction_id\"
,\"member_no\"
,\"mbr_risk_startdate\"
,\"mbr_risk_enddate\"
,\"policy_no\"
,\"cont_no\"
,\"cont_yymm\",
\"create_date_src\",
\"upd_date_src\",
\"replicationdatetime\",  
CASE
    WHEN LENGTH(\"member_no\") <10 THEN 
      CAST(CONCAT(\"cont_no\", SUBSTRING(LPAD(\"member_no\", 10, '0'), 1, 7)) AS VARCHAR)
   ELSE 
      CAST(CONCAT(\"cont_no\", SUBSTRING(\"member_no\", 1, 7)) AS VARCHAR)
  END AS family_id,
sum(policy_gwp) over(partition by policy_no,member_no) as net_premium,
\"transaction_status\",
min(coalesce(\"transaction_status\",'F')) over(partition by \"policy_no\",\"member_no\") as transaction_status_upd
FROM
\"{context.targetdbmainschema}\".\"policy_member_premium\" 
where \"source_application\"='Phoenix'
and coalesce(deletion_status,'no') <> 'Y'
	ORDER BY member_no, policy_no, upd_date_src DESC

*/
"""), ['membership_id', 'transaction_id', 'member_no', 'mbr_risk_startdate', 'mbr_risk_enddate', 'policy_no', 'cont_no', 'cont_yymm', 'create_date_src', 'upd_date_src', 'replicationdatetime', 'last_upd_date', 'family_id', 'net_premium', 'transaction_status', 'transaction_status_upd'])
    df_row1 = talend_schema(df_row1, [('membership_id', 'String'), ('transaction_id', 'String'), ('member_no', 'String'), ('mbr_risk_startdate', 'Date'), ('mbr_risk_enddate', 'Date'), ('policy_no', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('create_date_src', 'Date'), ('upd_date_src', 'Date'), ('replicationdatetime', 'Date'), ('last_upd_date', 'Date'), ('family_id', 'String'), ('net_premium', 'BigDecimal'), ('transaction_status', 'String'), ('transaction_status_upd', 'String')])
    # --- tPostgresqlInput tDBInput_11 (BT_PLAN_RELATION_LIMIT)
    df_row4 = by_position(read_sql(f"""
SELECT
  C.`CONT_NO`,
  C.`CONT_YYMM`,
  CASE
    WHEN A.`PLAN_LIMIT` IS NULL
    THEN 0
    WHEN A.`PLAN_LIMIT` >= 99999999.99
    THEN 0
    ELSE (
      A.`PLAN_LIMIT` * B.`RELATION_LIMIT`
    ) / 100
  END AS `PLAN_LIMIT`,
  A.`PROD_TYPE`,
  B.`MEMBER_TYPE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN AS A
INNER JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN_RELATION_LIMIT AS B
  ON A.`PLAN_ID` = B.`PLAN_ID`
INNER JOIN (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    MAX(`PLAN_ID`) AS `PLAN_ID`
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONT_CLS
  GROUP BY
    `CONT_NO`,
    `CONT_YYMM`
) AS C
  ON A.`PLAN_ID` = C.`PLAN_ID`
"""), ['CONT_NO', 'CONT_YYMM', 'PLAN_LIMIT', 'PROD_TYPE', 'MEMBER_TYPE'])
    df_row4 = talend_schema(df_row4, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('PROD_TYPE', 'String'), ('MEMBER_TYPE', 'String')])
    # --- tPostgresqlInput tDBInput_2 (MR_MEMBER)
    df_row2 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`MBR_NO`,
  a.`REG_DATE`,
  a.`STATUS`,
  a.`COI`,
  CAST(a.`GPA_SUM_INSURED` AS DECIMAL(15, 0)) AS `GPA_SUM_INSURED`,
  CAST(a.`GCC_SUM_INSURED` AS DECIMAL(15, 0)) AS `GCC_SUM_INSURED`,
  CAST(a.`GROUP_SUM_INSURED` AS DECIMAL(15, 0)) AS `GROUP_SUM_INSURED`,
  CAST(a.`SUM_INSURED` AS DECIMAL(10, 0)) AS `SUM_INSURED`,
  a.`TERM_DATE`,
  a.`MBR_TYPE`,
  0 AS `MBR_PA_OPTED`,
  a.`STAFF_NO`,
  a.`DOB`,
  d.`EDESC` AS `MBR_TERM_REASON`,
  a.`PREV_MBRSHP_NO`,
  a.`PREV_MBR_NO`,
  b.`EDESC`,
  CONCAT(
    COALESCE(a.`FIRST_NAME`, ''),
    ' ',
    COALESCE(a.`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(a.`LAST_NAME`, '')
  ) AS `NAME`,
  c.`EDESC` AS relationship_with_proposer,
  a.`SP_EXCL_DESC` AS policy_exclusion,
  a.`EFF_DATE` AS member_effective_date,
  a.`TERM_REINST_PROC_DATE` AS member_cancellation_date, /* ,a.SUBSTRING(LPAD(\"MBR_NO\", 10, '0') FROM 1 FOR 7) AS family_id */ /* CASE
       WHEN LENGTH(a.\"MBR_NO\") < 10 THEN cast (SUBSTRING(LPAD(a.\"MBR_NO\", 10, '0'), 1, 7) as varchar)
       ELSE cast (SUBSTRING(a.\"MBR_NO\", 1, 7) as varchar)
   END AS family_id, */
  a.`LOADING_PER_MEMBER` AS loading_per_member,
  a.`DATE_OF_JOINING` AS date_of_joining,
  a.`REFER_PREV_POLICY` AS previouspolicyindicator
/* ,CASE
    WHEN LENGTH(a.\"MBR_NO\") <10 THEN 
      CAST(CONCAT(a.\"CONT_NO\", SUBSTRING(LPAD(a.\"MBR_NO\", 10, '0'), 1, 7)) AS VARCHAR)
   ELSE 
      CAST(CONCAT(a.\"CONT_NO\", SUBSTRING(a.\"MBR_NO\", 1, 7)) AS VARCHAR)
  END AS family_id */
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_MEMBER AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS b
  ON TRIM(b.`SYS_CODE`) = TRIM(a.`MBR_TYPE`) AND b.`SYS_TYPE` = 'MEMBER_TYPE'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS c
  ON TRIM(c.`SYS_CODE`) = TRIM(a.`PROPOSER_RELATION`)
  AND c.`SYS_TYPE` = 'PROPOSER_RELATION'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS d
  ON TRIM(a.`MBR_TERM_REASON`) = TRIM(d.`SYS_CODE`)
  AND d.`SYS_TYPE` = 'MBR_TERM_REASON'
"""), ['CONT_NO', 'MBR_NO', 'REG_DATE', 'STATUS', 'COI', 'GPA_SUM_INSURED', 'GCC_SUM_INSURED', 'GROUP_SUM_INSURED', 'SUM_INSURED', 'TERM_DATE', 'MBR_TYPE', 'MBR_PA_OPTED', 'STAFF_NO', 'DOB', 'MBR_TERM_REASON', 'PREV_MBRSHP_NO', 'PREV_MBR_NO', 'EDESC', 'NAME', 'relationship_with_proposer', 'policy_exclusion', 'member_effective_date', 'member_cancellation_date', 'loading_per_member', 'date_of_joining', 'previouspolicyindicator'])
    df_row2 = talend_schema(df_row2, [('CONT_NO', 'String'), ('MBR_NO', 'String'), ('REG_DATE', 'Date'), ('STATUS', 'String'), ('COI', 'String'), ('GPA_SUM_INSURED', 'BigDecimal'), ('GCC_SUM_INSURED', 'BigDecimal'), ('GROUP_SUM_INSURED', 'BigDecimal'), ('SUM_INSURED', 'BigDecimal'), ('TERM_DATE', 'Date'), ('MBR_TYPE', 'String'), ('MBR_PA_OPTED', 'Integer'), ('STAFF_NO', 'String'), ('DOB', 'Date'), ('MBR_TERM_REASON', 'String'), ('PREV_MBRSHP_NO', 'String'), ('PREV_MBR_NO', 'String'), ('EDESC', 'String'), ('NAME', 'String'), ('relationship_with_proposer', 'String'), ('policy_exclusion', 'String'), ('member_effective_date', 'Date'), ('member_cancellation_date', 'Date'), ('loading_per_member', 'BigDecimal'), ('date_of_joining', 'Date'), ('previouspolicyindicator', 'String')])
    # --- tPostgresqlInput tDBInput_21 (policy_member_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row23 = by_position(read_sql(f"""
SELECT
  `member_no`,
  `member_end_date`,
  `policy_number`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master
WHERE
  source_application = 'PHOENIX'
"""), ['member_no', 'member_end_date', 'policy_number'])
    df_row23 = talend_schema(df_row23, [('member_no', 'String'), ('member_end_date', 'Date'), ('policy_number', 'String')])
    # --- tPostgresqlInput tDBInput_3 (MR_CONTRACT)
    df_row3 = by_position(read_sql(f"""
SELECT
  `APP_NO`,
  `RENEW_YEAR_NO`,
  `CONT_NO`,
  `CONT_YYMM`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT /* where \"CONT_NO\"='00976800' and \"CONT_YYMM\"	='202407' */
"""), ['APP_NO', 'RENEW_YEAR_NO', 'CONT_NO', 'CONT_YYMM'])
    df_row3 = talend_schema(df_row3, [('APP_NO', 'String'), ('RENEW_YEAR_NO', 'String'), ('CONT_NO', 'String'), ('CONT_YYMM', 'String')])
    # --- tMap tMap_1
    _m = df_row1.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'MBR_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.cont_no")).eqNullSafe(F.col("row2.CONT_NO")) & (F.col("row1.member_no")).eqNullSafe(F.col("row2.MBR_NO")), 'left')
    _lk = df_row3.alias('row3')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.cont_no")).eqNullSafe(F.col("row3.CONT_NO")) & (F.col("row1.cont_yymm")).eqNullSafe(F.col("row3.CONT_YYMM")), 'left')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM', 'MEMBER_TYPE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.cont_no")).eqNullSafe(F.col("row4.CONT_NO")) & (F.col("row1.cont_yymm")).eqNullSafe(F.col("row4.CONT_YYMM")) & (F.col("row2.MBR_TYPE")).eqNullSafe(F.col("row4.MEMBER_TYPE")), 'left')
    _lk = df_row23.alias('row23')
    _lk = dedupe_lookup(_lk, ['member_no', 'policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.member_no")).eqNullSafe(F.col("row23.member_no")) & (F.col("row1.policy_no")).eqNullSafe(F.col("row23.policy_number")), 'left')
    _m = _m.withColumn("__var_contract_no_flg", F.when(ISNULL(F.col("row1.cont_no")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_age_flg", F.when(ISNULL(F.col("row1.mbr_risk_startdate")), F.lit(True)).otherwise(F.when(ISNULL(F.col("row2.DOB")), F.lit(True)).otherwise(F.when(((diffDateFloor(F.col("row1.mbr_risk_startdate"), F.col("row2.DOB"), 'yyyy') > F.lit(999)) | (diffDateFloor(F.col("row1.mbr_risk_startdate"), F.col("row2.DOB"), 'yyyy') < F.lit((-999)))), F.lit(False)).otherwise(F.lit(True)))))
    _m = _m.withColumn("__var_dob_date_flg", isDate(F.coalesce(F.date_format(F.col("row2.DOB"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_age_msg", F.when((F.col("__var_age_flg") == F.lit(False)), F.lit('DOB')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_contract_no_msg", F.when((F.col("__var_contract_no_flg") == F.lit(False)), F.lit('contract_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_dob_date_msg", F.when((F.col("__var_dob_date_flg") == F.lit(False)), F.lit('DOB')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_contract_no_flg") == F.lit(True)) & (F.col("__var_dob_date_flg") == F.lit(True))) & (F.col("__var_age_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(F.when((F.col("__var_dob_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_dob_date_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_contract_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_contract_no_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_age_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_age_msg"), F.lit(' invalid format')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.when(((~F.col("__var_rejection_reason").contains(F.lit('is null'))) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(F.when((F.col("__var_contract_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_contract_no_msg"))), F.when((F.col("__var_age_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_age_msg")))), F.when((F.col("__var_dob_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_dob_date_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row1.transaction_status")), F.lit('F')).otherwise(F.col("row1.transaction_status")))
    df_out1 = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row1.membership_id").alias('membership_id'),
    F.col("row1.member_no").alias('member_no'),
    F.col("row1.mbr_risk_startdate").alias('member_start_date'),
    F.col("row2.REG_DATE").alias('member_inception_date'),
    F.when(F.coalesce(F.col("__var_var1") == F.lit('F'), F.lit(False)), F.col("row1.mbr_risk_enddate")).otherwise(F.col("row23.member_end_date")).alias('member_end_date'),
    F.col("row4.PLAN_LIMIT").alias('member_si'),
    F.col("row2.EDESC").alias('member_type'),
    F.col("row2.STATUS").alias('member_status'),
    F.col("row1.policy_no").alias('policy_number'),
    F.col("row2.COI").alias('certificate_number'),
    F.col("row2.GPA_SUM_INSURED").alias('gpa_sum_insured'),
    F.col("row2.GCC_SUM_INSURED").alias('gcc_sum_insured'),
    F.col("row2.GROUP_SUM_INSURED").alias('group_sum_insured'),
    F.col("row2.SUM_INSURED").alias('sum_insured'),
    concat_java(concat_java(F.col("row1.cont_no"), LEFT(F.col("row1.cont_yymm"), 4)), F.col("row3.RENEW_YEAR_NO")).alias('master_policy_number'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row3.APP_NO").alias('application_number'),
    F.col("row4.PROD_TYPE").alias('product_code'),
    F.col("row2.TERM_DATE").alias('term_date'),
    F.col("row2.MBR_PA_OPTED").alias('mbr_pa_opted'),
    F.col("row2.STAFF_NO").alias('corp_employee_code'),
    F.lit(None).alias('deletion_status'),
    F.lit(context.source_system2).alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.when((F.col("__var_flag") == F.lit(False)), F.lit(None)).otherwise(F.col("row2.DOB")).alias('dob'),
    F.when((F.col("__var_flag") == F.lit(False)), F.lit(None)).otherwise(F.when(((~ISNULL(F.col("row1.mbr_risk_startdate"))) & (~ISNULL(F.col("row2.DOB")))), diffDateFloor(F.col("row1.mbr_risk_startdate"), F.col("row2.DOB"), 'yyyy')).otherwise(F.lit(None))).alias('age'),
    F.col("row2.MBR_TERM_REASON").alias('cancellation_reason'),
    F.col("row1.create_date_src").alias('create_date_src'),
    F.col("row1.upd_date_src").alias('upd_date_src'),
    F.col("row2.PREV_MBRSHP_NO").alias('prev_membership_id'),
    F.col("row2.PREV_MBR_NO").alias('prev_member_no'),
    F.lit(None).alias('member_1st_inception_date'),
    F.col("row1.cont_yymm").alias('cont_yymm'),
    F.col("row2.NAME").alias('name'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row2.relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("row2.policy_exclusion").alias('policy_exclusion'),
    F.col("row2.member_effective_date").alias('member_effective_date'),
    F.col("row1.family_id").alias('family_id'),
    F.col("row2.member_cancellation_date").alias('member_cancellation_date'),
    F.col("row1.net_premium").alias('net_premium'),
    F.col("row1.transaction_status_upd").alias('transaction_status'),
    F.col("row2.loading_per_member").alias('loading_per_member'),
    F.col("row2.date_of_joining").alias('date_of_joining'),
    F.col("row2.previouspolicyindicator").alias('previouspolicyindicator')
)
    # output mandatory_rejected is not connected
    # output invalid_rejected is not connected
    # --- tPostgresqlOutput tDBOutput_1 (policy_member_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("member_start_date").alias("member_start_date"), F.col("member_inception_date").alias("member_inception_date"), F.col("member_end_date").alias("member_end_date"), F.col("member_si").alias("member_si"), F.col("member_type").alias("member_type"), F.col("member_status").alias("member_status"), F.col("policy_number").alias("policy_number"), F.col("certificate_number").alias("certificate_number"), F.col("gpa_sum_insured").alias("gpa_sum_insured"), F.col("gcc_sum_insured").alias("gcc_sum_insured"), F.col("group_sum_insured").alias("group_sum_insured"), F.col("sum_insured").alias("sum_insured"), F.col("master_policy_number").alias("master_policy_number"), F.col("cont_no").alias("cont_no"), F.col("application_number").alias("application_number"), F.col("product_code").alias("product_code"), F.col("term_date").alias("term_date"), F.col("mbr_pa_opted").alias("mbr_pa_opted"), F.col("corp_employee_code").alias("corp_employee_code"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("cancellation_reason").alias("cancellation_reason"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("prev_membership_id").alias("prev_membership_id"), F.col("prev_member_no").alias("prev_member_no"), F.col("member_1st_inception_date").alias("member_1st_inception_date"), F.col("cont_yymm").alias("cont_yymm"), F.col("name").alias("name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("policy_exclusion").alias("policy_exclusion"), F.col("member_effective_date").alias("member_effective_date"), F.col("family_id").alias("family_id"), F.col("member_cancellation_date").alias("member_cancellation_date"), F.col("net_premium").alias("net_premium"), F.col("transaction_status").alias("transaction_status"), F.col("loading_per_member").alias("loading_per_member"), F.col("date_of_joining").alias("date_of_joining"), F.col("previouspolicyindicator").alias("previouspolicyindicator")), _t, 'INSERT', keys=['member_no', 'policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_6 -> tDBInput_7
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (control_input)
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
) AS ab /* select '2025-01-01 00:00:00' as last_load_date */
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

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1
    sj_tJava_4()  # SUBJOB_OK tJava_7 -> tJava_4

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_13()  # COMPONENT_OK tJava_10 -> tDBInput_13
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tDBInput_13():
    """Talend subjob starting at tDBInput_13."""
    globalMap["__current_component"] = 'tDBInput_13'
    # --- tPostgresqlInput tDBInput_13 (policy_member_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row18 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`upd_date_src`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master
WHERE
  `source_application` = 'PHOENIX'
"""), ['last_load_date2'])
    df_row18 = talend_schema(df_row18, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row18.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row18 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        else:
            context.last_load_date2 = '1900-01-01 00:00:00'
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_2
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_12 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row19 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_8 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row19.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_2 -> tDBRow_1

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row20 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_9 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row20.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_8 -> tDBInput_1
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_1

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row16 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_7
    _m = df_row16.alias('row16')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row16.moment").alias('moment'),
    F.col("row16.pid").alias('pid'),
    F.col("row16.root_pid").alias('root_pid'),
    F.col("row16.father_pid").alias('father_pid'),
    F.col("row16.project").alias('project'),
    F.col("row16.job").alias('job'),
    F.col("row16.context").alias('context'),
    F.col("row16.priority").alias('priority'),
    F.col("row16.type").alias('type'),
    F.col("row16.origin").alias('origin'),
    F.col("row16.message").alias('message'),
    F.col("row16.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row16.moment").alias('moment'),
    F.col("row16.job").alias('job_name'),
    F.col("row16.message").alias('message'),
    F.col("row16.root_pid").alias('root_pid')
)
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system2).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_11
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tJavaRow tJavaRow_4
    row16 = single_row(df_row16)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row16['message']
        job_name = row16['job']
        error_time = row16['moment']
        root_pid = row16['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row21 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row21.collect():  # Talend sends one mail per incoming row
        row21 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    print(jstr('Truncate started'))
    sj_tDBInput_10()  # COMPONENT_OK tJava_9 -> tDBInput_10
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_5_NB_LINE_UPDATED')

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_22 (policy_member_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row24 = by_position(read_sql(f"""
SELECT
  a.`member_no`,
  a.`member_end_date`,
  a.`policy_number`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master AS a
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.final_policy_member_master_ph AS b
  ON a.member_no = b.member_no AND a.policy_number = b.policy_no
WHERE
  source_application = 'PHOENIX'
"""), ['member_no', 'member_end_date', 'policy_number'])
    df_row24 = talend_schema(df_row24, [('member_no', 'String'), ('member_end_date', 'Date'), ('policy_number', 'String')])
    df_row24 = java_trim(df_row24, ['member_no', 'policy_number'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_4 (policy_member_premium)
    df_row5 = by_position(read_sql(f"""
SELECT
  *
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.final_policy_member_master_ph
"""), ['membership_id', 'transaction_id', 'member_no', 'mbr_risk_startdate', 'mbr_risk_enddate', 'policy_no', 'cont_no', 'cont_yymm', 'create_date_src', 'upd_date_src', 'replicationdatetime', 'last_upd_date', 'family_id', 'net_premium', 'transaction_status', 'transaction_status_upd'])
    df_row5 = talend_schema(df_row5, [('membership_id', 'String'), ('transaction_id', 'String'), ('member_no', 'String'), ('mbr_risk_startdate', 'Date'), ('mbr_risk_enddate', 'Date'), ('policy_no', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('create_date_src', 'Date'), ('upd_date_src', 'Date'), ('replicationdatetime', 'Date'), ('last_upd_date', 'Date'), ('family_id', 'String'), ('net_premium', 'BigDecimal'), ('transaction_status', 'String'), ('transaction_status_upd', 'String')])
    df_row5 = java_trim(df_row5, ['membership_id', 'transaction_id', 'member_no', 'policy_no', 'cont_no', 'cont_yymm', 'family_id', 'transaction_status', 'transaction_status_upd'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_5 (MR_MEMBER)
    df_row6 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`MBR_NO`,
  a.`REG_DATE`,
  a.`STATUS`,
  a.`COI`,
  CAST(a.`GPA_SUM_INSURED` AS DECIMAL(15, 0)) AS `GPA_SUM_INSURED`,
  CAST(a.`GCC_SUM_INSURED` AS DECIMAL(15, 0)) AS `GCC_SUM_INSURED`,
  CAST(a.`GROUP_SUM_INSURED` AS DECIMAL(15, 0)) AS `GROUP_SUM_INSURED`,
  CAST(a.`SUM_INSURED` AS DECIMAL(10, 0)) AS `SUM_INSURED`,
  a.`TERM_DATE`,
  a.`MBR_TYPE`,
  0 AS `MBR_PA_OPTED`,
  a.`STAFF_NO`,
  a.`DOB`,
  d.`EDESC` AS `MBR_TERM_REASON`,
  a.`PREV_MBRSHP_NO`,
  a.`PREV_MBR_NO`,
  b.`EDESC`,
  CONCAT(
    COALESCE(a.`FIRST_NAME`, ''),
    ' ',
    COALESCE(a.`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(a.`LAST_NAME`, '')
  ) AS `NAME`,
  c.`EDESC` AS relationship_with_proposer,
  a.`SP_EXCL_DESC` AS policy_exclusion,
  a.`EFF_DATE` AS member_effective_date,
  a.`TERM_REINST_PROC_DATE` AS member_cancellation_date,
  a.`LOADING_PER_MEMBER` AS loading_per_member,
  a.`DATE_OF_JOINING` AS date_of_joining,
  a.`REFER_PREV_POLICY` AS previouspolicyindicator,
  a.`SEX` AS gender
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_MEMBER AS a
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.final_policy_member_master_ph AS e
  ON e.cont_no = a.`CONT_NO` AND a.`MBR_NO` = e.member_no
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS b
  ON TRIM(b.`SYS_CODE`) = TRIM(a.`MBR_TYPE`) AND b.`SYS_TYPE` = 'MEMBER_TYPE'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS c
  ON TRIM(c.`SYS_CODE`) = TRIM(a.`PROPOSER_RELATION`)
  AND c.`SYS_TYPE` = 'PROPOSER_RELATION'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS d
  ON TRIM(a.`MBR_TERM_REASON`) = TRIM(d.`SYS_CODE`)
  AND d.`SYS_TYPE` = 'MBR_TERM_REASON'
"""), ['CONT_NO', 'MBR_NO', 'REG_DATE', 'STATUS', 'COI', 'GPA_SUM_INSURED', 'GCC_SUM_INSURED', 'GROUP_SUM_INSURED', 'SUM_INSURED', 'TERM_DATE', 'MBR_TYPE', 'MBR_PA_OPTED', 'STAFF_NO', 'DOB', 'MBR_TERM_REASON', 'PREV_MBRSHP_NO', 'PREV_MBR_NO', 'EDESC', 'NAME', 'relationship_with_proposer', 'policy_exclusion', 'member_effective_date', 'member_cancellation_date', 'loading_per_member', 'date_of_joining', 'previouspolicyindicator', 'gender'])
    df_row6 = talend_schema(df_row6, [('CONT_NO', 'String'), ('MBR_NO', 'String'), ('REG_DATE', 'Date'), ('STATUS', 'String'), ('COI', 'String'), ('GPA_SUM_INSURED', 'BigDecimal'), ('GCC_SUM_INSURED', 'BigDecimal'), ('GROUP_SUM_INSURED', 'BigDecimal'), ('SUM_INSURED', 'BigDecimal'), ('TERM_DATE', 'Date'), ('MBR_TYPE', 'String'), ('MBR_PA_OPTED', 'Integer'), ('STAFF_NO', 'String'), ('DOB', 'Date'), ('MBR_TERM_REASON', 'String'), ('PREV_MBRSHP_NO', 'String'), ('PREV_MBR_NO', 'String'), ('EDESC', 'String'), ('NAME', 'String'), ('relationship_with_proposer', 'String'), ('policy_exclusion', 'String'), ('member_effective_date', 'Date'), ('member_cancellation_date', 'Date'), ('loading_per_member', 'BigDecimal'), ('date_of_joining', 'Date'), ('previouspolicyindicator', 'String'), ('gender', 'String')])
    df_row6 = java_trim(df_row6, ['CONT_NO', 'MBR_NO', 'STATUS', 'COI', 'MBR_TYPE', 'STAFF_NO', 'MBR_TERM_REASON', 'PREV_MBRSHP_NO', 'PREV_MBR_NO', 'EDESC', 'NAME', 'relationship_with_proposer', 'policy_exclusion', 'previouspolicyindicator', 'gender'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_8 (MR_CONTRACT)
    df_row9 = by_position(read_sql(f"""
SELECT
  `APP_NO`,
  `RENEW_YEAR_NO`,
  `CONT_NO`,
  `CONT_YYMM`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT /* where \"CONT_NO\"='51029900' */
"""), ['APP_NO', 'RENEW_YEAR_NO', 'CONT_NO', 'CONT_YYMM'])
    df_row9 = talend_schema(df_row9, [('APP_NO', 'String'), ('RENEW_YEAR_NO', 'String'), ('CONT_NO', 'String'), ('CONT_YYMM', 'String')])
    df_row9 = java_trim(df_row9, ['APP_NO', 'RENEW_YEAR_NO', 'CONT_NO', 'CONT_YYMM'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_9 (BT_PLAN_RELATION_LIMIT)
    df_row15 = by_position(read_sql(f"""
SELECT
  C.`CONT_NO`,
  C.`CONT_YYMM`,
  CASE
    WHEN A.`PLAN_LIMIT` IS NULL
    THEN 0
    WHEN A.`PLAN_LIMIT` >= 99999999.99
    THEN 0
    ELSE (
      A.`PLAN_LIMIT` * B.`RELATION_LIMIT`
    ) / 100
  END AS `PLAN_LIMIT`,
  A.`PROD_TYPE`,
  B.`MEMBER_TYPE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN AS A
INNER JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN_RELATION_LIMIT AS B
  ON A.`PLAN_ID` = B.`PLAN_ID`
INNER JOIN (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    MAX(`PLAN_ID`) AS `PLAN_ID`
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONT_CLS
  GROUP BY
    `CONT_NO`,
    `CONT_YYMM`
) AS C
  ON A.`PLAN_ID` = C.`PLAN_ID` /* where C.\"CONT_NO\"='51029900' */
"""), ['CONT_NO', 'CONT_YYMM', 'PLAN_LIMIT', 'PROD_TYPE', 'MEMBER_TYPE'])
    df_row15 = talend_schema(df_row15, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('PROD_TYPE', 'String'), ('MEMBER_TYPE', 'String')])
    df_row15 = java_trim(df_row15, ['CONT_NO', 'CONT_YYMM', 'PROD_TYPE', 'MEMBER_TYPE'])  # Talend trims these on read
    # --- tMap tMap_2
    _m = df_row5.alias('row5')
    _lk = df_row6.alias('row6')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'MBR_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row6.CONT_NO")) & (F.col("row5.member_no")).eqNullSafe(F.col("row6.MBR_NO")), 'left')
    _lk = df_row9.alias('row9')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row9.CONT_NO")) & (F.col("row5.cont_yymm")).eqNullSafe(F.col("row9.CONT_YYMM")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM', 'MEMBER_TYPE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row15.CONT_NO")) & (F.col("row5.cont_yymm")).eqNullSafe(F.col("row15.CONT_YYMM")) & (F.col("row6.MBR_TYPE")).eqNullSafe(F.col("row15.MEMBER_TYPE")), 'left')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['member_no', 'policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.member_no")).eqNullSafe(F.col("row24.member_no")) & (F.col("row5.policy_no")).eqNullSafe(F.col("row24.policy_number")), 'left')
    _m = _m.withColumn("__var_contract_no_flg", F.when(ISNULL(F.col("row5.cont_no")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_age_flg", F.when(ISNULL(F.col("row5.mbr_risk_startdate")), F.lit(True)).otherwise(F.when(ISNULL(F.col("row6.DOB")), F.lit(True)).otherwise(F.when(((diffDateFloor(F.col("row5.mbr_risk_startdate"), F.col("row6.DOB"), 'yyyy') > F.lit(999)) | (diffDateFloor(F.col("row5.mbr_risk_startdate"), F.col("row6.DOB"), 'yyyy') < F.lit((-999)))), F.lit(False)).otherwise(F.lit(True)))))
    _m = _m.withColumn("__var_dob_date_flg", isDate(F.coalesce(F.date_format(F.col("row6.DOB"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_age_msg", F.when((F.col("__var_age_flg") == F.lit(False)), F.lit('DOB')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_contract_no_msg", F.when((F.col("__var_contract_no_flg") == F.lit(False)), F.lit('contract_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_dob_date_msg", F.when((F.col("__var_dob_date_flg") == F.lit(False)), F.lit('DOB')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_contract_no_flg") == F.lit(True)) & (F.col("__var_dob_date_flg") == F.lit(True))) & (F.col("__var_age_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(F.when((F.col("__var_dob_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_dob_date_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_contract_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_contract_no_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_age_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_age_msg"), F.lit(' invalid format')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.when(((~F.col("__var_rejection_reason").contains(F.lit('is null'))) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(F.when((F.col("__var_contract_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_contract_no_msg"))), F.when((F.col("__var_age_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_age_msg")))), F.when((F.col("__var_dob_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_dob_date_msg")))))
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row5.transaction_status")), F.lit('F')).otherwise(F.col("row5.transaction_status")))
    df_copyOfout1 = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row5.membership_id").alias('membership_id'),
    F.col("row5.member_no").alias('member_no'),
    F.col("row5.mbr_risk_startdate").alias('member_start_date'),
    F.col("row6.REG_DATE").alias('member_inception_date'),
    F.when(F.coalesce(F.col("__var_var1") == F.lit('F'), F.lit(False)), F.col("row5.mbr_risk_enddate")).otherwise(F.col("row24.member_end_date")).alias('member_end_date'),
    F.col("row15.PLAN_LIMIT").alias('member_si'),
    F.col("row6.EDESC").alias('member_type'),
    F.col("row6.STATUS").alias('member_status'),
    F.col("row5.policy_no").alias('policy_number'),
    F.col("row6.COI").alias('certificate_number'),
    F.col("row6.GPA_SUM_INSURED").alias('gpa_sum_insured'),
    F.col("row6.GCC_SUM_INSURED").alias('gcc_sum_insured'),
    F.col("row6.GROUP_SUM_INSURED").alias('group_sum_insured'),
    F.col("row6.SUM_INSURED").alias('sum_insured'),
    concat_java(concat_java(F.col("row5.cont_no"), LEFT(F.col("row5.cont_yymm"), 4)), F.col("row9.RENEW_YEAR_NO")).alias('master_policy_number'),
    F.col("row5.cont_no").alias('cont_no'),
    F.col("row9.APP_NO").alias('application_number'),
    F.col("row15.PROD_TYPE").alias('product_code'),
    F.col("row6.TERM_DATE").alias('term_date'),
    F.col("row6.MBR_PA_OPTED").alias('mbr_pa_opted'),
    F.col("row6.STAFF_NO").alias('corp_employee_code'),
    F.lit(None).alias('deletion_status'),
    F.lit(context.source_system2).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.when((F.col("__var_flag") == F.lit(False)), F.lit(None)).otherwise(F.col("row6.DOB")).alias('dob'),
    F.when((F.col("__var_flag") == F.lit(False)), F.lit(None)).otherwise(F.when(((~ISNULL(F.col("row5.mbr_risk_startdate"))) & (~ISNULL(F.col("row6.DOB")))), diffDateFloor(F.col("row5.mbr_risk_startdate"), F.col("row6.DOB"), 'yyyy')).otherwise(F.lit(None))).alias('age'),
    F.col("row6.MBR_TERM_REASON").alias('cancellation_reason'),
    F.col("row5.create_date_src").alias('create_date_src'),
    F.col("row5.upd_date_src").alias('upd_date_src'),
    F.col("row6.PREV_MBRSHP_NO").alias('prev_membership_id'),
    F.col("row6.PREV_MBR_NO").alias('prev_member_no'),
    F.lit(None).alias('member_1st_inception_date'),
    F.col("row5.cont_yymm").alias('cont_yymm'),
    F.col("row6.NAME").alias('name'),
    F.col("row5.replicationdatetime").alias('replicationdatetime'),
    F.col("row6.relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("row6.policy_exclusion").alias('policy_exclusion'),
    F.col("row6.member_effective_date").alias('member_effective_date'),
    F.col("row5.family_id").alias('family_id'),
    F.col("row6.member_cancellation_date").alias('member_cancellation_date'),
    F.col("row5.net_premium").alias('net_premium'),
    F.col("row5.transaction_status_upd").alias('transaction_status'),
    F.col("row6.loading_per_member").alias('loading_per_member'),
    F.col("row6.date_of_joining").alias('date_of_joining'),
    F.col("row6.previouspolicyindicator").alias('previouspolicyindicator'),
    F.col("row6.gender").alias('gender')
)
    # --- tPostgresqlOutput tDBOutput_5 (policy_member_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("member_start_date").alias("member_start_date"), F.col("member_inception_date").alias("member_inception_date"), F.col("member_end_date").alias("member_end_date"), F.col("member_si").alias("member_si"), F.col("member_type").alias("member_type"), F.col("member_status").alias("member_status"), F.col("policy_number").alias("policy_number"), F.col("certificate_number").alias("certificate_number"), F.col("gpa_sum_insured").alias("gpa_sum_insured"), F.col("gcc_sum_insured").alias("gcc_sum_insured"), F.col("group_sum_insured").alias("group_sum_insured"), F.col("sum_insured").alias("sum_insured"), F.col("master_policy_number").alias("master_policy_number"), F.col("cont_no").alias("cont_no"), F.col("application_number").alias("application_number"), F.col("product_code").alias("product_code"), F.col("term_date").alias("term_date"), F.col("mbr_pa_opted").alias("mbr_pa_opted"), F.col("corp_employee_code").alias("corp_employee_code"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("cancellation_reason").alias("cancellation_reason"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("prev_membership_id").alias("prev_membership_id"), F.col("prev_member_no").alias("prev_member_no"), F.col("member_1st_inception_date").alias("member_1st_inception_date"), F.col("cont_yymm").alias("cont_yymm"), F.col("name").alias("name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("policy_exclusion").alias("policy_exclusion"), F.col("member_effective_date").alias("member_effective_date"), F.col("family_id").alias("family_id"), F.col("member_cancellation_date").alias("member_cancellation_date"), F.col("net_premium").alias("net_premium"), F.col("transaction_status").alias("transaction_status"), F.col("loading_per_member").alias("loading_per_member"), F.col("date_of_joining").alias("date_of_joining"), F.col("previouspolicyindicator").alias("previouspolicyindicator"), F.col("gender").alias("gender")), _t, 'UPDATE_OR_INSERT', keys=['member_no', 'policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBInput_12()  # SUBJOB_OK tDBInput_4 -> tDBInput_12

def sj_tDBInput_10():
    """Talend subjob starting at tDBInput_10."""
    globalMap["__current_component"] = 'tDBInput_10'
    # --- tPostgresqlInput tDBInput_10 (MR_MEMBER)
    df_row17 = by_position(read_sql(f"""
SELECT DISTINCT
  CONCAT(COALESCE(`CONT_NO`, ''), COALESCE(`MBR_NO`, '')) AS `key1`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_MEMBER
WHERE
  `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}' /* where concat(\"CONT_NO\",\"MBR_NO\")='510299000051706018' */
"""), ['key1'])
    df_row17 = talend_schema(df_row17, [('key1', 'String')])
    # --- tMap tMap_8
    _m = df_row17.alias('row17')
    df_out2 = _m.select(
    F.col("row17.key1").alias('key1'),
    getCurrentDate().alias('insert_datetime')
)
    # --- tPostgresqlOutput tDBOutput_12 (policy_member_master_phoenix_lookup)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.lookup_table2}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out2.select(F.col("key1").alias("key1"), F.col("insert_datetime").alias("insert_datetime")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    sj_tDBRow_2()  # SUBJOB_OK tDBInput_10 -> tDBRow_2

def sj_tDBInput_12():
    """Talend subjob starting at tDBInput_12."""
    globalMap["__current_component"] = 'tDBInput_12'
    # --- tPostgresqlInput tDBInput_12 (policy_member_premium_deletion_status)
    df_row22 = by_position(read_sql(f"""
WITH dataset AS (
  SELECT DISTINCT
    policy_no,
    member_no
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    source_application = 'Phoenix'
    AND (
      upd_date_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR last_upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
)
SELECT
  a.member_no,
  a.policy_no,
  COUNT(*) AS cn,
  COUNT(CASE WHEN a.deletion_status = 'Y' THEN 1 END) AS cn1
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium AS a
INNER JOIN dataset AS b
  ON a.policy_no = b.policy_no AND a.member_no = b.member_no
GROUP BY
  a.member_no,
  a.policy_no
HAVING
  COUNT(*) = COUNT(CASE WHEN a.deletion_status = 'Y' THEN 1 END)
"""), ['member_no', 'policy_no'])
    df_row22 = talend_schema(df_row22, [('member_no', 'String'), ('policy_no', 'String')])
    # --- tMap tMap_9
    _m = df_row22.alias('row22')
    df_out3 = _m.select(
    F.col("row22.member_no").alias('member_no'),
    F.col("row22.policy_no").alias('policy_number'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_13 (policy_member_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out3.select(F.col("member_no").alias("member_no"), F.col("policy_number").alias("policy_number"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['member_no', 'policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  membership_id,
  member_no,
  member_start_date,
  member_inception_date,
  member_end_date,
  member_si,
  member_type,
  member_status,
  policy_number,
  certificate_number,
  gpa_sum_insured,
  gcc_sum_insured,
  group_sum_insured,
  sum_insured,
  master_policy_number,
  cont_no,
  application_number,
  product_code,
  term_date,
  mbr_pa_opted,
  corp_employee_code,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  dob,
  age,
  cancellation_reason,
  create_date_src,
  upd_date_src,
  member_1st_inception_date,
  prev_membership_id,
  prev_member_no,
  cont_yymm,
  name,
  replicationdatetime,
  relationship_with_proposer,
  policy_exclusion,
  member_split_reissue_date,
  cumulative_bonus,
  member_effective_date,
  family_id,
  member_cancellation_date,
  net_premium,
  loading_per_member,
  date_of_joining,
  previouspolicyindicator
)
SELECT
  membership_id,
  member_no,
  member_start_date,
  member_inception_date,
  member_end_date,
  member_si,
  member_type,
  member_status,
  policy_number,
  certificate_number,
  gpa_sum_insured,
  gcc_sum_insured,
  group_sum_insured,
  sum_insured,
  master_policy_number,
  cont_no,
  application_number,
  product_code,
  term_date,
  mbr_pa_opted,
  corp_employee_code,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  dob,
  age,
  cancellation_reason,
  create_date_src,
  upd_date_src,
  member_1st_inception_date,
  prev_membership_id,
  prev_member_no,
  cont_yymm,
  name,
  replicationdatetime,
  relationship_with_proposer,
  policy_exclusion,
  member_split_reissue_date,
  cumulative_bonus,
  member_effective_date,
  family_id,
  member_cancellation_date,
  net_premium,
  loading_per_member,
  date_of_joining,
  previouspolicyindicator
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}' AND source_application = '{context.source_system2}'
""")
    sj_tDBRow_6()  # COMPONENT_OK tDBRow_1 -> tDBRow_6

def sj_tWriteJSONField_3():
    """Talend subjob starting at tWriteJSONField_3."""
    globalMap["__current_component"] = 'tWriteJSONField_3'
    # --- tPostgresqlOutput tDBOutput_6 (invalid_rejected_records)
    # tPostgresqlOutput tDBOutput_6 is deactivated in Talend
    # --- tMap tMap_5
    # tMap tMap_5 is deactivated in Talend
    # --- tWriteJSONField tWriteJSONField_3
    # tWriteJSONField tWriteJSONField_3 is deactivated in Talend
    pass

def sj_tWriteJSONField_2():
    """Talend subjob starting at tWriteJSONField_2."""
    globalMap["__current_component"] = 'tWriteJSONField_2'
    # --- tPostgresqlOutput tDBOutput_4 (mandatory_rejected_records)
    # tPostgresqlOutput tDBOutput_4 is deactivated in Talend
    # --- tMap tMap_4
    # tMap tMap_4 is deactivated in Talend
    # --- tWriteJSONField tWriteJSONField_2
    # tWriteJSONField tWriteJSONField_2 is deactivated in Talend
    pass

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (policy_member_premium)
    # tPostgresqlInput tDBInput_6 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_14 (policy_member_master_phoenix_lookup)
    # tPostgresqlOutput tDBOutput_14 is deactivated in Talend
    pass

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # 3 statements, run in order
    run_sql(f"""
DROP TABLE IF EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.status_map
""")
    run_sql(f"""
CREATE TABLE `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.status_map
USING DELTA AS
(
  SELECT
    policy_no,
    member_no,
    CASE
      WHEN BOOL_OR(COALESCE(transaction_status, 'F') = 'F')
      THEN 'F'
      ELSE MAX(transaction_status)
    END AS resolved_status
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    source_application = 'Phoenix'
  GROUP BY
    policy_no,
    member_no
)
""")
    # CREATE INDEX idx_policy_no_member_no ...: Postgres performance only, nothing to do on Delta
    sj_tJava_5()  # COMPONENT_OK tDBRow_2 -> tJava_5

def sj_tDBRow_4():
    """Talend subjob starting at tDBRow_4."""
    globalMap["__current_component"] = 'tDBRow_4'
    # --- tPostgresqlRow tDBRow_4
    # 7 statements, run in order
    run_sql(f"""
DROP TABLE IF EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.all_column_rwn
""")
    run_sql(f"""
CREATE TABLE `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.all_column_rwn
USING DELTA AS
SELECT
  p.membership_id,
  p.transaction_id,
  p.member_no,
  p.mbr_risk_startdate,
  p.mbr_risk_enddate,
  p.policy_no,
  p.cont_no,
  p.cont_yymm,
  p.create_date_src,
  p.upd_date_src,
  p.replicationdatetime,
  p.last_upd_date,
  CASE
    WHEN LENGTH(p.member_no) < 10
    THEN p.cont_no || CAST(SUBSTRING(LPAD(p.member_no, 10, '0'), 1, 7) AS STRING)
    ELSE p.cont_no || CAST(SUBSTRING(p.member_no, 1, 7) AS STRING)
  END AS family_id,
  SUM(p.policy_gwp) OVER (PARTITION BY p.policy_no, p.member_no) AS net_premium,
  p.transaction_status,
  s.resolved_status AS transaction_status_upd,
  ROW_NUMBER() OVER (
    PARTITION BY p.policy_no, p.member_no
    ORDER BY p.create_date_src DESC NULLS FIRST, p.upd_date_src DESC NULLS FIRST, p.last_upd_date DESC NULLS FIRST
  ) AS rwn
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium AS p
JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.status_map AS s
  ON p.policy_no = s.policy_no
  AND p.member_no = s.member_no
  AND p.source_application = 'Phoenix'
  AND COALESCE(p.deletion_status, 'no') <> 'Y'
""")
    # CREATE INDEX IF ...: Postgres performance only, nothing to do on Delta
    # CREATE INDEX IF ...: Postgres performance only, nothing to do on Delta
    # CREATE INDEX idx_acr_upd_date_src ...: Postgres performance only, nothing to do on Delta
    # CREATE INDEX idx_acr_replication_dt ...: Postgres performance only, nothing to do on Delta
    # CREATE INDEX idx_acr_last_upd_date ...: Postgres performance only, nothing to do on Delta
    sj_tJava_13()  # COMPONENT_OK tDBRow_4 -> tJava_13

def sj_tDBRow_5():
    """Talend subjob starting at tDBRow_5."""
    globalMap["__current_component"] = 'tDBRow_5'
    # --- tPostgresqlRow tDBRow_5
    # 2 statements, run in order
    run_sql(f"""
DROP TABLE IF EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.final_policy_member_master_ph
""")
    # schema log_db resolved at translation time from context.targetdblogschema
    run_sql(f"""
CREATE TABLE `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.final_policy_member_master_ph
USING DELTA AS
SELECT
  *
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.all_column_rwn
WHERE
  rwn = 1
  AND (
    `upd_date_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `last_upd_date` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR CONCAT(COALESCE(cont_no, ''), COALESCE(member_no, '')) IN (
      SELECT
        key1
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.lookup_table2}`
    )
  )
""")
    sj_tDBRow_8()  # COMPONENT_OK tDBRow_5 -> tDBRow_8

def sj_tDBRow_6():
    """Talend subjob starting at tDBRow_6."""
    globalMap["__current_component"] = 'tDBRow_6'
    # --- tPostgresqlRow tDBRow_6
    # 3 statements, run in order
    run_sql(f"""
DROP TABLE IF EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.status_map
""")
    run_sql(f"""
DROP TABLE IF EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.all_column_rwn
""")
    run_sql(f"""
DROP TABLE IF EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.final_policy_member_master_ph
""")

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    print(jstr('First tdbrow created'))
    sj_tDBRow_4()  # COMPONENT_OK tJava_5 -> tDBRow_4

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    print(jstr('Second temp table created,second started'))
    sj_tDBRow_5()  # COMPONENT_OK tJava_13 -> tDBRow_5

def sj_tDBRow_8():
    """Talend subjob starting at tDBRow_8."""
    globalMap["__current_component"] = 'tDBRow_8'
    # --- tPostgresqlRow tDBRow_8
    # @@STUB:S187ad219e1@@ sql: sql parse: Invalid expression / Unexpected token. Line 6, Col: 21.
    raise NotImplementedError("S187ad219e1: tPostgresqlRow tDBRow_8, see todo.json")
    sj_tDBInput_4()  # COMPONENT_OK tDBRow_8 -> tDBInput_4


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
