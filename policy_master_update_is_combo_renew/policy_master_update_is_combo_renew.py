# Databricks notebook source
# Translated from Talend job policy_master_update_is_combo_renew 0.3 (policy_master_update_is_combo_renew/process/policy_master_update_is_combo_renew_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_master_update_is_combo_renew'
CONTEXT_TYPES = {'target_table_name': 'String',
 'targetdbserver': 'String',
 'targetdbmainschema': 'String',
 'source_table_name': 'String',
 'starttime': 'Date',
 'sourcedbdatabase': 'String',
 'table_name': 'String',
 'incrementalload': 'Boolean',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'targetdbport': 'String',
 'targetdbusername': 'String',
 'targetdblogschema': 'String',
 'sourcejavaurl': 'String',
 'source_system': 'String',
 'sourcedbserver': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'startdateload': 'String',
 'targetdbdatabase': 'String',
 'sourcedbport': 'String',
 'sourcedbusername': 'String',
 'toemail': 'String',
 'targetjavaurl': 'String',
 'load_from_date': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'incremental_end_datetime': 'String',
 'last_load_date': 'String',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'target_table_name': 'policy_master',
 'targetdbserver': '172.23.119.186',
 'targetdbmainschema': 'cur_sales',
 'source_table_name': None,
 'starttime': None,
 'sourcedbdatabase': 'postgres',
 'table_name': None,
 'incrementalload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'targetdbport': '5432',
 'targetdbusername': '@@REDACTED@@',
 'targetdblogschema': 'log_db',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'source_system': None,
 'sourcedbserver': '172.23.119.185',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'cur_sales',
 'startdateload': None,
 'targetdbdatabase': 'postgres',
 'sourcedbport': '5432',
 'sourcedbusername': '@@REDACTED@@',
 'toemail': 'consultant.surajvishwakarma@nivabupa.com;consultant.abhishek.srivastava@nivabupa.com;consultant.mahimasingla@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;Nitu.Kumari4@nivabupa.com;consultant.akashdevendragawande@nivabupa.com',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'load_from_date': '01-01-1900 00:00',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'incremental_end_datetime': None,
 'last_load_date': None,
 'config_file_path': '"/home/nivanewbi/context_policy_master_update_eldest_age_is_combo_renew.csv"'}  # non-secret values from the Talend context file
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
    context.incrementalload = False
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    # COMPONENT_OK -> tDBInput_1 is deactivated
    sj_tJava_3()  # SUBJOB_OK tJava_2 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tJava_9()  # COMPONENT_OK tJava_3 -> tJava_9
    sj_tJava_7()  # SUBJOB_OK tJava_3 -> tJava_7

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_4 -> tSendMail_1

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # tPostgresqlInput tDBInput_1 is deactivated in Talend
    # --- tJavaRow tJavaRow_1
    # tJavaRow tJavaRow_1 is deactivated in Talend
    pass
    # COMPONENT_OK -> tJava_6 is deactivated

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_1()  # COMPONENT_OK tSendMail_1 -> tDie_1

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('Due to connection error Job is Failed', 4)

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_5()  # COMPONENT_ERROR tDBConnection_2 -> tJava_5
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_5 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # COMPONENT_OK tSendMail_2 -> tDie_2

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    # tJava tJava_6 is deactivated in Talend
    pass
    # COMPONENT_OK -> tFixedFlowInput_2 is deactivated

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1
    # SUBJOB_OK -> tJava_10 is deactivated

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_9 -> tDBInput_3
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_5_NB_LINE_UPDATED')

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_3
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
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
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

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('Due to connection error Job is Failed', 4)

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    # tPostgresqlOutput tDBOutput_3 is deactivated in Talend
    # --- tFixedFlowInput tFixedFlowInput_2
    # tFixedFlowInput tFixedFlowInput_2 is deactivated in Talend
    pass

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    # tJava tJava_10 is deactivated in Talend
    pass
    # COMPONENT_OK -> tFixedFlowInput_3 is deactivated

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tPostgresqlOutput tDBOutput_2 (control)
    # tPostgresqlOutput tDBOutput_2 is deactivated in Talend
    # --- tFixedFlowInput tFixedFlowInput_3
    # tFixedFlowInput tFixedFlowInput_3 is deactivated in Talend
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

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (policy_member_master_max)
    # tPostgresqlInput tDBInput_7 is deactivated in Talend
    # --- tJavaRow tJavaRow_4
    # tJavaRow tJavaRow_4 is deactivated in Talend
    pass

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_2 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  combo_appno,
  SUBSTRING(cont_yymm, 1, 4) AS cont_yymm,
  cont_yymm AS cont_yymm_new /* ,combo_appno */
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
/* limit 10 */
WHERE
  business_model = 'B2C'
  AND combo_appno IS NOT NULL
  AND is_combo_app_no_renewed IS NULL
  AND business_type = 'RENEWAL' /* where creation_date_and_time >= '{context.last_load_date}' */
"""), ['combo_appno', 'cont_yymm', 'cont_yymm_new'])
    df_row7 = talend_schema(df_row7, [('combo_appno', 'String'), ('cont_yymm', 'String'), ('cont_yymm_new', 'String')])
    # --- tPostgresqlInput tDBInput_3 (mr_contract)
    df_row2 = by_position(read_sql(f"""
WITH ranked_contracts AS (
  SELECT
    `APP_NO` AS appno,
    SUBSTRING(`CONT_YYMM`, 1, 4) AS cont_yymm,
    ROW_NUMBER() OVER (
      PARTITION BY `APP_NO`, SUBSTRING(`CONT_YYMM`, 1, 4)
      ORDER BY `CRT_DATE` DESC NULLS FIRST
    ) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT
  WHERE
    `CONT_NO` LIKE '3%'
)
SELECT
  appno,
  cont_yymm
FROM ranked_contracts
WHERE
  rn = 1
"""), ['appno', 'cont_yymm'])
    df_row2 = talend_schema(df_row2, [('appno', 'String'), ('cont_yymm', 'String')])
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['combo_appno', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.appno")).eqNullSafe(F.col("row7.combo_appno")) & (F.col("row2.cont_yymm")).eqNullSafe(F.col("row7.cont_yymm")), 'inner')
    df_copyOfout1_0 = _m.select(
    F.col("row2.appno").alias('combo_appno'),
    F.col("row7.cont_yymm_new").alias('cont_yymm'),
    F.when(ISNULL(F.col("row7.combo_appno")), F.lit('NotRenewed')).otherwise(F.lit('Renewed')).alias('is_combo_app_no_renewed'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_copyOfout1_0, [], case_sensitive=True)
    df_row1 = _uniq
    # --- tPostgresqlOutputBulkExec tDBOutputBulkExec_1
    # tDBOutputBulkExec_1: Talend bulk-loads via a temporary file; Delta writes directly
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_row1.select(F.col("combo_appno").alias("combo_appno"), F.col("cont_yymm").alias("cont_yymm"), F.col("is_combo_app_no_renewed").alias("is_combo_app_no_renewed"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['combo_appno', 'cont_yymm'])
    for _k, _v in _res.items():
        globalMap["tDBOutputBulkExec_1_" + _k] = _v
    sj_tFileDelete_1()  # COMPONENT_OK tDBOutputBulkExec_1 -> tFileDelete_1

def sj_tFileDelete_1():
    """Talend subjob starting at tFileDelete_1."""
    globalMap["__current_component"] = 'tFileDelete_1'
    # --- tFileDelete tFileDelete_1
    # @@STUB:N601c6e3ac8@@ non_delta_source: tFileDelete is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N601c6e3ac8: tFileDelete tFileDelete_1, see todo.json")

def sj_tDBOutput_5():
    """Talend subjob starting at tDBOutput_5."""
    globalMap["__current_component"] = 'tDBOutput_5'
    # --- tPostgresqlOutput tDBOutput_5 (policy_master)
    # tPostgresqlOutput tDBOutput_5 is deactivated in Talend
    pass

def sj_tDBOutput_4():
    """Talend subjob starting at tDBOutput_4."""
    globalMap["__current_component"] = 'tDBOutput_4'
    # --- tPostgresqlOutput tDBOutput_4
    # tPostgresqlOutput tDBOutput_4 is deactivated in Talend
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
