# Databricks notebook source
# Translated from Talend job policy_member_master_ohi 3.5 (OHI JOBS/policy_member_master_ohi/process/policy_member_master_ohi_3.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_member_master_ohi'
CONTEXT_TYPES = {'dayscount': 'Integer',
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
 'incremental_end_datetime': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String',
 'environment': 'String',
 'last_load_date_main': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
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
 'toemail': 'consultant.surajvishwakarma@nivabupa.com '
            ';Kishor.Kalaskar@nivabupa.com',
 'last_load_date': None,
 'load_from_date': None,
 'source_system': 'OHI_POLICY',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'OHI_POLICY',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'policy_member_master',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_policy_premium_ohi.csv"',
 'environment': 'prod',
 'last_load_date_main': None}  # non-secret values from the Talend context file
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
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_8 -> tJava_10

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date_main),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_6 -> tDBInput_4
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_7 -> tJava_9
        sj_tJava_9()
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_6
        sj_tJava_6()
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_12 (NET_premium and Gross)
    df_row16 = by_position(read_sql(f"""
WITH ranked AS (
  SELECT
    `FIN_TPD`.`POLICY_NUMBER` AS policy_number,
    `FIN_TPD`.`FIN_MESSAGE_ID` AS transaction_id,
    `FIN_TD`.`INSURABLE_ENTITY_CODE` AS member_id,
    ROW_NUMBER() OVER (
      PARTITION BY `FIN_TPD`.`FIN_MESSAGE_ID`
      ORDER BY `FIN_TD`.`INSURABLE_ENTITY_CODE` NULLS LAST
    ) AS rn
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
), premium_raw /* AND \"FIN_TPD\".\"FIN_MESSAGE_ID\" IN ( */ /* SELECT transaction_id FROM log_db.ohi_policy_member_premium_incremental_id ) */ AS (
  SELECT
    CAST(`FIN_TPD`.`FIN_MESSAGE_ID` AS STRING) AS transaction_id,
    CAST(`FIN_TPD`.`POLICY_NUMBER` AS STRING) AS policy_no,
    `FIN_TDPD`.`GENERAL_LEDGER_ACCOUNT` AS gl_account,
    `FIN_TD`.`AMOUNT` AS amount,
    CASE
      WHEN `FIN_TD`.`INSURABLE_ENTITY_CODE` IS NULL
      THEN r.member_id
      ELSE CAST(`FIN_TD`.`INSURABLE_ENTITY_CODE` AS STRING)
    END AS member_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS `FIN_TDPD`
    ON `FIN_TDPD`.`FTDL_ID` = `FIN_TD`.`ID`
    AND `FIN_TDPD`.is_deleted = 'N'
    AND `FIN_TDPD`.`IND_INVOICE` <> 'N'
  LEFT JOIN ranked AS r
    ON `FIN_TPD`.`FIN_MESSAGE_ID` = r.transaction_id AND r.rn = 1
  WHERE
    `FIN_BASE`.is_deleted = 'N'
)
SELECT
  policy_no,
  member_id,
  SUM(CASE WHEN gl_account IN ('90191080', '61011010') THEN amount ELSE 0 END) AS net_premium
FROM premium_raw
GROUP BY
  policy_no,
  member_id
"""), ['policy_no', 'member_id', 'net_premium'])
    df_row16 = talend_schema(df_row16, [('policy_no', 'String'), ('member_id', 'String'), ('net_premium', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_2 (POL_POLICY_ENROLLMENTS_BV)
    df_row2 = by_position(read_sql(f"""
SELECT
  CAST(a.`POLICY_NUMBER` AS STRING) AS policy_number,
  CAST(d.`CODE` AS STRING) AS member_no,
  PPE.`START_DATE` AS date_of_joining,
  PPE.`START_DATE` AS member_1st_inception_date,
  PPE.`START_DATE` AS member_inception_date,
  x.`MBR_ENR_STATUS` AS member_status,
  x.`REASON` AS cancellation_reason,
  c.`CREATION_DATE` AS create_date_src,
  c.`LAST_UPDATED_DATE` AS upd_date_src,
  c.`etl_update_date` AS replicationdatetime,
  CAST(b.`TOTAL_UW_LOADING_PERCENTAGE` AS DECIMAL) AS loading_per_member
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
  ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS c
  ON b.`INSE_ID` = c.`ID` AND c.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS d
  ON c.`CODE` = d.`CODE` AND d.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POL_ENROLL_INS_CLASSES_BV AS PPE
  ON b.`ID` = PPE.`POEN_ID` AND PPE.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_INSURABLE_CLASSES_BV AS PICC
  ON PICC.`ID` = PPE.`INSC_ID` AND PICC.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV AS x
  ON b.`ID` = x.`BASE_TABLE_ID` AND x.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.`IND_LAST_APPROVED_VERSION` = 'Y'
"""), ['policy_number', 'member_no', 'date_of_joining', 'member_1st_inception_date', 'member_inception_date', 'member_status', 'cancellation_reason', 'create_date_src', 'upd_date_src', 'replicationdatetime', 'loading_per_member'])
    df_row2 = talend_schema(df_row2, [('policy_number', 'String'), ('member_no', 'String'), ('date_of_joining', 'Date'), ('member_1st_inception_date', 'Date'), ('member_inception_date', 'Date'), ('member_status', 'String'), ('cancellation_reason', 'String'), ('create_date_src', 'Date'), ('upd_date_src', 'Date'), ('replicationdatetime', 'Date'), ('loading_per_member', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_3 (relationship_with_proposer)
    df_row7 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    b.`ID` AS `POL_POLICY_ENROLLMENTS_BV_ID`,
    a.`CODE`,
    b.`POLI_ID`,
    PICC.`CODE` AS relationship_with_proposer,
    CAST(a.`POLICY_NUMBER` AS STRING) AS policy_no,
    CAST(c.`CODE` AS STRING) AS member_id,
    ROW_NUMBER() OVER (PARTITION BY b.`ID` ORDER BY b.`LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
    ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS c
    ON b.`INSE_ID` = c.`ID` AND c.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS d
    ON c.`CODE` = d.`CODE` AND d.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POL_ENROLL_INS_CLASSES_BV AS PPE
    ON b.`ID` = PPE.`POEN_ID` AND PPE.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_INSURABLE_CLASSES_BV AS PICC
    ON PICC.`ID` = PPE.`INSC_ID` AND PICC.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV AS x
    ON b.`ID` = x.`BASE_TABLE_ID` AND x.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N'
) AS t
WHERE
  t.`RN` = 1
"""), ['POL_POLICY_ENROLLMENTS_BV_ID', 'CODE', 'POLI_ID', 'relationship_with_proposer', 'policy_no', 'member_id', 'RN'])
    df_row7 = talend_schema(df_row7, [('POL_POLICY_ENROLLMENTS_BV_ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('POLI_ID', 'BigDecimal'), ('relationship_with_proposer', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('RN', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_4 (POL_POLICIES_BV)
    # REVIEW: LIMIT without ORDER BY in a subquery/CTE - which row is kept is arbitrary (Postgres and Spark may pick different rows when several match)
    df_row1 = by_position(read_sql(f"""
WITH `BASE_POLICIES` AS (
  SELECT
    `ID`,
    `CODE`,
    `POLICY_NUMBER`,
    `APPLICATION_ID`,
    `CREATION_DATE`,
    `POLICY_TERM`,
    `POLICY_SUB_STATUS`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `IND_LAST_APPROVED_VERSION` = 'Y' AND is_deleted = 'N'
), `ENROLLED_MEMBERS` AS (
  SELECT
    `PE`.`INSE_ID`,
    `PE`.`ID` AS `ENROLLMENTS_BV_ID`,
    `PE`.`POLI_ID`,
    `PE`.`AGE`,
    `IE`.`CODE` AS `MEMBER_ID`,
    `MR`.`ID` AS `MEMBER_REL_ID`,
    `MR`.`FIRST_NAME` AS `MEMBER_FIRST_NAME`,
    `MR`.`MIDDLE_NAME` AS `MEMBER_MIDDLE_NAME`,
    `MR`.`GENDER`,
    `MR`.`NAME` AS `MEMBER_LAST_NAME`,
    `MR`.`DATE_OF_BIRTH` AS `DOB`,
    `ENP`.`START_DATE`,
    `ENP`.`END_DATE`,
    `PV`.`AMOUNT` AS `BASE_SI`,
    `PV2`.`AMOUNT` AS `PA_SI`,
    `PROD`.`CODE` AS `PRODUCT_NAME`,
    CASE WHEN `PV2`.`AMOUNT` > 0 THEN 1 ELSE 0 END AS mbr_pa_opted
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
    ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `MR`
    ON `IE`.`CODE` = `MR`.`CODE` AND `MR`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS `ENP`
    ON `PE`.`ID` = `ENP`.`POEN_ID` AND `ENP`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS `PV`
    ON `ENP`.`ID` = `PV`.`POEP_ID`
    AND `PV`.`PARA_ID` = 215689595
    AND `PV`.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS `PV2`
    ON `ENP`.`ID` = `PV2`.`POEP_ID`
    AND `PV2`.`PARA_ID` = 401034981
    AND `PV2`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS `PROD`
    ON `ENP`.`ENPR_ID` = `PROD`.`ID` AND `PROD`.is_deleted = 'N'
  WHERE
    `PE`.is_deleted = 'N'
), `ACTIVE_CONTR_PERIOD` AS (
  SELECT
    `POLI_ID`,
    `START_DATE`,
    `END_DATE`
  FROM (
    SELECT
      `POLI_ID`,
      `START_DATE`,
      `END_DATE`,
      ROW_NUMBER() OVER (PARTITION BY `POLI_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV
    WHERE
      (
        `END_DATE` IS NULL OR CURRENT_DATE <= `END_DATE`
      ) AND is_deleted = 'N'
  ) AS `sub`
  WHERE
    `RN` = 1
), `MAIN_AGENTDETAIL` AS (
  SELECT
    `BASE_TABLE_ID`,
    `AGENT_CODE`,
    `CHANNEL_CODE`
  FROM (
    SELECT
      `BASE_TABLE_ID`,
      `AGENT_CODE`,
      `CHANNEL_CODE`,
      ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV
    WHERE
      (
        CAST(`END_DATE` AS DATE) IS NULL OR CURRENT_DATE <= CAST(`END_DATE` AS DATE)
      )
      AND is_deleted = 'N'
  ) AS `sub`
  WHERE
    `RN` = 1
), `PH_CURRENT_ADDRESS` AS (
  SELECT
    `PH`.`POLI_ID`,
    `ADDR`.`PINCODE_ADDRESS_DESCR` AS `STATE`,
    `REL`.`PHONE_NUMBER_BUSINESS`,
    `REL`.`PHONE_NUMBER_MOBILE`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS `PH`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `REL`
    ON `PH`.`RELA_ID_PERS` = `REL`.`ID` AND `REL`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_ADDRESSES_BV AS `ADDR`
    ON `ADDR`.`RELA_ID` = `REL`.`ID` AND `ADDR`.is_deleted = 'N'
  WHERE
    `PH`.is_deleted = 'N'
    AND `ADDR`.`ADTY_ID` = (
      SELECT
        `ID`
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_ADDRESS_TYPES_BV
      WHERE
        `CODE` = 'CURRENT' AND is_deleted = 'N'
      LIMIT 1
    )
)
SELECT DISTINCT
  CAST(`P`.`CODE` AS STRING) AS cont_no,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS policy_number,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS master_policy_number,
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_number,
  CAST(`EM`.`MEMBER_ID` AS STRING) AS membership_id,
  CAST(`EM`.`MEMBER_ID` AS STRING) AS member_no,
  TRIM(
    CONCAT_WS(' ', `EM`.`MEMBER_FIRST_NAME`, `EM`.`MEMBER_MIDDLE_NAME`, `EM`.`MEMBER_LAST_NAME`)
  ) AS full_name,
  `EM`.`DOB` AS dob,
  `EM`.`AGE` AS age,
  `EM`.`PRODUCT_NAME` AS product_name,
  `CONTRP`.`END_DATE` AS policy_end_date,
  `CONTRP`.`START_DATE` AS policy_start_date,
  `EM`.`START_DATE` AS member_effective_date,
  `EM`.`START_DATE` AS member_start_date,
  `EM`.`END_DATE` AS term_date,
  `EM`.`BASE_SI`,
  `EM`.`PA_SI`,
  `EM`.mbr_pa_opted,
  `EM`.`ENROLLMENTS_BV_ID` AS enrollments_bv_id,
  CASE WHEN d.`BASE_TABLE_ID` IS NULL THEN 'N' ELSE 'Y' END AS previouspolicyindicator
FROM `BASE_POLICIES` AS `P`
JOIN `ENROLLED_MEMBERS` AS `EM`
  ON `EM`.`POLI_ID` = `P`.`ID`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `P`.`ID`
LEFT JOIN `MAIN_AGENTDETAIL` AS `AGDET`
  ON `AGDET`.`BASE_TABLE_ID` = `P`.`ID`
LEFT JOIN `PH_CURRENT_ADDRESS` AS `PH_CA`
  ON `PH_CA`.`POLI_ID` = `P`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV AS `COVT`
  ON `COVT`.`BASE_TABLE_ID` = `P`.`ID` AND `COVT`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV AS d
  ON d.`BASE_TABLE_ID` = `EM`.`ENROLLMENTS_BV_ID` AND d.is_deleted = 'N'
WHERE
  `P`.`POLICY_NUMBER` IS NOT NULL
  AND NOT `P`.`POLICY_NUMBER` IN ('63183794202500', '63513541202600')
"""), ['cont_no', 'policy_number', 'master_policy_number', 'application_number', 'membership_id', 'member_no', 'full_name', 'dob', 'age', 'product_name', 'policy_end_date', 'policy_start_date', 'member_effective_date', 'member_start_date', 'term_date', 'BASE_SI', 'PA_SI', 'mbr_pa_opted', 'enrollments_bv_id', 'previouspolicyindicator'])
    df_row1 = talend_schema(df_row1, [('cont_no', 'String'), ('policy_number', 'String'), ('master_policy_number', 'String'), ('application_number', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('full_name', 'String'), ('dob', 'Date'), ('age', 'BigDecimal'), ('product_name', 'String'), ('policy_end_date', 'Date'), ('policy_start_date', 'Date'), ('member_effective_date', 'Date'), ('member_start_date', 'Date'), ('term_date', 'Date'), ('BASE_SI', 'BigDecimal'), ('PA_SI', 'BigDecimal'), ('mbr_pa_opted', 'BigDecimal'), ('enrollments_bv_id', 'BigDecimal'), ('previouspolicyindicator', 'String')])
    # --- tPostgresqlInput tDBInput_6 (OHI_INSURABLE_ENTITIES_BV)
    df_row11 = by_position(read_sql(f"""
SELECT
  CAST(P.`POLICY_NUMBER` AS STRING) AS policy_number,
  MAX(CASE WHEN PA.`CODE` = 'BASE_SUM_INSURED' THEN PV.`AMOUNT` END) AS sum_insured,
  MAX(CASE WHEN PA.`CODE` = 'BASE_SUM_INSURED' THEN PV.`AMOUNT` END) AS member_si,
  CAST(EP.`PRODUCT_ID` AS STRING) AS product_code,
  CAST(c.`CODE` AS STRING) AS member_no
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
  ON PE.`POLI_ID` = P.`ID` AND PE.is_deleted = 'N'
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS ENP
  ON ENP.`POEN_ID` = PE.`ID` AND ENP.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS EP
  ON EP.`ID` = ENP.`ENPR_ID` AND EP.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS c
  ON PE.`INSE_ID` = c.`ID` AND c.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS PV
  ON PV.`POEP_ID` = ENP.`ID` AND PV.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV AS PA
  ON PV.`PARA_ID` = PA.`ID` AND PA.is_deleted = 'N'
WHERE
  P.is_deleted = 'N'
  AND P.`IND_LAST_APPROVED_VERSION` = 'Y'
  AND P.`POLICY_NUMBER` IS NOT NULL
GROUP BY
  P.`POLICY_NUMBER`,
  EP.`PRODUCT_ID`,
  c.`CODE`
"""), ['policy_number', 'sum_insured', 'member_si', 'product_code', 'member_no'])
    df_row11 = talend_schema(df_row11, [('policy_number', 'String'), ('sum_insured', 'BigDecimal'), ('member_si', 'BigDecimal'), ('product_code', 'String'), ('member_no', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['policy_number', 'member_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_number")).eqNullSafe(F.col("row2.policy_number")) & (F.col("row1.member_no")).eqNullSafe(F.col("row2.member_no")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_number")).eqNullSafe(F.col("row7.policy_no")) & (F.col("row1.member_no")).eqNullSafe(F.col("row7.member_id")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['policy_number', 'member_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_number")).eqNullSafe(F.col("row11.policy_number")) & (F.col("row1.member_no")).eqNullSafe(F.col("row11.member_no")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_number")).eqNullSafe(F.col("row16.policy_no")) & (F.col("row1.member_no")).eqNullSafe(F.col("row16.member_id")), 'left')
    _m = _m.withColumn("__var_relationship_with_proposer", F.when(ISNULL(F.col("row7.relationship_with_proposer")), F.lit(None)).otherwise(F.when(F.coalesce(F.lower(F.lit('SELF')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('E')).otherwise(F.when(F.coalesce(F.lower(F.lit('SPOUSE')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('S')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMPLOYEE-SON')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('2')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('MOTHER-IN-LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP FATHER IN LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('H')).otherwise(F.when(F.coalesce(F.lower(F.lit('FATHER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('F')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP SPOUSE')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('1')).otherwise(F.when(F.coalesce(F.lower(F.lit('SON')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('C')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER-IN-LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('MOTHER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('M')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP DAUGHTER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('3')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMPLOYEE')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('Q')).otherwise(F.when(F.coalesce(F.lower(F.lit('FATHER-IN-LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('H')).otherwise(F.when(F.coalesce(F.lower(F.lit('PARTNER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('Y')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP FATHER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('F')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER IN LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('DAUGHTER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('D')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP SON')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('2')).otherwise(F.lit(None))))))))))))))))))))))
    df_out2 = _m.select(
    F.col("row1.membership_id").alias('membership_id'),
    F.col("row1.member_no").alias('member_no'),
    F.when((jcompare_col(F.col("row1.member_start_date"), F.col("row1.policy_start_date")) < F.lit(0)), F.col("row1.policy_start_date")).otherwise(F.col("row1.member_start_date")).alias('member_start_date'),
    F.col("row2.member_inception_date").alias('member_inception_date'),
    F.when(ISNULL(F.col("row1.term_date")), F.col("row1.policy_end_date")).otherwise(F.col("row1.term_date")).alias('member_end_date'),
    F.col("row11.member_si").alias('member_si'),
    F.col("__var_relationship_with_proposer").alias('member_type'),
    F.col("row2.member_status").alias('member_status'),
    F.col("row1.policy_number").alias('policy_number'),
    F.lit('NA').alias('certificate_number'),
    F.lit(None).alias('gpa_sum_insured'),
    F.lit(None).alias('gcc_sum_insured'),
    F.lit(None).alias('group_sum_insured'),
    F.col("row11.sum_insured").alias('sum_insured'),
    F.col("row1.master_policy_number").alias('master_policy_number'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row11.product_code").alias('product_code'),
    F.col("row1.term_date").alias('term_date'),
    F.col("row1.mbr_pa_opted").alias('mbr_pa_opted'),
    F.lit('NA').alias('corp_employee_code'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.dob").alias('dob'),
    F.col("row1.age").alias('age'),
    F.col("row2.cancellation_reason").alias('cancellation_reason'),
    F.col("row2.create_date_src").alias('create_date_src'),
    F.col("row2.upd_date_src").alias('upd_date_src'),
    F.col("row2.member_1st_inception_date").alias('member_1st_inception_date'),
    F.lit('NA').alias('prev_membership_id'),
    F.lit('NA').alias('prev_member_no'),
    F.lit('NA').alias('cont_yymm'),
    F.col("row1.full_name").alias('name'),
    F.col("row2.replicationdatetime").alias('replicationdatetime'),
    F.col("__var_relationship_with_proposer").alias('relationship_with_proposer'),
    F.lit(None).alias('policy_exclusion'),
    F.lit(None).alias('member_split_reissue_date'),
    F.lit(None).alias('cumulative_bonus'),
    F.col("row1.member_effective_date").alias('member_effective_date'),
    F.lit('NA').alias('family_id'),
    F.lit(None).alias('split_app_no_gen_date'),
    F.col("row1.term_date").alias('member_cancellation_date'),
    F.col("row16.net_premium").alias('net_premium'),
    F.lit('F').alias('transaction_status'),
    F.col("row2.loading_per_member").alias('loading_per_member'),
    F.col("row2.date_of_joining").alias('date_of_joining'),
    F.col("row1.previouspolicyindicator").alias('previouspolicyindicator'),
    F.lit('NA').alias('insured_type_ci'),
    F.lit('NA').alias('insured_type_pa'),
    F.lit(None).alias('mbr_ci_opted'),
    F.lit(None).alias('prev_cls_eff_date'),
    F.lit('NA').alias('health_coach_opted')
)
    # --- tPostgresqlOutput tDBOutput_2 (policy_member_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("member_start_date").alias("member_start_date"), F.col("member_inception_date").alias("member_inception_date"), F.col("member_end_date").alias("member_end_date"), F.col("member_si").alias("member_si"), F.col("member_type").alias("member_type"), F.col("member_status").alias("member_status"), F.col("policy_number").alias("policy_number"), F.col("certificate_number").alias("certificate_number"), F.col("gpa_sum_insured").alias("gpa_sum_insured"), F.col("gcc_sum_insured").alias("gcc_sum_insured"), F.col("group_sum_insured").alias("group_sum_insured"), F.col("sum_insured").alias("sum_insured"), F.col("master_policy_number").alias("master_policy_number"), F.col("cont_no").alias("cont_no"), F.col("application_number").alias("application_number"), F.col("product_code").alias("product_code"), F.col("term_date").alias("term_date"), F.col("mbr_pa_opted").alias("mbr_pa_opted"), F.col("corp_employee_code").alias("corp_employee_code"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("cancellation_reason").alias("cancellation_reason"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("member_1st_inception_date").alias("member_1st_inception_date"), F.col("prev_membership_id").alias("prev_membership_id"), F.col("prev_member_no").alias("prev_member_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("name").alias("name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("policy_exclusion").alias("policy_exclusion"), F.col("member_split_reissue_date").alias("member_split_reissue_date"), F.col("cumulative_bonus").alias("cumulative_bonus"), F.col("member_effective_date").alias("member_effective_date"), F.col("family_id").alias("family_id"), F.col("split_app_no_gen_date").alias("split_app_no_gen_date"), F.col("member_cancellation_date").alias("member_cancellation_date"), F.col("net_premium").alias("net_premium"), F.col("transaction_status").alias("transaction_status"), F.col("loading_per_member").alias("loading_per_member"), F.col("date_of_joining").alias("date_of_joining"), F.col("previouspolicyindicator").alias("previouspolicyindicator"), F.col("insured_type_ci").alias("insured_type_ci"), F.col("insured_type_pa").alias("insured_type_pa"), F.col("mbr_ci_opted").alias("mbr_ci_opted"), F.col("prev_cls_eff_date").alias("prev_cls_eff_date"), F.col("health_coach_opted").alias("health_coach_opted")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_26()  # COMPONENT_OK tJava_9 -> tDBInput_26
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_8_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_8_NB_LINE_UPDATED')

def sj_tDBInput_26():
    """Talend subjob starting at tDBInput_26."""
    globalMap["__current_component"] = 'tDBInput_26'
    # --- tPostgresqlInput tDBInput_26
    df_row22 = by_position(read_sql(f"""
WITH INCREMENTAL_IDS AS (
  SELECT
    `ID` AS base_id,
    `CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  /* \"VERSION\" = 1 AND */
  WHERE
    is_deleted = 'N' AND etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND enr.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND enr.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS ie
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON ie.`ID` = enr.`INSE_ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND ie.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS c
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON c.`POEN_ID` = enr.`ID` AND enr.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    c.is_deleted = 'N' AND c.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS ep
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS enr
    ON ep.`ID` = enr.`ENPR_ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS eb
    ON eb.`ID` = enr.`POEN_ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON eb.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ep.is_deleted = 'N' AND ep.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS d
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS c
    ON d.`POEP_ID` = c.`ID` AND c.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON c.`POEN_ID` = enr.`ID` AND enr.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    d.`PARA_ID` = CAST('215689595' AS DECIMAL)
    AND d.is_deleted = 'N'
    AND d.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON ph.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ph.is_deleted = 'N' AND ph.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS rel
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
    ON rel.`ID` = ph.`RELA_ID_PERS` AND ph.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON ph.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    rel.is_deleted = 'N' AND rel.etl_update_date >= '{context.last_load_date}'
)
SELECT
  *
FROM INCREMENTAL_IDS
"""), ['base_id', 'base_code'])
    df_row22 = talend_schema(df_row22, [('base_id', 'BigDecimal'), ('base_code', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_9 (ohi_policy_member_master_incremental_id)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_policy_member_master_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id"), F.col("base_code").alias("base_code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_26 -> tDBInput_5

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (data_lake_log_db)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # SUBJOB_ERROR tDBConnection_4 -> tJava_11
        raise

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_4()  # COMPONENT_OK tJava_11 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_3()  # COMPONENT_OK tSendMail_4 -> tDie_3

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('connection failed', 4)

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1
    sj_tJava_12()  # SUBJOB_OK tJava_5 -> tJava_12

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
) AS ab /* select '2026-04-14 00:00:00' as last_load_date */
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

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_27()  # COMPONENT_OK tJava_12 -> tDBInput_27
    sj_tJava_7()  # SUBJOB_OK tJava_12 -> tJava_7

def sj_tDBInput_27():
    """Talend subjob starting at tDBInput_27."""
    globalMap["__current_component"] = 'tDBInput_27'
    # --- tPostgresqlInput tDBInput_27 (ohi_orchestrator)
    df_row23 = by_position(read_sql(f"""
SELECT
  MIN(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_orchestrator
WHERE
  active_flag = 1
  AND t_schema_name = 'OHI_POLICY'
  AND t_table_name IN (
    'FIN_FINANCIAL_TRANSACTIONS_BV',
    'FIN_TRANS_DETAILS_BV',
    'FIN_TRANS_PROCESS_DATA_BV',
    'FIN_TRANS_DETAIL_PROC_DATA_BV',
    'FIN_BASE_FINANCIAL_OBJECTS_BV',
    'POL_POLICIES_BV',
    'POL_POLICY_CONTR_PERIODS_BV'
  )
"""), ['last_load_date'])
    df_row23 = talend_schema(df_row23, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row23.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row23 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date_main = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date_main = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8 (policy_exclusion)
    # tPostgresqlInput tDBInput_8 is deactivated in Talend
    pass

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_10 (OHI_INSURABLE_ENTITIES_BV)
    df_row13 = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    *,
    `APPLICATION_ID` || '_' || COALESCE(CAST(`RENEWAL_VERSION` AS STRING), '0') AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
), `POL_POLICIES_BASE` AS (
  SELECT
    *,
    MIN(`VERSION`) OVER (PARTITION BY `DERIVED_APPLICATION_ID`) AS `MIN_VERSION`
  FROM `POL_POLICIES_DERIVED`
  WHERE
    NOT `APPLICATION_ID` IN ('99999999999999')
), `BASE_POLICIES` AS (
  SELECT
    *
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY `DERIVED_APPLICATION_ID`
        ORDER BY (
          CASE
            WHEN `STATUS` = 'APPROVED'
            THEN 1
            WHEN `VERSION` = `MIN_VERSION`
            THEN 2
            ELSE 3
          END
        ) NULLS LAST
      ) AS `ANCHOR_RN`
    FROM `POL_POLICIES_BASE`
  ) AS `X`
  WHERE
    `ANCHOR_RN` = 1
    AND `POLICY_NUMBER` IS NOT NULL
    AND `ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_member_master_incremental_id
    )
)
SELECT
  CAST(P.`POLICY_NUMBER` AS STRING) AS policy_number,
  MAX(CASE WHEN PA.`CODE` = 'BASE_SUM_INSURED' THEN PV.`AMOUNT` END) AS sum_insured,
  MAX(CASE WHEN PA.`CODE` = 'BASE_SUM_INSURED' THEN PV.`AMOUNT` END) AS member_si,
  CAST(EP.`PRODUCT_ID` AS STRING) AS product_code,
  CAST(c.`CODE` AS STRING) AS member_no
FROM `BASE_POLICIES` AS P
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
  ON PE.`POLI_ID` = P.`ID` AND PE.is_deleted = 'N'
JOIN (
  SELECT
    `ID`,
    `ENPR_ID`,
    __lat_k0
  FROM (
    SELECT
      `ID`,
      `ENPR_ID`,
      `POEN_ID` AS __lat_k0,
      ROW_NUMBER() OVER (
        PARTITION BY `POEN_ID`, `ENPR_ID`
        ORDER BY `ENPR_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST, `ID` DESC NULLS FIRST
      ) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV
    WHERE
      is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS ENP
  ON ENP.__lat_k0 = PE.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS EP
  ON EP.`ID` = ENP.`ENPR_ID` AND EP.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS c
  ON PE.`INSE_ID` = c.`ID` AND c.is_deleted = 'N'
LEFT JOIN (
  SELECT
    `PARA_ID`,
    `AMOUNT`,
    __lat_k0
  FROM (
    SELECT
      `PARA_ID`,
      `AMOUNT`,
      `POEP_ID` AS __lat_k0,
      ROW_NUMBER() OVER (
        PARTITION BY `POEP_ID`, `PARA_ID`
        ORDER BY `PARA_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST, `ID` DESC NULLS FIRST
      ) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV
    WHERE
      is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS PV
  ON PV.__lat_k0 = ENP.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV AS PA
  ON PV.`PARA_ID` = PA.`ID` AND PA.is_deleted = 'N'
GROUP BY
  P.`POLICY_NUMBER`,
  EP.`PRODUCT_ID`,
  c.`CODE`
"""), ['policy_number', 'sum_insured', 'member_si', 'product_code', 'member_no'])
    df_row13 = talend_schema(df_row13, [('policy_number', 'String'), ('sum_insured', 'BigDecimal'), ('member_si', 'BigDecimal'), ('product_code', 'String'), ('member_no', 'String')])
    # --- tPostgresqlInput tDBInput_11 (relationship_with_proposer)
    df_row14 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    b.`ID` AS `POL_POLICY_ENROLLMENTS_BV_ID`,
    a.`CODE`,
    b.`POLI_ID`,
    PICC.`CODE` AS relationship_with_proposer,
    CAST(a.`POLICY_NUMBER` AS STRING) AS policy_no,
    CAST(c.`CODE` AS STRING) AS member_id,
    ROW_NUMBER() OVER (PARTITION BY b.`ID` ORDER BY b.`LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
    ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS c
    ON b.`INSE_ID` = c.`ID` AND c.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS d
    ON c.`CODE` = d.`CODE` AND d.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POL_ENROLL_INS_CLASSES_BV AS PPE
    ON b.`ID` = PPE.`POEN_ID` AND PPE.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_INSURABLE_CLASSES_BV AS PICC
    ON PICC.`ID` = PPE.`INSC_ID` AND PICC.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV AS x
    ON b.`ID` = x.`BASE_TABLE_ID` AND x.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N'
    AND a.`ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_member_master_incremental_id
    )
) AS t
WHERE
  t.`RN` = 1
"""), ['POL_POLICY_ENROLLMENTS_BV_ID', 'CODE', 'POLI_ID', 'relationship_with_proposer', 'policy_no', 'member_id', 'RN'])
    df_row14 = talend_schema(df_row14, [('POL_POLICY_ENROLLMENTS_BV_ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('POLI_ID', 'BigDecimal'), ('relationship_with_proposer', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('RN', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_13 (NET_premium and Gross)
    df_row17 = by_position(read_sql(f"""
WITH ranked AS (
  SELECT
    `FIN_TPD`.`POLICY_NUMBER` AS policy_number,
    `FIN_TPD`.`FIN_MESSAGE_ID` AS transaction_id,
    `FIN_TD`.`INSURABLE_ENTITY_CODE` AS member_id,
    ROW_NUMBER() OVER (
      PARTITION BY `FIN_TPD`.`FIN_MESSAGE_ID`
      ORDER BY `FIN_TD`.`INSURABLE_ENTITY_CODE` NULLS LAST
    ) AS rn
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
), premium_raw AS (
  SELECT
    CAST(`FIN_TPD`.`FIN_MESSAGE_ID` AS STRING) AS transaction_id,
    CAST(`FIN_TPD`.`POLICY_NUMBER` AS STRING) AS policy_no,
    `FIN_TDPD`.`GENERAL_LEDGER_ACCOUNT` AS gl_account,
    `FIN_TD`.`AMOUNT` AS amount,
    CASE
      WHEN `FIN_TD`.`INSURABLE_ENTITY_CODE` IS NULL
      THEN r.member_id
      ELSE CAST(`FIN_TD`.`INSURABLE_ENTITY_CODE` AS STRING)
    END AS member_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS `FIN_TDPD`
    ON `FIN_TDPD`.`FTDL_ID` = `FIN_TD`.`ID`
    AND `FIN_TDPD`.is_deleted = 'N'
    AND `FIN_TDPD`.`IND_INVOICE` <> 'N'
  LEFT JOIN ranked AS r
    ON `FIN_TPD`.`FIN_MESSAGE_ID` = r.transaction_id AND r.rn = 1
  WHERE
    `FIN_BASE`.is_deleted = 'N'
    AND `FIN_TPD`.`FIN_MESSAGE_ID` IN (
      SELECT
        transaction_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_member_premium_incremental_id
    )
)
SELECT
  policy_no,
  member_id,
  SUM(CASE WHEN gl_account IN ('90191080', '61011010') THEN amount ELSE 0 END) AS net_premium
FROM premium_raw
GROUP BY
  policy_no,
  member_id
"""), ['policy_no', 'member_id', 'net_premium'])
    df_row17 = talend_schema(df_row17, [('policy_no', 'String'), ('member_id', 'String'), ('net_premium', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_5 (POL_POLICIES_BV)
    df_row8 = by_position(read_sql(f"""
WITH `INC` AS (
  SELECT DISTINCT
    base_id
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_member_master_incremental_id
), `INC_POLNO` AS (
  SELECT DISTINCT
    p.`POLICY_NUMBER`
  FROM `INC` AS i
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON p.`ID` = i.base_id
  WHERE
    p.`POLICY_NUMBER` IS NOT NULL
), `BASE_POLICIES` /* latest APPROVED version per policy, ranked ONLY for the incremental policy numbers */ /* (uses idx_polbv_approved_anchor). Same result as before, but no full-table window. */ AS (
  SELECT
    r.`ID`,
    r.`CODE`,
    r.`POLICY_NUMBER`,
    r.`APPLICATION_ID`
  FROM (
    SELECT
      pb.`ID`,
      pb.`CODE`,
      pb.`POLICY_NUMBER`,
      pb.`APPLICATION_ID`,
      ROW_NUMBER() OVER (PARTITION BY pb.`POLICY_NUMBER` ORDER BY pb.`VERSION` DESC NULLS FIRST) AS `ANCHOR_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS pb
    WHERE
      pb.is_deleted = 'N'
      AND pb.`STATUS` = 'APPROVED'
      AND pb.`POLICY_NUMBER` IN (
        SELECT
          `POLICY_NUMBER`
        FROM `INC_POLNO`
      )
      AND NOT pb.`APPLICATION_ID` IN ('99999999999999')
      AND NOT pb.`POLICY_NUMBER` IN ('63183794202500', '63513541202600')
  ) AS r
  WHERE
    r.`ANCHOR_RN` = 1 AND r.`ID` IN (
      SELECT
        base_id
      FROM `INC`
    )
), `ENROLLED_MEMBERS` /* enrollments restricted to the base policies FIRST; laterals then run for a few K rows only */ AS (
  SELECT
    `PE`.`INSE_ID`,
    `PE`.`ID` AS `ENROLLMENTS_BV_ID`,
    `PE`.`POLI_ID`,
    `PE`.`AGE`,
    `IE`.`CODE` AS `MEMBER_ID`,
    `MR`.`ID` AS `MEMBER_REL_ID`,
    `MR`.`FIRST_NAME` AS `MEMBER_FIRST_NAME`,
    `MR`.`MIDDLE_NAME` AS `MEMBER_MIDDLE_NAME`,
    `MR`.`GENDER`,
    `MR`.`NAME` AS `MEMBER_LAST_NAME`,
    `MR`.`DATE_OF_BIRTH` AS `DOB`,
    `ENP`.`START_DATE`,
    `ENP`.`END_DATE`,
    `PV`.`AMOUNT` AS `BASE_SI`,
    `PV2`.`AMOUNT` AS `PA_SI`,
    `PROD`.`CODE` AS `PRODUCT_NAME`,
    CASE WHEN `PV2`.`AMOUNT` > 0 THEN 1 ELSE 0 END AS mbr_pa_opted
  FROM `BASE_POLICIES` AS `BP`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
    ON `PE`.`POLI_ID` = `BP`.`ID` AND `PE`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
    ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `MR`
    ON `IE`.`CODE` = `MR`.`CODE` AND `MR`.is_deleted = 'N'
  JOIN (
    SELECT
      `ID`,
      `START_DATE`,
      `END_DATE`,
      `ENPR_ID`,
      __lat_k0
    FROM (
      SELECT
        `ID`,
        `START_DATE`,
        `END_DATE`,
        `ENPR_ID`,
        `POEN_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY `POEN_ID`
          ORDER BY `START_DATE` DESC NULLS FIRST, `ID` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV
      WHERE
        is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS ENP
    ON ENP.__lat_k0 = `PE`.`ID`
  JOIN (
    SELECT
      `AMOUNT`,
      __lat_k0
    FROM (
      SELECT
        `AMOUNT`,
        `POEP_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY `POEP_ID`
          ORDER BY `START_DATE` DESC NULLS FIRST, `ID` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV
      WHERE
        `PARA_ID` = 215689595 AND is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS PV
    ON PV.__lat_k0 = `ENP`.`ID`
  LEFT JOIN (
    SELECT
      `AMOUNT`,
      __lat_k0
    FROM (
      SELECT
        `AMOUNT`,
        `POEP_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY `POEP_ID`
          ORDER BY `START_DATE` DESC NULLS FIRST, `ID` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV
      WHERE
        `PARA_ID` = 401034981 AND is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS PV2
    ON PV2.__lat_k0 = `ENP`.`ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS `PROD`
    ON `ENP`.`ENPR_ID` = `PROD`.`ID` AND `PROD`.is_deleted = 'N'
)
SELECT DISTINCT
  CAST(`P`.`CODE` AS STRING) AS cont_no,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS policy_number,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS master_policy_number,
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_number,
  CAST(`EM`.`MEMBER_ID` AS STRING) AS membership_id,
  CAST(`EM`.`MEMBER_ID` AS STRING) AS member_no,
  TRIM(
    CONCAT_WS(' ', `EM`.`MEMBER_FIRST_NAME`, `EM`.`MEMBER_MIDDLE_NAME`, `EM`.`MEMBER_LAST_NAME`)
  ) AS full_name,
  `EM`.`DOB` AS dob,
  `EM`.`AGE` AS age,
  `EM`.`PRODUCT_NAME` AS product_name,
  `CONTRP`.`END_DATE` AS policy_end_date,
  `CONTRP`.`START_DATE` AS policy_start_date,
  `EM`.`START_DATE` AS member_effective_date,
  `EM`.`START_DATE` AS member_start_date,
  `EM`.`END_DATE` AS term_date,
  `EM`.`BASE_SI`,
  `EM`.`PA_SI`,
  `EM`.mbr_pa_opted,
  `EM`.`ENROLLMENTS_BV_ID` AS enrollments_bv_id,
  CASE
    WHEN EXISTS(
      SELECT
        1
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV AS d
      WHERE
        d.`BASE_TABLE_ID` = `EM`.`ENROLLMENTS_BV_ID` AND d.is_deleted = 'N'
    )
    THEN 'Y'
    ELSE 'N'
  END AS previouspolicyindicator,
  `EM`.`GENDER`
FROM `BASE_POLICIES` AS `P`
JOIN `ENROLLED_MEMBERS` AS `EM`
  ON `EM`.`POLI_ID` = `P`.`ID`
/* latest contract period per policy via index (POLI_ID, START_DATE DESC), no full-table window */
LEFT JOIN (
  SELECT
    `START_DATE`,
    `END_DATE`,
    __lat_k0
  FROM (
    SELECT
      `START_DATE`,
      `END_DATE`,
      `POLI_ID` AS __lat_k0,
      ROW_NUMBER() OVER (
        PARTITION BY `POLI_ID`
        ORDER BY `START_DATE` DESC NULLS FIRST, `ID` DESC NULLS FIRST
      ) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV
    WHERE
      is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS CONTRP
  ON CONTRP.__lat_k0 = `P`.`ID`
"""), ['cont_no', 'policy_number', 'master_policy_number', 'application_number', 'membership_id', 'member_no', 'full_name', 'dob', 'age', 'product_name', 'policy_end_date', 'policy_start_date', 'member_effective_date', 'member_start_date', 'term_date', 'BASE_SI', 'PA_SI', 'mbr_pa_opted', 'enrollments_bv_id', 'previouspolicyindicator', 'gender'])
    df_row8 = talend_schema(df_row8, [('cont_no', 'String'), ('policy_number', 'String'), ('master_policy_number', 'String'), ('application_number', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('full_name', 'String'), ('dob', 'Date'), ('age', 'BigDecimal'), ('product_name', 'String'), ('policy_end_date', 'Date'), ('policy_start_date', 'Date'), ('member_effective_date', 'Date'), ('member_start_date', 'Date'), ('term_date', 'Date'), ('BASE_SI', 'BigDecimal'), ('PA_SI', 'BigDecimal'), ('mbr_pa_opted', 'BigDecimal'), ('enrollments_bv_id', 'BigDecimal'), ('previouspolicyindicator', 'String'), ('gender', 'String')])
    # --- tPostgresqlInput tDBInput_7 (EXCLUSION_TYPE_DESCR)
    df_row15 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  LEFT(
    ARRAY_JOIN(
      TRANSFORM(
        ARRAY_SORT(
          COLLECT_LIST(
            STRUCT(`EXCLUSION_START_DATE` AS k0, CAST(`EXCLUSION_TYPE_DESCR` AS STRING) AS v)
          )
        ),
        x -> x.v
      ),
      '~ '
    ),
    3000
  ) AS `EXCLUSION_TYPE_DESCR`,
  LEFT(
    ARRAY_JOIN(
      TRANSFORM(
        ARRAY_SORT(
          COLLECT_LIST(
            STRUCT(`EXCLUSION_START_DATE` AS k0, CAST(`EXCLUSION_DESCR_DESCR` AS STRING) AS v)
          )
        ),
        x -> x.v
      ),
      '~ '
    ),
    3000
  ) AS policy_exclusion
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV
GROUP BY
  `BASE_TABLE_ID`
"""), ['BASE_TABLE_ID', 'EXCLUSION_TYPE_DESCR', 'policy_exclusion'])
    df_row15 = talend_schema(df_row15, [('BASE_TABLE_ID', 'BigDecimal'), ('EXCLUSION_TYPE_DESCR', 'String'), ('policy_exclusion', 'String')])
    # --- tPostgresqlInput tDBInput_9 (POL_POLICY_ENROLLMENTS_BV)
    df_row12 = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    *,
    `APPLICATION_ID` || '_' || COALESCE(CAST(`RENEWAL_VERSION` AS STRING), '0') AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
), `POL_POLICIES_BASE` AS (
  SELECT
    *,
    MIN(`VERSION`) OVER (PARTITION BY `DERIVED_APPLICATION_ID`) AS `MIN_VERSION`
  FROM `POL_POLICIES_DERIVED`
  WHERE
    NOT `APPLICATION_ID` IN ('99999999999999')
), `BASE_POLICIES` AS (
  SELECT
    *
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY `DERIVED_APPLICATION_ID`
        ORDER BY (
          CASE
            WHEN `STATUS` = 'APPROVED'
            THEN 1
            WHEN `VERSION` = `MIN_VERSION`
            THEN 2
            ELSE 3
          END
        ) NULLS LAST
      ) AS `ANCHOR_RN`
    FROM `POL_POLICIES_BASE`
  ) AS `X`
  WHERE
    `ANCHOR_RN` = 1
    AND `ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_member_master_incremental_id
    )
)
SELECT
  CAST(a.`POLICY_NUMBER` AS STRING) AS policy_number,
  CAST(d.`CODE` AS STRING) AS member_no,
  PPE.`START_DATE` AS date_of_joining,
  PPE.`START_DATE` AS member_1st_inception_date,
  PPE.`START_DATE` AS member_inception_date,
  x.`MBR_ENR_STATUS` AS member_status,
  x.`REASON` AS cancellation_reason,
  c.`CREATION_DATE` AS create_date_src,
  c.`LAST_UPDATED_DATE` AS upd_date_src,
  c.`etl_update_date` AS replicationdatetime,
  CAST(b.`TOTAL_UW_LOADING_PERCENTAGE` AS DECIMAL) AS loading_per_member
FROM `BASE_POLICIES` AS a
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
  ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS c
  ON b.`INSE_ID` = c.`ID` AND c.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS d
  ON c.`CODE` = d.`CODE` AND d.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POL_ENROLL_INS_CLASSES_BV AS PPE
  ON b.`ID` = PPE.`POEN_ID` AND PPE.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_INSURABLE_CLASSES_BV AS PICC
  ON PICC.`ID` = PPE.`INSC_ID` AND PICC.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV AS x
  ON b.`ID` = x.`BASE_TABLE_ID` AND x.is_deleted = 'N'
"""), ['policy_number', 'member_no', 'date_of_joining', 'member_1st_inception_date', 'member_inception_date', 'member_status', 'cancellation_reason', 'create_date_src', 'upd_date_src', 'replicationdatetime', 'loading_per_member'])
    df_row12 = talend_schema(df_row12, [('policy_number', 'String'), ('member_no', 'String'), ('date_of_joining', 'Date'), ('member_1st_inception_date', 'Date'), ('member_inception_date', 'Date'), ('member_status', 'String'), ('cancellation_reason', 'String'), ('create_date_src', 'Date'), ('upd_date_src', 'Date'), ('replicationdatetime', 'Date'), ('loading_per_member', 'BigDecimal')])
    # --- tMap tMap_3
    _m = df_row8.alias('row8')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['policy_number', 'member_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.policy_number")).eqNullSafe(F.col("row12.policy_number")) & (F.col("row8.member_no")).eqNullSafe(F.col("row12.member_no")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.policy_number")).eqNullSafe(F.col("row14.policy_no")) & (F.col("row8.member_no")).eqNullSafe(F.col("row14.member_id")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['policy_number', 'member_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.policy_number")).eqNullSafe(F.col("row13.policy_number")) & (F.col("row8.member_no")).eqNullSafe(F.col("row13.member_no")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.enrollments_bv_id")).eqNullSafe(F.col("row15.BASE_TABLE_ID")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.policy_number")).eqNullSafe(F.col("row17.policy_no")) & (F.col("row8.member_no")).eqNullSafe(F.col("row17.member_id")), 'left')
    _m = _m.withColumn("__var_relationship_with_proposer", F.when(ISNULL(F.col("row14.relationship_with_proposer")), F.lit(None)).otherwise(F.when(F.coalesce(F.lower(F.lit('SELF')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('E')).otherwise(F.when(F.coalesce(F.lower(F.lit('SPOUSE')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('S')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMPLOYEE-SON')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('2')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('MOTHER-IN-LAW')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP FATHER IN LAW')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('H')).otherwise(F.when(F.coalesce(F.lower(F.lit('FATHER')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('F')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP SPOUSE')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('1')).otherwise(F.when(F.coalesce(F.lower(F.lit('SON')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('C')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER-IN-LAW')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('MOTHER')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('M')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP DAUGHTER')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('3')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMPLOYEE')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('Q')).otherwise(F.when(F.coalesce(F.lower(F.lit('FATHER-IN-LAW')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('H')).otherwise(F.when(F.coalesce(F.lower(F.lit('PARTNER')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('Y')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP FATHER')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('F')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER IN LAW')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('DAUGHTER')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('D')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP SON')) == F.lower(F.col("row14.relationship_with_proposer")), F.lit(False)), F.lit('2')).otherwise(F.lit(None))))))))))))))))))))))
    df_copyOfout2 = _m.select(
    F.col("row8.membership_id").alias('membership_id'),
    F.col("row8.member_no").alias('member_no'),
    F.when((jcompare_col(F.col("row8.member_start_date"), F.col("row8.policy_start_date")) < F.lit(0)), F.col("row8.policy_start_date")).otherwise(F.col("row8.member_start_date")).alias('member_start_date'),
    F.col("row12.member_inception_date").alias('member_inception_date'),
    F.when(ISNULL(F.col("row8.term_date")), F.col("row8.policy_end_date")).otherwise(F.col("row8.term_date")).alias('member_end_date'),
    F.col("row13.member_si").alias('member_si'),
    F.col("__var_relationship_with_proposer").alias('member_type'),
    F.col("row12.member_status").alias('member_status'),
    F.col("row8.policy_number").alias('policy_number'),
    F.lit('NA').alias('certificate_number'),
    F.lit(None).alias('gpa_sum_insured'),
    F.lit(None).alias('gcc_sum_insured'),
    F.lit(None).alias('group_sum_insured'),
    F.col("row13.sum_insured").alias('sum_insured'),
    F.col("row8.master_policy_number").alias('master_policy_number'),
    F.col("row8.cont_no").alias('cont_no'),
    F.col("row8.application_number").alias('application_number'),
    F.col("row13.product_code").alias('product_code'),
    F.col("row8.term_date").alias('term_date'),
    F.col("row8.mbr_pa_opted").alias('mbr_pa_opted'),
    F.lit('NA').alias('corp_employee_code'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row8.dob").alias('dob'),
    F.col("row8.age").alias('age'),
    F.col("row12.cancellation_reason").alias('cancellation_reason'),
    F.col("row12.create_date_src").alias('create_date_src'),
    F.col("row12.upd_date_src").alias('upd_date_src'),
    F.col("row12.member_1st_inception_date").alias('member_1st_inception_date'),
    F.lit('NA').alias('prev_membership_id'),
    F.lit('NA').alias('prev_member_no'),
    F.lit('NA').alias('cont_yymm'),
    F.col("row8.full_name").alias('name'),
    F.col("row12.replicationdatetime").alias('replicationdatetime'),
    F.col("__var_relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("row15.policy_exclusion").alias('policy_exclusion'),
    F.lit(None).alias('member_split_reissue_date'),
    F.lit(None).alias('cumulative_bonus'),
    F.col("row8.member_effective_date").alias('member_effective_date'),
    F.col("row8.cont_no").alias('family_id'),
    F.lit(None).alias('split_app_no_gen_date'),
    F.col("row8.term_date").alias('member_cancellation_date'),
    F.col("row17.net_premium").alias('net_premium'),
    F.lit('F').alias('transaction_status'),
    F.col("row12.loading_per_member").alias('loading_per_member'),
    F.col("row12.date_of_joining").alias('date_of_joining'),
    F.col("row8.previouspolicyindicator").alias('previouspolicyindicator'),
    F.lit('NA').alias('insured_type_ci'),
    F.lit('NA').alias('insured_type_pa'),
    F.lit(None).alias('mbr_ci_opted'),
    F.lit(None).alias('prev_cls_eff_date'),
    F.lit('NA').alias('health_coach_opted'),
    F.col("row8.gender").alias('gender')
)
    # --- tPostgresqlOutput tDBOutput_8 (policy_member_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout2.select(F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("member_start_date").alias("member_start_date"), F.col("member_inception_date").alias("member_inception_date"), F.col("member_end_date").alias("member_end_date"), F.col("member_si").alias("member_si"), F.col("member_type").alias("member_type"), F.col("member_status").alias("member_status"), F.col("policy_number").alias("policy_number"), F.col("certificate_number").alias("certificate_number"), F.col("gpa_sum_insured").alias("gpa_sum_insured"), F.col("gcc_sum_insured").alias("gcc_sum_insured"), F.col("group_sum_insured").alias("group_sum_insured"), F.col("sum_insured").alias("sum_insured"), F.col("master_policy_number").alias("master_policy_number"), F.col("cont_no").alias("cont_no"), F.col("application_number").alias("application_number"), F.col("product_code").alias("product_code"), F.col("term_date").alias("term_date"), F.col("mbr_pa_opted").alias("mbr_pa_opted"), F.col("corp_employee_code").alias("corp_employee_code"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("cancellation_reason").alias("cancellation_reason"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("member_1st_inception_date").alias("member_1st_inception_date"), F.col("prev_membership_id").alias("prev_membership_id"), F.col("prev_member_no").alias("prev_member_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("name").alias("name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("policy_exclusion").alias("policy_exclusion"), F.col("member_split_reissue_date").alias("member_split_reissue_date"), F.col("cumulative_bonus").alias("cumulative_bonus"), F.col("member_effective_date").alias("member_effective_date"), F.col("family_id").alias("family_id"), F.col("split_app_no_gen_date").alias("split_app_no_gen_date"), F.col("member_cancellation_date").alias("member_cancellation_date"), F.col("net_premium").alias("net_premium"), F.col("transaction_status").alias("transaction_status"), F.col("loading_per_member").alias("loading_per_member"), F.col("date_of_joining").alias("date_of_joining"), F.col("previouspolicyindicator").alias("previouspolicyindicator"), F.col("insured_type_ci").alias("insured_type_ci"), F.col("insured_type_pa").alias("insured_type_pa"), F.col("mbr_ci_opted").alias("mbr_ci_opted"), F.col("prev_cls_eff_date").alias("prev_cls_eff_date"), F.col("health_coach_opted").alias("health_coach_opted"), F.col("gender").alias("gender")), _t, 'UPDATE_OR_INSERT', keys=['member_no', 'policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v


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
