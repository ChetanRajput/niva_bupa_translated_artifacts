# Databricks notebook source
# Translated from Talend job retail_hourly_elt_ohi 1.15 (OHI JOBS/retail_hourly_elt_ohi/process/retail_hourly_elt_ohi_1.15.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'retail_hourly_elt_ohi'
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
 'toemail': 'consultant.surajvishwakarma@nivabupa.com,Kishor.Kalaskar@nivabupa.com',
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
 'target_table_name': 'retail_hourly_elt',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/etl_prod/context_policy_product_ohi.csv"',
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

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_4 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tJava_12()  # SUBJOB_OK tJava_5 -> tJava_12

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_2
    sj_tJava_14()  # SUBJOB_OK tJava_8 -> tJava_14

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
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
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
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_6
        sj_tJava_6()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_9
        sj_tJava_9()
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
    # --- tPostgresqlInput tDBInput_10 (policy_master_OHI)
    df_row2 = by_position(read_sql(f"""
SELECT
  `application_id`,
  `replicationdatetime`,
  `policy_issuance_date`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'OHI'
"""), ['application_id', 'replicationdatetime', 'policy_issuance_date'])
    df_row2 = talend_schema(df_row2, [('application_id', 'String'), ('replicationdatetime', 'Date'), ('policy_issuance_date', 'Date')])
    # --- tPostgresqlInput tDBInput_11 (POL_ATTACHED_POLICY_DATA_BV)
    df_row12 = by_position(read_sql(f"""
WITH `BASE_POLICIES` AS (
  SELECT
    `ID`,
    `CODE`,
    `APPLICATION_ID`,
    `GID`,
    `IND_LAST_APPROVED_VERSION`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `VERSION` = 1 AND is_deleted = 'N'
), `POL_VERSION` AS (
  SELECT
    `ID`,
    `CODE`,
    `APPLICATION_ID`,
    `GID`,
    `STATUS`,
    `VERSION`,
    `IND_LAST_APPROVED_VERSION`,
    `POLICY_NUMBER`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY `CODE`
        ORDER BY CASE
          WHEN `IND_LAST_APPROVED_VERSION` = 'Y'
          THEN 1
          WHEN `VERSION` = 1
          THEN 2
          ELSE 3
        END NULLS LAST
      ) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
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
  ) AS `AB`
  WHERE
    `RN` = 1
), `APP_WF` AS (
  SELECT
    `CURRENT_QC_BUCKET_DESCR`,
    `PREVIOUS_BUCKET_DESCR`,
    `POLICY_GID`,
    `ID`,
    `TIMESTAMP`,
    `TURNAROUND_TIME`
  FROM (
    SELECT
      `A`.`CURRENT_QC_BUCKET_DESCR`,
      `A`.`PREVIOUS_BUCKET_DESCR`,
      `A`.`POLICY_GID`,
      `A`.`ID`,
      `B`.`TIMESTAMP`,
      `B`.`TURNAROUND_TIME`,
      ROW_NUMBER() OVER (PARTITION BY `B`.`BASE_TABLE_ID` ORDER BY `B`.`TIMESTAMP` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS `A`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV AS `B`
      ON `A`.`ID` = `B`.`BASE_TABLE_ID` AND `B`.is_deleted = 'N'
    WHERE
      `A`.is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT DISTINCT
  `PV`.`CODE`,
  CAST(`PV`.`APPLICATION_ID` AS STRING),
  CAST(`PV`.`POLICY_NUMBER` AS STRING),
  `PV`.`IND_LAST_APPROVED_VERSION`,
  `PV`.`LAST_UPDATED_DATE`,
  `APP_WF`.`CURRENT_QC_BUCKET_DESCR` AS application_status,
  `APP_WF`.`PREVIOUS_BUCKET_DESCR`,
  `APP_WF`.`TIMESTAMP` AS `CURRENT_QC_BUCKET_TIME`,
  `APP_WF`.`TURNAROUND_TIME` AS `QC_TAT`
FROM `BASE_POLICIES` AS `P`
LEFT JOIN `POL_VERSION` AS `PV`
  ON `PV`.`CODE` = `P`.`CODE`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `PV`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS `EMI`
  ON `EMI`.`BASE_TABLE_ID` = `PV`.`ID` AND `EMI`.is_deleted = 'N'
LEFT JOIN `APP_WF`
  ON `APP_WF`.`POLICY_GID` = `PV`.`GID`
"""), ['CODE', 'APPLICATION_ID', 'POLICY_NUMBER', 'IND_LAST_APPROVED_VERSION', 'LAST_UPDATED_DATE', 'application_status', 'PREVIOUS_BUCKET_DESCR', 'CURRENT_QC_BUCKET_TIME', 'QC_TAT'])
    df_row12 = talend_schema(df_row12, [('CODE', 'BigDecimal'), ('APPLICATION_ID', 'String'), ('POLICY_NUMBER', 'String'), ('IND_LAST_APPROVED_VERSION', 'String'), ('LAST_UPDATED_DATE', 'Date'), ('application_status', 'String'), ('PREVIOUS_BUCKET_DESCR', 'String'), ('CURRENT_QC_BUCKET_TIME', 'Date'), ('QC_TAT', 'String')])
    # --- tPostgresqlInput tDBInput_12 (REL_RELATIONS_BV)
    df_row13 = by_position(read_sql(f"""
WITH `POL_VERSION` AS (
  SELECT
    `ID`,
    `CODE`,
    `APPLICATION_ID`,
    `GID`,
    `OLDEST_MEMBER_ON_POLICY`,
    `IND_LAST_APPROVED_VERSION`,
    `POLICY_NUMBER`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY `CODE`
        ORDER BY CASE
          WHEN `IND_LAST_APPROVED_VERSION` = 'Y'
          THEN 1
          WHEN `VERSION` = 1
          THEN 2
          ELSE 3
        END NULLS LAST
      ) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT DISTINCT
  `PV`.`CODE`,
  CAST(`PV`.`APPLICATION_ID` AS STRING),
  CAST(`PV`.`POLICY_NUMBER` AS STRING),
  `PV`.`IND_LAST_APPROVED_VERSION`,
  `REL_PH`.`DATE_OF_BIRTH` AS `dob`
FROM `POL_VERSION` AS `PV`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PV`.`OLDEST_MEMBER_ON_POLICY` = `IE`.`CODE` AND `IE`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS `PH`
  ON `PH`.`POLI_ID` = `PV`.`ID` AND `PH`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `REL_PH`
  ON `PH`.`RELA_ID_PERS` = `REL_PH`.`ID` AND `REL_PH`.is_deleted = 'N'
WHERE
  `PV`.`IND_LAST_APPROVED_VERSION` = 'Y'
"""), ['CODE', 'APPLICATION_ID', 'POLICY_NUMBER', 'IND_LAST_APPROVED_VERSION', 'dob'])
    df_row13 = talend_schema(df_row13, [('CODE', 'BigDecimal'), ('APPLICATION_ID', 'String'), ('POLICY_NUMBER', 'String'), ('IND_LAST_APPROVED_VERSION', 'String'), ('dob', 'Date')])
    # --- tPostgresqlInput tDBInput_13 (entity_bank_master_login)
    df_row14 = by_position(read_sql(f"""
SELECT
  `application_form_id`,
  `application_id`,
  `last_updated_date_and_time`,
  `bank_account_number`,
  `application_number`
FROM (
  SELECT
    `application_form_id`,
    `application_id`,
    `bank_account_number`,
    `last_updated_date_and_time`,
    `application_number`,
    ROW_NUMBER() OVER (
      PARTITION BY `application_number`
      ORDER BY `last_updated_date_and_time` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.entity_bank_master_login
  WHERE
    source_application = 'OHI'
) AS X
WHERE
  `RN` = 1
"""), ['application_form_id', 'application_id', 'last_updated_date_and_time', 'bank_account_number', 'application_number'])
    df_row14 = talend_schema(df_row14, [('application_form_id', 'String'), ('application_id', 'String'), ('last_updated_date_and_time', 'Date'), ('bank_account_number', 'String'), ('application_number', 'String')])
    # --- tPostgresqlInput tDBInput_14 (application_product_ohi)
    df_row15 = by_position(read_sql(f"""
SELECT
  `application_id`,
  `application_number`,
  `plan_variant`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_product
WHERE
  source_application = 'OHI'
"""), ['application_id', 'application_number', 'plan_variant'])
    df_row15 = talend_schema(df_row15, [('application_id', 'String'), ('application_number', 'String'), ('plan_variant', 'String')])
    # --- tPostgresqlInput tDBInput_17 (application_master_ohi)
    df_row21 = by_position(read_sql(f"""
SELECT
  `application_id`,
  `replicationdatetime`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
WHERE
  source_application = 'OHI'
"""), ['application_id', 'replicationdatetime'])
    df_row21 = talend_schema(df_row21, [('application_id', 'String'), ('replicationdatetime', 'Date')])
    # --- tPostgresqlInput tDBInput_4 (application_master_OHI)
    df_PV = by_position(read_sql(f"""
SELECT
  `application_form_id`,
  `application_id`,
  `application_number`,
  `application_logged_date`,
  `business_type`,
  `product_name`,
  `gross_premium`,
  `net_premium`,
  `create_datetime_src`,
  `upd_datetime_src`,
  `agent_code`,
  `employee_code`,
  `channel_name`,
  `sub_channel_name`,
  `e_branch_code`,
  `partner_fls`,
  `port_flag`,
  `prev_insurer_name`,
  `sp_code`,
  `policy_number`,
  `proposer_name`,
  `policy_nol`,
  `updated_date`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
WHERE
  source_application = 'OHI'
"""), ['application_form_id', 'application_id', 'application_number', 'application_logged_date', 'business_type', 'product_name', 'gross_premium', 'net_premium', 'create_datetime_src', 'upd_datetime_src', 'agent_code', 'employee_code', 'channel_name', 'sub_channel_name', 'e_branch_code', 'partner_fls', 'port_flag', 'prev_insurer_name', 'sp_code', 'policy_number', 'proposer_name', 'policy_nol', 'updated_date'])
    df_PV = talend_schema(df_PV, [('application_form_id', 'String'), ('application_id', 'String'), ('application_number', 'String'), ('application_logged_date', 'Date'), ('business_type', 'String'), ('product_name', 'String'), ('gross_premium', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('agent_code', 'String'), ('employee_code', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('e_branch_code', 'String'), ('partner_fls', 'String'), ('port_flag', 'String'), ('prev_insurer_name', 'String'), ('sp_code', 'String'), ('policy_number', 'String'), ('proposer_name', 'String'), ('policy_nol', 'BigDecimal'), ('updated_date', 'Date')])
    # --- tPostgresqlInput tDBInput_9 (financialreceipt_OHI)
    df_row1 = by_position(read_sql(f"""
SELECT
  a.`application_number`,
  b.`mode_of_payment`,
  b.`transaction_ref_num`,
  a.`receipt_date`,
  a.`receipt_id`
FROM (
  SELECT
    `application_number`,
    `receipt_date`,
    `receipt_id`,
    ROW_NUMBER() OVER (
      PARTITION BY `application_number`
      ORDER BY `last_updated_date_and_time` ASC NULLS LAST
    ) AS `RN`
  FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
  WHERE
    source_application = 'OHI'
) AS a
JOIN (
  SELECT
    `application_number`,
    `mode_of_payment`,
    `transaction_ref_num`,
    ROW_NUMBER() OVER (
      PARTITION BY `application_number`
      ORDER BY `last_updated_date_and_time` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
  WHERE
    source_application = 'OHI'
) AS b
  ON a.`application_number` = b.`application_number` AND a.`RN` = 1 AND b.`RN` = 1
"""), ['application_number', 'mode_of_payment', 'transaction_ref_num', 'receipt_date', 'receipt_id'])
    df_row1 = talend_schema(df_row1, [('application_number', 'String'), ('mode_of_payment', 'String'), ('transaction_ref_num', 'String'), ('receipt_date', 'Date'), ('receipt_id', 'String')])
    # --- tMap tMap_1
    _m = df_PV.alias('PV')
    _lk = df_row1.alias('row1')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_number")).eqNullSafe(F.col("row1.application_number")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_id")).eqNullSafe(F.col("row2.application_id")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_id")).eqNullSafe(F.col("row12.APPLICATION_ID")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_id")).eqNullSafe(F.col("row13.APPLICATION_ID")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_id")).eqNullSafe(F.col("row14.application_id")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_id")).eqNullSafe(F.col("row15.application_id")), 'left')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_id")).eqNullSafe(F.col("row21.application_id")), 'left')
    df_out_Retail_hourly_elt = _m.select(
    F.col("PV.application_form_id").alias('application_form_id'),
    F.col("PV.application_id").alias('application_id'),
    F.col("PV.application_number").alias('application_no'),
    F.col("PV.application_logged_date").alias('application_logged_date'),
    F.col("PV.business_type").alias('business_type'),
    F.col("PV.product_name").alias('name_of_the_product'),
    F.col("PV.gross_premium").alias('gross_premium'),
    F.col("PV.net_premium").alias('net_premium'),
    F.col("PV.create_datetime_src").alias('create_datetime_src'),
    F.col("PV.upd_datetime_src").alias('upd_datetime_src'),
    F.col("PV.agent_code").alias('agent_code'),
    F.col("PV.employee_code").alias('emp_code'),
    F.col("PV.channel_name").alias('channel_name'),
    F.col("PV.sub_channel_name").alias('sub_channel_name'),
    F.col("PV.e_branch_code").alias('e_branch_code'),
    F.col("PV.partner_fls").alias('partner_fls'),
    F.col("PV.port_flag").alias('port_flag'),
    F.col("PV.prev_insurer_name").alias('prev_insurer_name'),
    F.col("PV.sp_code").alias('sp_code'),
    F.col("PV.policy_number").alias('policy_number'),
    F.col("PV.proposer_name").alias('proposor_name'),
    F.col("PV.policy_nol").alias('policy_nol'),
    F.col("row1.mode_of_payment").alias('mode_of_payment'),
    F.col("row1.transaction_ref_num").alias('transaction_ref_num'),
    F.col("row1.receipt_date").alias('receipt_date'),
    F.col("row2.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row12.application_status").alias('application_status'),
    F.col("row13.dob").alias('dob'),
    F.col("row14.bank_account_number").alias('bank_account_number'),
    F.col("row15.plan_variant").alias('plan_variant'),
    F.lit('OHI').alias('source_application'),
    F.col("row21.replicationdatetime").alias('replicationdatetime1'),
    F.col("PV.updated_date").alias('replicationdatetime2'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('Not Captured').alias('work_item_Remarks'),
    F.lit('OHI').alias('source_system'),
    F.lit('N').alias('deletion_status')
)
    # --- tPostgresqlOutput tDBOutput_2 (retail_hourly_elt_ohi)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out_Retail_hourly_elt.select(F.col("application_form_id").alias("application_form_id"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("application_logged_date").alias("application_logged_date"), F.col("business_type").alias("business_type"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("agent_code").alias("agent_code"), F.col("emp_code").alias("emp_code"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("port_flag").alias("port_flag"), F.col("prev_insurer_name").alias("prev_insurer_name"), F.col("sp_code").alias("sp_code"), F.col("policy_number").alias("policy_number"), F.col("proposor_name").alias("proposor_name"), F.col("policy_nol").alias("policy_nol"), F.col("mode_of_payment").alias("mode_of_payment"), F.col("transaction_ref_num").alias("transaction_ref_num"), F.col("receipt_date").alias("receipt_date"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("application_status").alias("application_status"), F.col("dob").alias("dob"), F.col("bank_account_number").alias("bank_account_number"), F.col("plan_variant").alias("plan_variant"), F.col("source_application").alias("source_application"), F.col("replicationdatetime1").alias("replicationdatetime1"), F.col("replicationdatetime2").alias("replicationdatetime2"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("work_item_Remarks").alias("work_item_Remarks"), F.col("source_system").alias("source_system"), F.col("deletion_status").alias("deletion_status")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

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
    globalMap['recordCount'] = globalMap.get('tDBOutput_8_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_8_NB_LINE_UPDATED')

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

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tJava_7()  # SUBJOB_OK tJava_12 -> tJava_7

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
    sj_tJava_13()  # COMPONENT_OK tJavaRow_1 -> tJava_13

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_13 -> tFixedFlowInput_1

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

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_15 (application_product_ohi)
    df_row19 = by_position(read_sql(f"""
SELECT
  `application_id`,
  `application_number`,
  `plan_variant`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_product
WHERE
  source_application = 'OHI'
"""), ['application_id', 'application_number', 'plan_variant'])
    df_row19 = talend_schema(df_row19, [('application_id', 'String'), ('application_number', 'String'), ('plan_variant', 'String')])
    # --- tPostgresqlInput tDBInput_18 (application_master_ohi)
    df_row22 = by_position(read_sql(f"""
SELECT
  `application_id`,
  `replicationdatetime`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
WHERE
  source_application = 'OHI'
"""), ['application_id', 'replicationdatetime'])
    df_row22 = talend_schema(df_row22, [('application_id', 'String'), ('replicationdatetime', 'Date')])
    # --- tPostgresqlInput tDBInput_2 (REL_RELATIONS_BV)
    df_row7 = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    *,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
), `POL_VERSION` AS (
  SELECT
    `ID`,
    `CODE`,
    `DERIVED_APPLICATION_ID` AS `APPLICATION_ID`,
    `GID`,
    `OLDEST_MEMBER_ON_POLICY`,
    `STATUS`,
    `POLICY_NUMBER`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY `DERIVED_APPLICATION_ID`
        ORDER BY CASE WHEN `STATUS` = 'APPROVED' THEN 1 ELSE 2 END NULLS LAST, `VERSION` DESC NULLS FIRST
      ) AS `RN`
    FROM `POL_POLICIES_DERIVED`
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT DISTINCT
  `PV`.`CODE`,
  CAST(`PV`.`APPLICATION_ID` AS STRING),
  CAST(`PV`.`POLICY_NUMBER` AS STRING),
  `PV`.`STATUS`,
  `REL_PH`.`DATE_OF_BIRTH` AS `dob`
FROM `POL_VERSION` AS `PV`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PV`.`OLDEST_MEMBER_ON_POLICY` = `IE`.`CODE` AND `IE`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS `PH`
  ON `PH`.`POLI_ID` = `PV`.`ID` AND `PH`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `REL_PH`
  ON `PH`.`RELA_ID_PERS` = `REL_PH`.`ID` AND `REL_PH`.is_deleted = 'N'
WHERE
  `PV`.`STATUS` = 'APPROVED'
"""), ['CODE', 'APPLICATION_ID', 'POLICY_NUMBER', 'IND_LAST_APPROVED_VERSION', 'dob'])
    df_row7 = talend_schema(df_row7, [('CODE', 'BigDecimal'), ('APPLICATION_ID', 'String'), ('POLICY_NUMBER', 'String'), ('IND_LAST_APPROVED_VERSION', 'String'), ('dob', 'Date')])
    # --- tPostgresqlInput tDBInput_3 (application_master_OHI)
    df_row8 = by_position(read_sql(f"""
SELECT
  `application_form_id`,
  `application_id`,
  `application_number`,
  `application_logged_date`,
  `business_type`,
  `product_name`,
  `gross_premium`,
  `net_premium`,
  `create_datetime_src`,
  `upd_datetime_src`,
  `agent_code`,
  `employee_code`,
  `channel_name`,
  `sub_channel_name`,
  `e_branch_code`,
  `partner_fls`,
  `port_flag`,
  `prev_insurer_name`,
  `sp_code`,
  `policy_number`,
  `proposer_name`,
  `policy_nol`,
  `updated_date`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
WHERE
  source_application = 'OHI'
  AND `updated_date` >= '{context.last_load_date}' /* AND \"updated_date\"::date > '2026-04-29' */
"""), ['application_form_id', 'application_id', 'application_number', 'application_logged_date', 'business_type', 'product_name', 'gross_premium', 'net_premium', 'create_datetime_src', 'upd_datetime_src', 'agent_code', 'employee_code', 'channel_name', 'sub_channel_name', 'e_branch_code', 'partner_fls', 'port_flag', 'prev_insurer_name', 'sp_code', 'policy_number', 'proposer_name', 'policy_nol', 'updated_date'])
    df_row8 = talend_schema(df_row8, [('application_form_id', 'String'), ('application_id', 'String'), ('application_number', 'String'), ('application_logged_date', 'Date'), ('business_type', 'String'), ('product_name', 'String'), ('gross_premium', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('agent_code', 'String'), ('employee_code', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('e_branch_code', 'String'), ('partner_fls', 'String'), ('port_flag', 'String'), ('prev_insurer_name', 'String'), ('sp_code', 'String'), ('policy_number', 'String'), ('proposer_name', 'String'), ('policy_nol', 'BigDecimal'), ('updated_date', 'Date')])
    # --- tPostgresqlInput tDBInput_5 (financialreceipt_OHI)
    df_row11 = by_position(read_sql(f"""
SELECT
  a.`application_number`,
  b.`mode_of_payment`,
  b.`transaction_ref_num`,
  a.`receipt_date`,
  a.`receipt_id`
FROM (
  SELECT
    `application_number`,
    `receipt_date`,
    `receipt_id`,
    ROW_NUMBER() OVER (
      PARTITION BY `application_number`
      ORDER BY `last_updated_date_and_time` ASC NULLS LAST
    ) AS `RN`
  FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
  WHERE
    source_application = 'OHI'
) AS a
JOIN (
  SELECT
    `application_number`,
    `mode_of_payment`,
    `transaction_ref_num`,
    ROW_NUMBER() OVER (
      PARTITION BY `application_number`
      ORDER BY `last_updated_date_and_time` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
  WHERE
    source_application = 'OHI'
) AS b
  ON a.`application_number` = b.`application_number` AND a.`RN` = 1 AND b.`RN` = 1
"""), ['application_number', 'mode_of_payment', 'transaction_ref_num', 'receipt_date', 'receipt_id'])
    df_row11 = talend_schema(df_row11, [('application_number', 'String'), ('mode_of_payment', 'String'), ('transaction_ref_num', 'String'), ('receipt_date', 'Date'), ('receipt_id', 'String')])
    # --- tPostgresqlInput tDBInput_6 (policy_master_OHI)
    df_row16 = by_position(read_sql(f"""
SELECT
  `application_id`,
  `replicationdatetime`,
  `policy_issuance_date`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'OHI'
"""), ['application_id', 'replicationdatetime', 'policy_issuance_date'])
    df_row16 = talend_schema(df_row16, [('application_id', 'String'), ('replicationdatetime', 'Date'), ('policy_issuance_date', 'Date')])
    # --- tPostgresqlInput tDBInput_7 (POL_ATTACHED_POLICY_DATA_BV)
    df_row17 = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    *,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
), `BASE_POLICIES_MIN` AS (
  SELECT
    `DERIVED_APPLICATION_ID`,
    MIN(`VERSION`) AS `MIN_VERSION`
  FROM `POL_POLICIES_DERIVED`
  GROUP BY
    `DERIVED_APPLICATION_ID`
), `BASE_POLICIES` AS (
  SELECT
    `P`.`ID`,
    `P`.`CODE`,
    `P`.`DERIVED_APPLICATION_ID` AS `APPLICATION_ID`,
    `P`.`GID`,
    `P`.`STATUS`
  FROM `POL_POLICIES_DERIVED` AS `P`
  INNER JOIN `BASE_POLICIES_MIN` AS BASE
    ON `P`.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
    AND `P`.`VERSION` = BASE.`MIN_VERSION`
), `POL_VERSION` AS (
  SELECT
    `ID`,
    `CODE`,
    `DERIVED_APPLICATION_ID` AS `APPLICATION_ID`,
    `GID`,
    `STATUS`,
    `VERSION`,
    `POLICY_NUMBER`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY `DERIVED_APPLICATION_ID`
        ORDER BY CASE WHEN `STATUS` = 'APPROVED' THEN 1 ELSE 2 END NULLS LAST, `VERSION` DESC NULLS FIRST
      ) AS `RN`
    FROM `POL_POLICIES_DERIVED`
  ) AS `AB`
  WHERE
    `RN` = 1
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
  ) AS `AB`
  WHERE
    `RN` = 1
), `APP_WF` AS (
  SELECT
    `CURRENT_QC_BUCKET_DESCR`,
    `PREVIOUS_BUCKET_DESCR`,
    `POLICY_GID`,
    `ID`,
    `TIMESTAMP`,
    `TURNAROUND_TIME`
  FROM (
    SELECT
      `A`.`CURRENT_QC_BUCKET_DESCR`,
      `A`.`PREVIOUS_BUCKET_DESCR`,
      `A`.`POLICY_GID`,
      `A`.`ID`,
      `B`.`TIMESTAMP`,
      `B`.`TURNAROUND_TIME`,
      ROW_NUMBER() OVER (PARTITION BY `B`.`BASE_TABLE_ID` ORDER BY `B`.`TIMESTAMP` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS `A`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV AS `B`
      ON `A`.`ID` = `B`.`BASE_TABLE_ID` AND `B`.is_deleted = 'N'
    WHERE
      `A`.is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT DISTINCT
  `PV`.`CODE`,
  CAST(`PV`.`APPLICATION_ID` AS STRING),
  CAST(`PV`.`POLICY_NUMBER` AS STRING),
  `PV`.`STATUS`,
  `PV`.`LAST_UPDATED_DATE`,
  `APP_WF`.`CURRENT_QC_BUCKET_DESCR` AS application_status,
  `APP_WF`.`PREVIOUS_BUCKET_DESCR`,
  `APP_WF`.`TIMESTAMP` AS `CURRENT_QC_BUCKET_TIME`,
  `APP_WF`.`TURNAROUND_TIME` AS `QC_TAT`
FROM `BASE_POLICIES` AS `P`
LEFT JOIN `POL_VERSION` AS `PV`
  ON `PV`.`APPLICATION_ID` = `P`.`APPLICATION_ID`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `PV`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS `EMI`
  ON `EMI`.`BASE_TABLE_ID` = `PV`.`ID` AND `EMI`.is_deleted = 'N'
LEFT JOIN `APP_WF`
  ON `APP_WF`.`POLICY_GID` = `PV`.`GID`
"""), ['CODE', 'APPLICATION_ID', 'POLICY_NUMBER', 'IND_LAST_APPROVED_VERSION', 'LAST_UPDATED_DATE', 'application_status', 'PREVIOUS_BUCKET_DESCR', 'CURRENT_QC_BUCKET_TIME', 'QC_TAT'])
    df_row17 = talend_schema(df_row17, [('CODE', 'BigDecimal'), ('APPLICATION_ID', 'String'), ('POLICY_NUMBER', 'String'), ('IND_LAST_APPROVED_VERSION', 'String'), ('LAST_UPDATED_DATE', 'Date'), ('application_status', 'String'), ('PREVIOUS_BUCKET_DESCR', 'String'), ('CURRENT_QC_BUCKET_TIME', 'Date'), ('QC_TAT', 'String')])
    # --- tPostgresqlInput tDBInput_8 (entity_bank_master_login)
    df_row18 = by_position(read_sql(f"""
SELECT
  `application_form_id`,
  `application_id`,
  `last_updated_date_and_time`,
  `bank_account_number`,
  `application_number`
FROM (
  SELECT
    `application_form_id`,
    `application_id`,
    `bank_account_number`,
    `last_updated_date_and_time`,
    `application_number`,
    ROW_NUMBER() OVER (
      PARTITION BY `application_number`
      ORDER BY `last_updated_date_and_time` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.entity_bank_master_login
  WHERE
    source_application = 'OHI'
) AS X
WHERE
  `RN` = 1
"""), ['application_form_id', 'application_id', 'last_updated_date_and_time', 'bank_account_number', 'application_number'])
    df_row18 = talend_schema(df_row18, [('application_form_id', 'String'), ('application_id', 'String'), ('last_updated_date_and_time', 'Date'), ('bank_account_number', 'String'), ('application_number', 'String')])
    # --- tMap tMap_3
    _m = df_row8.alias('row8')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_number")).eqNullSafe(F.col("row11.application_number")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_id")).eqNullSafe(F.col("row16.application_id")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_id")).eqNullSafe(F.col("row17.APPLICATION_ID")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_id")).eqNullSafe(F.col("row7.APPLICATION_ID")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_id")).eqNullSafe(F.col("row18.application_id")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_id")).eqNullSafe(F.col("row19.application_id")), 'left')
    _lk = df_row22.alias('row22')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_id")).eqNullSafe(F.col("row22.application_id")), 'left')
    df_copyOfout_Retail_hourly_elt = _m.select(
    F.col("row8.application_form_id").alias('application_form_id'),
    F.col("row8.application_id").alias('application_id'),
    F.col("row8.application_number").alias('application_no'),
    F.col("row8.application_logged_date").alias('application_logged_date'),
    F.col("row8.business_type").alias('business_type'),
    F.col("row8.product_name").alias('name_of_the_product'),
    F.col("row8.gross_premium").alias('gross_premium'),
    F.col("row8.net_premium").alias('net_premium'),
    F.col("row8.create_datetime_src").alias('create_datetime_src'),
    F.col("row8.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row8.agent_code").alias('agent_code'),
    F.col("row8.employee_code").alias('emp_code'),
    F.col("row8.channel_name").alias('channel_name'),
    F.col("row8.sub_channel_name").alias('sub_channel_name'),
    F.col("row8.e_branch_code").alias('e_branch_code'),
    F.col("row8.partner_fls").alias('partner_fls'),
    F.col("row8.port_flag").alias('port_flag'),
    F.col("row8.prev_insurer_name").alias('prev_insurer_name'),
    F.col("row8.sp_code").alias('sp_code'),
    F.col("row8.policy_number").alias('policy_number'),
    F.col("row8.proposer_name").alias('proposor_name'),
    F.col("row8.policy_nol").alias('policy_nol'),
    F.col("row11.mode_of_payment").alias('mode_of_payment'),
    F.col("row11.transaction_ref_num").alias('transaction_ref_num'),
    F.col("row11.receipt_date").alias('receipt_date'),
    F.col("row16.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row17.application_status").alias('application_status'),
    F.col("row7.dob").alias('dob'),
    F.col("row18.bank_account_number").alias('bank_account_number'),
    F.col("row19.plan_variant").alias('plan_variant'),
    F.lit('OHI').alias('source_application'),
    F.col("row22.replicationdatetime").alias('replicationdatetime1'),
    F.col("row8.updated_date").alias('replicationdatetime2'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('Not Captured').alias('work_item_Remarks'),
    F.lit('OHI').alias('source_system'),
    F.lit('N').alias('deletion_status')
)
    # --- tPostgresqlOutput tDBOutput_8 (retail_hourly_elt_ohi)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout_Retail_hourly_elt.select(F.col("application_form_id").alias("application_form_id"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("application_logged_date").alias("application_logged_date"), F.col("business_type").alias("business_type"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("agent_code").alias("agent_code"), F.col("emp_code").alias("emp_code"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("port_flag").alias("port_flag"), F.col("prev_insurer_name").alias("prev_insurer_name"), F.col("sp_code").alias("sp_code"), F.col("policy_number").alias("policy_number"), F.col("proposor_name").alias("proposor_name"), F.col("policy_nol").alias("policy_nol"), F.col("mode_of_payment").alias("mode_of_payment"), F.col("transaction_ref_num").alias("transaction_ref_num"), F.col("receipt_date").alias("receipt_date"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("application_status").alias("application_status"), F.col("dob").alias("dob"), F.col("bank_account_number").alias("bank_account_number"), F.col("plan_variant").alias("plan_variant"), F.col("source_application").alias("source_application"), F.col("replicationdatetime1").alias("replicationdatetime1"), F.col("replicationdatetime2").alias("replicationdatetime2"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("work_item_Remarks").alias("work_item_Remarks"), F.col("source_system").alias("source_system"), F.col("deletion_status").alias("deletion_status")), _t, 'UPDATE_OR_INSERT', keys=['application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tDBInput_16()  # COMPONENT_OK tJava_14 -> tDBInput_16
    sj_tJava_10()  # SUBJOB_OK tJava_14 -> tJava_10

def sj_tDBInput_16():
    """Talend subjob starting at tDBInput_16."""
    globalMap["__current_component"] = 'tDBInput_16'
    # --- tPostgresqlInput tDBInput_16 (stg_tb_fl)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row20 = by_position(read_sql(f"""
SELECT
  MAX(`replicationdatetime2`) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  `source_application` = 'OHI'
"""), ['last_load_date'])
    df_row20 = talend_schema(df_row20, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row20.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row20 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))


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
