# Databricks notebook source
# Translated from Talend job PROVIDER_MASTER_MAXIMUS 0.10 (PROVIDER_MASTER_MAXIMUS/process/PROVIDER_MASTER_MAXIMUS_0.10.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'PROVIDER_MASTER_MAXIMUS'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'last_load_date': 'String',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbserver': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'max_rejection_id': 'Integer',
 'rejected_count': 'Integer',
 'rejection_reason': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'last_load_date': None,
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbserver': '172.23.119.185',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'provider_master',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'max_rejection_id': '0',
 'rejected_count': None,
 'rejection_reason': None,
 'config_file_path': '"/home/nivanewbi/context_provider_master_maximus.csv"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_2 -> tJava_14
        sj_tJava_14()
    sj_tJava_5()  # SUBJOB_OK tJava_2 -> tJava_5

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
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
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

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_13()  # SUBJOB_OK tJava_3 -> tJava_13

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.source_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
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
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_4()  # COMPONENT_OK tJavaRow_2 -> tJava_4

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'PV_PROVIDER'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_1 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_3

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_3 -> tJava_12
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_12 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (postgre_101)
    df_row1 = by_position(read_sql(f"""
SELECT
  p.`CITY_CODE`,
  dc.`EDESC` AS dc_city_desc,
  p.`CONTACT_PERSON_NAME`,
  p.`CONTACT_PERSON_NUMBER`,
  p.`CREDIT_PERIOD`,
  p.`CTRY_CODE`,
  s.`EDESC` AS state_name,
  sc.`EDESC` AS country_name,
  p.`DATE_OF_NOTICE`,
  p.`DEACTIVE`,
  p.`EFF_FROM`,
  p.`EFF_DATE`,
  p.`HOSPITAL_GRADE`,
  p.`HOSPITAL_SCORE`,
  p.`NOOFBEDS`,
  p.`PROV_NAME`,
  p.`PROV_CODE`,
  p.`REPLICATIONDATETIME`,
  p.`ROHINIID`,
  p.`STATE`,
  p.`TERM_DATE`,
  p.`TERMINATION_REASON`,
  p.`PAN_NO` AS pan_no,
  CASE WHEN ns.`NET_SET_ID` IS NULL THEN 'Out of network' ELSE 'In network' END AS network_status,
  p.`REG_NO` AS registration_number,
  p.`UPD_DATE`,
  p.`PIN_CODE` AS pin_code,
  p.`TYPE_STATUS` AS type_status
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.PV_PROVIDER AS p
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DC_CITY AS dc
  ON dc.`CITY_CODE` = p.`CITY_CODE`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS s
  ON s.`SYS_CODE` = p.`STATE` AND s.`SYS_TYPE` = 'STATE'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS sc
  ON sc.`SYS_CODE` = p.`CTRY_CODE` AND sc.`SYS_TYPE` = 'COUNTRY_CODE'
LEFT JOIN (
  /* Use ROW_NUMBER() to get the latest CRT_DATE per PROV_CODE */
  SELECT
    outt.*,
    ROW_NUMBER() OVER (PARTITION BY outt.`PROV_CODE` ORDER BY outt.`CRT_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.PV_NET_SET_PROV AS outt
) AS pns
  ON p.`PROV_CODE` = pns.`PROV_CODE`
  AND pns.rn = 1 /* Only take the latest record per PROV_CODE */
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.PV_NETWORK_SET AS ns
  ON ns.`NET_SET_ID` = pns.`NET_SET_ID`
"""), ['CITY_CODE', 'dc_city_edsec', 'CONTACT_PERSON_NAME', 'CONTACT_PERSON_NUMBER', 'CREDIT_PERIOD', 'CTRY_CODE', 'state_name', 'country_name', 'DATE_OF_NOTICE', 'DEACTIVE', 'EFF_FROM', 'EFF_DATE', 'HOSPITAL_GRADE', 'HOSPITAL_SCORE', 'NOOFBEDS', 'PROV_NAME', 'PROV_CODE', 'REPLICATIONDATETIME', 'ROHINIID', 'STATE', 'TERM_DATE', 'TERMINATION_REASON', 'pan_no', 'network_status', 'registration_number', 'UPD_DATE', 'pin_code', 'type_status'])
    df_row1 = talend_schema(df_row1, [('CITY_CODE', 'String'), ('dc_city_edsec', 'String'), ('CONTACT_PERSON_NAME', 'String'), ('CONTACT_PERSON_NUMBER', 'String'), ('CREDIT_PERIOD', 'String'), ('CTRY_CODE', 'String'), ('state_name', 'String'), ('country_name', 'String'), ('DATE_OF_NOTICE', 'Date'), ('DEACTIVE', 'String'), ('EFF_FROM', 'Date'), ('EFF_DATE', 'Date'), ('HOSPITAL_GRADE', 'String'), ('HOSPITAL_SCORE', 'String'), ('NOOFBEDS', 'String'), ('PROV_NAME', 'String'), ('PROV_CODE', 'String'), ('REPLICATIONDATETIME', 'Date'), ('ROHINIID', 'String'), ('STATE', 'String'), ('TERM_DATE', 'Date'), ('TERMINATION_REASON', 'String'), ('pan_no', 'String'), ('network_status', 'String'), ('registration_number', 'String'), ('UPD_DATE', 'Date'), ('pin_code', 'String'), ('type_status', 'String')])
    df_row1 = java_trim(df_row1, ['CITY_CODE', 'dc_city_edsec', 'CONTACT_PERSON_NAME', 'CONTACT_PERSON_NUMBER', 'CREDIT_PERIOD', 'CTRY_CODE', 'state_name', 'country_name', 'DEACTIVE', 'HOSPITAL_GRADE', 'HOSPITAL_SCORE', 'NOOFBEDS', 'PROV_NAME', 'PROV_CODE', 'ROHINIID', 'STATE', 'TERMINATION_REASON', 'pan_no', 'network_status', 'registration_number', 'pin_code', 'type_status'])  # Talend trims these on read
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_validated_records = _m.select(
    F.col("row1.CITY_CODE").alias('city_code'),
    F.col("row1.dc_city_edsec").alias('city_name'),
    F.col("row1.CONTACT_PERSON_NAME").alias('contact_person_name'),
    F.col("row1.CONTACT_PERSON_NUMBER").alias('contact_person_number'),
    F.col("row1.CREDIT_PERIOD").alias('credit_period'),
    F.col("row1.CTRY_CODE").alias('country_code'),
    F.col("row1.country_name").alias('country_name'),
    F.col("row1.DATE_OF_NOTICE").alias('date_of_notice'),
    F.col("row1.DEACTIVE").alias('deactive_flag'),
    F.col("row1.EFF_FROM").alias('effective_from'),
    F.col("row1.EFF_DATE").alias('effective_date'),
    F.col("row1.HOSPITAL_GRADE").alias('hospital_grade'),
    F.col("row1.HOSPITAL_SCORE").alias('hospital_score'),
    F.col("row1.NOOFBEDS").alias('no_of_beds'),
    F.col("row1.PROV_NAME").alias('provider_name'),
    F.col("row1.PROV_CODE").alias('provider_code'),
    F.col("row1.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.col("row1.ROHINIID").alias('rohini_id'),
    F.col("row1.STATE").alias('state_code'),
    F.col("row1.TERM_DATE").alias('termination_date'),
    F.col("row1.TERMINATION_REASON").alias('termination_reason'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('deletion_status'),
    F.col("row1.pan_no").alias('pan_no'),
    F.col("row1.network_status").alias('network_status'),
    F.col("row1.registration_number").alias('registration_number'),
    F.col("row1.state_name").alias('state_name'),
    F.col("row1.UPD_DATE").alias('upd_datetime_src'),
    F.col("row1.pin_code").alias('pin_code'),
    F.col("row1.type_status").alias('type_status')
)
    # --- tPostgresqlOutput tDBOutput_1
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_validated_records.select(F.col("city_code").alias("city_code"), F.col("city_name").alias("city_name"), F.col("contact_person_name").alias("contact_person_name"), F.col("contact_person_number").alias("contact_person_number"), F.col("credit_period").alias("credit_period"), F.col("country_code").alias("country_code"), F.col("country_name").alias("country_name"), F.col("date_of_notice").alias("date_of_notice"), F.col("deactive_flag").alias("deactive_flag"), F.col("effective_from").alias("effective_from"), F.col("effective_date").alias("effective_date"), F.col("hospital_grade").alias("hospital_grade"), F.col("hospital_score").alias("hospital_score"), F.col("no_of_beds").alias("no_of_beds"), F.col("provider_name").alias("provider_name"), F.col("provider_code").alias("provider_code"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("rohini_id").alias("rohini_id"), F.col("state_code").alias("state_code"), F.col("termination_date").alias("termination_date"), F.col("termination_reason").alias("termination_reason"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("pan_no").alias("pan_no"), F.col("network_status").alias("network_status"), F.col("registration_number").alias("registration_number"), F.col("state_name").alias("state_name"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("pin_code").alias("pin_code"), F.col("type_status").alias("type_status")), _t, 'INSERT', keys=['provider_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tJava_2()  # SUBJOB_OK tJava_13 -> tJava_2

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_9 -> tDBInput_3
    sj_tJava_1()  # SUBJOB_OK tJava_9 -> tJava_1

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (provider_master_maximus_stg)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(upd_datetime_src) AS last_load_date
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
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
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_10_NB_LINE_UPDATED')

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (postgre_101)
    df_row11 = by_position(read_sql(f"""
SELECT
  p.`CITY_CODE`,
  dc.`EDESC` AS dc_city_desc,
  p.`CONTACT_PERSON_NAME`,
  p.`CONTACT_PERSON_NUMBER`,
  p.`CREDIT_PERIOD`,
  p.`CTRY_CODE`,
  s.`EDESC` AS state_name,
  sc.`EDESC` AS country_name,
  p.`DATE_OF_NOTICE`,
  p.`DEACTIVE`,
  p.`EFF_FROM`,
  p.`EFF_DATE`,
  p.`HOSPITAL_GRADE`,
  p.`HOSPITAL_SCORE`,
  p.`NOOFBEDS`,
  p.`PROV_NAME`,
  p.`PROV_CODE`,
  p.`REPLICATIONDATETIME`,
  p.`ROHINIID`,
  p.`STATE`,
  p.`TERM_DATE`,
  p.`TERMINATION_REASON`,
  p.`PAN_NO` AS pan_no,
  CASE WHEN ns.`NET_SET_ID` IS NULL THEN 'Out of network' ELSE 'In network' END AS network_status,
  p.`REG_NO` AS registration_number,
  p.`UPD_DATE`,
  p.`PIN_CODE` AS pin_code,
  p.`TYPE_STATUS` AS type_status
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.PV_PROVIDER AS p
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DC_CITY AS dc
  ON dc.`CITY_CODE` = p.`CITY_CODE`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS s
  ON s.`SYS_CODE` = p.`STATE` AND s.`SYS_TYPE` = 'STATE'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS sc
  ON sc.`SYS_CODE` = p.`CTRY_CODE` AND sc.`SYS_TYPE` = 'COUNTRY_CODE'
LEFT JOIN (
  /* Use ROW_NUMBER() to get the latest CRT_DATE per PROV_CODE */
  SELECT
    outt.*,
    ROW_NUMBER() OVER (PARTITION BY outt.`PROV_CODE` ORDER BY outt.`CRT_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.PV_NET_SET_PROV AS outt
) AS pns
  ON p.`PROV_CODE` = pns.`PROV_CODE`
  AND pns.rn = 1 /* Only take the latest record per PROV_CODE */
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.PV_NETWORK_SET AS ns
  ON ns.`NET_SET_ID` = pns.`NET_SET_ID`
WHERE
  p.`UPD_DATE` >= '{context.last_load_date}'
"""), ['CITY_CODE', 'dc_city_edsec', 'CONTACT_PERSON_NAME', 'CONTACT_PERSON_NUMBER', 'CREDIT_PERIOD', 'CTRY_CODE', 'state_name', 'country_name', 'DATE_OF_NOTICE', 'DEACTIVE', 'EFF_FROM', 'EFF_DATE', 'HOSPITAL_GRADE', 'HOSPITAL_SCORE', 'NOOFBEDS', 'PROV_NAME', 'PROV_CODE', 'REPLICATIONDATETIME', 'ROHINIID', 'STATE', 'TERM_DATE', 'TERMINATION_REASON', 'pan_no', 'network_status', 'registration_number', 'UPD_DATE', 'pin_code', 'type_status'])
    df_row11 = talend_schema(df_row11, [('CITY_CODE', 'String'), ('dc_city_edsec', 'String'), ('CONTACT_PERSON_NAME', 'String'), ('CONTACT_PERSON_NUMBER', 'String'), ('CREDIT_PERIOD', 'String'), ('CTRY_CODE', 'String'), ('state_name', 'String'), ('country_name', 'String'), ('DATE_OF_NOTICE', 'Date'), ('DEACTIVE', 'String'), ('EFF_FROM', 'Date'), ('EFF_DATE', 'Date'), ('HOSPITAL_GRADE', 'String'), ('HOSPITAL_SCORE', 'String'), ('NOOFBEDS', 'String'), ('PROV_NAME', 'String'), ('PROV_CODE', 'String'), ('REPLICATIONDATETIME', 'Date'), ('ROHINIID', 'String'), ('STATE', 'String'), ('TERM_DATE', 'Date'), ('TERMINATION_REASON', 'String'), ('pan_no', 'String'), ('network_status', 'String'), ('registration_number', 'String'), ('UPD_DATE', 'Date'), ('pin_code', 'String'), ('type_status', 'String')])
    df_row11 = java_trim(df_row11, ['CITY_CODE', 'dc_city_edsec', 'CONTACT_PERSON_NAME', 'CONTACT_PERSON_NUMBER', 'CREDIT_PERIOD', 'CTRY_CODE', 'state_name', 'country_name', 'DEACTIVE', 'HOSPITAL_GRADE', 'HOSPITAL_SCORE', 'NOOFBEDS', 'PROV_NAME', 'PROV_CODE', 'ROHINIID', 'STATE', 'TERMINATION_REASON', 'pan_no', 'network_status', 'registration_number', 'pin_code', 'type_status'])  # Talend trims these on read
    # --- tMap tMap_5
    _m = df_row11.alias('row11')
    df_copyOfvalidated_records = _m.select(
    F.col("row11.CITY_CODE").alias('city_code'),
    F.col("row11.dc_city_edsec").alias('city_name'),
    F.col("row11.CONTACT_PERSON_NAME").alias('contact_person_name'),
    F.col("row11.CONTACT_PERSON_NUMBER").alias('contact_person_number'),
    F.col("row11.CREDIT_PERIOD").alias('credit_period'),
    F.col("row11.CTRY_CODE").alias('country_code'),
    F.col("row11.country_name").alias('country_name'),
    F.col("row11.DATE_OF_NOTICE").alias('date_of_notice'),
    F.col("row11.DEACTIVE").alias('deactive_flag'),
    F.col("row11.EFF_FROM").alias('effective_from'),
    F.col("row11.EFF_DATE").alias('effective_date'),
    F.col("row11.HOSPITAL_GRADE").alias('hospital_grade'),
    F.col("row11.HOSPITAL_SCORE").alias('hospital_score'),
    F.col("row11.NOOFBEDS").alias('no_of_beds'),
    F.col("row11.PROV_NAME").alias('provider_name'),
    F.col("row11.PROV_CODE").alias('provider_code'),
    F.col("row11.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.col("row11.ROHINIID").alias('rohini_id'),
    F.col("row11.STATE").alias('state_code'),
    F.col("row11.TERM_DATE").alias('termination_date'),
    F.col("row11.TERMINATION_REASON").alias('termination_reason'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('deletion_status'),
    F.col("row11.pan_no").alias('pan_no'),
    F.col("row11.network_status").alias('network_status'),
    F.col("row11.registration_number").alias('registration_number'),
    F.col("row11.state_name").alias('state_name'),
    F.col("row11.UPD_DATE").alias('upd_datetime_src'),
    F.col("row11.pin_code").alias('pin_code'),
    F.col("row11.type_status").alias('type_status')
)
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfvalidated_records.select(F.col("city_code").alias("city_code"), F.col("city_name").alias("city_name"), F.col("contact_person_name").alias("contact_person_name"), F.col("contact_person_number").alias("contact_person_number"), F.col("credit_period").alias("credit_period"), F.col("country_code").alias("country_code"), F.col("country_name").alias("country_name"), F.col("date_of_notice").alias("date_of_notice"), F.col("deactive_flag").alias("deactive_flag"), F.col("effective_from").alias("effective_from"), F.col("effective_date").alias("effective_date"), F.col("hospital_grade").alias("hospital_grade"), F.col("hospital_score").alias("hospital_score"), F.col("no_of_beds").alias("no_of_beds"), F.col("provider_name").alias("provider_name"), F.col("provider_code").alias("provider_code"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("rohini_id").alias("rohini_id"), F.col("state_code").alias("state_code"), F.col("termination_date").alias("termination_date"), F.col("termination_reason").alias("termination_reason"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("pan_no").alias("pan_no"), F.col("network_status").alias("network_status"), F.col("registration_number").alias("registration_number"), F.col("state_name").alias("state_name"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("pin_code").alias("pin_code"), F.col("type_status").alias("type_status")), _t, 'UPDATE_OR_INSERT', keys=['provider_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_14 -> tDBInput_4
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_14 -> tSetGlobalVar_1


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, sj_tJava_6, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
