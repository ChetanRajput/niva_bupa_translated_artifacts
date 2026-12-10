# Databricks notebook source
# Translated from Talend job banca_group_login_dump 0.9 (banca_group_login_dump/process/banca_group_login_dump_0.9.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'banca_group_login_dump'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'dbclass': 'String',
 'dbdriver': 'String',
 'dbusername': 'String',
 'javaurl': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'endtime': 'Date',
 'source_system2': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'filepath': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'logdbdatabase': 'String',
 'logdbport': 'String',
 'logdbschema': 'String',
 'logdbserver': 'String',
 'logdbusername': 'String',
 'logjavaurl': 'String',
 'sourcejavaurl': 'String',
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
 'targetdbserver1': 'String',
 'targetdbport1': 'String',
 'targetdbdatabase1': 'String',
 'targetdbusername1': 'String',
 'targetdbmainschema1': 'String',
 'targetdbmainschema2': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1900-01-01 00:00:00',
 'source_system': None,
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'Banca_Group_Login_Dump',
 'context_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'endtime': None,
 'source_system2': None,
 'sourcedbdatabase': None,
 'sourcedbmainschema': None,
 'sourcedbmainschema2': None,
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'sourcedbport': None,
 'sourcedbserver': None,
 'sourcedbusername': None,
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'filepath': '"/home/nivanewbi/context_banca_group_login_dump.csv"',
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'logdbdatabase': 'postgres',
 'logdbport': '5432',
 'logdbschema': 'log_db',
 'logdbserver': '172.23.119.186',
 'logdbusername': '@@REDACTED@@',
 'logjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'sourcejavaurl': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'Prod_CRM_Spectrum_Sync',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'dbo',
 'targetdbport': '1433',
 'targetdbserver': '172.23.119.20',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': None,
 'toemail': 'consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'targetdbserver1': '172.23.119.186',
 'targetdbport1': '5432',
 'targetdbdatabase1': 'postgres',
 'targetdbusername1': '@@REDACTED@@',
 'targetdbmainschema1': 'cur_sales',
 'targetdbmainschema2': 'cur_mdm_master'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.logdbpassword = get_secret(dbutils, 'logdbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword1 = get_secret(dbutils, 'targetdbpassword1', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tJava_7()  # COMPONENT_OK tJava_2 -> tJava_7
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
    F.lit(context.source_system2).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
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
    sj_tJava_8()  # SUBJOB_OK tJava_3 -> tJava_8

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.logdbschema
    df_row4 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.target_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_4()  # COMPONENT_OK tJavaRow_2 -> tJava_4

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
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
    print(jstr(jconcat('Incremental load : ', context.incrementalload)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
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
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_9_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tJava_1()  # SUBJOB_OK tJava_9 -> tJava_1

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
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_ods)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_1 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tMSSqlConnection tDBConnection_3
        # @@STUB:N540e3c319e@@ non_delta_source: tMSSqlConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N540e3c319e: tMSSqlConnection tDBConnection_3, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_3 -> tJava_12
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_2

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
    # --- tMSSqlClose tDBClose_2
    # @@STUB:Nb9f90ae237@@ non_delta_source: tMSSqlClose is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nb9f90ae237: tMSSqlClose tDBClose_2, see todo.json")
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

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # COMPONENT_OK tSendMail_2 -> tDie_2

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
    sj_tDie_1()  # COMPONENT_OK tSendMail_3 -> tDie_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (log_db)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (Banca)
    # schema cur_sales resolved at translation time from context.targetdbmainschema1
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row1 = by_position(read_sql(f"""
SELECT
  `application_number` AS ApplicationNumber,
  `coi_number` AS certificateNo,
  `upd_datetime_src` AS Endorsement_IssuedDate,
  `created_by` AS Createdby,
  CASE WHEN `relationship_with_proposer` = 'SELF' THEN gross_premium ELSE 0 END AS Premium_Amount,
  `partner_fls` AS LGCode,
  COALESCE(`employee_hierarchy`.`ra_code`, `employee_code`) AS RM_CODE,
  `application_logged_date` AS LoggedDate,
  `master_policynumber` AS MasterPolicyNumber,
  `net_premium`,
  `application_status` AS PolicyStatus,
  `e_branch_code` AS Branch_Code,
  `policy_inception_date` AS txn_Date,
  `proposer_name` AS AccountHolderName,
  `product_desc` AS ProductType,
  `dob` AS Member_DoB,
  `name` AS MemberName,
  `sub_channel_name` AS BANK_BRANCH,
  `mandate_type` AS ACH_SI_Renewal /* 'Infinity' as flag, */
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.sales_login_group_infinity_mv AS mv
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.external_to_internal_employee_hierarchy AS employee_hierarchy
  ON mv.sub_channel_name = employee_hierarchy.bank
  AND employee_hierarchy.external_ref_code = mv.created_by
WHERE
  `business_model` = 'B2O'
  AND `product_type` = 'Group'
  AND NOT `application_status` IN ('Draft', 'Pending for Data Entry')
  AND CAST(`application_logged_date` AS DATE) >= (
    CURRENT_DATE - 90
  )
  AND `source_application` IN (
    'INFINITYAXISBANK',
    'INFINITYBOB',
    'INFINITYCORPORATESALARY',
    'INFINITYFED',
    'INFINITYHSL',
    'INFINITYIDBI',
    'INFINITYINDIANBANK',
    'INFINITYKVB',
    'INFINITYLMS',
    'INFINITYSIB'
  )
"""), ['ApplicationNumber', 'certificateNo', 'Endorsement_IssuedDate', 'Createdby', 'Premium_Amount', 'LGCode', 'RM_Code', 'LoggedDate', 'MasterPolicyNumber', 'net_premium', 'PolicyStatus', 'Branch_Code', 'txn_Date', 'AccountHolderName', 'ProductType', 'Member_DoB', 'MemberName', 'Bank_branch', 'ACH_SI_Renewal'])
    df_row1 = talend_schema(df_row1, [('ApplicationNumber', 'String'), ('certificateNo', 'String'), ('Endorsement_IssuedDate', 'Date'), ('Createdby', 'String'), ('Premium_Amount', 'Double'), ('LGCode', 'String'), ('RM_Code', 'String'), ('LoggedDate', 'Date'), ('MasterPolicyNumber', 'String'), ('net_premium', 'Double'), ('PolicyStatus', 'String'), ('Branch_Code', 'String'), ('txn_Date', 'Date'), ('AccountHolderName', 'String'), ('ProductType', 'String'), ('Member_DoB', 'Date'), ('MemberName', 'String'), ('Bank_branch', 'String'), ('ACH_SI_Renewal', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_to_target_ful = _m.select(
    F.col("row1.ApplicationNumber").alias('ApplicationNumber'),
    F.col("row1.certificateNo").alias('CertificateNo'),
    F.col("row1.Endorsement_IssuedDate").alias('IssuedDate'),
    F.col("row1.Createdby").alias('Createdby'),
    F.col("row1.Premium_Amount").alias('PremiumAmount'),
    F.col("row1.LGCode").alias('LGCode'),
    F.col("row1.RM_Code").alias('RMCode'),
    F.col("row1.LoggedDate").alias('LoggedDate'),
    F.col("row1.MasterPolicyNumber").alias('MasterPolicyNumber'),
    F.col("row1.PolicyStatus").alias('PolicyStatus'),
    F.col("row1.Branch_Code").alias('BranchCode'),
    F.col("row1.txn_Date").alias('TxnDate'),
    F.col("row1.AccountHolderName").alias('AccountHolderName'),
    F.col("row1.ProductType").alias('ProductType'),
    F.col("row1.Member_DoB").alias('MemberDoB'),
    F.col("row1.MemberName").alias('MemberName'),
    F.col("row1.Bank_branch").alias('BankBranch'),
    F.col("row1.ACH_SI_Renewal").alias('ACHSIRenewal'),
    concat_java(concat_java(concat_java(F.lit('https://instasaral.nivabupa.com/InfinityServices/coiservices/api/COIService/DownloadEncryptedCOI?coiNumber='), F.when(F.col("row1.certificateNo").isNotNull(), F.col("row1.certificateNo")).otherwise(F.lit('NA'))), F.lit('&dob=')), F.when(F.col("row1.Member_DoB").isNotNull(), formatDate('dd-MM-yyyy', F.col("row1.Member_DoB"))).otherwise(F.lit('NA'))).alias('COIURL'),
    getCurrentDate().alias('Update_date')
)
    # --- tMSSqlOutput tDBOutput_9
    # @@STUB:N12e8928ef8@@ non_delta_source: tMSSqlOutput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N12e8928ef8: tMSSqlOutput tDBOutput_9, see todo.json")
    sj_tDBInput_3()  # SUBJOB_OK tDBInput_2 -> tDBInput_3

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBRow_1()  # COMPONENT_OK tJava_8 -> tDBRow_1
    sj_tJava_2()  # SUBJOB_OK tJava_8 -> tJava_2

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tMSSqlRow tDBRow_1
    # @@STUB:N87ce74c54e@@ non_delta_source: tMSSqlRow is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N87ce74c54e: tMSSqlRow tDBRow_1, see todo.json")

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (Banca)
    # schema cur_sales resolved at translation time from context.targetdbmainschema1
    df_row2 = by_position(read_sql(f"""
SELECT
  b2b.`application_no` AS ApplicationNumber,
  b2b.`certificate_number` AS certificateNo,
  b2b.`issued_date` AS Endorsement_IssuedDate,
  NULL AS Createdby,
  b2b.`net_premium` AS Premium_Amount,
  b2b.`lgcode` AS LGCode,
  NULL AS RM_CODE,
  b2b.`application_logged_date` AS LoggedDate,
  b2b.`policy_number` AS MasterPolicyNumber,
  b2b.`net_premium`,
  b2b.`policy_status` AS PolicyStatus,
  b2b.`branch_code` AS Branch_Code,
  b2b.`txn_date`,
  b2b.`proposer_name` AS AccountHolderName,
  b2b.`product_code` AS ProductType,
  b2b.`dob` AS Member_DoB,
  b2b.`name` AS MemberName,
  b2b.`sub_channel_name` AS BANK_BRANCH,
  NULL AS ACH_SI_Renewal
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.banca_group_login_dump_b2b AS b2b
"""), ['ApplicationNumber', 'certificateNo', 'Endorsement_IssuedDate', 'Createdby', 'Premium_Amount', 'LGCode', 'RM_Code', 'LoggedDate', 'MasterPolicyNumber', 'net_premium', 'PolicyStatus', 'Branch_Code', 'txn_Date', 'AccountHolderName', 'ProductType', 'Member_DoB', 'MemberName', 'Bank_branch', 'ACH_SI_Renewal'])
    df_row2 = talend_schema(df_row2, [('ApplicationNumber', 'String'), ('certificateNo', 'String'), ('Endorsement_IssuedDate', 'Date'), ('Createdby', 'String'), ('Premium_Amount', 'Double'), ('LGCode', 'String'), ('RM_Code', 'String'), ('LoggedDate', 'Date'), ('MasterPolicyNumber', 'String'), ('net_premium', 'Double'), ('PolicyStatus', 'String'), ('Branch_Code', 'String'), ('txn_Date', 'Date'), ('AccountHolderName', 'String'), ('ProductType', 'String'), ('Member_DoB', 'Date'), ('MemberName', 'String'), ('Bank_branch', 'String'), ('ACH_SI_Renewal', 'String')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_copyOfto_target_ful = _m.select(
    F.col("row2.ApplicationNumber").alias('ApplicationNumber'),
    F.col("row2.certificateNo").alias('CertificateNo'),
    F.col("row2.Endorsement_IssuedDate").alias('IssuedDate'),
    F.col("row2.Createdby").alias('Createdby'),
    F.col("row2.Premium_Amount").alias('PremiumAmount'),
    F.col("row2.LGCode").alias('LGCode'),
    F.col("row2.RM_Code").alias('RMCode'),
    F.col("row2.LoggedDate").alias('LoggedDate'),
    F.col("row2.MasterPolicyNumber").alias('MasterPolicyNumber'),
    F.col("row2.PolicyStatus").alias('PolicyStatus'),
    F.col("row2.Branch_Code").alias('BranchCode'),
    F.col("row2.txn_Date").alias('TxnDate'),
    F.col("row2.AccountHolderName").alias('AccountHolderName'),
    F.col("row2.ProductType").alias('ProductType'),
    F.col("row2.Member_DoB").alias('MemberDoB'),
    F.col("row2.MemberName").alias('MemberName'),
    F.col("row2.Bank_branch").alias('BankBranch'),
    F.col("row2.ACH_SI_Renewal").alias('ACHSIRenewal'),
    concat_java(concat_java(concat_java(F.lit('https://instasaral.nivabupa.com/InfinityServices/coiservices/api/COIService/DownloadEncryptedCOI?coiNumber='), F.when(F.col("row2.certificateNo").isNotNull(), F.col("row2.certificateNo")).otherwise(F.lit('NA'))), F.lit('&dob=')), F.when(F.col("row2.Member_DoB").isNotNull(), formatDate('dd-MM-yyyy', F.col("row2.Member_DoB"))).otherwise(F.lit('NA'))).alias('COIURL'),
    getCurrentDate().alias('Update_date')
)
    # --- tMSSqlOutput tDBOutput_1
    # @@STUB:N69da2b145a@@ non_delta_source: tMSSqlOutput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N69da2b145a: tMSSqlOutput tDBOutput_1, see todo.json")

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('the end is near', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('the end is near', 4)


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
