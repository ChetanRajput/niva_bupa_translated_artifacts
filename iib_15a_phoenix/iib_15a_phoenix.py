# Databricks notebook source
# Translated from Talend job iib_15a_phoenix 0.13 (iib_15a_phoenix/process/iib_15a_phoenix_0.13.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'iib_15a_phoenix'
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
 'config_file_path': 'String',
 'source_input_table': 'String',
 'sourcedbmainschema3': 'String',
 'source_system2': 'String',
 'sourcedbmainschema4': 'String',
 'delta_table_name': 'String',
 'file_path': 'String',
 'file_name': 'String',
 'archival_path': 'String',
 'delta_table_name_pho': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'target_table_name': 'iib_15a',
 'targetdbserver': '172.23.119.186',
 'targetdbmainschema': 'cur_aml',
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
 'source_system': 'MAXIMUS',
 'sourcedbserver': '172.23.119.185',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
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
 'config_file_path': '"/home/nivanewbi/context_iib_15a.csv"',
 'source_input_table': 'iib_input_data',
 'sourcedbmainschema3': 'File_Staging',
 'source_system2': 'PHOENIX',
 'sourcedbmainschema4': 'cur_sales',
 'delta_table_name': 'iib_input_data_delta_table',
 'file_path': '/Data/IIB/',
 'file_name': None,
 'archival_path': '/Data/archive_IIB/',
 'delta_table_name_pho': 'iib_15a_phoenix',
 'hist_table_name': 'iib_15a_hist'}  # non-secret values from the Talend context file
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
    context.source_table_name = 'iib_input_data'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_2 -> tDBInput_1
    sj_tJava_12()  # SUBJOB_OK tJava_2 -> tJava_12

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tJava_8()  # COMPONENT_OK tJava_3 -> tJava_8
    # RUN_IF -> tJava_9 is deactivated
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
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_4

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
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
SELECT
  MAX(created_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `status` = 'success'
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
    sj_tJava_6()  # COMPONENT_OK tJavaRow_1 -> tJava_6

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
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat('incremental load : ', context.incrementalload)))
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_2

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1
    sj_tJava_10()  # SUBJOB_OK tJava_7 -> tJava_10

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp'), ('sourcesystem', 'string')], [(pid, rootPid, fatherPid, jobName, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(), context.source_system2,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate"), F.col("sourcesystem").alias("sourcesystem")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    # tJava tJava_9 is deactivated in Talend
    pass
    # COMPONENT_OK -> tDBInput_4 is deactivated
    # SUBJOB_OK -> tSetGlobalVar_2 is deactivated

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    # tSetGlobalVar tSetGlobalVar_2 is deactivated in Talend
    pass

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
    getCurrentDate().alias('enddate'),
    F.lit(context.source_system2).alias('sourcesystem')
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
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate"), F.col("sourcesystem").alias("sourcesystem")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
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
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp'), ('sourcesystem', 'string')], [(pid, rootPid, fatherPid, jobName, context.source_table_name, 'running', None, None, context.starttime, None, context.source_system2,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate"), F.col("sourcesystem").alias("sourcesystem")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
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
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_3 -> tDBRow_1

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # COMPONENT_OK tPostjob_1 -> tDBClose_2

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
    sj_tDBClose_1()  # SUBJOB_OK tDBClose_3 -> tDBClose_1

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_10 (sy_sys_code_txt)
    # tPostgresqlInput tDBInput_10 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_11 (dc_city)
    # tPostgresqlInput tDBInput_11 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_12 (dc_district)
    # tPostgresqlInput tDBInput_12 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_13 (pincode_master)
    # tPostgresqlInput tDBInput_13 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_14 (sy_sys_code_agt)
    # tPostgresqlInput tDBInput_14 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_2 (policy_premium)
    # tPostgresqlInput tDBInput_2 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_28 (health_opted)
    # tPostgresqlInput tDBInput_28 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_29 (ci_opted)
    # tPostgresqlInput tDBInput_29 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_3 (policy_master)
    # tPostgresqlInput tDBInput_3 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_30 (pa_opted)
    # tPostgresqlInput tDBInput_30 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_35 (sy_prod)
    # tPostgresqlInput tDBInput_35 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_4 (iib_input_data)
    # tPostgresqlInput tDBInput_4 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_5 (mr_contract)
    # tPostgresqlInput tDBInput_5 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_6 (mr_contract_prev)
    # tPostgresqlInput tDBInput_6 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_7 (mr_contract_nb)
    # tPostgresqlInput tDBInput_7 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_8 (bt_plan)
    # tPostgresqlInput tDBInput_8 is deactivated in Talend
    # --- tPostgresqlInput tDBInput_9 (mr_customer_tbl)
    # tPostgresqlInput tDBInput_9 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_5 (iib_15a)
    # tPostgresqlOutput tDBOutput_5 is deactivated in Talend
    # --- tMap tMap_2
    # tMap tMap_2 is deactivated in Talend
    pass

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (postgre_stg)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_4 -> tJava_11
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_4 -> tDBConnection_2

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (iib_input_data)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_iib_input_data = by_position(read_sql(f"""
WITH bf_txt_dtl AS (
  SELECT
    `DOC_NO`,
    `TXN_TYPE_CODE`,
    `CRT_DATE`
  FROM (
    SELECT
      `DOC_NO`,
      `CRT_DATE`,
      `TXN_TYPE_CODE`,
      ROW_NUMBER() OVER (PARTITION BY `DOC_NO` ORDER BY `CRT_DATE` DESC NULLS FIRST) AS rk
    FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BF_TXN_DTL
    WHERE
      `TXN_NATURE` = 'GP'
    /* and \"DOC_NO\" in ('00218238','00238126') */
    ORDER BY
      1 NULLS LAST
  ) AS hh
  WHERE
    rk = 1
)
SELECT
  TRIM(a.document_no) AS document_no,
  CAST(a.amount AS DECIMAL(20, 2)) AS num_policy_premium,
  CAST(d.codes AS DECIMAL(20, 2)) AS txt_endorsement_type
/* ,a.policy_proposal */
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.iib_input_data AS a
LEFT JOIN bf_txt_dtl AS b
  ON a.document_no = b.`DOC_NO`
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BF_TXN_TYPE_GL AS c
  ON c.`TXN_TYPE_CODE` = b.`TXN_TYPE_CODE`
LEFT JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.endorsement_master AS d
  ON c.`TXN_TYPE` = d.`transaction_type` /* where a.\"creation_date_and_time\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' */
"""), ['document_no', 'num_policy_premium', 'txt_endorsement_type'])
    df_iib_input_data = talend_schema(df_iib_input_data, [('document_no', 'String'), ('num_policy_premium', 'BigDecimal'), ('txt_endorsement_type', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_16 (mr_contract)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_mr_contract = by_position(read_sql(f"""
SELECT
  `BUPA_BRANCH_CODE` AS txt_uw_office_code,
  `CONT_NO` || SUBSTRING(`CONT_YYMM`, 1, 4) || `RENEW_YEAR_NO` AS txt_policy_number,
  CAST(`EFF_DATE` AS STRING) AS policy_start_date,
  CAST(`END_DATE` AS STRING) AS policy_end_date,
  `CONT_NO`,
  `CONT_YYMM`,
  CAST(`RENEW_YEAR_NO` AS INT) - 1 AS renew_year_no,
  CASE WHEN `RENEW_YEAR_NO` = '00' THEN 'Y' ELSE 'N' END AS boo_type_of_premium,
  `AGT_BRK_CHANNEL`,
  CONCAT(
    COALESCE(
      CONCAT(
        DATE_FORMAT(`EFF_DATE`, 'dd-'),
        DATE_FORMAT(`EFF_DATE`, 'MMM'),
        DATE_FORMAT(`EFF_DATE`, '-yyyy')
      ),
      ''
    ),
    ' 235900'
  ) AS date_transaction_id,
  UPPER(`SALES_NAME`) AS sales_name,
  `AGT_BRK_CODE`,
  `EFF_DATE`,
  `END_DATE`,
  `PROD_TYPE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT
"""), ['txt_uw_office_code', 'txt_policy_number', 'policy_start_date', 'policy_end_date', 'cont_no', 'cont_yymm', 'renew_year_no', 'boo_type_of_premium', 'agt_brk_channel', 'date_transaction_id', 'sales_name', 'agt_brk_code', 'eff_date', 'end_date', 'prod_type'])
    df_mr_contract = talend_schema(df_mr_contract, [('txt_uw_office_code', 'String'), ('txt_policy_number', 'String'), ('policy_start_date', 'String'), ('policy_end_date', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('renew_year_no', 'Integer'), ('boo_type_of_premium', 'String'), ('agt_brk_channel', 'String'), ('date_transaction_id', 'String'), ('sales_name', 'String'), ('agt_brk_code', 'String'), ('eff_date', 'Date'), ('end_date', 'Date'), ('prod_type', 'String')])
    # --- tPostgresqlInput tDBInput_17 (mr_contract_prev)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_mr_contract_prev = by_position(read_sql(f"""
SELECT
  `CONT_NO`,
  CAST(`RENEW_YEAR_NO` AS INT),
  `CONT_NO` || SUBSTRING(`CONT_YYMM`, 1, 4) || `RENEW_YEAR_NO` AS txt_previous_policy_number
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT
"""), ['cont_no', 'renew_year_no', 'txt_previous_policy_number'])
    df_mr_contract_prev = talend_schema(df_mr_contract_prev, [('cont_no', 'String'), ('renew_year_no', 'Integer'), ('txt_previous_policy_number', 'String')])
    # --- tPostgresqlInput tDBInput_18 (mr_contract_nb)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_mr_contract_nb = by_position(read_sql(f"""
SELECT
  `CONT_NO`,
  CAST(`EFF_DATE` AS STRING) AS date_commencement
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT
WHERE
  CAST(`RENEW_YEAR_NO` AS INT) = 0
"""), ['cont_no', 'date_commencement'])
    df_mr_contract_nb = talend_schema(df_mr_contract_nb, [('cont_no', 'String'), ('date_commencement', 'String')])
    # --- tPostgresqlInput tDBInput_19 (bt_plan)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_bt_plan = by_position(read_sql(f"""
SELECT
  `PLAN_ID`,
  `PLAN_TYPE`,
  `PROD_TYPE`,
  `PLAN_LIMIT`,
  `PA_LIMIT`,
  `CI_LIMIT`,
  `FLOATER_LIMIT`,
  `DEDUCT_AMOUNT`,
  CASE
    WHEN COALESCE(`FAMILY_FLOATER_IND`, 'N') = 'N'
    THEN 'Individual'
    ELSE 'Floater'
  END AS child_adult_type /* when coalesce(\"CHILD_COVERED\",0)+coalesce(\"ADULT_COVERED\",0) = 1 */
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN
"""), ['plan_id', 'plan_type', 'prod_type', 'plan_limit', 'pa_limit', 'ci_limit', 'floater_limit', 'deduct_amount', 'child_adult_type'])
    df_bt_plan = talend_schema(df_bt_plan, [('plan_id', 'String'), ('plan_type', 'String'), ('prod_type', 'String'), ('plan_limit', 'BigDecimal'), ('pa_limit', 'BigDecimal'), ('ci_limit', 'BigDecimal'), ('floater_limit', 'BigDecimal'), ('deduct_amount', 'BigDecimal'), ('child_adult_type', 'String')])
    # --- tPostgresqlInput tDBInput_20 (policy_premium)
    # schema cur_sales resolved at translation time from context.sourcedbmainschema4
    df_policy_premium = by_position(read_sql(f"""
SELECT
  TRIM(transaction_id) AS document_no,
  transaction_type,
  cont_no,
  policy_no,
  policy_nol,
  CONCAT('145_', COALESCE(LPAD(transaction_id, 15, '0'), '')) AS txn_transaction_id,
  CASE
    WHEN transaction_type IN ('IV', 'IV_UNNAMED')
    THEN 'N'
    WHEN transaction_type IN ('AV', 'AV_UNNAMED', 'CN', 'DN')
    THEN 'Y'
    ELSE ''
  END AS boo_endorsement,
  CASE
    WHEN transaction_type IN ('IV', 'IV_UNNAMED')
    THEN ''
    WHEN transaction_type IN ('AV', 'AV_UNNAMED', 'CN', 'DN')
    THEN '01'
    ELSE ''
  END AS txt_endorsement_number,
  transaction_type AS doc_type,
  CASE
    WHEN cont_no LIKE '3%' OR transaction_type IN ('CN', 'DN', 'FLEXI', 'EMI')
    THEN 0
    ELSE 1
  END AS num_primary_members_insured,
  policy_nol AS noof_members_insured,
  business_model,
  cont_yymm
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_premium
WHERE
  source_application = 'Phoenix'
"""), ['document_no', 'transaction_type', 'cont_no', 'policy_no', 'policy_nol', 'txn_transaction_id', 'boo_endorsement', 'txt_endorsement_number', 'doc_type', 'num_primary_members_insured', 'noof_members_insured', 'business_model', 'cont_yymm'])
    df_policy_premium = talend_schema(df_policy_premium, [('document_no', 'String'), ('transaction_type', 'String'), ('cont_no', 'String'), ('policy_no', 'String'), ('policy_nol', 'BigDecimal'), ('txn_transaction_id', 'String'), ('boo_endorsement', 'String'), ('txt_endorsement_number', 'String'), ('doc_type', 'String'), ('num_primary_members_insured', 'Integer'), ('noof_members_insured', 'Integer'), ('business_model', 'String'), ('cont_yymm', 'String')])
    # --- tPostgresqlInput tDBInput_21 (policy_master)
    # schema cur_sales resolved at translation time from context.sourcedbmainschema4
    df_policy_master = by_position(read_sql(f"""
SELECT
  policy_number,
  channel_name,
  plan_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  is_master_policy = 'N' AND source_application = 'PHOENIX'
"""), ['policy_number', 'channel_name', 'plan_id'])
    df_policy_master = talend_schema(df_policy_master, [('policy_number', 'String'), ('channel_name', 'String'), ('plan_id', 'String')])
    # --- tPostgresqlInput tDBInput_22 (sy_sys_code_txt)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_sy_sys_code_txt = by_position(read_sql(f"""
SELECT
  `EDESC` AS txt_statename_of_policyholder,
  `SYS_CODE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE
WHERE
  TRIM(UPPER(`SYS_TYPE`)) = 'STATE'
"""), ['txt_statename_of_policyholder', 'sys_code'])
    df_sy_sys_code_txt = talend_schema(df_sy_sys_code_txt, [('txt_statename_of_policyholder', 'String'), ('sys_code', 'String')])
    # --- tPostgresqlInput tDBInput_23 (mr_customer_tbl)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_mr_customer_tbl = by_position(read_sql(f"""
SELECT
  `PAN_NO` AS txt_pan_or_tan_of_policyholder,
  `AADHAR_NO` AS txt_adh_number_of_policyholder,
  `CORR_CPIN_CODE` AS txt_pin_code_of_policyholder,
  `CONT_NO`,
  `CORR_CCITY_CODE`,
  `CORR_CPIN_CODE`,
  `CORR_CSTATE_CODE`,
  `CORR_CDIST_CODE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CUSTOMER_TBL
"""), ['txt_pan_or_tan_of_policyholder', 'txt_adh_number_of_policyholder', 'txt_pin_code_of_policyholder', 'cont_no', 'corr_ccity_code', 'corr_cpin_code', 'corr_cstate_code', 'corr_cdist_code'])
    df_mr_customer_tbl = talend_schema(df_mr_customer_tbl, [('txt_pan_or_tan_of_policyholder', 'String'), ('txt_adh_number_of_policyholder', 'String'), ('txt_pin_code_of_policyholder', 'String'), ('cont_no', 'String'), ('corr_ccity_code', 'String'), ('corr_cpin_code', 'String'), ('corr_cstate_code', 'String'), ('corr_cdist_code', 'String')])
    # --- tPostgresqlInput tDBInput_24 (sy_sys_code_agt)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_sy_sys_code_agt = by_position(read_sql(f"""
SELECT
  `EDESC` AS agt_broker_channel,
  `SYS_CODE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE
WHERE
  TRIM(UPPER(`SYS_TYPE`)) = 'CHANNEL'
"""), ['agt_broker_channel', 'sys_code'])
    df_sy_sys_code_agt = talend_schema(df_sy_sys_code_agt, [('agt_broker_channel', 'String'), ('sys_code', 'String')])
    # --- tPostgresqlInput tDBInput_25 (dc_city)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_dc_city = by_position(read_sql(f"""
SELECT
  `EDESC` AS txt_city_of_policyholder,
  `CITY_CODE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.DC_CITY
"""), ['txt_city_of_policyholder', 'city_code'])
    df_dc_city = talend_schema(df_dc_city, [('txt_city_of_policyholder', 'String'), ('city_code', 'String')])
    # --- tPostgresqlInput tDBInput_26 (dc_district)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_dc_district = by_position(read_sql(f"""
SELECT
  `EDESC` AS txt_distname_of_policyholder,
  `DIST_CODE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.DC_DISTRICT
"""), ['txt_distname_of_policyholder', 'dist_code'])
    df_dc_district = talend_schema(df_dc_district, [('txt_distname_of_policyholder', 'String'), ('dist_code', 'String')])
    # --- tPostgresqlInput tDBInput_27 (pincode_master)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    df_pincode_master = by_position(read_sql(f"""
SELECT
  pincode,
  pincode AS not_found_pincode_in_iib_data, /* case when pincode IS NOT NULL THEN pincode ELSE NULL end as */
  txt_district_code AS txt_district_of_policyholder,
  txt_state_union_territory_code AS txt_state_of_policyholder
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.pincode_master
"""), ['pincode', 'not_found_pincode_in_iib_data', 'txt_district_of_policyholder', 'txt_state_of_policyholder'])
    df_pincode_master = talend_schema(df_pincode_master, [('pincode', 'String'), ('not_found_pincode_in_iib_data', 'String'), ('txt_district_of_policyholder', 'String'), ('txt_state_of_policyholder', 'String')])
    # --- tPostgresqlInput tDBInput_31 (health_opted)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_health_opted = by_position(read_sql(f"""
SELECT
  `PLAN_ID`,
  `BENEFIT`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN_BENEFIT AS health_opted
WHERE
  NOT RIGHT(LEFT(`BENEFIT`, 3), 1) IN ('P', 'S')
"""), ['plan_id', 'benefit'])
    df_health_opted = talend_schema(df_health_opted, [('plan_id', 'String'), ('benefit', 'String')])
    # --- tPostgresqlInput tDBInput_32 (pa_opted)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_pa_opted = by_position(read_sql(f"""
SELECT
  `PLAN_ID`,
  `BENEFIT`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN_BENEFIT AS pa_opted
WHERE
  RIGHT(LEFT(`BENEFIT`, 3), 1) = 'P'
"""), ['plan_id', 'benefit'])
    df_pa_opted = talend_schema(df_pa_opted, [('plan_id', 'String'), ('benefit', 'String')])
    # --- tPostgresqlInput tDBInput_33 (ci_opted)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_ci_opted = by_position(read_sql(f"""
SELECT
  `PLAN_ID`,
  `BENEFIT`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BT_PLAN_BENEFIT AS ci_opted
WHERE
  RIGHT(LEFT(`BENEFIT`, 3), 1) = 'S'
"""), ['plan_id', 'benefit'])
    df_ci_opted = talend_schema(df_ci_opted, [('plan_id', 'String'), ('benefit', 'String')])
    # --- tPostgresqlInput tDBInput_38 (sy_prod)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_sy_prod2 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`CONT_YYMM`,
  a.`PROD_TYPE`,
  b.`UIN_NUMBER`
/* ,a.\"EFF_DATE\", */
/* b.\"START_DATE\", */
/* b.\"END_DATE\" */
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT AS a
INNER JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_PROD_VER_UIN_MAPPING AS b
  ON a.`PROD_TYPE` = b.`PROD_TYPE`
  AND b.`START_DATE` <= a.`EFF_DATE`
  AND b.`END_DATE` > a.`EFF_DATE`
"""), ['cont_no', 'cont_yymm', 'prod_type', 'uin_number'])
    df_sy_prod2 = talend_schema(df_sy_prod2, [('cont_no', 'String'), ('cont_yymm', 'String'), ('prod_type', 'String'), ('uin_number', 'String')])
    # --- tMap tMap_1
    _m = df_iib_input_data.alias('iib_input_data')
    _lk = df_policy_premium.alias('policy_premium')
    _lk = dedupe_lookup(_lk, ['document_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("iib_input_data.document_no")).eqNullSafe(F.col("policy_premium.document_no")), 'inner')
    _lk = df_policy_master.alias('policy_master')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_premium.policy_no")).eqNullSafe(F.col("policy_master.policy_number")), 'left')
    _lk = df_mr_contract.alias('mr_contract')
    _lk = dedupe_lookup(_lk, ['cont_no', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_premium.cont_no")).eqNullSafe(F.col("mr_contract.cont_no")) & (F.col("policy_premium.cont_yymm")).eqNullSafe(F.col("mr_contract.cont_yymm")), 'left')
    _lk = df_mr_customer_tbl.alias('mr_customer_tbl')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_contract.cont_no")).eqNullSafe(F.col("mr_customer_tbl.cont_no")), 'left')
    _lk = df_bt_plan.alias('bt_plan')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_master.plan_id")).eqNullSafe(F.col("bt_plan.plan_id")), 'left')
    _lk = df_dc_city.alias('dc_city')
    _lk = dedupe_lookup(_lk, ['city_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_customer_tbl.corr_ccity_code")).eqNullSafe(F.col("dc_city.city_code")), 'left')
    _lk = df_pincode_master.alias('pincode_master')
    _lk = dedupe_lookup(_lk, ['pincode'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_customer_tbl.corr_cpin_code")).eqNullSafe(F.col("pincode_master.pincode")), 'left')
    _lk = df_mr_contract_prev.alias('mr_contract_prev')
    _lk = dedupe_lookup(_lk, ['cont_no', 'renew_year_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_contract.cont_no")).eqNullSafe(F.col("mr_contract_prev.cont_no")) & (F.col("mr_contract.renew_year_no")).eqNullSafe(F.col("mr_contract_prev.renew_year_no")), 'left')
    _lk = df_mr_contract_nb.alias('mr_contract_nb')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_contract.cont_no")).eqNullSafe(F.col("mr_contract_nb.cont_no")), 'left')
    _lk = df_dc_district.alias('dc_district')
    _lk = dedupe_lookup(_lk, ['dist_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_customer_tbl.corr_cdist_code")).eqNullSafe(F.col("dc_district.dist_code")), 'left')
    _lk = df_sy_sys_code_txt.alias('sy_sys_code_txt')
    _lk = dedupe_lookup(_lk, ['sys_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_customer_tbl.corr_cstate_code")).eqNullSafe(F.col("sy_sys_code_txt.sys_code")), 'left')
    _lk = df_sy_sys_code_agt.alias('sy_sys_code_agt')
    _lk = dedupe_lookup(_lk, ['sys_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_contract.agt_brk_channel")).eqNullSafe(F.col("sy_sys_code_agt.sys_code")), 'left')
    _lk = df_health_opted.alias('health_opted')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_master.plan_id")).eqNullSafe(F.col("health_opted.plan_id")), 'left')
    _lk = df_ci_opted.alias('ci_opted')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_master.plan_id")).eqNullSafe(F.col("ci_opted.plan_id")), 'left')
    _lk = df_pa_opted.alias('pa_opted')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("policy_master.plan_id")).eqNullSafe(F.col("pa_opted.plan_id")), 'left')
    _lk = df_sy_prod2.alias('sy_prod2')
    _lk = dedupe_lookup(_lk, ['cont_no', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("mr_contract.cont_no")).eqNullSafe(F.col("sy_prod2.cont_no")) & (F.col("mr_contract.cont_yymm")).eqNullSafe(F.col("sy_prod2.cont_yymm")), 'left')
    _m = _m.withColumn("__var_business_model", F.when(ISNULL(F.col("policy_premium.business_model")), F.lit('')).otherwise(F.col("policy_premium.business_model")))
    _m = _m.withColumn("__var_plan_type", F.when(ISNULL(F.col("bt_plan.child_adult_type")), F.lit('')).otherwise(F.col("bt_plan.child_adult_type")))
    df_copyOfout1_0 = _m.select(
    F.col("policy_premium.document_no").alias('document_no'),
    F.col("policy_premium.txn_transaction_id").alias('txn_transaction_id'),
    F.lit('999').alias('txt_tpa_code'),
    F.lit('145').alias('txt_insurer_code'),
    F.col("mr_contract.txt_uw_office_code").alias('txt_uw_office_code'),
    F.col("mr_contract.txt_policy_number").alias('txt_policy_number'),
    F.col("mr_contract.policy_start_date").alias('policy_start_date'),
    F.col("mr_contract.policy_end_date").alias('policy_end_date'),
    F.when(((~ISNULL(F.col("policy_premium.transaction_type"))) & (F.coalesce(TRIM(F.col("policy_premium.transaction_type")) == F.lit('CN'), F.lit(False)) | F.coalesce(TRIM(F.col("policy_premium.transaction_type")) == F.lit('DN'), F.lit(False)))), F.lit('1')).otherwise(F.when((((~ISNULL(F.col("health_opted.benefit"))) & (~ISNULL(F.col("ci_opted.benefit")))) & ISNULL(F.col("pa_opted.benefit"))), F.lit('1')).otherwise(F.when((((~ISNULL(F.col("health_opted.benefit"))) & ISNULL(F.col("ci_opted.benefit"))) & ISNULL(F.col("pa_opted.benefit"))), F.lit('1')).otherwise(F.when(((ISNULL(F.col("health_opted.benefit")) & ISNULL(F.col("ci_opted.benefit"))) & (~ISNULL(F.col("pa_opted.benefit")))), F.lit('2')).otherwise(F.when((((~ISNULL(F.col("health_opted.benefit"))) & (~ISNULL(F.col("ci_opted.benefit")))) & (~ISNULL(F.col("pa_opted.benefit")))), F.lit('3')).otherwise(F.when((((~ISNULL(F.col("health_opted.benefit"))) & ISNULL(F.col("ci_opted.benefit"))) & (~ISNULL(F.col("pa_opted.benefit")))), F.lit('3')).otherwise(F.when(((ISNULL(F.col("health_opted.benefit")) & (~ISNULL(F.col("ci_opted.benefit")))) & (~ISNULL(F.col("pa_opted.benefit")))), F.lit('3')).otherwise(F.when(((ISNULL(F.col("health_opted.benefit")) & (~ISNULL(F.col("ci_opted.benefit")))) & ISNULL(F.col("pa_opted.benefit"))), F.lit('4')).otherwise(F.lit('99'))))))))).alias('txt_product_type'),
    concat_java(concat_java(F.col("__var_business_model"), F.lit(' ')), F.col("__var_plan_type")).alias('txt_type_of_policy'),
    F.lit('0').alias('num_crprt_floater_sum_insured'),
    F.when(ISNULL(F.col("pa_opted.benefit")), F.lit('N')).otherwise(F.lit('Y')).alias('boo_hosp_is_with_or_without_pa'),
    F.lit('1').alias('txt_type_hos_where_trtmnt_perm'),
    F.col("mr_customer_tbl.txt_pan_or_tan_of_policyholder").alias('txt_pan_or_tan_of_policyholder'),
    F.col("mr_customer_tbl.txt_adh_number_of_policyholder").alias('txt_adh_number_of_policyholder'),
    F.col("pincode_master.pincode").alias('txt_pin_code_of_policyholder'),
    F.col("dc_city.txt_city_of_policyholder").alias('txt_city_of_policyholder'),
    F.col("pincode_master.txt_district_of_policyholder").alias('txt_district_of_policyholder'),
    F.col("pincode_master.txt_state_of_policyholder").alias('txt_state_of_policyholder'),
    F.col("mr_contract.boo_type_of_premium").alias('boo_type_of_premium'),
    F.lit('N').alias('txt_policy_having_coinsurance'),
    F.lit('100').alias('num_your_coinsurance_share'),
    F.col("iib_input_data.num_policy_premium").alias('num_policy_premium'),
    F.col("policy_premium.boo_endorsement").alias('boo_endorsement'),
    F.col("policy_premium.txt_endorsement_number").alias('txt_endorsement_number'),
    F.when((F.coalesce(F.col("policy_premium.transaction_type") == F.lit('CN'), F.lit(False)) | F.coalesce(F.col("policy_premium.transaction_type") == F.lit('DN'), F.lit(False))), F.lit(Decimal(str('11')))).otherwise(F.col("iib_input_data.txt_endorsement_type")).alias('txt_endorsement_type'),
    F.lit(Decimal(str('0'))).alias('num_amount_of_deductible'),
    F.when((((F.coalesce(F.col("policy_premium.transaction_type") == F.lit('AV'), F.lit(False)) | F.coalesce(F.col("policy_premium.transaction_type") == F.lit('AV_UNNAMED'), F.lit(False))) | F.coalesce(F.col("policy_premium.transaction_type") == F.lit('CN'), F.lit(False))) | F.coalesce(F.col("policy_premium.transaction_type") == F.lit('DN'), F.lit(False))), F.col("mr_contract.policy_start_date")).otherwise(F.lit(None)).alias('endorsement_effective_date'),
    F.col("sy_prod2.uin_number").alias('txt_irda_product_id'),
    F.col("mr_contract_prev.txt_previous_policy_number").alias('txt_previous_policy_number'),
    F.col("mr_contract.date_transaction_id").alias('date_transaction_id'),
    F.when(((ISNULL(F.col("mr_contract.agt_brk_code")) & (~ISNULL(F.col("mr_contract.sales_name")))) & F.coalesce(F.col("mr_contract.sales_name") == F.lit('ONLINE SERVICES'), F.lit(False))), F.lit(Decimal(str(11)))).otherwise(F.when(((~ISNULL(F.col("policy_master.channel_name"))) & ((F.coalesce(UPCASE(F.col("policy_master.channel_name")) == F.lit('SBU'), F.lit(False)) | F.coalesce(UPCASE(F.col("policy_master.channel_name")) == F.lit('DST'), F.lit(False))) | F.coalesce(UPCASE(F.col("policy_master.channel_name")) == F.lit('TPD-EMP'), F.lit(False)))), F.lit(Decimal(str(6)))).otherwise(F.when(ISNULL(F.col("mr_contract.agt_brk_code")), F.lit(Decimal(str(6)))).otherwise(F.when(((~ISNULL(F.col("mr_contract.agt_brk_code"))) & F.coalesce(UPCASE(LEFT(F.col("mr_contract.agt_brk_code"), 2)) == F.lit('DR'), F.lit(False))), F.lit(Decimal(str(6)))).otherwise(F.when(((~ISNULL(F.col("mr_contract.agt_brk_code"))) & (F.coalesce(UPCASE(F.col("mr_contract.agt_brk_code")) == F.lit('MBH0112345'), F.lit(False)) | F.coalesce(UPCASE(F.col("mr_contract.agt_brk_code")) == F.lit('MBH0212345'), F.lit(False)))), F.lit(Decimal(str(6)))).otherwise(F.when(((~ISNULL(F.col("mr_contract.agt_brk_code"))) & F.coalesce(UPCASE(LEFT(F.col("mr_contract.agt_brk_code"), 3)) == F.lit('BR0'), F.lit(False))), F.lit(Decimal(str(5)))).otherwise(F.when(((~ISNULL(F.col("mr_contract.agt_brk_code"))) & (F.coalesce(UPCASE(F.col("mr_contract.agt_brk_code")) == F.lit('BNK0070001'), F.lit(False)) | F.coalesce(UPCASE(F.col("mr_contract.agt_brk_code")) == F.lit('BNK0110001'), F.lit(False)))), F.lit(Decimal(str(2)))).otherwise(F.when(((~ISNULL(F.col("mr_contract.agt_brk_code"))) & F.coalesce(UPCASE(LEFT(F.col("mr_contract.agt_brk_code"), 3)) == F.lit('BNK'), F.lit(False))), F.lit(Decimal(str(4)))).otherwise(F.when(((~ISNULL(F.col("mr_contract.agt_brk_code"))) & F.coalesce(UPCASE(LEFT(F.col("mr_contract.agt_brk_code"), 3)) == F.lit('CA0'), F.lit(False))), F.lit(Decimal(str(2)))).otherwise(F.when(((~ISNULL(F.col("mr_contract.agt_brk_code"))) & F.coalesce(UPCASE(LEFT(F.col("mr_contract.agt_brk_code"), 3)) == F.lit('IMF'), F.lit(False))), F.lit(Decimal(str(9)))).otherwise(F.when(((~ISNULL(F.col("mr_contract.agt_brk_code"))) & F.coalesce(UPCASE(LEFT(F.col("mr_contract.agt_brk_code"), 3)) == F.lit('WEB'), F.lit(False))), F.lit(Decimal(str(12)))).otherwise(F.lit(Decimal(str(1)))))))))))))).alias('txt_distribution_channel_code'),
    F.col("mr_contract_nb.date_commencement").alias('date_commencement'),
    F.col("sy_sys_code_txt.txt_statename_of_policyholder").alias('txt_statename_of_policyholder'),
    F.col("dc_district.txt_distname_of_policyholder").alias('txt_distname_of_policyholder'),
    F.when(ISNULL(F.col("pincode_master.not_found_pincode_in_iib_data")), F.col("mr_customer_tbl.corr_cpin_code")).otherwise(F.lit(None)).alias('not_found_pincode_in_iib_data'),
    F.col("policy_premium.doc_type").alias('doc_type'),
    F.col("sy_sys_code_agt.agt_broker_channel").alias('agt_broker_channel'),
    F.col("policy_premium.num_primary_members_insured").alias('num_primary_members_insured'),
    F.col("policy_premium.noof_members_insured").alias('noof_members_insured'),
    F.lit('PHOENIX').alias('source_application'),
    getCurrentDate().alias('upd_datetime_src')
)
    # --- tPostgresqlOutput tDBOutput_11 (iib_15a_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name_pho}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_copyOfout1_0.select(F.col("document_no").alias("document_no"), F.col("txn_transaction_id").alias("txn_transaction_id"), F.col("txt_tpa_code").alias("txt_tpa_code"), F.col("txt_insurer_code").alias("txt_insurer_code"), F.col("txt_uw_office_code").alias("txt_uw_office_code"), F.col("txt_policy_number").alias("txt_policy_number"), F.col("policy_start_date").alias("policy_start_date"), F.col("policy_end_date").alias("policy_end_date"), F.col("txt_product_type").alias("txt_product_type"), F.col("txt_type_of_policy").alias("txt_type_of_policy"), F.col("num_crprt_floater_sum_insured").alias("num_crprt_floater_sum_insured"), F.col("boo_hosp_is_with_or_without_pa").alias("boo_hosp_is_with_or_without_pa"), F.col("txt_type_hos_where_trtmnt_perm").alias("txt_type_hos_where_trtmnt_perm"), F.col("txt_pan_or_tan_of_policyholder").alias("txt_pan_or_tan_of_policyholder"), F.col("txt_adh_number_of_policyholder").alias("txt_adh_number_of_policyholder"), F.col("txt_pin_code_of_policyholder").alias("txt_pin_code_of_policyholder"), F.col("txt_city_of_policyholder").alias("txt_city_of_policyholder"), F.col("txt_district_of_policyholder").alias("txt_district_of_policyholder"), F.col("txt_state_of_policyholder").alias("txt_state_of_policyholder"), F.col("boo_type_of_premium").alias("boo_type_of_premium"), F.col("txt_policy_having_coinsurance").alias("txt_policy_having_coinsurance"), F.col("num_your_coinsurance_share").alias("num_your_coinsurance_share"), F.col("num_policy_premium").alias("num_policy_premium"), F.col("boo_endorsement").alias("boo_endorsement"), F.col("txt_endorsement_number").alias("txt_endorsement_number"), F.col("txt_endorsement_type").alias("txt_endorsement_type"), F.col("num_amount_of_deductible").alias("num_amount_of_deductible"), F.col("endorsement_effective_date").alias("endorsement_effective_date"), F.col("txt_irda_product_id").alias("txt_irda_product_id"), F.col("txt_previous_policy_number").alias("txt_previous_policy_number"), F.col("date_transaction_id").alias("date_transaction_id"), F.col("txt_distribution_channel_code").alias("txt_distribution_channel_code"), F.col("date_commencement").alias("date_commencement"), F.col("txt_statename_of_policyholder").alias("txt_statename_of_policyholder"), F.col("txt_distname_of_policyholder").alias("txt_distname_of_policyholder"), F.col("not_found_pincode_in_iib_data").alias("not_found_pincode_in_iib_data"), F.col("doc_type").alias("doc_type"), F.col("agt_broker_channel").alias("agt_broker_channel"), F.col("num_primary_members_insured").alias("num_primary_members_insured"), F.col("noof_members_insured").alias("noof_members_insured"), F.col("source_application").alias("source_application"), F.col("upd_datetime_src").alias("upd_datetime_src")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    sj_tDBRow_2()  # SUBJOB_OK tDBInput_15 -> tDBRow_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_15()  # COMPONENT_OK tJava_8 -> tDBInput_15
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_11_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_11_NB_LINE_UPDATED')

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_4()  # COMPONENT_OK tJava_11 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_3()  # COMPONENT_OK tSendMail_4 -> tDie_3

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('Due to connection error Job is Failed', 4)

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_1 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tJava_3()  # SUBJOB_OK tJava_12 -> tJava_3

def sj_tDBInput_36():
    """Talend subjob starting at tDBInput_36."""
    globalMap["__current_component"] = 'tDBInput_36'
    # --- tPostgresqlInput tDBInput_36 (iib_15a_tgt_data)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row1 = by_position(read_sql(f"""
SELECT
  document_no,
  txn_transaction_id,
  txt_tpa_code,
  txt_insurer_code,
  txt_uw_office_code,
  txt_policy_number,
  policy_start_date,
  policy_end_date,
  txt_product_type,
  txt_type_of_policy,
  num_crprt_floater_sum_insured,
  boo_hosp_is_with_or_without_pa,
  txt_type_hos_where_trtmnt_perm,
  txt_pan_or_tan_of_policyholder,
  txt_adh_number_of_policyholder,
  txt_pin_code_of_policyholder,
  txt_city_of_policyholder,
  txt_district_of_policyholder,
  txt_state_of_policyholder,
  boo_type_of_premium,
  txt_policy_having_coinsurance,
  num_your_coinsurance_share,
  SUM(num_policy_premium) AS num_policy_premium,
  boo_endorsement,
  txt_endorsement_number,
  txt_endorsement_type,
  num_amount_of_deductible,
  endorsement_effective_date,
  txt_irda_product_id,
  txt_previous_policy_number,
  date_transaction_id,
  txt_distribution_channel_code,
  date_commencement,
  txt_statename_of_policyholder,
  txt_distname_of_policyholder,
  not_found_pincode_in_iib_data,
  doc_type,
  agt_broker_channel,
  SUM(num_primary_members_insured) AS num_primary_members_insured,
  SUM(noof_members_insured) AS noof_members_insured,
  source_application,
  baby_cover_from_date_of_birth_benefit
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name_pho}`
/* iib_15a_phoenix  */
/*   where document_no = '1036276494'  */
GROUP BY
  document_no,
  txn_transaction_id,
  txt_tpa_code,
  txt_insurer_code,
  txt_uw_office_code,
  txt_policy_number,
  policy_start_date,
  policy_end_date,
  txt_product_type,
  txt_type_of_policy,
  num_crprt_floater_sum_insured,
  boo_hosp_is_with_or_without_pa,
  txt_type_hos_where_trtmnt_perm,
  txt_pan_or_tan_of_policyholder,
  txt_adh_number_of_policyholder,
  txt_pin_code_of_policyholder,
  txt_city_of_policyholder,
  txt_district_of_policyholder,
  txt_state_of_policyholder,
  boo_type_of_premium,
  txt_policy_having_coinsurance,
  num_your_coinsurance_share,
  boo_endorsement,
  txt_endorsement_number,
  txt_endorsement_type,
  num_amount_of_deductible,
  txt_distribution_channel_code,
  txt_irda_product_id,
  txt_previous_policy_number,
  date_transaction_id,
  endorsement_effective_date,
  date_commencement,
  txt_statename_of_policyholder,
  txt_distname_of_policyholder,
  not_found_pincode_in_iib_data,
  doc_type,
  agt_broker_channel,
  source_application,
  baby_cover_from_date_of_birth_benefit
"""), ['document_no', 'txn_transaction_id', 'txt_tpa_code', 'txt_insurer_code', 'txt_uw_office_code', 'txt_policy_number', 'policy_start_date', 'policy_end_date', 'txt_product_type', 'txt_type_of_policy', 'num_crprt_floater_sum_insured', 'boo_hosp_is_with_or_without_pa', 'txt_type_hos_where_trtmnt_perm', 'txt_pan_or_tan_of_policyholder', 'txt_adh_number_of_policyholder', 'txt_pin_code_of_policyholder', 'txt_city_of_policyholder', 'txt_district_of_policyholder', 'txt_state_of_policyholder', 'boo_type_of_premium', 'txt_policy_having_coinsurance', 'num_your_coinsurance_share', 'num_policy_premium', 'boo_endorsement', 'txt_endorsement_number', 'txt_endorsement_type', 'num_amount_of_deductible', 'endorsement_effective_date', 'txt_irda_product_id', 'txt_previous_policy_number', 'date_transaction_id', 'txt_distribution_channel_code', 'date_commencement', 'txt_statename_of_policyholder', 'txt_distname_of_policyholder', 'not_found_pincode_in_iib_data', 'doc_type', 'agt_broker_channel', 'num_primary_members_insured', 'noof_members_insured', 'source_application', 'baby_cover_from_date_of_birth_benefit'])
    df_row1 = talend_schema(df_row1, [('document_no', 'String'), ('txn_transaction_id', 'String'), ('txt_tpa_code', 'String'), ('txt_insurer_code', 'String'), ('txt_uw_office_code', 'String'), ('txt_policy_number', 'String'), ('policy_start_date', 'String'), ('policy_end_date', 'String'), ('txt_product_type', 'String'), ('txt_type_of_policy', 'String'), ('num_crprt_floater_sum_insured', 'String'), ('boo_hosp_is_with_or_without_pa', 'String'), ('txt_type_hos_where_trtmnt_perm', 'String'), ('txt_pan_or_tan_of_policyholder', 'String'), ('txt_adh_number_of_policyholder', 'String'), ('txt_pin_code_of_policyholder', 'String'), ('txt_city_of_policyholder', 'String'), ('txt_district_of_policyholder', 'String'), ('txt_state_of_policyholder', 'String'), ('boo_type_of_premium', 'String'), ('txt_policy_having_coinsurance', 'String'), ('num_your_coinsurance_share', 'String'), ('num_policy_premium', 'BigDecimal'), ('boo_endorsement', 'String'), ('txt_endorsement_number', 'String'), ('txt_endorsement_type', 'BigDecimal'), ('num_amount_of_deductible', 'BigDecimal'), ('endorsement_effective_date', 'String'), ('txt_irda_product_id', 'String'), ('txt_previous_policy_number', 'String'), ('date_transaction_id', 'String'), ('txt_distribution_channel_code', 'BigDecimal'), ('date_commencement', 'String'), ('txt_statename_of_policyholder', 'String'), ('txt_distname_of_policyholder', 'String'), ('not_found_pincode_in_iib_data', 'String'), ('doc_type', 'String'), ('agt_broker_channel', 'String'), ('num_primary_members_insured', 'Integer'), ('noof_members_insured', 'Integer'), ('source_application', 'String'), ('baby_cover_from_date_of_birth_benefit', 'String')])
    # --- tPostgresqlInput tDBInput_37 (parameter)
    df_row7 = by_position(read_sql(f"""
SELECT DISTINCT
  parameter,
  name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  lookup = 'TYPE_OF_POLICY'
"""), ['parameter', 'name'])
    df_row7 = talend_schema(df_row7, [('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_40 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.sourcedbmainschema4
    df_policy_member_premium_num_prem = by_position(read_sql(f"""
SELECT
  transaction_id,
  CAST(SUBSTRING(policy_no, 1, 14) AS STRING) AS policy_number,
  CAST(SUM(policy_nol) AS INT) AS nol /* NUM_PRIMARY_MEMBERS_INSURED */
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
WHERE
  relationship_with_proposer IN ('A', 'E')
  AND source_application = 'Phoenix'
  AND business_model <> 'B2C'
GROUP BY
  transaction_id,
  SUBSTRING(policy_no, 1, 14)
"""), ['transaction_id', 'policy_number', 'nol'])
    df_policy_member_premium_num_prem = talend_schema(df_policy_member_premium_num_prem, [('transaction_id', 'String'), ('policy_number', 'String'), ('nol', 'Integer')])
    # --- tPostgresqlInput tDBInput_41 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.sourcedbmainschema4
    df_policy_member_premium_noof = by_position(read_sql(f"""
SELECT
  transaction_id,
  CAST(SUBSTRING(policy_no, 1, 14) AS STRING) AS policy_number,
  CAST(SUM(policy_nol) AS INT) AS nol /* NOOF_MEMBERS_INSURED */
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
/* relationship_with_proposer in ('A','E') and */
WHERE
  source_application = 'Phoenix'
/* and business_model <> 'B2C' */
GROUP BY
  transaction_id,
  SUBSTRING(policy_no, 1, 14)
"""), ['transaction_id', 'policy_number', 'nol'])
    df_policy_member_premium_noof = talend_schema(df_policy_member_premium_noof, [('transaction_id', 'String'), ('policy_number', 'String'), ('nol', 'Integer')])
    # --- tMap tMap_4
    _m = df_row1.alias('row1')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.txt_type_of_policy")).eqNullSafe(F.col("row7.parameter")), 'left')
    _lk = df_policy_member_premium_num_prem.alias('policy_member_premium_num_prem')
    _lk = dedupe_lookup(_lk, ['transaction_id', 'policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.document_no")).eqNullSafe(F.col("policy_member_premium_num_prem.transaction_id")) & (F.col("row1.txt_policy_number")).eqNullSafe(F.col("policy_member_premium_num_prem.policy_number")), 'left')
    _lk = df_policy_member_premium_noof.alias('policy_member_premium_noof')
    _lk = dedupe_lookup(_lk, ['transaction_id', 'policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.document_no")).eqNullSafe(F.col("policy_member_premium_noof.transaction_id")) & (F.col("row1.txt_policy_number")).eqNullSafe(F.col("policy_member_premium_noof.policy_number")), 'left')
    df_out2 = _m.select(
    F.col("row1.document_no").alias('document_no'),
    F.col("row1.txn_transaction_id").alias('txn_transaction_id'),
    F.col("row1.txt_tpa_code").alias('txt_tpa_code'),
    F.col("row1.txt_insurer_code").alias('txt_insurer_code'),
    F.col("row1.txt_uw_office_code").alias('txt_uw_office_code'),
    F.col("row1.txt_policy_number").alias('txt_policy_number'),
    F.col("row1.policy_start_date").alias('policy_start_date'),
    F.col("row1.policy_end_date").alias('policy_end_date'),
    F.col("row1.txt_product_type").alias('txt_product_type'),
    F.when(ISNULL(F.col("row7.name")), F.lit('99')).otherwise(F.col("row7.name")).alias('txt_type_of_policy'),
    F.col("row1.num_crprt_floater_sum_insured").alias('num_crprt_floater_sum_insured'),
    F.col("row1.boo_hosp_is_with_or_without_pa").alias('boo_hosp_is_with_or_without_pa'),
    F.col("row1.txt_type_hos_where_trtmnt_perm").alias('txt_type_hos_where_trtmnt_perm'),
    F.col("row1.txt_pan_or_tan_of_policyholder").alias('txt_pan_or_tan_of_policyholder'),
    F.col("row1.txt_adh_number_of_policyholder").alias('txt_adh_number_of_policyholder'),
    F.col("row1.txt_pin_code_of_policyholder").alias('txt_pin_code_of_policyholder'),
    F.col("row1.txt_city_of_policyholder").alias('txt_city_of_policyholder'),
    F.col("row1.txt_district_of_policyholder").alias('txt_district_of_policyholder'),
    F.col("row1.txt_state_of_policyholder").alias('txt_state_of_policyholder'),
    F.col("row1.boo_type_of_premium").alias('boo_type_of_premium'),
    F.col("row1.txt_policy_having_coinsurance").alias('txt_policy_having_coinsurance'),
    F.col("row1.num_your_coinsurance_share").alias('num_your_coinsurance_share'),
    F.col("row1.num_policy_premium").alias('num_policy_premium'),
    F.col("row1.boo_endorsement").alias('boo_endorsement'),
    F.col("row1.txt_endorsement_number").alias('txt_endorsement_number'),
    F.col("row1.txt_endorsement_type").alias('txt_endorsement_type'),
    F.col("row1.num_amount_of_deductible").alias('num_amount_of_deductible'),
    F.col("row1.endorsement_effective_date").alias('endorsement_effective_date'),
    F.col("row1.txt_irda_product_id").alias('txt_irda_product_id'),
    F.col("row1.txt_previous_policy_number").alias('txt_previous_policy_number'),
    F.col("row1.date_transaction_id").alias('date_transaction_id'),
    F.col("row1.txt_distribution_channel_code").alias('txt_distribution_channel_code'),
    F.col("row1.date_commencement").alias('date_commencement'),
    F.col("row1.txt_statename_of_policyholder").alias('txt_statename_of_policyholder'),
    F.col("row1.txt_distname_of_policyholder").alias('txt_distname_of_policyholder'),
    F.col("row1.not_found_pincode_in_iib_data").alias('not_found_pincode_in_iib_data'),
    F.col("row1.doc_type").alias('doc_type'),
    F.col("row1.agt_broker_channel").alias('agt_broker_channel'),
    F.when(ISNULL(F.col("policy_member_premium_num_prem.nol")), F.lit(int(0))).otherwise(F.col("policy_member_premium_num_prem.nol")).alias('num_primary_members_insured'),
    F.col("policy_member_premium_noof.nol").alias('noof_members_insured'),
    F.col("row1.source_application").alias('source_application'),
    F.col("row1.baby_cover_from_date_of_birth_benefit").alias('baby_cover_from_date_of_birth_benefit'),
    getCurrentDate().alias('upd_datetime_src')
)
    # --- tPostgresqlOutput tDBOutput_4 (iib_15a)
    _t = f"nivabupa_{env}_aml_catalog.nivabupa_aml_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("document_no").alias("document_no"), F.col("txn_transaction_id").alias("txn_transaction_id"), F.col("txt_tpa_code").alias("txt_tpa_code"), F.col("txt_insurer_code").alias("txt_insurer_code"), F.col("txt_uw_office_code").alias("txt_uw_office_code"), F.col("txt_policy_number").alias("txt_policy_number"), F.col("policy_start_date").alias("policy_start_date"), F.col("policy_end_date").alias("policy_end_date"), F.col("txt_product_type").alias("txt_product_type"), F.col("txt_type_of_policy").alias("txt_type_of_policy"), F.col("num_crprt_floater_sum_insured").alias("num_crprt_floater_sum_insured"), F.col("boo_hosp_is_with_or_without_pa").alias("boo_hosp_is_with_or_without_pa"), F.col("txt_type_hos_where_trtmnt_perm").alias("txt_type_hos_where_trtmnt_perm"), F.col("txt_pan_or_tan_of_policyholder").alias("txt_pan_or_tan_of_policyholder"), F.col("txt_adh_number_of_policyholder").alias("txt_adh_number_of_policyholder"), F.col("txt_pin_code_of_policyholder").alias("txt_pin_code_of_policyholder"), F.col("txt_city_of_policyholder").alias("txt_city_of_policyholder"), F.col("txt_district_of_policyholder").alias("txt_district_of_policyholder"), F.col("txt_state_of_policyholder").alias("txt_state_of_policyholder"), F.col("boo_type_of_premium").alias("boo_type_of_premium"), F.col("txt_policy_having_coinsurance").alias("txt_policy_having_coinsurance"), F.col("num_your_coinsurance_share").alias("num_your_coinsurance_share"), F.col("num_policy_premium").alias("num_policy_premium"), F.col("boo_endorsement").alias("boo_endorsement"), F.col("txt_endorsement_number").alias("txt_endorsement_number"), F.col("txt_endorsement_type").alias("txt_endorsement_type"), F.col("num_amount_of_deductible").alias("num_amount_of_deductible"), F.col("endorsement_effective_date").alias("endorsement_effective_date"), F.col("txt_irda_product_id").alias("txt_irda_product_id"), F.col("txt_previous_policy_number").alias("txt_previous_policy_number"), F.col("date_transaction_id").alias("date_transaction_id"), F.col("txt_distribution_channel_code").alias("txt_distribution_channel_code"), F.col("date_commencement").alias("date_commencement"), F.col("txt_statename_of_policyholder").alias("txt_statename_of_policyholder"), F.col("txt_distname_of_policyholder").alias("txt_distname_of_policyholder"), F.col("not_found_pincode_in_iib_data").alias("not_found_pincode_in_iib_data"), F.col("doc_type").alias("doc_type"), F.col("agt_broker_channel").alias("agt_broker_channel"), F.col("num_primary_members_insured").alias("num_primary_members_insured"), F.col("noof_members_insured").alias("noof_members_insured"), F.col("source_application").alias("source_application"), F.col("baby_cover_from_date_of_birth_benefit").alias("baby_cover_from_date_of_birth_benefit"), F.col("upd_datetime_src").alias("upd_datetime_src")), _t, 'INSERT', keys=['document_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1
    # schema log_db resolved at translation time from context.targetdblogschema
    run_sql(f"""
TRUNCATE TABLE   `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name_pho}`
""")

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # schema cur_aml resolved at translation time from context.targetdbmainschema
    # schema cur_aml resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_aml_catalog`.nivabupa_aml_curated.`{context.hist_table_name}` (
  index,
  srno,
  document_no,
  txn_transaction_id,
  txt_tpa_code,
  txt_insurer_code,
  txt_uw_office_code,
  txt_policy_number,
  policy_start_date,
  policy_end_date,
  txt_product_type,
  txt_type_of_policy,
  num_crprt_floater_sum_insured,
  boo_hosp_is_with_or_without_pa,
  txt_type_hos_where_trtmnt_perm,
  txt_pan_or_tan_of_policyholder,
  txt_adh_number_of_policyholder,
  txt_pin_code_of_policyholder,
  txt_city_of_policyholder,
  txt_district_of_policyholder,
  txt_state_of_policyholder,
  boo_type_of_premium,
  txt_policy_having_coinsurance,
  num_your_coinsurance_share,
  num_policy_premium,
  boo_endorsement,
  txt_endorsement_number,
  txt_endorsement_type,
  num_amount_of_deductible,
  txt_distribution_channel_code,
  txt_irda_product_id,
  txt_previous_policy_number,
  date_transaction_id,
  endorsement_effective_date,
  date_commencement,
  txt_statename_of_policyholder,
  txt_distname_of_policyholder,
  not_found_pincode_in_iib_data,
  doc_type,
  agt_broker_channel,
  num_primary_members_insured,
  noof_members_insured,
  source_application,
  replicationdatetime,
  creation_date_and_time,
  upd_datetime_src,
  baby_cover_from_date_of_birth_benefit
)
SELECT
  index,
  srno,
  document_no,
  txn_transaction_id,
  txt_tpa_code,
  txt_insurer_code,
  txt_uw_office_code,
  txt_policy_number,
  policy_start_date,
  policy_end_date,
  txt_product_type,
  txt_type_of_policy,
  num_crprt_floater_sum_insured,
  boo_hosp_is_with_or_without_pa,
  txt_type_hos_where_trtmnt_perm,
  txt_pan_or_tan_of_policyholder,
  txt_adh_number_of_policyholder,
  txt_pin_code_of_policyholder,
  txt_city_of_policyholder,
  txt_district_of_policyholder,
  txt_state_of_policyholder,
  boo_type_of_premium,
  txt_policy_having_coinsurance,
  num_your_coinsurance_share,
  num_policy_premium,
  boo_endorsement,
  txt_endorsement_number,
  txt_endorsement_type,
  num_amount_of_deductible,
  txt_distribution_channel_code,
  txt_irda_product_id,
  txt_previous_policy_number,
  date_transaction_id,
  endorsement_effective_date,
  date_commencement,
  txt_statename_of_policyholder,
  txt_distname_of_policyholder,
  not_found_pincode_in_iib_data,
  doc_type,
  agt_broker_channel,
  num_primary_members_insured,
  noof_members_insured,
  source_application,
  replicationdatetime,
  creation_date_and_time,
  upd_datetime_src,
  baby_cover_from_date_of_birth_benefit
FROM `nivabupa_{env}_aml_catalog`.nivabupa_aml_curated.`{context.target_table_name}`
WHERE
  source_application = 'PHOENIX'
""")
    sj_tDBRow_3()  # COMPONENT_OK tDBRow_2 -> tDBRow_3

def sj_tDBRow_3():
    """Talend subjob starting at tDBRow_3."""
    globalMap["__current_component"] = 'tDBRow_3'
    # --- tPostgresqlRow tDBRow_3
    # schema cur_aml resolved at translation time from context.targetdbmainschema
    run_sql(f"""
DELETE FROM `nivabupa_{env}_aml_catalog`.nivabupa_aml_curated.`{context.target_table_name}`
WHERE
  source_application = 'PHOENIX'
""")
    sj_tDBInput_36()  # COMPONENT_OK tDBRow_3 -> tDBInput_36

def sj_tDBInput_34():
    """Talend subjob starting at tDBInput_34."""
    globalMap["__current_component"] = 'tDBInput_34'
    # --- tPostgresqlInput tDBInput_34 (sy_prod)
    # tPostgresqlInput tDBInput_34 is deactivated in Talend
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
