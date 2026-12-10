# Databricks notebook source
# Translated from Talend job NIVA_BEACON_GL_JE_BATCHES_STAGING 0.2 (NIVA_BEACON_GL_JE_BATCHES_STAGING/process/NIVA_BEACON_GL_JE_BATCHES_STAGING_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NIVA_BEACON_GL_JE_BATCHES_STAGING'
CONTEXT_TYPES = {'last_load_date': 'String',
 'dbclass': 'String',
 'endtime': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'dayscount': 'Integer',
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
 'sourcedbport': 'String',
 'postgre_source_stg_AdditionalParams': 'String',
 'sourcedbusername': 'String',
 'postgretarget_AdditionalParams': 'String',
 'control': 'String',
 'stg_data_load_status': 'String',
 'error_logs': 'String',
 'targettablename': 'String',
 'targetdbmainhistoryschema': 'String',
 'targethistorytablename': 'String'}
CONTEXT_DEFAULTS = {'last_load_date': None,
 'dbclass': None,
 'endtime': None,
 'load_from_date': None,
 'source_system': None,
 'source_table_name': None,
 'sourcedbdatabase': None,
 'sourcedbmainschema': None,
 'table_name': None,
 'target_table_name': None,
 'dayscount': None,
 'dbdatabase': None,
 'dbdriver': None,
 'dbport': None,
 'dbschema': None,
 'dbserver': None,
 'dbservicename': None,
 'dbusername': None,
 'enddateload': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'javaurl': None,
 'saltkey': None,
 'secretkey': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': None,
 'targetdblogschema': 'log_db',
 'targetdbmainschema': None,
 'targetdbport': None,
 'targetdbserver': None,
 'targetdbusername': None,
 'targetjavaurl': None,
 'toemail': None,
 'sourcedbport': None,
 'postgre_source_stg_AdditionalParams': None,
 'sourcedbusername': None,
 'postgretarget_AdditionalParams': None,
 'control': None,
 'stg_data_load_status': None,
 'error_logs': None,
 'targettablename': None,
 'targetdbmainhistoryschema': None,
 'targethistorytablename': None}  # non-secret values from the Talend context file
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
    context.incrementalload = True
    globalMap['tDBOutput_7_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_INSERTED'] = int('0')
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_2 -> tDBInput_1
    sj_tJava_3()  # SUBJOB_OK tJava_2 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_3 -> tJava_5
        sj_tJava_5()
    if context.incrementalload:  # RunIf tJava_3 -> tJava_12
        sj_tJava_12()
    sj_tJava_8()  # SUBJOB_OK tJava_3 -> tJava_8

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4 (message)
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_1()  # COMPONENT_OK tJava_4 -> tSendMail_1

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    df_row4 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.control
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.source_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_7()  # COMPONENT_OK tJavaRow_1 -> tJava_7

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_5 -> tDBInput_3
    sj_tDBInput_5()  # COMPONENT_OK tJava_5 -> tDBInput_5
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_5 -> tSetGlobalVar_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_target)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_6()  # COMPONENT_ERROR tDBConnection_2 -> tJava_6
        raise
    sj_tDBConnection_4()  # COMPONENT_OK tDBConnection_2 -> tDBConnection_4

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6 (message)
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_6 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1 (InsertedRecords)
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('sourcecount', 'int'), ('record_count_inserted', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp'), ('startdate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, None, None, context.starttime,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (stg_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.stg_data_load_status}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("sourcecount").alias("sourcecount"), F.col("record_count_inserted").alias("record_count_inserted"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate"), F.col("startdate").alias("startdate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_9 -> tDBInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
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
    df_message = _m.select(
    F.col("row3.moment").alias('moment'),
    F.col("row3.job").alias('job_name'),
    F.col("row3.message").alias('message'),
    F.col("row3.root_pid").alias('root_pid')
)
    df_stg_data_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.stg_data_load_status}"
    _res = write_delta(df_stg_data_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tJavaRow tJavaRow_2
    row3 = single_row(df_row3)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_message.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = message = _r.asDict()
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

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_12 -> tDBInput_4
    sj_tDBInput_6()  # COMPONENT_OK tJava_12 -> tDBInput_6
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_12 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2 (insertedandupdatedrecords)
    globalMap['recordCount'] = (globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_UPDATED'))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('sourcecount', 'int'), ('record_count_inserted', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.targettablename, 'success', globalMap.get('recordCount'), globalMap.get('recordCount'), globalMap.get('tDBOutput_9_NB_LINE_UPDATED'), context.starttime, TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (stg_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.stg_data_load_status}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("sourcecount").alias("sourcecount"), F.col("record_count_inserted").alias("record_count_inserted"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (stg_tb_fl)
    # @@STUB:S9fc0f7ee3f@@ sql: schema comes from context.targetdbmainschema, which has no value in the context file
    raise NotImplementedError("S9fc0f7ee3f: tPostgresqlInput tDBInput_2, see todo.json")
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '2015-07-23 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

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
    # --- tOracleClose tDBClose_1
    # @@STUB:Nbf052b2576@@ non_delta_source: tOracleClose is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nbf052b2576: tOracleClose tDBClose_1, see todo.json")
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_history)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tOracleInput tDBInput_3
    # @@STUB:Nea5da6191a@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nea5da6191a: tOracleInput tDBInput_3, see todo.json")
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row1.JE_BATCH_ID").alias('JE_BATCH_ID'),
    F.col("row1.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row1.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row1.SET_OF_BOOKS_ID_11I").alias('SET_OF_BOOKS_ID_11I'),
    F.col("row1.NAME").alias('NAME'),
    F.col("row1.STATUS").alias('STATUS'),
    F.col("row1.STATUS_VERIFIED").alias('STATUS_VERIFIED'),
    F.col("row1.ACTUAL_FLAG").alias('ACTUAL_FLAG'),
    F.col("row1.DEFAULT_EFFECTIVE_DATE").alias('DEFAULT_EFFECTIVE_DATE'),
    F.col("row1.AVERAGE_JOURNAL_FLAG").alias('AVERAGE_JOURNAL_FLAG'),
    F.col("row1.BUDGETARY_CONTROL_STATUS").alias('BUDGETARY_CONTROL_STATUS'),
    F.col("row1.APPROVAL_STATUS_CODE").alias('APPROVAL_STATUS_CODE'),
    F.col("row1.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row1.CREATED_BY").alias('CREATED_BY'),
    F.col("row1.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row1.STATUS_RESET_FLAG").alias('STATUS_RESET_FLAG'),
    F.col("row1.DEFAULT_PERIOD_NAME").alias('DEFAULT_PERIOD_NAME'),
    F.col("row1.UNIQUE_DATE").alias('UNIQUE_DATE'),
    F.col("row1.EARLIEST_POSTABLE_DATE").alias('EARLIEST_POSTABLE_DATE'),
    F.col("row1.POSTED_DATE").alias('POSTED_DATE'),
    F.col("row1.DATE_CREATED").alias('DATE_CREATED'),
    F.col("row1.DESCRIPTION").alias('DESCRIPTION'),
    F.col("row1.CONTROL_TOTAL").alias('CONTROL_TOTAL'),
    F.col("row1.RUNNING_TOTAL_DR").alias('RUNNING_TOTAL_DR'),
    F.col("row1.RUNNING_TOTAL_CR").alias('RUNNING_TOTAL_CR'),
    F.col("row1.RUNNING_TOTAL_ACCOUNTED_DR").alias('RUNNING_TOTAL_ACCOUNTED_DR'),
    F.col("row1.RUNNING_TOTAL_ACCOUNTED_CR").alias('RUNNING_TOTAL_ACCOUNTED_CR'),
    F.col("row1.PARENT_JE_BATCH_ID").alias('PARENT_JE_BATCH_ID'),
    F.col("row1.ATTRIBUTE1").alias('ATTRIBUTE1'),
    F.col("row1.ATTRIBUTE2").alias('ATTRIBUTE2'),
    F.col("row1.ATTRIBUTE3").alias('ATTRIBUTE3'),
    F.col("row1.ATTRIBUTE4").alias('ATTRIBUTE4'),
    F.col("row1.ATTRIBUTE5").alias('ATTRIBUTE5'),
    F.col("row1.ATTRIBUTE6").alias('ATTRIBUTE6'),
    F.col("row1.ATTRIBUTE7").alias('ATTRIBUTE7'),
    F.col("row1.ATTRIBUTE8").alias('ATTRIBUTE8'),
    F.col("row1.ATTRIBUTE9").alias('ATTRIBUTE9'),
    F.col("row1.ATTRIBUTE10").alias('ATTRIBUTE10'),
    F.col("row1.CONTEXT").alias('CONTEXT'),
    F.col("row1.UNRESERVATION_PACKET_ID").alias('UNRESERVATION_PACKET_ID'),
    F.col("row1.PACKET_ID").alias('PACKET_ID'),
    F.col("row1.USSGL_TRANSACTION_CODE").alias('USSGL_TRANSACTION_CODE'),
    F.col("row1.CONTEXT2").alias('CONTEXT2'),
    F.col("row1.POSTING_RUN_ID").alias('POSTING_RUN_ID'),
    F.col("row1.REQUEST_ID").alias('REQUEST_ID'),
    F.col("row1.ORG_ID").alias('ORG_ID'),
    F.col("row1.POSTED_BY").alias('POSTED_BY'),
    F.col("row1.CHART_OF_ACCOUNTS_ID").alias('CHART_OF_ACCOUNTS_ID'),
    F.col("row1.PERIOD_SET_NAME").alias('PERIOD_SET_NAME'),
    F.col("row1.ACCOUNTED_PERIOD_TYPE").alias('ACCOUNTED_PERIOD_TYPE'),
    F.col("row1.GROUP_ID").alias('GROUP_ID'),
    F.col("row1.APPROVER_EMPLOYEE_ID").alias('APPROVER_EMPLOYEE_ID'),
    F.col("row1.GLOBAL_ATTRIBUTE_CATEGORY").alias('GLOBAL_ATTRIBUTE_CATEGORY'),
    F.col("row1.GLOBAL_ATTRIBUTE1").alias('GLOBAL_ATTRIBUTE1'),
    F.col("row1.GLOBAL_ATTRIBUTE2").alias('GLOBAL_ATTRIBUTE2'),
    F.col("row1.GLOBAL_ATTRIBUTE3").alias('GLOBAL_ATTRIBUTE3'),
    F.col("row1.GLOBAL_ATTRIBUTE4").alias('GLOBAL_ATTRIBUTE4'),
    F.col("row1.GLOBAL_ATTRIBUTE5").alias('GLOBAL_ATTRIBUTE5'),
    F.col("row1.GLOBAL_ATTRIBUTE6").alias('GLOBAL_ATTRIBUTE6'),
    F.col("row1.GLOBAL_ATTRIBUTE7").alias('GLOBAL_ATTRIBUTE7'),
    F.col("row1.GLOBAL_ATTRIBUTE8").alias('GLOBAL_ATTRIBUTE8'),
    F.col("row1.GLOBAL_ATTRIBUTE9").alias('GLOBAL_ATTRIBUTE9'),
    F.col("row1.GLOBAL_ATTRIBUTE10").alias('GLOBAL_ATTRIBUTE10'),
    F.col("row1.GLOBAL_ATTRIBUTE11").alias('GLOBAL_ATTRIBUTE11'),
    F.col("row1.GLOBAL_ATTRIBUTE12").alias('GLOBAL_ATTRIBUTE12'),
    F.col("row1.GLOBAL_ATTRIBUTE13").alias('GLOBAL_ATTRIBUTE13'),
    F.col("row1.GLOBAL_ATTRIBUTE14").alias('GLOBAL_ATTRIBUTE14'),
    F.col("row1.GLOBAL_ATTRIBUTE15").alias('GLOBAL_ATTRIBUTE15'),
    F.col("row1.GLOBAL_ATTRIBUTE16").alias('GLOBAL_ATTRIBUTE16'),
    F.col("row1.GLOBAL_ATTRIBUTE17").alias('GLOBAL_ATTRIBUTE17'),
    F.col("row1.GLOBAL_ATTRIBUTE18").alias('GLOBAL_ATTRIBUTE18'),
    F.col("row1.GLOBAL_ATTRIBUTE19").alias('GLOBAL_ATTRIBUTE19'),
    F.col("row1.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20')
)
    # --- tPostgresqlOutput tDBOutput_7 (output)
    # @@STUB:Naa64a6ef0d@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("Naa64a6ef0d: tPostgresqlOutput tDBOutput_7, see todo.json")

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tOracleInput tDBInput_4
    # @@STUB:N47125cab4b@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N47125cab4b: tOracleInput tDBInput_4, see todo.json")
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row2.JE_BATCH_ID").alias('JE_BATCH_ID'),
    F.col("row2.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row2.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row2.SET_OF_BOOKS_ID_11I").alias('SET_OF_BOOKS_ID_11I'),
    F.col("row2.NAME").alias('NAME'),
    F.col("row2.STATUS").alias('STATUS'),
    F.col("row2.STATUS_VERIFIED").alias('STATUS_VERIFIED'),
    F.col("row2.ACTUAL_FLAG").alias('ACTUAL_FLAG'),
    F.col("row2.DEFAULT_EFFECTIVE_DATE").alias('DEFAULT_EFFECTIVE_DATE'),
    F.col("row2.AVERAGE_JOURNAL_FLAG").alias('AVERAGE_JOURNAL_FLAG'),
    F.col("row2.BUDGETARY_CONTROL_STATUS").alias('BUDGETARY_CONTROL_STATUS'),
    F.col("row2.APPROVAL_STATUS_CODE").alias('APPROVAL_STATUS_CODE'),
    F.col("row2.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row2.CREATED_BY").alias('CREATED_BY'),
    F.col("row2.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row2.STATUS_RESET_FLAG").alias('STATUS_RESET_FLAG'),
    F.col("row2.DEFAULT_PERIOD_NAME").alias('DEFAULT_PERIOD_NAME'),
    F.col("row2.UNIQUE_DATE").alias('UNIQUE_DATE'),
    F.col("row2.EARLIEST_POSTABLE_DATE").alias('EARLIEST_POSTABLE_DATE'),
    F.col("row2.POSTED_DATE").alias('POSTED_DATE'),
    F.col("row2.DATE_CREATED").alias('DATE_CREATED'),
    F.col("row2.DESCRIPTION").alias('DESCRIPTION'),
    F.col("row2.CONTROL_TOTAL").alias('CONTROL_TOTAL'),
    F.col("row2.RUNNING_TOTAL_DR").alias('RUNNING_TOTAL_DR'),
    F.col("row2.RUNNING_TOTAL_CR").alias('RUNNING_TOTAL_CR'),
    F.col("row2.RUNNING_TOTAL_ACCOUNTED_DR").alias('RUNNING_TOTAL_ACCOUNTED_DR'),
    F.col("row2.RUNNING_TOTAL_ACCOUNTED_CR").alias('RUNNING_TOTAL_ACCOUNTED_CR'),
    F.col("row2.PARENT_JE_BATCH_ID").alias('PARENT_JE_BATCH_ID'),
    F.col("row2.ATTRIBUTE1").alias('ATTRIBUTE1'),
    F.col("row2.ATTRIBUTE2").alias('ATTRIBUTE2'),
    F.col("row2.ATTRIBUTE3").alias('ATTRIBUTE3'),
    F.col("row2.ATTRIBUTE4").alias('ATTRIBUTE4'),
    F.col("row2.ATTRIBUTE5").alias('ATTRIBUTE5'),
    F.col("row2.ATTRIBUTE6").alias('ATTRIBUTE6'),
    F.col("row2.ATTRIBUTE7").alias('ATTRIBUTE7'),
    F.col("row2.ATTRIBUTE8").alias('ATTRIBUTE8'),
    F.col("row2.ATTRIBUTE9").alias('ATTRIBUTE9'),
    F.col("row2.ATTRIBUTE10").alias('ATTRIBUTE10'),
    F.col("row2.CONTEXT").alias('CONTEXT'),
    F.col("row2.UNRESERVATION_PACKET_ID").alias('UNRESERVATION_PACKET_ID'),
    F.col("row2.PACKET_ID").alias('PACKET_ID'),
    F.col("row2.USSGL_TRANSACTION_CODE").alias('USSGL_TRANSACTION_CODE'),
    F.col("row2.CONTEXT2").alias('CONTEXT2'),
    F.col("row2.POSTING_RUN_ID").alias('POSTING_RUN_ID'),
    F.col("row2.REQUEST_ID").alias('REQUEST_ID'),
    F.col("row2.ORG_ID").alias('ORG_ID'),
    F.col("row2.POSTED_BY").alias('POSTED_BY'),
    F.col("row2.CHART_OF_ACCOUNTS_ID").alias('CHART_OF_ACCOUNTS_ID'),
    F.col("row2.PERIOD_SET_NAME").alias('PERIOD_SET_NAME'),
    F.col("row2.ACCOUNTED_PERIOD_TYPE").alias('ACCOUNTED_PERIOD_TYPE'),
    F.col("row2.GROUP_ID").alias('GROUP_ID'),
    F.col("row2.APPROVER_EMPLOYEE_ID").alias('APPROVER_EMPLOYEE_ID'),
    F.col("row2.GLOBAL_ATTRIBUTE_CATEGORY").alias('GLOBAL_ATTRIBUTE_CATEGORY'),
    F.col("row2.GLOBAL_ATTRIBUTE1").alias('GLOBAL_ATTRIBUTE1'),
    F.col("row2.GLOBAL_ATTRIBUTE2").alias('GLOBAL_ATTRIBUTE2'),
    F.col("row2.GLOBAL_ATTRIBUTE3").alias('GLOBAL_ATTRIBUTE3'),
    F.col("row2.GLOBAL_ATTRIBUTE4").alias('GLOBAL_ATTRIBUTE4'),
    F.col("row2.GLOBAL_ATTRIBUTE5").alias('GLOBAL_ATTRIBUTE5'),
    F.col("row2.GLOBAL_ATTRIBUTE6").alias('GLOBAL_ATTRIBUTE6'),
    F.col("row2.GLOBAL_ATTRIBUTE7").alias('GLOBAL_ATTRIBUTE7'),
    F.col("row2.GLOBAL_ATTRIBUTE8").alias('GLOBAL_ATTRIBUTE8'),
    F.col("row2.GLOBAL_ATTRIBUTE9").alias('GLOBAL_ATTRIBUTE9'),
    F.col("row2.GLOBAL_ATTRIBUTE10").alias('GLOBAL_ATTRIBUTE10'),
    F.col("row2.GLOBAL_ATTRIBUTE11").alias('GLOBAL_ATTRIBUTE11'),
    F.col("row2.GLOBAL_ATTRIBUTE12").alias('GLOBAL_ATTRIBUTE12'),
    F.col("row2.GLOBAL_ATTRIBUTE13").alias('GLOBAL_ATTRIBUTE13'),
    F.col("row2.GLOBAL_ATTRIBUTE14").alias('GLOBAL_ATTRIBUTE14'),
    F.col("row2.GLOBAL_ATTRIBUTE15").alias('GLOBAL_ATTRIBUTE15'),
    F.col("row2.GLOBAL_ATTRIBUTE16").alias('GLOBAL_ATTRIBUTE16'),
    F.col("row2.GLOBAL_ATTRIBUTE17").alias('GLOBAL_ATTRIBUTE17'),
    F.col("row2.GLOBAL_ATTRIBUTE18").alias('GLOBAL_ATTRIBUTE18'),
    F.col("row2.GLOBAL_ATTRIBUTE19").alias('GLOBAL_ATTRIBUTE19'),
    F.col("row2.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20')
)
    # --- tPostgresqlOutput tDBOutput_8 (output)
    # @@STUB:Nd295a5d8c5@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("Nd295a5d8c5: tPostgresqlOutput tDBOutput_8, see todo.json")

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tOracleConnection tDBConnection_1
        # @@STUB:Nc1a812ffda@@ non_delta_source: tOracleConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("Nc1a812ffda: tOracleConnection tDBConnection_1, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tOracleInput tDBInput_5
    # @@STUB:N9c49d54317@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N9c49d54317: tOracleInput tDBInput_5, see todo.json")
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_out3 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.lit(jobName).alias('job_name'),
    F.col("row8.JE_BATCH_ID").alias('JE_BATCH_ID'),
    F.col("row8.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row8.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row8.SET_OF_BOOKS_ID_11I").alias('SET_OF_BOOKS_ID_11I'),
    F.col("row8.NAME").alias('NAME'),
    F.col("row8.STATUS").alias('STATUS'),
    F.col("row8.STATUS_VERIFIED").alias('STATUS_VERIFIED'),
    F.col("row8.ACTUAL_FLAG").alias('ACTUAL_FLAG'),
    F.col("row8.DEFAULT_EFFECTIVE_DATE").alias('DEFAULT_EFFECTIVE_DATE'),
    F.col("row8.AVERAGE_JOURNAL_FLAG").alias('AVERAGE_JOURNAL_FLAG'),
    F.col("row8.BUDGETARY_CONTROL_STATUS").alias('BUDGETARY_CONTROL_STATUS'),
    F.col("row8.APPROVAL_STATUS_CODE").alias('APPROVAL_STATUS_CODE'),
    F.col("row8.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row8.CREATED_BY").alias('CREATED_BY'),
    F.col("row8.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row8.STATUS_RESET_FLAG").alias('STATUS_RESET_FLAG'),
    F.col("row8.DEFAULT_PERIOD_NAME").alias('DEFAULT_PERIOD_NAME'),
    F.col("row8.UNIQUE_DATE").alias('UNIQUE_DATE'),
    F.col("row8.EARLIEST_POSTABLE_DATE").alias('EARLIEST_POSTABLE_DATE'),
    F.col("row8.POSTED_DATE").alias('POSTED_DATE'),
    F.col("row8.DATE_CREATED").alias('DATE_CREATED'),
    F.col("row8.DESCRIPTION").alias('DESCRIPTION'),
    F.col("row8.CONTROL_TOTAL").alias('CONTROL_TOTAL'),
    F.col("row8.RUNNING_TOTAL_DR").alias('RUNNING_TOTAL_DR'),
    F.col("row8.RUNNING_TOTAL_CR").alias('RUNNING_TOTAL_CR'),
    F.col("row8.RUNNING_TOTAL_ACCOUNTED_DR").alias('RUNNING_TOTAL_ACCOUNTED_DR'),
    F.col("row8.RUNNING_TOTAL_ACCOUNTED_CR").alias('RUNNING_TOTAL_ACCOUNTED_CR'),
    F.col("row8.PARENT_JE_BATCH_ID").alias('PARENT_JE_BATCH_ID'),
    F.col("row8.ATTRIBUTE1").alias('ATTRIBUTE1'),
    F.col("row8.ATTRIBUTE2").alias('ATTRIBUTE2'),
    F.col("row8.ATTRIBUTE3").alias('ATTRIBUTE3'),
    F.col("row8.ATTRIBUTE4").alias('ATTRIBUTE4'),
    F.col("row8.ATTRIBUTE5").alias('ATTRIBUTE5'),
    F.col("row8.ATTRIBUTE6").alias('ATTRIBUTE6'),
    F.col("row8.ATTRIBUTE7").alias('ATTRIBUTE7'),
    F.col("row8.ATTRIBUTE8").alias('ATTRIBUTE8'),
    F.col("row8.ATTRIBUTE9").alias('ATTRIBUTE9'),
    F.col("row8.ATTRIBUTE10").alias('ATTRIBUTE10'),
    F.col("row8.CONTEXT").alias('CONTEXT'),
    F.col("row8.UNRESERVATION_PACKET_ID").alias('UNRESERVATION_PACKET_ID'),
    F.col("row8.PACKET_ID").alias('PACKET_ID'),
    F.col("row8.USSGL_TRANSACTION_CODE").alias('USSGL_TRANSACTION_CODE'),
    F.col("row8.CONTEXT2").alias('CONTEXT2'),
    F.col("row8.POSTING_RUN_ID").alias('POSTING_RUN_ID'),
    F.col("row8.REQUEST_ID").alias('REQUEST_ID'),
    F.col("row8.ORG_ID").alias('ORG_ID'),
    F.col("row8.POSTED_BY").alias('POSTED_BY'),
    F.col("row8.CHART_OF_ACCOUNTS_ID").alias('CHART_OF_ACCOUNTS_ID'),
    F.col("row8.PERIOD_SET_NAME").alias('PERIOD_SET_NAME'),
    F.col("row8.ACCOUNTED_PERIOD_TYPE").alias('ACCOUNTED_PERIOD_TYPE'),
    F.col("row8.GROUP_ID").alias('GROUP_ID'),
    F.col("row8.APPROVER_EMPLOYEE_ID").alias('APPROVER_EMPLOYEE_ID'),
    F.col("row8.GLOBAL_ATTRIBUTE_CATEGORY").alias('GLOBAL_ATTRIBUTE_CATEGORY'),
    F.col("row8.GLOBAL_ATTRIBUTE1").alias('GLOBAL_ATTRIBUTE1'),
    F.col("row8.GLOBAL_ATTRIBUTE2").alias('GLOBAL_ATTRIBUTE2'),
    F.col("row8.GLOBAL_ATTRIBUTE3").alias('GLOBAL_ATTRIBUTE3'),
    F.col("row8.GLOBAL_ATTRIBUTE4").alias('GLOBAL_ATTRIBUTE4'),
    F.col("row8.GLOBAL_ATTRIBUTE5").alias('GLOBAL_ATTRIBUTE5'),
    F.col("row8.GLOBAL_ATTRIBUTE6").alias('GLOBAL_ATTRIBUTE6'),
    F.col("row8.GLOBAL_ATTRIBUTE7").alias('GLOBAL_ATTRIBUTE7'),
    F.col("row8.GLOBAL_ATTRIBUTE8").alias('GLOBAL_ATTRIBUTE8'),
    F.col("row8.GLOBAL_ATTRIBUTE9").alias('GLOBAL_ATTRIBUTE9'),
    F.col("row8.GLOBAL_ATTRIBUTE10").alias('GLOBAL_ATTRIBUTE10'),
    F.col("row8.GLOBAL_ATTRIBUTE11").alias('GLOBAL_ATTRIBUTE11'),
    F.col("row8.GLOBAL_ATTRIBUTE12").alias('GLOBAL_ATTRIBUTE12'),
    F.col("row8.GLOBAL_ATTRIBUTE13").alias('GLOBAL_ATTRIBUTE13'),
    F.col("row8.GLOBAL_ATTRIBUTE14").alias('GLOBAL_ATTRIBUTE14'),
    F.col("row8.GLOBAL_ATTRIBUTE15").alias('GLOBAL_ATTRIBUTE15'),
    F.col("row8.GLOBAL_ATTRIBUTE16").alias('GLOBAL_ATTRIBUTE16'),
    F.col("row8.GLOBAL_ATTRIBUTE17").alias('GLOBAL_ATTRIBUTE17'),
    F.col("row8.GLOBAL_ATTRIBUTE18").alias('GLOBAL_ATTRIBUTE18'),
    F.col("row8.GLOBAL_ATTRIBUTE19").alias('GLOBAL_ATTRIBUTE19'),
    F.col("row8.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20')
)
    # --- tPostgresqlOutput tDBOutput_9 (output)
    # @@STUB:Ncfa9b0259b@@ target_table: target schema context.targetdbmainhistoryschema has no translation-time value
    raise NotImplementedError("Ncfa9b0259b: tPostgresqlOutput tDBOutput_9, see todo.json")

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tOracleInput tDBInput_6
    # @@STUB:N0f94194657@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N0f94194657: tOracleInput tDBInput_6, see todo.json")
    # --- tMap tMap_5
    _m = df_row11.alias('row11')
    df_out4 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.lit(jobName).alias('job_name'),
    F.col("row11.JE_BATCH_ID").alias('JE_BATCH_ID'),
    F.col("row11.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row11.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row11.SET_OF_BOOKS_ID_11I").alias('SET_OF_BOOKS_ID_11I'),
    F.col("row11.NAME").alias('NAME'),
    F.col("row11.STATUS").alias('STATUS'),
    F.col("row11.STATUS_VERIFIED").alias('STATUS_VERIFIED'),
    F.col("row11.ACTUAL_FLAG").alias('ACTUAL_FLAG'),
    F.col("row11.DEFAULT_EFFECTIVE_DATE").alias('DEFAULT_EFFECTIVE_DATE'),
    F.col("row11.AVERAGE_JOURNAL_FLAG").alias('AVERAGE_JOURNAL_FLAG'),
    F.col("row11.BUDGETARY_CONTROL_STATUS").alias('BUDGETARY_CONTROL_STATUS'),
    F.col("row11.APPROVAL_STATUS_CODE").alias('APPROVAL_STATUS_CODE'),
    F.col("row11.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row11.CREATED_BY").alias('CREATED_BY'),
    F.col("row11.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row11.STATUS_RESET_FLAG").alias('STATUS_RESET_FLAG'),
    F.col("row11.DEFAULT_PERIOD_NAME").alias('DEFAULT_PERIOD_NAME'),
    F.col("row11.UNIQUE_DATE").alias('UNIQUE_DATE'),
    F.col("row11.EARLIEST_POSTABLE_DATE").alias('EARLIEST_POSTABLE_DATE'),
    F.col("row11.POSTED_DATE").alias('POSTED_DATE'),
    F.col("row11.DATE_CREATED").alias('DATE_CREATED'),
    F.col("row11.DESCRIPTION").alias('DESCRIPTION'),
    F.col("row11.CONTROL_TOTAL").alias('CONTROL_TOTAL'),
    F.col("row11.RUNNING_TOTAL_DR").alias('RUNNING_TOTAL_DR'),
    F.col("row11.RUNNING_TOTAL_CR").alias('RUNNING_TOTAL_CR'),
    F.col("row11.RUNNING_TOTAL_ACCOUNTED_DR").alias('RUNNING_TOTAL_ACCOUNTED_DR'),
    F.col("row11.RUNNING_TOTAL_ACCOUNTED_CR").alias('RUNNING_TOTAL_ACCOUNTED_CR'),
    F.col("row11.PARENT_JE_BATCH_ID").alias('PARENT_JE_BATCH_ID'),
    F.col("row11.ATTRIBUTE1").alias('ATTRIBUTE1'),
    F.col("row11.ATTRIBUTE2").alias('ATTRIBUTE2'),
    F.col("row11.ATTRIBUTE3").alias('ATTRIBUTE3'),
    F.col("row11.ATTRIBUTE4").alias('ATTRIBUTE4'),
    F.col("row11.ATTRIBUTE5").alias('ATTRIBUTE5'),
    F.col("row11.ATTRIBUTE6").alias('ATTRIBUTE6'),
    F.col("row11.ATTRIBUTE7").alias('ATTRIBUTE7'),
    F.col("row11.ATTRIBUTE8").alias('ATTRIBUTE8'),
    F.col("row11.ATTRIBUTE9").alias('ATTRIBUTE9'),
    F.col("row11.ATTRIBUTE10").alias('ATTRIBUTE10'),
    F.col("row11.CONTEXT").alias('CONTEXT'),
    F.col("row11.UNRESERVATION_PACKET_ID").alias('UNRESERVATION_PACKET_ID'),
    F.col("row11.PACKET_ID").alias('PACKET_ID'),
    F.col("row11.USSGL_TRANSACTION_CODE").alias('USSGL_TRANSACTION_CODE'),
    F.col("row11.CONTEXT2").alias('CONTEXT2'),
    F.col("row11.POSTING_RUN_ID").alias('POSTING_RUN_ID'),
    F.col("row11.REQUEST_ID").alias('REQUEST_ID'),
    F.col("row11.ORG_ID").alias('ORG_ID'),
    F.col("row11.POSTED_BY").alias('POSTED_BY'),
    F.col("row11.CHART_OF_ACCOUNTS_ID").alias('CHART_OF_ACCOUNTS_ID'),
    F.col("row11.PERIOD_SET_NAME").alias('PERIOD_SET_NAME'),
    F.col("row11.ACCOUNTED_PERIOD_TYPE").alias('ACCOUNTED_PERIOD_TYPE'),
    F.col("row11.GROUP_ID").alias('GROUP_ID'),
    F.col("row11.APPROVER_EMPLOYEE_ID").alias('APPROVER_EMPLOYEE_ID'),
    F.col("row11.GLOBAL_ATTRIBUTE_CATEGORY").alias('GLOBAL_ATTRIBUTE_CATEGORY'),
    F.col("row11.GLOBAL_ATTRIBUTE1").alias('GLOBAL_ATTRIBUTE1'),
    F.col("row11.GLOBAL_ATTRIBUTE2").alias('GLOBAL_ATTRIBUTE2'),
    F.col("row11.GLOBAL_ATTRIBUTE3").alias('GLOBAL_ATTRIBUTE3'),
    F.col("row11.GLOBAL_ATTRIBUTE4").alias('GLOBAL_ATTRIBUTE4'),
    F.col("row11.GLOBAL_ATTRIBUTE5").alias('GLOBAL_ATTRIBUTE5'),
    F.col("row11.GLOBAL_ATTRIBUTE6").alias('GLOBAL_ATTRIBUTE6'),
    F.col("row11.GLOBAL_ATTRIBUTE7").alias('GLOBAL_ATTRIBUTE7'),
    F.col("row11.GLOBAL_ATTRIBUTE8").alias('GLOBAL_ATTRIBUTE8'),
    F.col("row11.GLOBAL_ATTRIBUTE9").alias('GLOBAL_ATTRIBUTE9'),
    F.col("row11.GLOBAL_ATTRIBUTE10").alias('GLOBAL_ATTRIBUTE10'),
    F.col("row11.GLOBAL_ATTRIBUTE11").alias('GLOBAL_ATTRIBUTE11'),
    F.col("row11.GLOBAL_ATTRIBUTE12").alias('GLOBAL_ATTRIBUTE12'),
    F.col("row11.GLOBAL_ATTRIBUTE13").alias('GLOBAL_ATTRIBUTE13'),
    F.col("row11.GLOBAL_ATTRIBUTE14").alias('GLOBAL_ATTRIBUTE14'),
    F.col("row11.GLOBAL_ATTRIBUTE15").alias('GLOBAL_ATTRIBUTE15'),
    F.col("row11.GLOBAL_ATTRIBUTE16").alias('GLOBAL_ATTRIBUTE16'),
    F.col("row11.GLOBAL_ATTRIBUTE17").alias('GLOBAL_ATTRIBUTE17'),
    F.col("row11.GLOBAL_ATTRIBUTE18").alias('GLOBAL_ATTRIBUTE18'),
    F.col("row11.GLOBAL_ATTRIBUTE19").alias('GLOBAL_ATTRIBUTE19'),
    F.col("row11.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20')
)
    # --- tPostgresqlOutput tDBOutput_10 (output)
    # @@STUB:N8778492103@@ target_table: target schema context.targetdbmainhistoryschema has no translation-time value
    raise NotImplementedError("N8778492103: tPostgresqlOutput tDBOutput_10, see todo.json")

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (postgre_target2)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_13()  # COMPONENT_ERROR tDBConnection_4 -> tJava_13
        raise
    sj_tDBConnection_3()  # COMPONENT_OK tDBConnection_4 -> tDBConnection_3

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13 (message)
    globalMap['message_src'] = jconcat('Target DB connectivity failed for history_table : ', context.targetdbserver)
    sj_tSendMail_4()  # COMPONENT_OK tJava_13 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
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
