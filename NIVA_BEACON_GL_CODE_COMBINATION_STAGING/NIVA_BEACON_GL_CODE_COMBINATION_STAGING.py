# Databricks notebook source
# Translated from Talend job NIVA_BEACON_GL_CODE_COMBINATION_STAGING 0.3 (NIVA_BEACON_GL_CODE_COMBINATION_STAGING/process/NIVA_BEACON_GL_CODE_COMBINATION_STAGING_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NIVA_BEACON_GL_CODE_COMBINATION_STAGING'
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
 'targethistorytablename': 'String',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'last_load_date': None,
 'dbclass': 'oracle.jdbc.OracleDriver',
 'endtime': None,
 'load_from_date': None,
 'source_system': None,
 'source_table_name': 'GL_CODE_COMBINATIONS',
 'sourcedbdatabase': None,
 'sourcedbmainschema': 'GL',
 'table_name': None,
 'target_table_name': None,
 'dayscount': None,
 'dbdatabase': 'PROD',
 'dbdriver': 'ojdbc8-19.19.0.0.jar',
 'dbport': '1522',
 'dbschema': None,
 'dbserver': '10.40.3.192',
 'dbservicename': 'PROD',
 'dbusername': '@@REDACTED@@',
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'javaurl': 'jdbc:oracle:thin:@(description=(address=(protocol=tcp)(host=10.40.3.192)(port=1522))(connect_data=(service_name=PROD)))',
 'saltkey': None,
 'secretkey': 'SEcretDwh',
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'beacon',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.185',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'toemail': 'Shikha.Jain@nivabupa.com '
            ';consultant.surajvishwakarma@nivabupa.com;ashish.jain2@nivabupa.com;',
 'sourcedbport': None,
 'postgre_source_stg_AdditionalParams': None,
 'sourcedbusername': None,
 'postgretarget_AdditionalParams': None,
 'control': 'control',
 'stg_data_load_status': 'stg_data_load_status',
 'error_logs': 'error_logs',
 'targettablename': 'GL_CODE_COMBINATIONS',
 'targetdbmainhistoryschema': 'history_beacon',
 'targethistorytablename': 'GL_CODE_COMBINATIONS_history',
 'config_file_path': '"/home/nivanewbi/context_glcodecombination.csv"'}  # non-secret values from the Talend context file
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
  MAX(CAST(last_load_date AS DATE)) AS last_load_date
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
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd', input_row['last_load_date'])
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
    # COMPONENT_OK -> tDBInput_5 is deactivated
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
    # COMPONENT_OK -> tDBInput_6 is deactivated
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
    # schema beacon resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`LAST_UPDATE_DATE`) AS last_load_date
FROM `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.`{context.targettablename}`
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
    # @@STUB:Nebdaef482c@@ non_delta_source: tOracleClose is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nebdaef482c: tOracleClose tDBClose_1, see todo.json")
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
    # @@STUB:Nbd89ed7179@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nbd89ed7179: tOracleInput tDBInput_3, see todo.json")
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row1.CODE_COMBINATION_ID").alias('CODE_COMBINATION_ID'),
    F.col("row1.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row1.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row1.CHART_OF_ACCOUNTS_ID").alias('CHART_OF_ACCOUNTS_ID'),
    F.col("row1.DETAIL_POSTING_ALLOWED_FLAG").alias('DETAIL_POSTING_ALLOWED_FLAG'),
    F.col("row1.DETAIL_BUDGETING_ALLOWED_FLAG").alias('DETAIL_BUDGETING_ALLOWED_FLAG'),
    F.col("row1.ACCOUNT_TYPE").alias('ACCOUNT_TYPE'),
    F.col("row1.ENABLED_FLAG").alias('ENABLED_FLAG'),
    F.col("row1.SUMMARY_FLAG").alias('SUMMARY_FLAG'),
    F.col("row1.SEGMENT1").alias('SEGMENT1'),
    F.col("row1.SEGMENT2").alias('SEGMENT2'),
    F.col("row1.SEGMENT3").alias('SEGMENT3'),
    F.col("row1.SEGMENT4").alias('SEGMENT4'),
    F.col("row1.SEGMENT5").alias('SEGMENT5'),
    F.col("row1.SEGMENT6").alias('SEGMENT6'),
    F.col("row1.SEGMENT7").alias('SEGMENT7'),
    F.col("row1.SEGMENT8").alias('SEGMENT8'),
    F.col("row1.SEGMENT9").alias('SEGMENT9'),
    F.col("row1.SEGMENT10").alias('SEGMENT10'),
    F.col("row1.SEGMENT11").alias('SEGMENT11'),
    F.col("row1.SEGMENT12").alias('SEGMENT12'),
    F.col("row1.SEGMENT13").alias('SEGMENT13'),
    F.col("row1.SEGMENT14").alias('SEGMENT14'),
    F.col("row1.SEGMENT15").alias('SEGMENT15'),
    F.col("row1.SEGMENT16").alias('SEGMENT16'),
    F.col("row1.SEGMENT17").alias('SEGMENT17'),
    F.col("row1.SEGMENT18").alias('SEGMENT18'),
    F.col("row1.SEGMENT19").alias('SEGMENT19'),
    F.col("row1.SEGMENT20").alias('SEGMENT20'),
    F.col("row1.SEGMENT21").alias('SEGMENT21'),
    F.col("row1.SEGMENT22").alias('SEGMENT22'),
    F.col("row1.SEGMENT23").alias('SEGMENT23'),
    F.col("row1.SEGMENT24").alias('SEGMENT24'),
    F.col("row1.SEGMENT25").alias('SEGMENT25'),
    F.col("row1.SEGMENT26").alias('SEGMENT26'),
    F.col("row1.SEGMENT27").alias('SEGMENT27'),
    F.col("row1.SEGMENT28").alias('SEGMENT28'),
    F.col("row1.SEGMENT29").alias('SEGMENT29'),
    F.col("row1.SEGMENT30").alias('SEGMENT30'),
    F.col("row1.DESCRIPTION").alias('DESCRIPTION'),
    F.col("row1.TEMPLATE_ID").alias('TEMPLATE_ID'),
    F.col("row1.ALLOCATION_CREATE_FLAG").alias('ALLOCATION_CREATE_FLAG'),
    F.col("row1.START_DATE_ACTIVE").alias('START_DATE_ACTIVE'),
    F.col("row1.END_DATE_ACTIVE").alias('END_DATE_ACTIVE'),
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
    F.col("row1.SEGMENT_ATTRIBUTE1").alias('SEGMENT_ATTRIBUTE1'),
    F.col("row1.SEGMENT_ATTRIBUTE2").alias('SEGMENT_ATTRIBUTE2'),
    F.col("row1.SEGMENT_ATTRIBUTE3").alias('SEGMENT_ATTRIBUTE3'),
    F.col("row1.SEGMENT_ATTRIBUTE4").alias('SEGMENT_ATTRIBUTE4'),
    F.col("row1.SEGMENT_ATTRIBUTE5").alias('SEGMENT_ATTRIBUTE5'),
    F.col("row1.SEGMENT_ATTRIBUTE6").alias('SEGMENT_ATTRIBUTE6'),
    F.col("row1.SEGMENT_ATTRIBUTE7").alias('SEGMENT_ATTRIBUTE7'),
    F.col("row1.SEGMENT_ATTRIBUTE8").alias('SEGMENT_ATTRIBUTE8'),
    F.col("row1.SEGMENT_ATTRIBUTE9").alias('SEGMENT_ATTRIBUTE9'),
    F.col("row1.SEGMENT_ATTRIBUTE10").alias('SEGMENT_ATTRIBUTE10'),
    F.col("row1.SEGMENT_ATTRIBUTE11").alias('SEGMENT_ATTRIBUTE11'),
    F.col("row1.SEGMENT_ATTRIBUTE12").alias('SEGMENT_ATTRIBUTE12'),
    F.col("row1.SEGMENT_ATTRIBUTE13").alias('SEGMENT_ATTRIBUTE13'),
    F.col("row1.SEGMENT_ATTRIBUTE14").alias('SEGMENT_ATTRIBUTE14'),
    F.col("row1.SEGMENT_ATTRIBUTE15").alias('SEGMENT_ATTRIBUTE15'),
    F.col("row1.SEGMENT_ATTRIBUTE16").alias('SEGMENT_ATTRIBUTE16'),
    F.col("row1.SEGMENT_ATTRIBUTE17").alias('SEGMENT_ATTRIBUTE17'),
    F.col("row1.SEGMENT_ATTRIBUTE18").alias('SEGMENT_ATTRIBUTE18'),
    F.col("row1.SEGMENT_ATTRIBUTE19").alias('SEGMENT_ATTRIBUTE19'),
    F.col("row1.SEGMENT_ATTRIBUTE20").alias('SEGMENT_ATTRIBUTE20'),
    F.col("row1.SEGMENT_ATTRIBUTE21").alias('SEGMENT_ATTRIBUTE21'),
    F.col("row1.SEGMENT_ATTRIBUTE22").alias('SEGMENT_ATTRIBUTE22'),
    F.col("row1.SEGMENT_ATTRIBUTE23").alias('SEGMENT_ATTRIBUTE23'),
    F.col("row1.SEGMENT_ATTRIBUTE24").alias('SEGMENT_ATTRIBUTE24'),
    F.col("row1.SEGMENT_ATTRIBUTE25").alias('SEGMENT_ATTRIBUTE25'),
    F.col("row1.SEGMENT_ATTRIBUTE26").alias('SEGMENT_ATTRIBUTE26'),
    F.col("row1.SEGMENT_ATTRIBUTE27").alias('SEGMENT_ATTRIBUTE27'),
    F.col("row1.SEGMENT_ATTRIBUTE28").alias('SEGMENT_ATTRIBUTE28'),
    F.col("row1.SEGMENT_ATTRIBUTE29").alias('SEGMENT_ATTRIBUTE29'),
    F.col("row1.SEGMENT_ATTRIBUTE30").alias('SEGMENT_ATTRIBUTE30'),
    F.col("row1.SEGMENT_ATTRIBUTE31").alias('SEGMENT_ATTRIBUTE31'),
    F.col("row1.SEGMENT_ATTRIBUTE32").alias('SEGMENT_ATTRIBUTE32'),
    F.col("row1.SEGMENT_ATTRIBUTE33").alias('SEGMENT_ATTRIBUTE33'),
    F.col("row1.SEGMENT_ATTRIBUTE34").alias('SEGMENT_ATTRIBUTE34'),
    F.col("row1.SEGMENT_ATTRIBUTE35").alias('SEGMENT_ATTRIBUTE35'),
    F.col("row1.SEGMENT_ATTRIBUTE36").alias('SEGMENT_ATTRIBUTE36'),
    F.col("row1.SEGMENT_ATTRIBUTE37").alias('SEGMENT_ATTRIBUTE37'),
    F.col("row1.SEGMENT_ATTRIBUTE38").alias('SEGMENT_ATTRIBUTE38'),
    F.col("row1.SEGMENT_ATTRIBUTE39").alias('SEGMENT_ATTRIBUTE39'),
    F.col("row1.SEGMENT_ATTRIBUTE40").alias('SEGMENT_ATTRIBUTE40'),
    F.col("row1.SEGMENT_ATTRIBUTE41").alias('SEGMENT_ATTRIBUTE41'),
    F.col("row1.SEGMENT_ATTRIBUTE42").alias('SEGMENT_ATTRIBUTE42'),
    F.col("row1.REFERENCE1").alias('REFERENCE1'),
    F.col("row1.REFERENCE2").alias('REFERENCE2'),
    F.col("row1.REFERENCE3").alias('REFERENCE3'),
    F.col("row1.REFERENCE4").alias('REFERENCE4'),
    F.col("row1.REFERENCE5").alias('REFERENCE5'),
    F.col("row1.JGZZ_RECON_FLAG").alias('JGZZ_RECON_FLAG'),
    F.col("row1.JGZZ_RECON_CONTEXT").alias('JGZZ_RECON_CONTEXT'),
    F.col("row1.PRESERVE_FLAG").alias('PRESERVE_FLAG'),
    F.col("row1.REFRESH_FLAG").alias('REFRESH_FLAG'),
    F.col("row1.IGI_BALANCED_BUDGET_FLAG").alias('IGI_BALANCED_BUDGET_FLAG'),
    F.col("row1.COMPANY_COST_CENTER_ORG_ID").alias('COMPANY_COST_CENTER_ORG_ID'),
    F.col("row1.REVALUATION_ID").alias('REVALUATION_ID'),
    F.col("row1.LEDGER_SEGMENT").alias('LEDGER_SEGMENT'),
    F.col("row1.LEDGER_TYPE_CODE").alias('LEDGER_TYPE_CODE'),
    F.col("row1.ALTERNATE_CODE_COMBINATION_ID").alias('ALTERNATE_CODE_COMBINATION_ID')
)
    # --- tPostgresqlOutput tDBOutput_7 (output)
    _t = f"nivabupa_{env}_beacon_catalog.nivabupa_beacon_raw.{context.targettablename}"
    create_table_if_not_exists(df_out1.select(F.col("etl_load_date").alias("etl_load_date"), F.col("CODE_COMBINATION_ID").alias("CODE_COMBINATION_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("CHART_OF_ACCOUNTS_ID").alias("CHART_OF_ACCOUNTS_ID"), F.col("DETAIL_POSTING_ALLOWED_FLAG").alias("DETAIL_POSTING_ALLOWED_FLAG"), F.col("DETAIL_BUDGETING_ALLOWED_FLAG").alias("DETAIL_BUDGETING_ALLOWED_FLAG"), F.col("ACCOUNT_TYPE").alias("ACCOUNT_TYPE"), F.col("ENABLED_FLAG").alias("ENABLED_FLAG"), F.col("SUMMARY_FLAG").alias("SUMMARY_FLAG"), F.col("SEGMENT1").alias("SEGMENT1"), F.col("SEGMENT2").alias("SEGMENT2"), F.col("SEGMENT3").alias("SEGMENT3"), F.col("SEGMENT4").alias("SEGMENT4"), F.col("SEGMENT5").alias("SEGMENT5"), F.col("SEGMENT6").alias("SEGMENT6"), F.col("SEGMENT7").alias("SEGMENT7"), F.col("SEGMENT8").alias("SEGMENT8"), F.col("SEGMENT9").alias("SEGMENT9"), F.col("SEGMENT10").alias("SEGMENT10"), F.col("SEGMENT11").alias("SEGMENT11"), F.col("SEGMENT12").alias("SEGMENT12"), F.col("SEGMENT13").alias("SEGMENT13"), F.col("SEGMENT14").alias("SEGMENT14"), F.col("SEGMENT15").alias("SEGMENT15"), F.col("SEGMENT16").alias("SEGMENT16"), F.col("SEGMENT17").alias("SEGMENT17"), F.col("SEGMENT18").alias("SEGMENT18"), F.col("SEGMENT19").alias("SEGMENT19"), F.col("SEGMENT20").alias("SEGMENT20"), F.col("SEGMENT21").alias("SEGMENT21"), F.col("SEGMENT22").alias("SEGMENT22"), F.col("SEGMENT23").alias("SEGMENT23"), F.col("SEGMENT24").alias("SEGMENT24"), F.col("SEGMENT25").alias("SEGMENT25"), F.col("SEGMENT26").alias("SEGMENT26"), F.col("SEGMENT27").alias("SEGMENT27"), F.col("SEGMENT28").alias("SEGMENT28"), F.col("SEGMENT29").alias("SEGMENT29"), F.col("SEGMENT30").alias("SEGMENT30"), F.col("DESCRIPTION").alias("DESCRIPTION"), F.col("TEMPLATE_ID").alias("TEMPLATE_ID"), F.col("ALLOCATION_CREATE_FLAG").alias("ALLOCATION_CREATE_FLAG"), F.col("START_DATE_ACTIVE").alias("START_DATE_ACTIVE"), F.col("END_DATE_ACTIVE").alias("END_DATE_ACTIVE"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("CONTEXT").alias("CONTEXT"), F.col("SEGMENT_ATTRIBUTE1").alias("SEGMENT_ATTRIBUTE1"), F.col("SEGMENT_ATTRIBUTE2").alias("SEGMENT_ATTRIBUTE2"), F.col("SEGMENT_ATTRIBUTE3").alias("SEGMENT_ATTRIBUTE3"), F.col("SEGMENT_ATTRIBUTE4").alias("SEGMENT_ATTRIBUTE4"), F.col("SEGMENT_ATTRIBUTE5").alias("SEGMENT_ATTRIBUTE5"), F.col("SEGMENT_ATTRIBUTE6").alias("SEGMENT_ATTRIBUTE6"), F.col("SEGMENT_ATTRIBUTE7").alias("SEGMENT_ATTRIBUTE7"), F.col("SEGMENT_ATTRIBUTE8").alias("SEGMENT_ATTRIBUTE8"), F.col("SEGMENT_ATTRIBUTE9").alias("SEGMENT_ATTRIBUTE9"), F.col("SEGMENT_ATTRIBUTE10").alias("SEGMENT_ATTRIBUTE10"), F.col("SEGMENT_ATTRIBUTE11").alias("SEGMENT_ATTRIBUTE11"), F.col("SEGMENT_ATTRIBUTE12").alias("SEGMENT_ATTRIBUTE12"), F.col("SEGMENT_ATTRIBUTE13").alias("SEGMENT_ATTRIBUTE13"), F.col("SEGMENT_ATTRIBUTE14").alias("SEGMENT_ATTRIBUTE14"), F.col("SEGMENT_ATTRIBUTE15").alias("SEGMENT_ATTRIBUTE15"), F.col("SEGMENT_ATTRIBUTE16").alias("SEGMENT_ATTRIBUTE16"), F.col("SEGMENT_ATTRIBUTE17").alias("SEGMENT_ATTRIBUTE17"), F.col("SEGMENT_ATTRIBUTE18").alias("SEGMENT_ATTRIBUTE18"), F.col("SEGMENT_ATTRIBUTE19").alias("SEGMENT_ATTRIBUTE19"), F.col("SEGMENT_ATTRIBUTE20").alias("SEGMENT_ATTRIBUTE20"), F.col("SEGMENT_ATTRIBUTE21").alias("SEGMENT_ATTRIBUTE21"), F.col("SEGMENT_ATTRIBUTE22").alias("SEGMENT_ATTRIBUTE22"), F.col("SEGMENT_ATTRIBUTE23").alias("SEGMENT_ATTRIBUTE23"), F.col("SEGMENT_ATTRIBUTE24").alias("SEGMENT_ATTRIBUTE24"), F.col("SEGMENT_ATTRIBUTE25").alias("SEGMENT_ATTRIBUTE25"), F.col("SEGMENT_ATTRIBUTE26").alias("SEGMENT_ATTRIBUTE26"), F.col("SEGMENT_ATTRIBUTE27").alias("SEGMENT_ATTRIBUTE27"), F.col("SEGMENT_ATTRIBUTE28").alias("SEGMENT_ATTRIBUTE28"), F.col("SEGMENT_ATTRIBUTE29").alias("SEGMENT_ATTRIBUTE29"), F.col("SEGMENT_ATTRIBUTE30").alias("SEGMENT_ATTRIBUTE30"), F.col("SEGMENT_ATTRIBUTE31").alias("SEGMENT_ATTRIBUTE31"), F.col("SEGMENT_ATTRIBUTE32").alias("SEGMENT_ATTRIBUTE32"), F.col("SEGMENT_ATTRIBUTE33").alias("SEGMENT_ATTRIBUTE33"), F.col("SEGMENT_ATTRIBUTE34").alias("SEGMENT_ATTRIBUTE34"), F.col("SEGMENT_ATTRIBUTE35").alias("SEGMENT_ATTRIBUTE35"), F.col("SEGMENT_ATTRIBUTE36").alias("SEGMENT_ATTRIBUTE36"), F.col("SEGMENT_ATTRIBUTE37").alias("SEGMENT_ATTRIBUTE37"), F.col("SEGMENT_ATTRIBUTE38").alias("SEGMENT_ATTRIBUTE38"), F.col("SEGMENT_ATTRIBUTE39").alias("SEGMENT_ATTRIBUTE39"), F.col("SEGMENT_ATTRIBUTE40").alias("SEGMENT_ATTRIBUTE40"), F.col("SEGMENT_ATTRIBUTE41").alias("SEGMENT_ATTRIBUTE41"), F.col("SEGMENT_ATTRIBUTE42").alias("SEGMENT_ATTRIBUTE42"), F.col("REFERENCE1").alias("REFERENCE1"), F.col("REFERENCE2").alias("REFERENCE2"), F.col("REFERENCE3").alias("REFERENCE3"), F.col("REFERENCE4").alias("REFERENCE4"), F.col("REFERENCE5").alias("REFERENCE5"), F.col("JGZZ_RECON_FLAG").alias("JGZZ_RECON_FLAG"), F.col("JGZZ_RECON_CONTEXT").alias("JGZZ_RECON_CONTEXT"), F.col("PRESERVE_FLAG").alias("PRESERVE_FLAG"), F.col("REFRESH_FLAG").alias("REFRESH_FLAG"), F.col("IGI_BALANCED_BUDGET_FLAG").alias("IGI_BALANCED_BUDGET_FLAG"), F.col("COMPANY_COST_CENTER_ORG_ID").alias("COMPANY_COST_CENTER_ORG_ID"), F.col("REVALUATION_ID").alias("REVALUATION_ID"), F.col("LEDGER_SEGMENT").alias("LEDGER_SEGMENT"), F.col("LEDGER_TYPE_CODE").alias("LEDGER_TYPE_CODE"), F.col("ALTERNATE_CODE_COMBINATION_ID").alias("ALTERNATE_CODE_COMBINATION_ID")), _t)
    _res = write_delta(df_out1.select(F.col("etl_load_date").alias("etl_load_date"), F.col("CODE_COMBINATION_ID").alias("CODE_COMBINATION_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("CHART_OF_ACCOUNTS_ID").alias("CHART_OF_ACCOUNTS_ID"), F.col("DETAIL_POSTING_ALLOWED_FLAG").alias("DETAIL_POSTING_ALLOWED_FLAG"), F.col("DETAIL_BUDGETING_ALLOWED_FLAG").alias("DETAIL_BUDGETING_ALLOWED_FLAG"), F.col("ACCOUNT_TYPE").alias("ACCOUNT_TYPE"), F.col("ENABLED_FLAG").alias("ENABLED_FLAG"), F.col("SUMMARY_FLAG").alias("SUMMARY_FLAG"), F.col("SEGMENT1").alias("SEGMENT1"), F.col("SEGMENT2").alias("SEGMENT2"), F.col("SEGMENT3").alias("SEGMENT3"), F.col("SEGMENT4").alias("SEGMENT4"), F.col("SEGMENT5").alias("SEGMENT5"), F.col("SEGMENT6").alias("SEGMENT6"), F.col("SEGMENT7").alias("SEGMENT7"), F.col("SEGMENT8").alias("SEGMENT8"), F.col("SEGMENT9").alias("SEGMENT9"), F.col("SEGMENT10").alias("SEGMENT10"), F.col("SEGMENT11").alias("SEGMENT11"), F.col("SEGMENT12").alias("SEGMENT12"), F.col("SEGMENT13").alias("SEGMENT13"), F.col("SEGMENT14").alias("SEGMENT14"), F.col("SEGMENT15").alias("SEGMENT15"), F.col("SEGMENT16").alias("SEGMENT16"), F.col("SEGMENT17").alias("SEGMENT17"), F.col("SEGMENT18").alias("SEGMENT18"), F.col("SEGMENT19").alias("SEGMENT19"), F.col("SEGMENT20").alias("SEGMENT20"), F.col("SEGMENT21").alias("SEGMENT21"), F.col("SEGMENT22").alias("SEGMENT22"), F.col("SEGMENT23").alias("SEGMENT23"), F.col("SEGMENT24").alias("SEGMENT24"), F.col("SEGMENT25").alias("SEGMENT25"), F.col("SEGMENT26").alias("SEGMENT26"), F.col("SEGMENT27").alias("SEGMENT27"), F.col("SEGMENT28").alias("SEGMENT28"), F.col("SEGMENT29").alias("SEGMENT29"), F.col("SEGMENT30").alias("SEGMENT30"), F.col("DESCRIPTION").alias("DESCRIPTION"), F.col("TEMPLATE_ID").alias("TEMPLATE_ID"), F.col("ALLOCATION_CREATE_FLAG").alias("ALLOCATION_CREATE_FLAG"), F.col("START_DATE_ACTIVE").alias("START_DATE_ACTIVE"), F.col("END_DATE_ACTIVE").alias("END_DATE_ACTIVE"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("CONTEXT").alias("CONTEXT"), F.col("SEGMENT_ATTRIBUTE1").alias("SEGMENT_ATTRIBUTE1"), F.col("SEGMENT_ATTRIBUTE2").alias("SEGMENT_ATTRIBUTE2"), F.col("SEGMENT_ATTRIBUTE3").alias("SEGMENT_ATTRIBUTE3"), F.col("SEGMENT_ATTRIBUTE4").alias("SEGMENT_ATTRIBUTE4"), F.col("SEGMENT_ATTRIBUTE5").alias("SEGMENT_ATTRIBUTE5"), F.col("SEGMENT_ATTRIBUTE6").alias("SEGMENT_ATTRIBUTE6"), F.col("SEGMENT_ATTRIBUTE7").alias("SEGMENT_ATTRIBUTE7"), F.col("SEGMENT_ATTRIBUTE8").alias("SEGMENT_ATTRIBUTE8"), F.col("SEGMENT_ATTRIBUTE9").alias("SEGMENT_ATTRIBUTE9"), F.col("SEGMENT_ATTRIBUTE10").alias("SEGMENT_ATTRIBUTE10"), F.col("SEGMENT_ATTRIBUTE11").alias("SEGMENT_ATTRIBUTE11"), F.col("SEGMENT_ATTRIBUTE12").alias("SEGMENT_ATTRIBUTE12"), F.col("SEGMENT_ATTRIBUTE13").alias("SEGMENT_ATTRIBUTE13"), F.col("SEGMENT_ATTRIBUTE14").alias("SEGMENT_ATTRIBUTE14"), F.col("SEGMENT_ATTRIBUTE15").alias("SEGMENT_ATTRIBUTE15"), F.col("SEGMENT_ATTRIBUTE16").alias("SEGMENT_ATTRIBUTE16"), F.col("SEGMENT_ATTRIBUTE17").alias("SEGMENT_ATTRIBUTE17"), F.col("SEGMENT_ATTRIBUTE18").alias("SEGMENT_ATTRIBUTE18"), F.col("SEGMENT_ATTRIBUTE19").alias("SEGMENT_ATTRIBUTE19"), F.col("SEGMENT_ATTRIBUTE20").alias("SEGMENT_ATTRIBUTE20"), F.col("SEGMENT_ATTRIBUTE21").alias("SEGMENT_ATTRIBUTE21"), F.col("SEGMENT_ATTRIBUTE22").alias("SEGMENT_ATTRIBUTE22"), F.col("SEGMENT_ATTRIBUTE23").alias("SEGMENT_ATTRIBUTE23"), F.col("SEGMENT_ATTRIBUTE24").alias("SEGMENT_ATTRIBUTE24"), F.col("SEGMENT_ATTRIBUTE25").alias("SEGMENT_ATTRIBUTE25"), F.col("SEGMENT_ATTRIBUTE26").alias("SEGMENT_ATTRIBUTE26"), F.col("SEGMENT_ATTRIBUTE27").alias("SEGMENT_ATTRIBUTE27"), F.col("SEGMENT_ATTRIBUTE28").alias("SEGMENT_ATTRIBUTE28"), F.col("SEGMENT_ATTRIBUTE29").alias("SEGMENT_ATTRIBUTE29"), F.col("SEGMENT_ATTRIBUTE30").alias("SEGMENT_ATTRIBUTE30"), F.col("SEGMENT_ATTRIBUTE31").alias("SEGMENT_ATTRIBUTE31"), F.col("SEGMENT_ATTRIBUTE32").alias("SEGMENT_ATTRIBUTE32"), F.col("SEGMENT_ATTRIBUTE33").alias("SEGMENT_ATTRIBUTE33"), F.col("SEGMENT_ATTRIBUTE34").alias("SEGMENT_ATTRIBUTE34"), F.col("SEGMENT_ATTRIBUTE35").alias("SEGMENT_ATTRIBUTE35"), F.col("SEGMENT_ATTRIBUTE36").alias("SEGMENT_ATTRIBUTE36"), F.col("SEGMENT_ATTRIBUTE37").alias("SEGMENT_ATTRIBUTE37"), F.col("SEGMENT_ATTRIBUTE38").alias("SEGMENT_ATTRIBUTE38"), F.col("SEGMENT_ATTRIBUTE39").alias("SEGMENT_ATTRIBUTE39"), F.col("SEGMENT_ATTRIBUTE40").alias("SEGMENT_ATTRIBUTE40"), F.col("SEGMENT_ATTRIBUTE41").alias("SEGMENT_ATTRIBUTE41"), F.col("SEGMENT_ATTRIBUTE42").alias("SEGMENT_ATTRIBUTE42"), F.col("REFERENCE1").alias("REFERENCE1"), F.col("REFERENCE2").alias("REFERENCE2"), F.col("REFERENCE3").alias("REFERENCE3"), F.col("REFERENCE4").alias("REFERENCE4"), F.col("REFERENCE5").alias("REFERENCE5"), F.col("JGZZ_RECON_FLAG").alias("JGZZ_RECON_FLAG"), F.col("JGZZ_RECON_CONTEXT").alias("JGZZ_RECON_CONTEXT"), F.col("PRESERVE_FLAG").alias("PRESERVE_FLAG"), F.col("REFRESH_FLAG").alias("REFRESH_FLAG"), F.col("IGI_BALANCED_BUDGET_FLAG").alias("IGI_BALANCED_BUDGET_FLAG"), F.col("COMPANY_COST_CENTER_ORG_ID").alias("COMPANY_COST_CENTER_ORG_ID"), F.col("REVALUATION_ID").alias("REVALUATION_ID"), F.col("LEDGER_SEGMENT").alias("LEDGER_SEGMENT"), F.col("LEDGER_TYPE_CODE").alias("LEDGER_TYPE_CODE"), F.col("ALTERNATE_CODE_COMBINATION_ID").alias("ALTERNATE_CODE_COMBINATION_ID")), _t, 'INSERT', keys=['CODE_COMBINATION_ID'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tOracleInput tDBInput_4
    # @@STUB:Ndc6189d93f@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Ndc6189d93f: tOracleInput tDBInput_4, see todo.json")
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row2.CODE_COMBINATION_ID").alias('CODE_COMBINATION_ID'),
    F.col("row2.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row2.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row2.CHART_OF_ACCOUNTS_ID").alias('CHART_OF_ACCOUNTS_ID'),
    F.col("row2.DETAIL_POSTING_ALLOWED_FLAG").alias('DETAIL_POSTING_ALLOWED_FLAG'),
    F.col("row2.DETAIL_BUDGETING_ALLOWED_FLAG").alias('DETAIL_BUDGETING_ALLOWED_FLAG'),
    F.col("row2.ACCOUNT_TYPE").alias('ACCOUNT_TYPE'),
    F.col("row2.ENABLED_FLAG").alias('ENABLED_FLAG'),
    F.col("row2.SUMMARY_FLAG").alias('SUMMARY_FLAG'),
    F.col("row2.SEGMENT1").alias('SEGMENT1'),
    F.col("row2.SEGMENT2").alias('SEGMENT2'),
    F.col("row2.SEGMENT3").alias('SEGMENT3'),
    F.col("row2.SEGMENT4").alias('SEGMENT4'),
    F.col("row2.SEGMENT5").alias('SEGMENT5'),
    F.col("row2.SEGMENT6").alias('SEGMENT6'),
    F.col("row2.SEGMENT7").alias('SEGMENT7'),
    F.col("row2.SEGMENT8").alias('SEGMENT8'),
    F.col("row2.SEGMENT9").alias('SEGMENT9'),
    F.col("row2.SEGMENT10").alias('SEGMENT10'),
    F.col("row2.SEGMENT11").alias('SEGMENT11'),
    F.col("row2.SEGMENT12").alias('SEGMENT12'),
    F.col("row2.SEGMENT13").alias('SEGMENT13'),
    F.col("row2.SEGMENT14").alias('SEGMENT14'),
    F.col("row2.SEGMENT15").alias('SEGMENT15'),
    F.col("row2.SEGMENT16").alias('SEGMENT16'),
    F.col("row2.SEGMENT17").alias('SEGMENT17'),
    F.col("row2.SEGMENT18").alias('SEGMENT18'),
    F.col("row2.SEGMENT19").alias('SEGMENT19'),
    F.col("row2.SEGMENT20").alias('SEGMENT20'),
    F.col("row2.SEGMENT21").alias('SEGMENT21'),
    F.col("row2.SEGMENT22").alias('SEGMENT22'),
    F.col("row2.SEGMENT23").alias('SEGMENT23'),
    F.col("row2.SEGMENT24").alias('SEGMENT24'),
    F.col("row2.SEGMENT25").alias('SEGMENT25'),
    F.col("row2.SEGMENT26").alias('SEGMENT26'),
    F.col("row2.SEGMENT27").alias('SEGMENT27'),
    F.col("row2.SEGMENT28").alias('SEGMENT28'),
    F.col("row2.SEGMENT29").alias('SEGMENT29'),
    F.col("row2.SEGMENT30").alias('SEGMENT30'),
    F.col("row2.DESCRIPTION").alias('DESCRIPTION'),
    F.col("row2.TEMPLATE_ID").alias('TEMPLATE_ID'),
    F.col("row2.ALLOCATION_CREATE_FLAG").alias('ALLOCATION_CREATE_FLAG'),
    F.col("row2.START_DATE_ACTIVE").alias('START_DATE_ACTIVE'),
    F.col("row2.END_DATE_ACTIVE").alias('END_DATE_ACTIVE'),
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
    F.col("row2.SEGMENT_ATTRIBUTE1").alias('SEGMENT_ATTRIBUTE1'),
    F.col("row2.SEGMENT_ATTRIBUTE2").alias('SEGMENT_ATTRIBUTE2'),
    F.col("row2.SEGMENT_ATTRIBUTE3").alias('SEGMENT_ATTRIBUTE3'),
    F.col("row2.SEGMENT_ATTRIBUTE4").alias('SEGMENT_ATTRIBUTE4'),
    F.col("row2.SEGMENT_ATTRIBUTE5").alias('SEGMENT_ATTRIBUTE5'),
    F.col("row2.SEGMENT_ATTRIBUTE6").alias('SEGMENT_ATTRIBUTE6'),
    F.col("row2.SEGMENT_ATTRIBUTE7").alias('SEGMENT_ATTRIBUTE7'),
    F.col("row2.SEGMENT_ATTRIBUTE8").alias('SEGMENT_ATTRIBUTE8'),
    F.col("row2.SEGMENT_ATTRIBUTE9").alias('SEGMENT_ATTRIBUTE9'),
    F.col("row2.SEGMENT_ATTRIBUTE10").alias('SEGMENT_ATTRIBUTE10'),
    F.col("row2.SEGMENT_ATTRIBUTE11").alias('SEGMENT_ATTRIBUTE11'),
    F.col("row2.SEGMENT_ATTRIBUTE12").alias('SEGMENT_ATTRIBUTE12'),
    F.col("row2.SEGMENT_ATTRIBUTE13").alias('SEGMENT_ATTRIBUTE13'),
    F.col("row2.SEGMENT_ATTRIBUTE14").alias('SEGMENT_ATTRIBUTE14'),
    F.col("row2.SEGMENT_ATTRIBUTE15").alias('SEGMENT_ATTRIBUTE15'),
    F.col("row2.SEGMENT_ATTRIBUTE16").alias('SEGMENT_ATTRIBUTE16'),
    F.col("row2.SEGMENT_ATTRIBUTE17").alias('SEGMENT_ATTRIBUTE17'),
    F.col("row2.SEGMENT_ATTRIBUTE18").alias('SEGMENT_ATTRIBUTE18'),
    F.col("row2.SEGMENT_ATTRIBUTE19").alias('SEGMENT_ATTRIBUTE19'),
    F.col("row2.SEGMENT_ATTRIBUTE20").alias('SEGMENT_ATTRIBUTE20'),
    F.col("row2.SEGMENT_ATTRIBUTE21").alias('SEGMENT_ATTRIBUTE21'),
    F.col("row2.SEGMENT_ATTRIBUTE22").alias('SEGMENT_ATTRIBUTE22'),
    F.col("row2.SEGMENT_ATTRIBUTE23").alias('SEGMENT_ATTRIBUTE23'),
    F.col("row2.SEGMENT_ATTRIBUTE24").alias('SEGMENT_ATTRIBUTE24'),
    F.col("row2.SEGMENT_ATTRIBUTE25").alias('SEGMENT_ATTRIBUTE25'),
    F.col("row2.SEGMENT_ATTRIBUTE26").alias('SEGMENT_ATTRIBUTE26'),
    F.col("row2.SEGMENT_ATTRIBUTE27").alias('SEGMENT_ATTRIBUTE27'),
    F.col("row2.SEGMENT_ATTRIBUTE28").alias('SEGMENT_ATTRIBUTE28'),
    F.col("row2.SEGMENT_ATTRIBUTE29").alias('SEGMENT_ATTRIBUTE29'),
    F.col("row2.SEGMENT_ATTRIBUTE30").alias('SEGMENT_ATTRIBUTE30'),
    F.col("row2.SEGMENT_ATTRIBUTE31").alias('SEGMENT_ATTRIBUTE31'),
    F.col("row2.SEGMENT_ATTRIBUTE32").alias('SEGMENT_ATTRIBUTE32'),
    F.col("row2.SEGMENT_ATTRIBUTE33").alias('SEGMENT_ATTRIBUTE33'),
    F.col("row2.SEGMENT_ATTRIBUTE34").alias('SEGMENT_ATTRIBUTE34'),
    F.col("row2.SEGMENT_ATTRIBUTE35").alias('SEGMENT_ATTRIBUTE35'),
    F.col("row2.SEGMENT_ATTRIBUTE36").alias('SEGMENT_ATTRIBUTE36'),
    F.col("row2.SEGMENT_ATTRIBUTE37").alias('SEGMENT_ATTRIBUTE37'),
    F.col("row2.SEGMENT_ATTRIBUTE38").alias('SEGMENT_ATTRIBUTE38'),
    F.col("row2.SEGMENT_ATTRIBUTE39").alias('SEGMENT_ATTRIBUTE39'),
    F.col("row2.SEGMENT_ATTRIBUTE40").alias('SEGMENT_ATTRIBUTE40'),
    F.col("row2.SEGMENT_ATTRIBUTE41").alias('SEGMENT_ATTRIBUTE41'),
    F.col("row2.SEGMENT_ATTRIBUTE42").alias('SEGMENT_ATTRIBUTE42'),
    F.col("row2.REFERENCE1").alias('REFERENCE1'),
    F.col("row2.REFERENCE2").alias('REFERENCE2'),
    F.col("row2.REFERENCE3").alias('REFERENCE3'),
    F.col("row2.REFERENCE4").alias('REFERENCE4'),
    F.col("row2.REFERENCE5").alias('REFERENCE5'),
    F.col("row2.JGZZ_RECON_FLAG").alias('JGZZ_RECON_FLAG'),
    F.col("row2.JGZZ_RECON_CONTEXT").alias('JGZZ_RECON_CONTEXT'),
    F.col("row2.PRESERVE_FLAG").alias('PRESERVE_FLAG'),
    F.col("row2.REFRESH_FLAG").alias('REFRESH_FLAG'),
    F.col("row2.IGI_BALANCED_BUDGET_FLAG").alias('IGI_BALANCED_BUDGET_FLAG'),
    F.col("row2.COMPANY_COST_CENTER_ORG_ID").alias('COMPANY_COST_CENTER_ORG_ID'),
    F.col("row2.REVALUATION_ID").alias('REVALUATION_ID'),
    F.col("row2.LEDGER_SEGMENT").alias('LEDGER_SEGMENT'),
    F.col("row2.LEDGER_TYPE_CODE").alias('LEDGER_TYPE_CODE'),
    F.col("row2.ALTERNATE_CODE_COMBINATION_ID").alias('ALTERNATE_CODE_COMBINATION_ID')
)
    # --- tPostgresqlOutput tDBOutput_8 (output)
    _t = f"nivabupa_{env}_beacon_catalog.nivabupa_beacon_raw.{context.targettablename}"
    _res = write_delta(df_out2.select(F.col("etl_load_date").alias("etl_load_date"), F.col("CODE_COMBINATION_ID").alias("CODE_COMBINATION_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("CHART_OF_ACCOUNTS_ID").alias("CHART_OF_ACCOUNTS_ID"), F.col("DETAIL_POSTING_ALLOWED_FLAG").alias("DETAIL_POSTING_ALLOWED_FLAG"), F.col("DETAIL_BUDGETING_ALLOWED_FLAG").alias("DETAIL_BUDGETING_ALLOWED_FLAG"), F.col("ACCOUNT_TYPE").alias("ACCOUNT_TYPE"), F.col("ENABLED_FLAG").alias("ENABLED_FLAG"), F.col("SUMMARY_FLAG").alias("SUMMARY_FLAG"), F.col("SEGMENT1").alias("SEGMENT1"), F.col("SEGMENT2").alias("SEGMENT2"), F.col("SEGMENT3").alias("SEGMENT3"), F.col("SEGMENT4").alias("SEGMENT4"), F.col("SEGMENT5").alias("SEGMENT5"), F.col("SEGMENT6").alias("SEGMENT6"), F.col("SEGMENT7").alias("SEGMENT7"), F.col("SEGMENT8").alias("SEGMENT8"), F.col("SEGMENT9").alias("SEGMENT9"), F.col("SEGMENT10").alias("SEGMENT10"), F.col("SEGMENT11").alias("SEGMENT11"), F.col("SEGMENT12").alias("SEGMENT12"), F.col("SEGMENT13").alias("SEGMENT13"), F.col("SEGMENT14").alias("SEGMENT14"), F.col("SEGMENT15").alias("SEGMENT15"), F.col("SEGMENT16").alias("SEGMENT16"), F.col("SEGMENT17").alias("SEGMENT17"), F.col("SEGMENT18").alias("SEGMENT18"), F.col("SEGMENT19").alias("SEGMENT19"), F.col("SEGMENT20").alias("SEGMENT20"), F.col("SEGMENT21").alias("SEGMENT21"), F.col("SEGMENT22").alias("SEGMENT22"), F.col("SEGMENT23").alias("SEGMENT23"), F.col("SEGMENT24").alias("SEGMENT24"), F.col("SEGMENT25").alias("SEGMENT25"), F.col("SEGMENT26").alias("SEGMENT26"), F.col("SEGMENT27").alias("SEGMENT27"), F.col("SEGMENT28").alias("SEGMENT28"), F.col("SEGMENT29").alias("SEGMENT29"), F.col("SEGMENT30").alias("SEGMENT30"), F.col("DESCRIPTION").alias("DESCRIPTION"), F.col("TEMPLATE_ID").alias("TEMPLATE_ID"), F.col("ALLOCATION_CREATE_FLAG").alias("ALLOCATION_CREATE_FLAG"), F.col("START_DATE_ACTIVE").alias("START_DATE_ACTIVE"), F.col("END_DATE_ACTIVE").alias("END_DATE_ACTIVE"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("CONTEXT").alias("CONTEXT"), F.col("SEGMENT_ATTRIBUTE1").alias("SEGMENT_ATTRIBUTE1"), F.col("SEGMENT_ATTRIBUTE2").alias("SEGMENT_ATTRIBUTE2"), F.col("SEGMENT_ATTRIBUTE3").alias("SEGMENT_ATTRIBUTE3"), F.col("SEGMENT_ATTRIBUTE4").alias("SEGMENT_ATTRIBUTE4"), F.col("SEGMENT_ATTRIBUTE5").alias("SEGMENT_ATTRIBUTE5"), F.col("SEGMENT_ATTRIBUTE6").alias("SEGMENT_ATTRIBUTE6"), F.col("SEGMENT_ATTRIBUTE7").alias("SEGMENT_ATTRIBUTE7"), F.col("SEGMENT_ATTRIBUTE8").alias("SEGMENT_ATTRIBUTE8"), F.col("SEGMENT_ATTRIBUTE9").alias("SEGMENT_ATTRIBUTE9"), F.col("SEGMENT_ATTRIBUTE10").alias("SEGMENT_ATTRIBUTE10"), F.col("SEGMENT_ATTRIBUTE11").alias("SEGMENT_ATTRIBUTE11"), F.col("SEGMENT_ATTRIBUTE12").alias("SEGMENT_ATTRIBUTE12"), F.col("SEGMENT_ATTRIBUTE13").alias("SEGMENT_ATTRIBUTE13"), F.col("SEGMENT_ATTRIBUTE14").alias("SEGMENT_ATTRIBUTE14"), F.col("SEGMENT_ATTRIBUTE15").alias("SEGMENT_ATTRIBUTE15"), F.col("SEGMENT_ATTRIBUTE16").alias("SEGMENT_ATTRIBUTE16"), F.col("SEGMENT_ATTRIBUTE17").alias("SEGMENT_ATTRIBUTE17"), F.col("SEGMENT_ATTRIBUTE18").alias("SEGMENT_ATTRIBUTE18"), F.col("SEGMENT_ATTRIBUTE19").alias("SEGMENT_ATTRIBUTE19"), F.col("SEGMENT_ATTRIBUTE20").alias("SEGMENT_ATTRIBUTE20"), F.col("SEGMENT_ATTRIBUTE21").alias("SEGMENT_ATTRIBUTE21"), F.col("SEGMENT_ATTRIBUTE22").alias("SEGMENT_ATTRIBUTE22"), F.col("SEGMENT_ATTRIBUTE23").alias("SEGMENT_ATTRIBUTE23"), F.col("SEGMENT_ATTRIBUTE24").alias("SEGMENT_ATTRIBUTE24"), F.col("SEGMENT_ATTRIBUTE25").alias("SEGMENT_ATTRIBUTE25"), F.col("SEGMENT_ATTRIBUTE26").alias("SEGMENT_ATTRIBUTE26"), F.col("SEGMENT_ATTRIBUTE27").alias("SEGMENT_ATTRIBUTE27"), F.col("SEGMENT_ATTRIBUTE28").alias("SEGMENT_ATTRIBUTE28"), F.col("SEGMENT_ATTRIBUTE29").alias("SEGMENT_ATTRIBUTE29"), F.col("SEGMENT_ATTRIBUTE30").alias("SEGMENT_ATTRIBUTE30"), F.col("SEGMENT_ATTRIBUTE31").alias("SEGMENT_ATTRIBUTE31"), F.col("SEGMENT_ATTRIBUTE32").alias("SEGMENT_ATTRIBUTE32"), F.col("SEGMENT_ATTRIBUTE33").alias("SEGMENT_ATTRIBUTE33"), F.col("SEGMENT_ATTRIBUTE34").alias("SEGMENT_ATTRIBUTE34"), F.col("SEGMENT_ATTRIBUTE35").alias("SEGMENT_ATTRIBUTE35"), F.col("SEGMENT_ATTRIBUTE36").alias("SEGMENT_ATTRIBUTE36"), F.col("SEGMENT_ATTRIBUTE37").alias("SEGMENT_ATTRIBUTE37"), F.col("SEGMENT_ATTRIBUTE38").alias("SEGMENT_ATTRIBUTE38"), F.col("SEGMENT_ATTRIBUTE39").alias("SEGMENT_ATTRIBUTE39"), F.col("SEGMENT_ATTRIBUTE40").alias("SEGMENT_ATTRIBUTE40"), F.col("SEGMENT_ATTRIBUTE41").alias("SEGMENT_ATTRIBUTE41"), F.col("SEGMENT_ATTRIBUTE42").alias("SEGMENT_ATTRIBUTE42"), F.col("REFERENCE1").alias("REFERENCE1"), F.col("REFERENCE2").alias("REFERENCE2"), F.col("REFERENCE3").alias("REFERENCE3"), F.col("REFERENCE4").alias("REFERENCE4"), F.col("REFERENCE5").alias("REFERENCE5"), F.col("JGZZ_RECON_FLAG").alias("JGZZ_RECON_FLAG"), F.col("JGZZ_RECON_CONTEXT").alias("JGZZ_RECON_CONTEXT"), F.col("PRESERVE_FLAG").alias("PRESERVE_FLAG"), F.col("REFRESH_FLAG").alias("REFRESH_FLAG"), F.col("IGI_BALANCED_BUDGET_FLAG").alias("IGI_BALANCED_BUDGET_FLAG"), F.col("COMPANY_COST_CENTER_ORG_ID").alias("COMPANY_COST_CENTER_ORG_ID"), F.col("REVALUATION_ID").alias("REVALUATION_ID"), F.col("LEDGER_SEGMENT").alias("LEDGER_SEGMENT"), F.col("LEDGER_TYPE_CODE").alias("LEDGER_TYPE_CODE"), F.col("ALTERNATE_CODE_COMBINATION_ID").alias("ALTERNATE_CODE_COMBINATION_ID")), _t, 'UPDATE_OR_INSERT', keys=['CODE_COMBINATION_ID'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tOracleConnection tDBConnection_1
        # @@STUB:Nd90534e157@@ non_delta_source: tOracleConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("Nd90534e157: tOracleConnection tDBConnection_1, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tOracleInput tDBInput_5
    # tOracleInput tDBInput_5 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_9 (output)
    # tPostgresqlOutput tDBOutput_9 is deactivated in Talend
    # --- tMap tMap_4
    # tMap tMap_4 is deactivated in Talend
    pass

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tOracleInput tDBInput_6
    # tOracleInput tDBInput_6 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_10 (output)
    # tPostgresqlOutput tDBOutput_10 is deactivated in Talend
    # --- tMap tMap_5
    # tMap tMap_5 is deactivated in Talend
    pass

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
