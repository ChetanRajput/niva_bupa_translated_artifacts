# Databricks notebook source
# Translated from Talend job NIVA_BEACON_RA_CUSTOMER_TRX_ALL_STAGING 0.2 (NIVA_BEACON_RA_CUSTOMER_TRX_ALL_STAGING/process/NIVA_BEACON_RA_CUSTOMER_TRX_ALL_STAGING_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NIVA_BEACON_RA_CUSTOMER_TRX_ALL_STAGING'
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
 'source_table_name': 'RA_CUSTOMER_TRX_ALL',
 'sourcedbdatabase': None,
 'sourcedbmainschema': 'AR',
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
 'toemail': 'consultant.surajvishwakarma@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;consultant.geethathota@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.abhishek.srivastava@nivabupa.com;Consultant.AvineeshRana@nivabupa.com;consultant.mahimasingla@nivabupa.com;consultant.srishtirathore@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;consultant.krishamakwana@nivabupa.com',
 'sourcedbport': None,
 'postgre_source_stg_AdditionalParams': None,
 'sourcedbusername': None,
 'postgretarget_AdditionalParams': None,
 'control': 'control',
 'stg_data_load_status': 'stg_data_load_status',
 'error_logs': 'error_logs',
 'targettablename': 'RA_CUSTOMER_TRX_ALL',
 'targetdbmainhistoryschema': 'history_beacon',
 'targethistorytablename': 'RA_CUSTOMER_TRX_ALL_history',
 'config_file_path': '"/home/nivanewbi/context_racustomertrxall.csv"'}  # non-secret values from the Talend context file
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
    # --- tPostgresqlClose tDBClose_1
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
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
    # @@STUB:N3fb6ac8ebf@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N3fb6ac8ebf: tOracleInput tDBInput_3, see todo.json")
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.CUSTOMER_TRX_ID").alias('CUSTOMER_TRX_ID'),
    F.col("row1.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row1.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row1.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row1.CREATED_BY").alias('CREATED_BY'),
    F.col("row1.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row1.TRX_NUMBER").alias('TRX_NUMBER'),
    F.col("row1.CUST_TRX_TYPE_ID").alias('CUST_TRX_TYPE_ID'),
    F.col("row1.TRX_DATE").alias('TRX_DATE'),
    F.col("row1.SET_OF_BOOKS_ID").alias('SET_OF_BOOKS_ID'),
    F.col("row1.BILL_TO_CONTACT_ID").alias('BILL_TO_CONTACT_ID'),
    F.col("row1.BATCH_ID").alias('BATCH_ID'),
    F.col("row1.BATCH_SOURCE_ID").alias('BATCH_SOURCE_ID'),
    F.col("row1.REASON_CODE").alias('REASON_CODE'),
    F.col("row1.SOLD_TO_CUSTOMER_ID").alias('SOLD_TO_CUSTOMER_ID'),
    F.col("row1.SOLD_TO_CONTACT_ID").alias('SOLD_TO_CONTACT_ID'),
    F.col("row1.SOLD_TO_SITE_USE_ID").alias('SOLD_TO_SITE_USE_ID'),
    F.col("row1.BILL_TO_CUSTOMER_ID").alias('BILL_TO_CUSTOMER_ID'),
    F.col("row1.BILL_TO_SITE_USE_ID").alias('BILL_TO_SITE_USE_ID'),
    F.col("row1.SHIP_TO_CUSTOMER_ID").alias('SHIP_TO_CUSTOMER_ID'),
    F.col("row1.SHIP_TO_CONTACT_ID").alias('SHIP_TO_CONTACT_ID'),
    F.col("row1.SHIP_TO_SITE_USE_ID").alias('SHIP_TO_SITE_USE_ID'),
    F.col("row1.SHIPMENT_ID").alias('SHIPMENT_ID'),
    F.col("row1.REMIT_TO_ADDRESS_ID").alias('REMIT_TO_ADDRESS_ID'),
    F.col("row1.TERM_ID").alias('TERM_ID'),
    F.col("row1.TERM_DUE_DATE").alias('TERM_DUE_DATE'),
    F.col("row1.PREVIOUS_CUSTOMER_TRX_ID").alias('PREVIOUS_CUSTOMER_TRX_ID'),
    F.col("row1.PRIMARY_SALESREP_ID").alias('PRIMARY_SALESREP_ID'),
    F.col("row1.PRINTING_ORIGINAL_DATE").alias('PRINTING_ORIGINAL_DATE'),
    F.col("row1.PRINTING_LAST_PRINTED").alias('PRINTING_LAST_PRINTED'),
    F.col("row1.PRINTING_OPTION").alias('PRINTING_OPTION'),
    F.col("row1.PRINTING_COUNT").alias('PRINTING_COUNT'),
    F.col("row1.PRINTING_PENDING").alias('PRINTING_PENDING'),
    F.col("row1.PURCHASE_ORDER").alias('PURCHASE_ORDER'),
    F.col("row1.PURCHASE_ORDER_REVISION").alias('PURCHASE_ORDER_REVISION'),
    F.col("row1.PURCHASE_ORDER_DATE").alias('PURCHASE_ORDER_DATE'),
    F.col("row1.CUSTOMER_REFERENCE").alias('CUSTOMER_REFERENCE'),
    F.col("row1.CUSTOMER_REFERENCE_DATE").alias('CUSTOMER_REFERENCE_DATE'),
    F.col("row1.COMMENTS").alias('COMMENTS'),
    F.col("row1.INTERNAL_NOTES").alias('INTERNAL_NOTES'),
    F.col("row1.EXCHANGE_RATE_TYPE").alias('EXCHANGE_RATE_TYPE'),
    F.col("row1.EXCHANGE_DATE").alias('EXCHANGE_DATE'),
    F.col("row1.EXCHANGE_RATE").alias('EXCHANGE_RATE'),
    F.col("row1.TERRITORY_ID").alias('TERRITORY_ID'),
    F.col("row1.INVOICE_CURRENCY_CODE").alias('INVOICE_CURRENCY_CODE'),
    F.col("row1.INITIAL_CUSTOMER_TRX_ID").alias('INITIAL_CUSTOMER_TRX_ID'),
    F.col("row1.AGREEMENT_ID").alias('AGREEMENT_ID'),
    F.col("row1.END_DATE_COMMITMENT").alias('END_DATE_COMMITMENT'),
    F.col("row1.START_DATE_COMMITMENT").alias('START_DATE_COMMITMENT'),
    F.col("row1.LAST_PRINTED_SEQUENCE_NUM").alias('LAST_PRINTED_SEQUENCE_NUM'),
    F.col("row1.ATTRIBUTE_CATEGORY").alias('ATTRIBUTE_CATEGORY'),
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
    F.col("row1.ORIG_SYSTEM_BATCH_NAME").alias('ORIG_SYSTEM_BATCH_NAME'),
    F.col("row1.POST_REQUEST_ID").alias('POST_REQUEST_ID'),
    F.col("row1.REQUEST_ID").alias('REQUEST_ID'),
    F.col("row1.PROGRAM_APPLICATION_ID").alias('PROGRAM_APPLICATION_ID'),
    F.col("row1.PROGRAM_ID").alias('PROGRAM_ID'),
    F.col("row1.PROGRAM_UPDATE_DATE").alias('PROGRAM_UPDATE_DATE'),
    F.col("row1.FINANCE_CHARGES").alias('FINANCE_CHARGES'),
    F.col("row1.COMPLETE_FLAG").alias('COMPLETE_FLAG'),
    F.col("row1.POSTING_CONTROL_ID").alias('POSTING_CONTROL_ID'),
    F.col("row1.BILL_TO_ADDRESS_ID").alias('BILL_TO_ADDRESS_ID'),
    F.col("row1.RA_POST_LOOP_NUMBER").alias('RA_POST_LOOP_NUMBER'),
    F.col("row1.SHIP_TO_ADDRESS_ID").alias('SHIP_TO_ADDRESS_ID'),
    F.col("row1.CREDIT_METHOD_FOR_RULES").alias('CREDIT_METHOD_FOR_RULES'),
    F.col("row1.CREDIT_METHOD_FOR_INSTALLMENTS").alias('CREDIT_METHOD_FOR_INSTALLMENTS'),
    F.col("row1.RECEIPT_METHOD_ID").alias('RECEIPT_METHOD_ID'),
    F.col("row1.ATTRIBUTE11").alias('ATTRIBUTE11'),
    F.col("row1.ATTRIBUTE12").alias('ATTRIBUTE12'),
    F.col("row1.ATTRIBUTE13").alias('ATTRIBUTE13'),
    F.col("row1.ATTRIBUTE14").alias('ATTRIBUTE14'),
    F.col("row1.ATTRIBUTE15").alias('ATTRIBUTE15'),
    F.col("row1.RELATED_CUSTOMER_TRX_ID").alias('RELATED_CUSTOMER_TRX_ID'),
    F.col("row1.INVOICING_RULE_ID").alias('INVOICING_RULE_ID'),
    F.col("row1.SHIP_VIA").alias('SHIP_VIA'),
    F.col("row1.SHIP_DATE_ACTUAL").alias('SHIP_DATE_ACTUAL'),
    F.col("row1.WAYBILL_NUMBER").alias('WAYBILL_NUMBER'),
    F.col("row1.FOB_POINT").alias('FOB_POINT'),
    F.col("row1.CUSTOMER_BANK_ACCOUNT_ID").alias('CUSTOMER_BANK_ACCOUNT_ID'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE1").alias('INTERFACE_HEADER_ATTRIBUTE1'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE2").alias('INTERFACE_HEADER_ATTRIBUTE2'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE3").alias('INTERFACE_HEADER_ATTRIBUTE3'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE4").alias('INTERFACE_HEADER_ATTRIBUTE4'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE5").alias('INTERFACE_HEADER_ATTRIBUTE5'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE6").alias('INTERFACE_HEADER_ATTRIBUTE6'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE7").alias('INTERFACE_HEADER_ATTRIBUTE7'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE8").alias('INTERFACE_HEADER_ATTRIBUTE8'),
    F.col("row1.INTERFACE_HEADER_CONTEXT").alias('INTERFACE_HEADER_CONTEXT'),
    F.col("row1.DEFAULT_USSGL_TRX_CODE_CONTEXT").alias('DEFAULT_USSGL_TRX_CODE_CONTEXT'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE10").alias('INTERFACE_HEADER_ATTRIBUTE10'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE11").alias('INTERFACE_HEADER_ATTRIBUTE11'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE12").alias('INTERFACE_HEADER_ATTRIBUTE12'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE13").alias('INTERFACE_HEADER_ATTRIBUTE13'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE14").alias('INTERFACE_HEADER_ATTRIBUTE14'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE15").alias('INTERFACE_HEADER_ATTRIBUTE15'),
    F.col("row1.INTERFACE_HEADER_ATTRIBUTE9").alias('INTERFACE_HEADER_ATTRIBUTE9'),
    F.col("row1.DEFAULT_USSGL_TRANSACTION_CODE").alias('DEFAULT_USSGL_TRANSACTION_CODE'),
    F.col("row1.RECURRED_FROM_TRX_NUMBER").alias('RECURRED_FROM_TRX_NUMBER'),
    F.col("row1.STATUS_TRX").alias('STATUS_TRX'),
    F.col("row1.DOC_SEQUENCE_ID").alias('DOC_SEQUENCE_ID'),
    F.col("row1.DOC_SEQUENCE_VALUE").alias('DOC_SEQUENCE_VALUE'),
    F.col("row1.PAYING_CUSTOMER_ID").alias('PAYING_CUSTOMER_ID'),
    F.col("row1.PAYING_SITE_USE_ID").alias('PAYING_SITE_USE_ID'),
    F.col("row1.RELATED_BATCH_SOURCE_ID").alias('RELATED_BATCH_SOURCE_ID'),
    F.col("row1.DEFAULT_TAX_EXEMPT_FLAG").alias('DEFAULT_TAX_EXEMPT_FLAG'),
    F.col("row1.CREATED_FROM").alias('CREATED_FROM'),
    F.col("row1.ORG_ID").alias('ORG_ID'),
    F.col("row1.WH_UPDATE_DATE").alias('WH_UPDATE_DATE'),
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
    F.col("row1.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20'),
    F.col("row1.GLOBAL_ATTRIBUTE21").alias('GLOBAL_ATTRIBUTE21'),
    F.col("row1.GLOBAL_ATTRIBUTE22").alias('GLOBAL_ATTRIBUTE22'),
    F.col("row1.GLOBAL_ATTRIBUTE23").alias('GLOBAL_ATTRIBUTE23'),
    F.col("row1.GLOBAL_ATTRIBUTE24").alias('GLOBAL_ATTRIBUTE24'),
    F.col("row1.GLOBAL_ATTRIBUTE25").alias('GLOBAL_ATTRIBUTE25'),
    F.col("row1.GLOBAL_ATTRIBUTE26").alias('GLOBAL_ATTRIBUTE26'),
    F.col("row1.GLOBAL_ATTRIBUTE27").alias('GLOBAL_ATTRIBUTE27'),
    F.col("row1.GLOBAL_ATTRIBUTE28").alias('GLOBAL_ATTRIBUTE28'),
    F.col("row1.GLOBAL_ATTRIBUTE29").alias('GLOBAL_ATTRIBUTE29'),
    F.col("row1.GLOBAL_ATTRIBUTE30").alias('GLOBAL_ATTRIBUTE30'),
    F.col("row1.GLOBAL_ATTRIBUTE_CATEGORY").alias('GLOBAL_ATTRIBUTE_CATEGORY'),
    F.col("row1.EDI_PROCESSED_FLAG").alias('EDI_PROCESSED_FLAG'),
    F.col("row1.EDI_PROCESSED_STATUS").alias('EDI_PROCESSED_STATUS'),
    F.col("row1.MRC_EXCHANGE_RATE_TYPE").alias('MRC_EXCHANGE_RATE_TYPE'),
    F.col("row1.MRC_EXCHANGE_DATE").alias('MRC_EXCHANGE_DATE'),
    F.col("row1.MRC_EXCHANGE_RATE").alias('MRC_EXCHANGE_RATE'),
    F.col("row1.PAYMENT_SERVER_ORDER_NUM").alias('PAYMENT_SERVER_ORDER_NUM'),
    F.col("row1.APPROVAL_CODE").alias('APPROVAL_CODE'),
    F.col("row1.ADDRESS_VERIFICATION_CODE").alias('ADDRESS_VERIFICATION_CODE'),
    F.col("row1.OLD_TRX_NUMBER").alias('OLD_TRX_NUMBER'),
    F.col("row1.BR_AMOUNT").alias('BR_AMOUNT'),
    F.col("row1.BR_UNPAID_FLAG").alias('BR_UNPAID_FLAG'),
    F.col("row1.BR_ON_HOLD_FLAG").alias('BR_ON_HOLD_FLAG'),
    F.col("row1.DRAWEE_ID").alias('DRAWEE_ID'),
    F.col("row1.DRAWEE_CONTACT_ID").alias('DRAWEE_CONTACT_ID'),
    F.col("row1.DRAWEE_SITE_USE_ID").alias('DRAWEE_SITE_USE_ID'),
    F.col("row1.REMITTANCE_BANK_ACCOUNT_ID").alias('REMITTANCE_BANK_ACCOUNT_ID'),
    F.col("row1.OVERRIDE_REMIT_ACCOUNT_FLAG").alias('OVERRIDE_REMIT_ACCOUNT_FLAG'),
    F.col("row1.DRAWEE_BANK_ACCOUNT_ID").alias('DRAWEE_BANK_ACCOUNT_ID'),
    F.col("row1.SPECIAL_INSTRUCTIONS").alias('SPECIAL_INSTRUCTIONS'),
    F.col("row1.REMITTANCE_BATCH_ID").alias('REMITTANCE_BATCH_ID'),
    F.col("row1.PREPAYMENT_FLAG").alias('PREPAYMENT_FLAG'),
    F.col("row1.CT_REFERENCE").alias('CT_REFERENCE'),
    F.col("row1.CONTRACT_ID").alias('CONTRACT_ID'),
    F.col("row1.BILL_TEMPLATE_ID").alias('BILL_TEMPLATE_ID'),
    F.col("row1.REVERSED_CASH_RECEIPT_ID").alias('REVERSED_CASH_RECEIPT_ID'),
    F.col("row1.CC_ERROR_CODE").alias('CC_ERROR_CODE'),
    F.col("row1.CC_ERROR_TEXT").alias('CC_ERROR_TEXT'),
    F.col("row1.CC_ERROR_FLAG").alias('CC_ERROR_FLAG'),
    F.col("row1.UPGRADE_METHOD").alias('UPGRADE_METHOD'),
    F.col("row1.LEGAL_ENTITY_ID").alias('LEGAL_ENTITY_ID'),
    F.col("row1.REMIT_BANK_ACCT_USE_ID").alias('REMIT_BANK_ACCT_USE_ID'),
    F.col("row1.PAYMENT_TRXN_EXTENSION_ID").alias('PAYMENT_TRXN_EXTENSION_ID'),
    F.col("row1.AX_ACCOUNTED_FLAG").alias('AX_ACCOUNTED_FLAG'),
    F.col("row1.APPLICATION_ID").alias('APPLICATION_ID'),
    F.col("row1.PAYMENT_ATTRIBUTES").alias('PAYMENT_ATTRIBUTES'),
    F.col("row1.BILLING_DATE").alias('BILLING_DATE'),
    F.col("row1.INTEREST_HEADER_ID").alias('INTEREST_HEADER_ID'),
    F.col("row1.LATE_CHARGES_ASSESSED").alias('LATE_CHARGES_ASSESSED'),
    F.col("row1.TRAILER_NUMBER").alias('TRAILER_NUMBER'),
    F.col("row1.REV_REC_APPLICATION").alias('REV_REC_APPLICATION'),
    F.col("row1.DOCUMENT_TYPE_ID").alias('DOCUMENT_TYPE_ID'),
    F.col("row1.DOCUMENT_CREATION_DATE").alias('DOCUMENT_CREATION_DATE'),
    F.col("row1.SRC_INVOICING_RULE_ID").alias('SRC_INVOICING_RULE_ID'),
    F.col("row1.BILLING_EXT_REQUEST").alias('BILLING_EXT_REQUEST'),
    getCurrentDate().alias('etl_load_date')
)
    # --- tPostgresqlOutput tDBOutput_7 (output)
    _t = f"nivabupa_{env}_beacon_catalog.nivabupa_beacon_raw.{context.targettablename}"
    create_table_if_not_exists(df_out1.select(F.col("CUSTOMER_TRX_ID").alias("CUSTOMER_TRX_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("CREATION_DATE").alias("CREATION_DATE"), F.col("CREATED_BY").alias("CREATED_BY"), F.col("LAST_UPDATE_LOGIN").alias("LAST_UPDATE_LOGIN"), F.col("TRX_NUMBER").alias("TRX_NUMBER"), F.col("CUST_TRX_TYPE_ID").alias("CUST_TRX_TYPE_ID"), F.col("TRX_DATE").alias("TRX_DATE"), F.col("SET_OF_BOOKS_ID").alias("SET_OF_BOOKS_ID"), F.col("BILL_TO_CONTACT_ID").alias("BILL_TO_CONTACT_ID"), F.col("BATCH_ID").alias("BATCH_ID"), F.col("BATCH_SOURCE_ID").alias("BATCH_SOURCE_ID"), F.col("REASON_CODE").alias("REASON_CODE"), F.col("SOLD_TO_CUSTOMER_ID").alias("SOLD_TO_CUSTOMER_ID"), F.col("SOLD_TO_CONTACT_ID").alias("SOLD_TO_CONTACT_ID"), F.col("SOLD_TO_SITE_USE_ID").alias("SOLD_TO_SITE_USE_ID"), F.col("BILL_TO_CUSTOMER_ID").alias("BILL_TO_CUSTOMER_ID"), F.col("BILL_TO_SITE_USE_ID").alias("BILL_TO_SITE_USE_ID"), F.col("SHIP_TO_CUSTOMER_ID").alias("SHIP_TO_CUSTOMER_ID"), F.col("SHIP_TO_CONTACT_ID").alias("SHIP_TO_CONTACT_ID"), F.col("SHIP_TO_SITE_USE_ID").alias("SHIP_TO_SITE_USE_ID"), F.col("SHIPMENT_ID").alias("SHIPMENT_ID"), F.col("REMIT_TO_ADDRESS_ID").alias("REMIT_TO_ADDRESS_ID"), F.col("TERM_ID").alias("TERM_ID"), F.col("TERM_DUE_DATE").alias("TERM_DUE_DATE"), F.col("PREVIOUS_CUSTOMER_TRX_ID").alias("PREVIOUS_CUSTOMER_TRX_ID"), F.col("PRIMARY_SALESREP_ID").alias("PRIMARY_SALESREP_ID"), F.col("PRINTING_ORIGINAL_DATE").alias("PRINTING_ORIGINAL_DATE"), F.col("PRINTING_LAST_PRINTED").alias("PRINTING_LAST_PRINTED"), F.col("PRINTING_OPTION").alias("PRINTING_OPTION"), F.col("PRINTING_COUNT").alias("PRINTING_COUNT"), F.col("PRINTING_PENDING").alias("PRINTING_PENDING"), F.col("PURCHASE_ORDER").alias("PURCHASE_ORDER"), F.col("PURCHASE_ORDER_REVISION").alias("PURCHASE_ORDER_REVISION"), F.col("PURCHASE_ORDER_DATE").alias("PURCHASE_ORDER_DATE"), F.col("CUSTOMER_REFERENCE").alias("CUSTOMER_REFERENCE"), F.col("CUSTOMER_REFERENCE_DATE").alias("CUSTOMER_REFERENCE_DATE"), F.col("COMMENTS").alias("COMMENTS"), F.col("INTERNAL_NOTES").alias("INTERNAL_NOTES"), F.col("EXCHANGE_RATE_TYPE").alias("EXCHANGE_RATE_TYPE"), F.col("EXCHANGE_DATE").alias("EXCHANGE_DATE"), F.col("EXCHANGE_RATE").alias("EXCHANGE_RATE"), F.col("TERRITORY_ID").alias("TERRITORY_ID"), F.col("INVOICE_CURRENCY_CODE").alias("INVOICE_CURRENCY_CODE"), F.col("INITIAL_CUSTOMER_TRX_ID").alias("INITIAL_CUSTOMER_TRX_ID"), F.col("AGREEMENT_ID").alias("AGREEMENT_ID"), F.col("END_DATE_COMMITMENT").alias("END_DATE_COMMITMENT"), F.col("START_DATE_COMMITMENT").alias("START_DATE_COMMITMENT"), F.col("LAST_PRINTED_SEQUENCE_NUM").alias("LAST_PRINTED_SEQUENCE_NUM"), F.col("ATTRIBUTE_CATEGORY").alias("ATTRIBUTE_CATEGORY"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("ORIG_SYSTEM_BATCH_NAME").alias("ORIG_SYSTEM_BATCH_NAME"), F.col("POST_REQUEST_ID").alias("POST_REQUEST_ID"), F.col("REQUEST_ID").alias("REQUEST_ID"), F.col("PROGRAM_APPLICATION_ID").alias("PROGRAM_APPLICATION_ID"), F.col("PROGRAM_ID").alias("PROGRAM_ID"), F.col("PROGRAM_UPDATE_DATE").alias("PROGRAM_UPDATE_DATE"), F.col("FINANCE_CHARGES").alias("FINANCE_CHARGES"), F.col("COMPLETE_FLAG").alias("COMPLETE_FLAG"), F.col("POSTING_CONTROL_ID").alias("POSTING_CONTROL_ID"), F.col("BILL_TO_ADDRESS_ID").alias("BILL_TO_ADDRESS_ID"), F.col("RA_POST_LOOP_NUMBER").alias("RA_POST_LOOP_NUMBER"), F.col("SHIP_TO_ADDRESS_ID").alias("SHIP_TO_ADDRESS_ID"), F.col("CREDIT_METHOD_FOR_RULES").alias("CREDIT_METHOD_FOR_RULES"), F.col("CREDIT_METHOD_FOR_INSTALLMENTS").alias("CREDIT_METHOD_FOR_INSTALLMENTS"), F.col("RECEIPT_METHOD_ID").alias("RECEIPT_METHOD_ID"), F.col("ATTRIBUTE11").alias("ATTRIBUTE11"), F.col("ATTRIBUTE12").alias("ATTRIBUTE12"), F.col("ATTRIBUTE13").alias("ATTRIBUTE13"), F.col("ATTRIBUTE14").alias("ATTRIBUTE14"), F.col("ATTRIBUTE15").alias("ATTRIBUTE15"), F.col("RELATED_CUSTOMER_TRX_ID").alias("RELATED_CUSTOMER_TRX_ID"), F.col("INVOICING_RULE_ID").alias("INVOICING_RULE_ID"), F.col("SHIP_VIA").alias("SHIP_VIA"), F.col("SHIP_DATE_ACTUAL").alias("SHIP_DATE_ACTUAL"), F.col("WAYBILL_NUMBER").alias("WAYBILL_NUMBER"), F.col("FOB_POINT").alias("FOB_POINT"), F.col("CUSTOMER_BANK_ACCOUNT_ID").alias("CUSTOMER_BANK_ACCOUNT_ID"), F.col("INTERFACE_HEADER_ATTRIBUTE1").alias("INTERFACE_HEADER_ATTRIBUTE1"), F.col("INTERFACE_HEADER_ATTRIBUTE2").alias("INTERFACE_HEADER_ATTRIBUTE2"), F.col("INTERFACE_HEADER_ATTRIBUTE3").alias("INTERFACE_HEADER_ATTRIBUTE3"), F.col("INTERFACE_HEADER_ATTRIBUTE4").alias("INTERFACE_HEADER_ATTRIBUTE4"), F.col("INTERFACE_HEADER_ATTRIBUTE5").alias("INTERFACE_HEADER_ATTRIBUTE5"), F.col("INTERFACE_HEADER_ATTRIBUTE6").alias("INTERFACE_HEADER_ATTRIBUTE6"), F.col("INTERFACE_HEADER_ATTRIBUTE7").alias("INTERFACE_HEADER_ATTRIBUTE7"), F.col("INTERFACE_HEADER_ATTRIBUTE8").alias("INTERFACE_HEADER_ATTRIBUTE8"), F.col("INTERFACE_HEADER_CONTEXT").alias("INTERFACE_HEADER_CONTEXT"), F.col("DEFAULT_USSGL_TRX_CODE_CONTEXT").alias("DEFAULT_USSGL_TRX_CODE_CONTEXT"), F.col("INTERFACE_HEADER_ATTRIBUTE10").alias("INTERFACE_HEADER_ATTRIBUTE10"), F.col("INTERFACE_HEADER_ATTRIBUTE11").alias("INTERFACE_HEADER_ATTRIBUTE11"), F.col("INTERFACE_HEADER_ATTRIBUTE12").alias("INTERFACE_HEADER_ATTRIBUTE12"), F.col("INTERFACE_HEADER_ATTRIBUTE13").alias("INTERFACE_HEADER_ATTRIBUTE13"), F.col("INTERFACE_HEADER_ATTRIBUTE14").alias("INTERFACE_HEADER_ATTRIBUTE14"), F.col("INTERFACE_HEADER_ATTRIBUTE15").alias("INTERFACE_HEADER_ATTRIBUTE15"), F.col("INTERFACE_HEADER_ATTRIBUTE9").alias("INTERFACE_HEADER_ATTRIBUTE9"), F.col("DEFAULT_USSGL_TRANSACTION_CODE").alias("DEFAULT_USSGL_TRANSACTION_CODE"), F.col("RECURRED_FROM_TRX_NUMBER").alias("RECURRED_FROM_TRX_NUMBER"), F.col("STATUS_TRX").alias("STATUS_TRX"), F.col("DOC_SEQUENCE_ID").alias("DOC_SEQUENCE_ID"), F.col("DOC_SEQUENCE_VALUE").alias("DOC_SEQUENCE_VALUE"), F.col("PAYING_CUSTOMER_ID").alias("PAYING_CUSTOMER_ID"), F.col("PAYING_SITE_USE_ID").alias("PAYING_SITE_USE_ID"), F.col("RELATED_BATCH_SOURCE_ID").alias("RELATED_BATCH_SOURCE_ID"), F.col("DEFAULT_TAX_EXEMPT_FLAG").alias("DEFAULT_TAX_EXEMPT_FLAG"), F.col("CREATED_FROM").alias("CREATED_FROM"), F.col("ORG_ID").alias("ORG_ID"), F.col("WH_UPDATE_DATE").alias("WH_UPDATE_DATE"), F.col("GLOBAL_ATTRIBUTE1").alias("GLOBAL_ATTRIBUTE1"), F.col("GLOBAL_ATTRIBUTE2").alias("GLOBAL_ATTRIBUTE2"), F.col("GLOBAL_ATTRIBUTE3").alias("GLOBAL_ATTRIBUTE3"), F.col("GLOBAL_ATTRIBUTE4").alias("GLOBAL_ATTRIBUTE4"), F.col("GLOBAL_ATTRIBUTE5").alias("GLOBAL_ATTRIBUTE5"), F.col("GLOBAL_ATTRIBUTE6").alias("GLOBAL_ATTRIBUTE6"), F.col("GLOBAL_ATTRIBUTE7").alias("GLOBAL_ATTRIBUTE7"), F.col("GLOBAL_ATTRIBUTE8").alias("GLOBAL_ATTRIBUTE8"), F.col("GLOBAL_ATTRIBUTE9").alias("GLOBAL_ATTRIBUTE9"), F.col("GLOBAL_ATTRIBUTE10").alias("GLOBAL_ATTRIBUTE10"), F.col("GLOBAL_ATTRIBUTE11").alias("GLOBAL_ATTRIBUTE11"), F.col("GLOBAL_ATTRIBUTE12").alias("GLOBAL_ATTRIBUTE12"), F.col("GLOBAL_ATTRIBUTE13").alias("GLOBAL_ATTRIBUTE13"), F.col("GLOBAL_ATTRIBUTE14").alias("GLOBAL_ATTRIBUTE14"), F.col("GLOBAL_ATTRIBUTE15").alias("GLOBAL_ATTRIBUTE15"), F.col("GLOBAL_ATTRIBUTE16").alias("GLOBAL_ATTRIBUTE16"), F.col("GLOBAL_ATTRIBUTE17").alias("GLOBAL_ATTRIBUTE17"), F.col("GLOBAL_ATTRIBUTE18").alias("GLOBAL_ATTRIBUTE18"), F.col("GLOBAL_ATTRIBUTE19").alias("GLOBAL_ATTRIBUTE19"), F.col("GLOBAL_ATTRIBUTE20").alias("GLOBAL_ATTRIBUTE20"), F.col("GLOBAL_ATTRIBUTE21").alias("GLOBAL_ATTRIBUTE21"), F.col("GLOBAL_ATTRIBUTE22").alias("GLOBAL_ATTRIBUTE22"), F.col("GLOBAL_ATTRIBUTE23").alias("GLOBAL_ATTRIBUTE23"), F.col("GLOBAL_ATTRIBUTE24").alias("GLOBAL_ATTRIBUTE24"), F.col("GLOBAL_ATTRIBUTE25").alias("GLOBAL_ATTRIBUTE25"), F.col("GLOBAL_ATTRIBUTE26").alias("GLOBAL_ATTRIBUTE26"), F.col("GLOBAL_ATTRIBUTE27").alias("GLOBAL_ATTRIBUTE27"), F.col("GLOBAL_ATTRIBUTE28").alias("GLOBAL_ATTRIBUTE28"), F.col("GLOBAL_ATTRIBUTE29").alias("GLOBAL_ATTRIBUTE29"), F.col("GLOBAL_ATTRIBUTE30").alias("GLOBAL_ATTRIBUTE30"), F.col("GLOBAL_ATTRIBUTE_CATEGORY").alias("GLOBAL_ATTRIBUTE_CATEGORY"), F.col("EDI_PROCESSED_FLAG").alias("EDI_PROCESSED_FLAG"), F.col("EDI_PROCESSED_STATUS").alias("EDI_PROCESSED_STATUS"), F.col("MRC_EXCHANGE_RATE_TYPE").alias("MRC_EXCHANGE_RATE_TYPE"), F.col("MRC_EXCHANGE_DATE").alias("MRC_EXCHANGE_DATE"), F.col("MRC_EXCHANGE_RATE").alias("MRC_EXCHANGE_RATE"), F.col("PAYMENT_SERVER_ORDER_NUM").alias("PAYMENT_SERVER_ORDER_NUM"), F.col("APPROVAL_CODE").alias("APPROVAL_CODE"), F.col("ADDRESS_VERIFICATION_CODE").alias("ADDRESS_VERIFICATION_CODE"), F.col("OLD_TRX_NUMBER").alias("OLD_TRX_NUMBER"), F.col("BR_AMOUNT").alias("BR_AMOUNT"), F.col("BR_UNPAID_FLAG").alias("BR_UNPAID_FLAG"), F.col("BR_ON_HOLD_FLAG").alias("BR_ON_HOLD_FLAG"), F.col("DRAWEE_ID").alias("DRAWEE_ID"), F.col("DRAWEE_CONTACT_ID").alias("DRAWEE_CONTACT_ID"), F.col("DRAWEE_SITE_USE_ID").alias("DRAWEE_SITE_USE_ID"), F.col("REMITTANCE_BANK_ACCOUNT_ID").alias("REMITTANCE_BANK_ACCOUNT_ID"), F.col("OVERRIDE_REMIT_ACCOUNT_FLAG").alias("OVERRIDE_REMIT_ACCOUNT_FLAG"), F.col("DRAWEE_BANK_ACCOUNT_ID").alias("DRAWEE_BANK_ACCOUNT_ID"), F.col("SPECIAL_INSTRUCTIONS").alias("SPECIAL_INSTRUCTIONS"), F.col("REMITTANCE_BATCH_ID").alias("REMITTANCE_BATCH_ID"), F.col("PREPAYMENT_FLAG").alias("PREPAYMENT_FLAG"), F.col("CT_REFERENCE").alias("CT_REFERENCE"), F.col("CONTRACT_ID").alias("CONTRACT_ID"), F.col("BILL_TEMPLATE_ID").alias("BILL_TEMPLATE_ID"), F.col("REVERSED_CASH_RECEIPT_ID").alias("REVERSED_CASH_RECEIPT_ID"), F.col("CC_ERROR_CODE").alias("CC_ERROR_CODE"), F.col("CC_ERROR_TEXT").alias("CC_ERROR_TEXT"), F.col("CC_ERROR_FLAG").alias("CC_ERROR_FLAG"), F.col("UPGRADE_METHOD").alias("UPGRADE_METHOD"), F.col("LEGAL_ENTITY_ID").alias("LEGAL_ENTITY_ID"), F.col("REMIT_BANK_ACCT_USE_ID").alias("REMIT_BANK_ACCT_USE_ID"), F.col("PAYMENT_TRXN_EXTENSION_ID").alias("PAYMENT_TRXN_EXTENSION_ID"), F.col("AX_ACCOUNTED_FLAG").alias("AX_ACCOUNTED_FLAG"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("PAYMENT_ATTRIBUTES").alias("PAYMENT_ATTRIBUTES"), F.col("BILLING_DATE").alias("BILLING_DATE"), F.col("INTEREST_HEADER_ID").alias("INTEREST_HEADER_ID"), F.col("LATE_CHARGES_ASSESSED").alias("LATE_CHARGES_ASSESSED"), F.col("TRAILER_NUMBER").alias("TRAILER_NUMBER"), F.col("REV_REC_APPLICATION").alias("REV_REC_APPLICATION"), F.col("DOCUMENT_TYPE_ID").alias("DOCUMENT_TYPE_ID"), F.col("DOCUMENT_CREATION_DATE").alias("DOCUMENT_CREATION_DATE"), F.col("SRC_INVOICING_RULE_ID").alias("SRC_INVOICING_RULE_ID"), F.col("BILLING_EXT_REQUEST").alias("BILLING_EXT_REQUEST"), F.col("etl_load_date").alias("etl_load_date")), _t)
    _res = write_delta(df_out1.select(F.col("CUSTOMER_TRX_ID").alias("CUSTOMER_TRX_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("CREATION_DATE").alias("CREATION_DATE"), F.col("CREATED_BY").alias("CREATED_BY"), F.col("LAST_UPDATE_LOGIN").alias("LAST_UPDATE_LOGIN"), F.col("TRX_NUMBER").alias("TRX_NUMBER"), F.col("CUST_TRX_TYPE_ID").alias("CUST_TRX_TYPE_ID"), F.col("TRX_DATE").alias("TRX_DATE"), F.col("SET_OF_BOOKS_ID").alias("SET_OF_BOOKS_ID"), F.col("BILL_TO_CONTACT_ID").alias("BILL_TO_CONTACT_ID"), F.col("BATCH_ID").alias("BATCH_ID"), F.col("BATCH_SOURCE_ID").alias("BATCH_SOURCE_ID"), F.col("REASON_CODE").alias("REASON_CODE"), F.col("SOLD_TO_CUSTOMER_ID").alias("SOLD_TO_CUSTOMER_ID"), F.col("SOLD_TO_CONTACT_ID").alias("SOLD_TO_CONTACT_ID"), F.col("SOLD_TO_SITE_USE_ID").alias("SOLD_TO_SITE_USE_ID"), F.col("BILL_TO_CUSTOMER_ID").alias("BILL_TO_CUSTOMER_ID"), F.col("BILL_TO_SITE_USE_ID").alias("BILL_TO_SITE_USE_ID"), F.col("SHIP_TO_CUSTOMER_ID").alias("SHIP_TO_CUSTOMER_ID"), F.col("SHIP_TO_CONTACT_ID").alias("SHIP_TO_CONTACT_ID"), F.col("SHIP_TO_SITE_USE_ID").alias("SHIP_TO_SITE_USE_ID"), F.col("SHIPMENT_ID").alias("SHIPMENT_ID"), F.col("REMIT_TO_ADDRESS_ID").alias("REMIT_TO_ADDRESS_ID"), F.col("TERM_ID").alias("TERM_ID"), F.col("TERM_DUE_DATE").alias("TERM_DUE_DATE"), F.col("PREVIOUS_CUSTOMER_TRX_ID").alias("PREVIOUS_CUSTOMER_TRX_ID"), F.col("PRIMARY_SALESREP_ID").alias("PRIMARY_SALESREP_ID"), F.col("PRINTING_ORIGINAL_DATE").alias("PRINTING_ORIGINAL_DATE"), F.col("PRINTING_LAST_PRINTED").alias("PRINTING_LAST_PRINTED"), F.col("PRINTING_OPTION").alias("PRINTING_OPTION"), F.col("PRINTING_COUNT").alias("PRINTING_COUNT"), F.col("PRINTING_PENDING").alias("PRINTING_PENDING"), F.col("PURCHASE_ORDER").alias("PURCHASE_ORDER"), F.col("PURCHASE_ORDER_REVISION").alias("PURCHASE_ORDER_REVISION"), F.col("PURCHASE_ORDER_DATE").alias("PURCHASE_ORDER_DATE"), F.col("CUSTOMER_REFERENCE").alias("CUSTOMER_REFERENCE"), F.col("CUSTOMER_REFERENCE_DATE").alias("CUSTOMER_REFERENCE_DATE"), F.col("COMMENTS").alias("COMMENTS"), F.col("INTERNAL_NOTES").alias("INTERNAL_NOTES"), F.col("EXCHANGE_RATE_TYPE").alias("EXCHANGE_RATE_TYPE"), F.col("EXCHANGE_DATE").alias("EXCHANGE_DATE"), F.col("EXCHANGE_RATE").alias("EXCHANGE_RATE"), F.col("TERRITORY_ID").alias("TERRITORY_ID"), F.col("INVOICE_CURRENCY_CODE").alias("INVOICE_CURRENCY_CODE"), F.col("INITIAL_CUSTOMER_TRX_ID").alias("INITIAL_CUSTOMER_TRX_ID"), F.col("AGREEMENT_ID").alias("AGREEMENT_ID"), F.col("END_DATE_COMMITMENT").alias("END_DATE_COMMITMENT"), F.col("START_DATE_COMMITMENT").alias("START_DATE_COMMITMENT"), F.col("LAST_PRINTED_SEQUENCE_NUM").alias("LAST_PRINTED_SEQUENCE_NUM"), F.col("ATTRIBUTE_CATEGORY").alias("ATTRIBUTE_CATEGORY"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("ORIG_SYSTEM_BATCH_NAME").alias("ORIG_SYSTEM_BATCH_NAME"), F.col("POST_REQUEST_ID").alias("POST_REQUEST_ID"), F.col("REQUEST_ID").alias("REQUEST_ID"), F.col("PROGRAM_APPLICATION_ID").alias("PROGRAM_APPLICATION_ID"), F.col("PROGRAM_ID").alias("PROGRAM_ID"), F.col("PROGRAM_UPDATE_DATE").alias("PROGRAM_UPDATE_DATE"), F.col("FINANCE_CHARGES").alias("FINANCE_CHARGES"), F.col("COMPLETE_FLAG").alias("COMPLETE_FLAG"), F.col("POSTING_CONTROL_ID").alias("POSTING_CONTROL_ID"), F.col("BILL_TO_ADDRESS_ID").alias("BILL_TO_ADDRESS_ID"), F.col("RA_POST_LOOP_NUMBER").alias("RA_POST_LOOP_NUMBER"), F.col("SHIP_TO_ADDRESS_ID").alias("SHIP_TO_ADDRESS_ID"), F.col("CREDIT_METHOD_FOR_RULES").alias("CREDIT_METHOD_FOR_RULES"), F.col("CREDIT_METHOD_FOR_INSTALLMENTS").alias("CREDIT_METHOD_FOR_INSTALLMENTS"), F.col("RECEIPT_METHOD_ID").alias("RECEIPT_METHOD_ID"), F.col("ATTRIBUTE11").alias("ATTRIBUTE11"), F.col("ATTRIBUTE12").alias("ATTRIBUTE12"), F.col("ATTRIBUTE13").alias("ATTRIBUTE13"), F.col("ATTRIBUTE14").alias("ATTRIBUTE14"), F.col("ATTRIBUTE15").alias("ATTRIBUTE15"), F.col("RELATED_CUSTOMER_TRX_ID").alias("RELATED_CUSTOMER_TRX_ID"), F.col("INVOICING_RULE_ID").alias("INVOICING_RULE_ID"), F.col("SHIP_VIA").alias("SHIP_VIA"), F.col("SHIP_DATE_ACTUAL").alias("SHIP_DATE_ACTUAL"), F.col("WAYBILL_NUMBER").alias("WAYBILL_NUMBER"), F.col("FOB_POINT").alias("FOB_POINT"), F.col("CUSTOMER_BANK_ACCOUNT_ID").alias("CUSTOMER_BANK_ACCOUNT_ID"), F.col("INTERFACE_HEADER_ATTRIBUTE1").alias("INTERFACE_HEADER_ATTRIBUTE1"), F.col("INTERFACE_HEADER_ATTRIBUTE2").alias("INTERFACE_HEADER_ATTRIBUTE2"), F.col("INTERFACE_HEADER_ATTRIBUTE3").alias("INTERFACE_HEADER_ATTRIBUTE3"), F.col("INTERFACE_HEADER_ATTRIBUTE4").alias("INTERFACE_HEADER_ATTRIBUTE4"), F.col("INTERFACE_HEADER_ATTRIBUTE5").alias("INTERFACE_HEADER_ATTRIBUTE5"), F.col("INTERFACE_HEADER_ATTRIBUTE6").alias("INTERFACE_HEADER_ATTRIBUTE6"), F.col("INTERFACE_HEADER_ATTRIBUTE7").alias("INTERFACE_HEADER_ATTRIBUTE7"), F.col("INTERFACE_HEADER_ATTRIBUTE8").alias("INTERFACE_HEADER_ATTRIBUTE8"), F.col("INTERFACE_HEADER_CONTEXT").alias("INTERFACE_HEADER_CONTEXT"), F.col("DEFAULT_USSGL_TRX_CODE_CONTEXT").alias("DEFAULT_USSGL_TRX_CODE_CONTEXT"), F.col("INTERFACE_HEADER_ATTRIBUTE10").alias("INTERFACE_HEADER_ATTRIBUTE10"), F.col("INTERFACE_HEADER_ATTRIBUTE11").alias("INTERFACE_HEADER_ATTRIBUTE11"), F.col("INTERFACE_HEADER_ATTRIBUTE12").alias("INTERFACE_HEADER_ATTRIBUTE12"), F.col("INTERFACE_HEADER_ATTRIBUTE13").alias("INTERFACE_HEADER_ATTRIBUTE13"), F.col("INTERFACE_HEADER_ATTRIBUTE14").alias("INTERFACE_HEADER_ATTRIBUTE14"), F.col("INTERFACE_HEADER_ATTRIBUTE15").alias("INTERFACE_HEADER_ATTRIBUTE15"), F.col("INTERFACE_HEADER_ATTRIBUTE9").alias("INTERFACE_HEADER_ATTRIBUTE9"), F.col("DEFAULT_USSGL_TRANSACTION_CODE").alias("DEFAULT_USSGL_TRANSACTION_CODE"), F.col("RECURRED_FROM_TRX_NUMBER").alias("RECURRED_FROM_TRX_NUMBER"), F.col("STATUS_TRX").alias("STATUS_TRX"), F.col("DOC_SEQUENCE_ID").alias("DOC_SEQUENCE_ID"), F.col("DOC_SEQUENCE_VALUE").alias("DOC_SEQUENCE_VALUE"), F.col("PAYING_CUSTOMER_ID").alias("PAYING_CUSTOMER_ID"), F.col("PAYING_SITE_USE_ID").alias("PAYING_SITE_USE_ID"), F.col("RELATED_BATCH_SOURCE_ID").alias("RELATED_BATCH_SOURCE_ID"), F.col("DEFAULT_TAX_EXEMPT_FLAG").alias("DEFAULT_TAX_EXEMPT_FLAG"), F.col("CREATED_FROM").alias("CREATED_FROM"), F.col("ORG_ID").alias("ORG_ID"), F.col("WH_UPDATE_DATE").alias("WH_UPDATE_DATE"), F.col("GLOBAL_ATTRIBUTE1").alias("GLOBAL_ATTRIBUTE1"), F.col("GLOBAL_ATTRIBUTE2").alias("GLOBAL_ATTRIBUTE2"), F.col("GLOBAL_ATTRIBUTE3").alias("GLOBAL_ATTRIBUTE3"), F.col("GLOBAL_ATTRIBUTE4").alias("GLOBAL_ATTRIBUTE4"), F.col("GLOBAL_ATTRIBUTE5").alias("GLOBAL_ATTRIBUTE5"), F.col("GLOBAL_ATTRIBUTE6").alias("GLOBAL_ATTRIBUTE6"), F.col("GLOBAL_ATTRIBUTE7").alias("GLOBAL_ATTRIBUTE7"), F.col("GLOBAL_ATTRIBUTE8").alias("GLOBAL_ATTRIBUTE8"), F.col("GLOBAL_ATTRIBUTE9").alias("GLOBAL_ATTRIBUTE9"), F.col("GLOBAL_ATTRIBUTE10").alias("GLOBAL_ATTRIBUTE10"), F.col("GLOBAL_ATTRIBUTE11").alias("GLOBAL_ATTRIBUTE11"), F.col("GLOBAL_ATTRIBUTE12").alias("GLOBAL_ATTRIBUTE12"), F.col("GLOBAL_ATTRIBUTE13").alias("GLOBAL_ATTRIBUTE13"), F.col("GLOBAL_ATTRIBUTE14").alias("GLOBAL_ATTRIBUTE14"), F.col("GLOBAL_ATTRIBUTE15").alias("GLOBAL_ATTRIBUTE15"), F.col("GLOBAL_ATTRIBUTE16").alias("GLOBAL_ATTRIBUTE16"), F.col("GLOBAL_ATTRIBUTE17").alias("GLOBAL_ATTRIBUTE17"), F.col("GLOBAL_ATTRIBUTE18").alias("GLOBAL_ATTRIBUTE18"), F.col("GLOBAL_ATTRIBUTE19").alias("GLOBAL_ATTRIBUTE19"), F.col("GLOBAL_ATTRIBUTE20").alias("GLOBAL_ATTRIBUTE20"), F.col("GLOBAL_ATTRIBUTE21").alias("GLOBAL_ATTRIBUTE21"), F.col("GLOBAL_ATTRIBUTE22").alias("GLOBAL_ATTRIBUTE22"), F.col("GLOBAL_ATTRIBUTE23").alias("GLOBAL_ATTRIBUTE23"), F.col("GLOBAL_ATTRIBUTE24").alias("GLOBAL_ATTRIBUTE24"), F.col("GLOBAL_ATTRIBUTE25").alias("GLOBAL_ATTRIBUTE25"), F.col("GLOBAL_ATTRIBUTE26").alias("GLOBAL_ATTRIBUTE26"), F.col("GLOBAL_ATTRIBUTE27").alias("GLOBAL_ATTRIBUTE27"), F.col("GLOBAL_ATTRIBUTE28").alias("GLOBAL_ATTRIBUTE28"), F.col("GLOBAL_ATTRIBUTE29").alias("GLOBAL_ATTRIBUTE29"), F.col("GLOBAL_ATTRIBUTE30").alias("GLOBAL_ATTRIBUTE30"), F.col("GLOBAL_ATTRIBUTE_CATEGORY").alias("GLOBAL_ATTRIBUTE_CATEGORY"), F.col("EDI_PROCESSED_FLAG").alias("EDI_PROCESSED_FLAG"), F.col("EDI_PROCESSED_STATUS").alias("EDI_PROCESSED_STATUS"), F.col("MRC_EXCHANGE_RATE_TYPE").alias("MRC_EXCHANGE_RATE_TYPE"), F.col("MRC_EXCHANGE_DATE").alias("MRC_EXCHANGE_DATE"), F.col("MRC_EXCHANGE_RATE").alias("MRC_EXCHANGE_RATE"), F.col("PAYMENT_SERVER_ORDER_NUM").alias("PAYMENT_SERVER_ORDER_NUM"), F.col("APPROVAL_CODE").alias("APPROVAL_CODE"), F.col("ADDRESS_VERIFICATION_CODE").alias("ADDRESS_VERIFICATION_CODE"), F.col("OLD_TRX_NUMBER").alias("OLD_TRX_NUMBER"), F.col("BR_AMOUNT").alias("BR_AMOUNT"), F.col("BR_UNPAID_FLAG").alias("BR_UNPAID_FLAG"), F.col("BR_ON_HOLD_FLAG").alias("BR_ON_HOLD_FLAG"), F.col("DRAWEE_ID").alias("DRAWEE_ID"), F.col("DRAWEE_CONTACT_ID").alias("DRAWEE_CONTACT_ID"), F.col("DRAWEE_SITE_USE_ID").alias("DRAWEE_SITE_USE_ID"), F.col("REMITTANCE_BANK_ACCOUNT_ID").alias("REMITTANCE_BANK_ACCOUNT_ID"), F.col("OVERRIDE_REMIT_ACCOUNT_FLAG").alias("OVERRIDE_REMIT_ACCOUNT_FLAG"), F.col("DRAWEE_BANK_ACCOUNT_ID").alias("DRAWEE_BANK_ACCOUNT_ID"), F.col("SPECIAL_INSTRUCTIONS").alias("SPECIAL_INSTRUCTIONS"), F.col("REMITTANCE_BATCH_ID").alias("REMITTANCE_BATCH_ID"), F.col("PREPAYMENT_FLAG").alias("PREPAYMENT_FLAG"), F.col("CT_REFERENCE").alias("CT_REFERENCE"), F.col("CONTRACT_ID").alias("CONTRACT_ID"), F.col("BILL_TEMPLATE_ID").alias("BILL_TEMPLATE_ID"), F.col("REVERSED_CASH_RECEIPT_ID").alias("REVERSED_CASH_RECEIPT_ID"), F.col("CC_ERROR_CODE").alias("CC_ERROR_CODE"), F.col("CC_ERROR_TEXT").alias("CC_ERROR_TEXT"), F.col("CC_ERROR_FLAG").alias("CC_ERROR_FLAG"), F.col("UPGRADE_METHOD").alias("UPGRADE_METHOD"), F.col("LEGAL_ENTITY_ID").alias("LEGAL_ENTITY_ID"), F.col("REMIT_BANK_ACCT_USE_ID").alias("REMIT_BANK_ACCT_USE_ID"), F.col("PAYMENT_TRXN_EXTENSION_ID").alias("PAYMENT_TRXN_EXTENSION_ID"), F.col("AX_ACCOUNTED_FLAG").alias("AX_ACCOUNTED_FLAG"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("PAYMENT_ATTRIBUTES").alias("PAYMENT_ATTRIBUTES"), F.col("BILLING_DATE").alias("BILLING_DATE"), F.col("INTEREST_HEADER_ID").alias("INTEREST_HEADER_ID"), F.col("LATE_CHARGES_ASSESSED").alias("LATE_CHARGES_ASSESSED"), F.col("TRAILER_NUMBER").alias("TRAILER_NUMBER"), F.col("REV_REC_APPLICATION").alias("REV_REC_APPLICATION"), F.col("DOCUMENT_TYPE_ID").alias("DOCUMENT_TYPE_ID"), F.col("DOCUMENT_CREATION_DATE").alias("DOCUMENT_CREATION_DATE"), F.col("SRC_INVOICING_RULE_ID").alias("SRC_INVOICING_RULE_ID"), F.col("BILLING_EXT_REQUEST").alias("BILLING_EXT_REQUEST"), F.col("etl_load_date").alias("etl_load_date")), _t, 'INSERT', keys=['CUSTOMER_TRX_ID'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tOracleInput tDBInput_4
    # @@STUB:N3ec1111d32@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N3ec1111d32: tOracleInput tDBInput_4, see todo.json")
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    F.col("row2.CUSTOMER_TRX_ID").alias('CUSTOMER_TRX_ID'),
    F.col("row2.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row2.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row2.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row2.CREATED_BY").alias('CREATED_BY'),
    F.col("row2.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row2.TRX_NUMBER").alias('TRX_NUMBER'),
    F.col("row2.CUST_TRX_TYPE_ID").alias('CUST_TRX_TYPE_ID'),
    F.col("row2.TRX_DATE").alias('TRX_DATE'),
    F.col("row2.SET_OF_BOOKS_ID").alias('SET_OF_BOOKS_ID'),
    F.col("row2.BILL_TO_CONTACT_ID").alias('BILL_TO_CONTACT_ID'),
    F.col("row2.BATCH_ID").alias('BATCH_ID'),
    F.col("row2.BATCH_SOURCE_ID").alias('BATCH_SOURCE_ID'),
    F.col("row2.REASON_CODE").alias('REASON_CODE'),
    F.col("row2.SOLD_TO_CUSTOMER_ID").alias('SOLD_TO_CUSTOMER_ID'),
    F.col("row2.SOLD_TO_CONTACT_ID").alias('SOLD_TO_CONTACT_ID'),
    F.col("row2.SOLD_TO_SITE_USE_ID").alias('SOLD_TO_SITE_USE_ID'),
    F.col("row2.BILL_TO_CUSTOMER_ID").alias('BILL_TO_CUSTOMER_ID'),
    F.col("row2.BILL_TO_SITE_USE_ID").alias('BILL_TO_SITE_USE_ID'),
    F.col("row2.SHIP_TO_CUSTOMER_ID").alias('SHIP_TO_CUSTOMER_ID'),
    F.col("row2.SHIP_TO_CONTACT_ID").alias('SHIP_TO_CONTACT_ID'),
    F.col("row2.SHIP_TO_SITE_USE_ID").alias('SHIP_TO_SITE_USE_ID'),
    F.col("row2.SHIPMENT_ID").alias('SHIPMENT_ID'),
    F.col("row2.REMIT_TO_ADDRESS_ID").alias('REMIT_TO_ADDRESS_ID'),
    F.col("row2.TERM_ID").alias('TERM_ID'),
    F.col("row2.TERM_DUE_DATE").alias('TERM_DUE_DATE'),
    F.col("row2.PREVIOUS_CUSTOMER_TRX_ID").alias('PREVIOUS_CUSTOMER_TRX_ID'),
    F.col("row2.PRIMARY_SALESREP_ID").alias('PRIMARY_SALESREP_ID'),
    F.col("row2.PRINTING_ORIGINAL_DATE").alias('PRINTING_ORIGINAL_DATE'),
    F.col("row2.PRINTING_LAST_PRINTED").alias('PRINTING_LAST_PRINTED'),
    F.col("row2.PRINTING_OPTION").alias('PRINTING_OPTION'),
    F.col("row2.PRINTING_COUNT").alias('PRINTING_COUNT'),
    F.col("row2.PRINTING_PENDING").alias('PRINTING_PENDING'),
    F.col("row2.PURCHASE_ORDER").alias('PURCHASE_ORDER'),
    F.col("row2.PURCHASE_ORDER_REVISION").alias('PURCHASE_ORDER_REVISION'),
    F.col("row2.PURCHASE_ORDER_DATE").alias('PURCHASE_ORDER_DATE'),
    F.col("row2.CUSTOMER_REFERENCE").alias('CUSTOMER_REFERENCE'),
    F.col("row2.CUSTOMER_REFERENCE_DATE").alias('CUSTOMER_REFERENCE_DATE'),
    F.col("row2.COMMENTS").alias('COMMENTS'),
    F.col("row2.INTERNAL_NOTES").alias('INTERNAL_NOTES'),
    F.col("row2.EXCHANGE_RATE_TYPE").alias('EXCHANGE_RATE_TYPE'),
    F.col("row2.EXCHANGE_DATE").alias('EXCHANGE_DATE'),
    F.col("row2.EXCHANGE_RATE").alias('EXCHANGE_RATE'),
    F.col("row2.TERRITORY_ID").alias('TERRITORY_ID'),
    F.col("row2.INVOICE_CURRENCY_CODE").alias('INVOICE_CURRENCY_CODE'),
    F.col("row2.INITIAL_CUSTOMER_TRX_ID").alias('INITIAL_CUSTOMER_TRX_ID'),
    F.col("row2.AGREEMENT_ID").alias('AGREEMENT_ID'),
    F.col("row2.END_DATE_COMMITMENT").alias('END_DATE_COMMITMENT'),
    F.col("row2.START_DATE_COMMITMENT").alias('START_DATE_COMMITMENT'),
    F.col("row2.LAST_PRINTED_SEQUENCE_NUM").alias('LAST_PRINTED_SEQUENCE_NUM'),
    F.col("row2.ATTRIBUTE_CATEGORY").alias('ATTRIBUTE_CATEGORY'),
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
    F.col("row2.ORIG_SYSTEM_BATCH_NAME").alias('ORIG_SYSTEM_BATCH_NAME'),
    F.col("row2.POST_REQUEST_ID").alias('POST_REQUEST_ID'),
    F.col("row2.REQUEST_ID").alias('REQUEST_ID'),
    F.col("row2.PROGRAM_APPLICATION_ID").alias('PROGRAM_APPLICATION_ID'),
    F.col("row2.PROGRAM_ID").alias('PROGRAM_ID'),
    F.col("row2.PROGRAM_UPDATE_DATE").alias('PROGRAM_UPDATE_DATE'),
    F.col("row2.FINANCE_CHARGES").alias('FINANCE_CHARGES'),
    F.col("row2.COMPLETE_FLAG").alias('COMPLETE_FLAG'),
    F.col("row2.POSTING_CONTROL_ID").alias('POSTING_CONTROL_ID'),
    F.col("row2.BILL_TO_ADDRESS_ID").alias('BILL_TO_ADDRESS_ID'),
    F.col("row2.RA_POST_LOOP_NUMBER").alias('RA_POST_LOOP_NUMBER'),
    F.col("row2.SHIP_TO_ADDRESS_ID").alias('SHIP_TO_ADDRESS_ID'),
    F.col("row2.CREDIT_METHOD_FOR_RULES").alias('CREDIT_METHOD_FOR_RULES'),
    F.col("row2.CREDIT_METHOD_FOR_INSTALLMENTS").alias('CREDIT_METHOD_FOR_INSTALLMENTS'),
    F.col("row2.RECEIPT_METHOD_ID").alias('RECEIPT_METHOD_ID'),
    F.col("row2.ATTRIBUTE11").alias('ATTRIBUTE11'),
    F.col("row2.ATTRIBUTE12").alias('ATTRIBUTE12'),
    F.col("row2.ATTRIBUTE13").alias('ATTRIBUTE13'),
    F.col("row2.ATTRIBUTE14").alias('ATTRIBUTE14'),
    F.col("row2.ATTRIBUTE15").alias('ATTRIBUTE15'),
    F.col("row2.RELATED_CUSTOMER_TRX_ID").alias('RELATED_CUSTOMER_TRX_ID'),
    F.col("row2.INVOICING_RULE_ID").alias('INVOICING_RULE_ID'),
    F.col("row2.SHIP_VIA").alias('SHIP_VIA'),
    F.col("row2.SHIP_DATE_ACTUAL").alias('SHIP_DATE_ACTUAL'),
    F.col("row2.WAYBILL_NUMBER").alias('WAYBILL_NUMBER'),
    F.col("row2.FOB_POINT").alias('FOB_POINT'),
    F.col("row2.CUSTOMER_BANK_ACCOUNT_ID").alias('CUSTOMER_BANK_ACCOUNT_ID'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE1").alias('INTERFACE_HEADER_ATTRIBUTE1'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE2").alias('INTERFACE_HEADER_ATTRIBUTE2'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE3").alias('INTERFACE_HEADER_ATTRIBUTE3'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE4").alias('INTERFACE_HEADER_ATTRIBUTE4'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE5").alias('INTERFACE_HEADER_ATTRIBUTE5'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE6").alias('INTERFACE_HEADER_ATTRIBUTE6'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE7").alias('INTERFACE_HEADER_ATTRIBUTE7'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE8").alias('INTERFACE_HEADER_ATTRIBUTE8'),
    F.col("row2.INTERFACE_HEADER_CONTEXT").alias('INTERFACE_HEADER_CONTEXT'),
    F.col("row2.DEFAULT_USSGL_TRX_CODE_CONTEXT").alias('DEFAULT_USSGL_TRX_CODE_CONTEXT'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE10").alias('INTERFACE_HEADER_ATTRIBUTE10'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE11").alias('INTERFACE_HEADER_ATTRIBUTE11'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE12").alias('INTERFACE_HEADER_ATTRIBUTE12'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE13").alias('INTERFACE_HEADER_ATTRIBUTE13'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE14").alias('INTERFACE_HEADER_ATTRIBUTE14'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE15").alias('INTERFACE_HEADER_ATTRIBUTE15'),
    F.col("row2.INTERFACE_HEADER_ATTRIBUTE9").alias('INTERFACE_HEADER_ATTRIBUTE9'),
    F.col("row2.DEFAULT_USSGL_TRANSACTION_CODE").alias('DEFAULT_USSGL_TRANSACTION_CODE'),
    F.col("row2.RECURRED_FROM_TRX_NUMBER").alias('RECURRED_FROM_TRX_NUMBER'),
    F.col("row2.STATUS_TRX").alias('STATUS_TRX'),
    F.col("row2.DOC_SEQUENCE_ID").alias('DOC_SEQUENCE_ID'),
    F.col("row2.DOC_SEQUENCE_VALUE").alias('DOC_SEQUENCE_VALUE'),
    F.col("row2.PAYING_CUSTOMER_ID").alias('PAYING_CUSTOMER_ID'),
    F.col("row2.PAYING_SITE_USE_ID").alias('PAYING_SITE_USE_ID'),
    F.col("row2.RELATED_BATCH_SOURCE_ID").alias('RELATED_BATCH_SOURCE_ID'),
    F.col("row2.DEFAULT_TAX_EXEMPT_FLAG").alias('DEFAULT_TAX_EXEMPT_FLAG'),
    F.col("row2.CREATED_FROM").alias('CREATED_FROM'),
    F.col("row2.ORG_ID").alias('ORG_ID'),
    F.col("row2.WH_UPDATE_DATE").alias('WH_UPDATE_DATE'),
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
    F.col("row2.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20'),
    F.col("row2.GLOBAL_ATTRIBUTE21").alias('GLOBAL_ATTRIBUTE21'),
    F.col("row2.GLOBAL_ATTRIBUTE22").alias('GLOBAL_ATTRIBUTE22'),
    F.col("row2.GLOBAL_ATTRIBUTE23").alias('GLOBAL_ATTRIBUTE23'),
    F.col("row2.GLOBAL_ATTRIBUTE24").alias('GLOBAL_ATTRIBUTE24'),
    F.col("row2.GLOBAL_ATTRIBUTE25").alias('GLOBAL_ATTRIBUTE25'),
    F.col("row2.GLOBAL_ATTRIBUTE26").alias('GLOBAL_ATTRIBUTE26'),
    F.col("row2.GLOBAL_ATTRIBUTE27").alias('GLOBAL_ATTRIBUTE27'),
    F.col("row2.GLOBAL_ATTRIBUTE28").alias('GLOBAL_ATTRIBUTE28'),
    F.col("row2.GLOBAL_ATTRIBUTE29").alias('GLOBAL_ATTRIBUTE29'),
    F.col("row2.GLOBAL_ATTRIBUTE30").alias('GLOBAL_ATTRIBUTE30'),
    F.col("row2.GLOBAL_ATTRIBUTE_CATEGORY").alias('GLOBAL_ATTRIBUTE_CATEGORY'),
    F.col("row2.EDI_PROCESSED_FLAG").alias('EDI_PROCESSED_FLAG'),
    F.col("row2.EDI_PROCESSED_STATUS").alias('EDI_PROCESSED_STATUS'),
    F.col("row2.MRC_EXCHANGE_RATE_TYPE").alias('MRC_EXCHANGE_RATE_TYPE'),
    F.col("row2.MRC_EXCHANGE_DATE").alias('MRC_EXCHANGE_DATE'),
    F.col("row2.MRC_EXCHANGE_RATE").alias('MRC_EXCHANGE_RATE'),
    F.col("row2.PAYMENT_SERVER_ORDER_NUM").alias('PAYMENT_SERVER_ORDER_NUM'),
    F.col("row2.APPROVAL_CODE").alias('APPROVAL_CODE'),
    F.col("row2.ADDRESS_VERIFICATION_CODE").alias('ADDRESS_VERIFICATION_CODE'),
    F.col("row2.OLD_TRX_NUMBER").alias('OLD_TRX_NUMBER'),
    F.col("row2.BR_AMOUNT").alias('BR_AMOUNT'),
    F.col("row2.BR_UNPAID_FLAG").alias('BR_UNPAID_FLAG'),
    F.col("row2.BR_ON_HOLD_FLAG").alias('BR_ON_HOLD_FLAG'),
    F.col("row2.DRAWEE_ID").alias('DRAWEE_ID'),
    F.col("row2.DRAWEE_CONTACT_ID").alias('DRAWEE_CONTACT_ID'),
    F.col("row2.DRAWEE_SITE_USE_ID").alias('DRAWEE_SITE_USE_ID'),
    F.col("row2.REMITTANCE_BANK_ACCOUNT_ID").alias('REMITTANCE_BANK_ACCOUNT_ID'),
    F.col("row2.OVERRIDE_REMIT_ACCOUNT_FLAG").alias('OVERRIDE_REMIT_ACCOUNT_FLAG'),
    F.col("row2.DRAWEE_BANK_ACCOUNT_ID").alias('DRAWEE_BANK_ACCOUNT_ID'),
    F.col("row2.SPECIAL_INSTRUCTIONS").alias('SPECIAL_INSTRUCTIONS'),
    F.col("row2.REMITTANCE_BATCH_ID").alias('REMITTANCE_BATCH_ID'),
    F.col("row2.PREPAYMENT_FLAG").alias('PREPAYMENT_FLAG'),
    F.col("row2.CT_REFERENCE").alias('CT_REFERENCE'),
    F.col("row2.CONTRACT_ID").alias('CONTRACT_ID'),
    F.col("row2.BILL_TEMPLATE_ID").alias('BILL_TEMPLATE_ID'),
    F.col("row2.REVERSED_CASH_RECEIPT_ID").alias('REVERSED_CASH_RECEIPT_ID'),
    F.col("row2.CC_ERROR_CODE").alias('CC_ERROR_CODE'),
    F.col("row2.CC_ERROR_TEXT").alias('CC_ERROR_TEXT'),
    F.col("row2.CC_ERROR_FLAG").alias('CC_ERROR_FLAG'),
    F.col("row2.UPGRADE_METHOD").alias('UPGRADE_METHOD'),
    F.col("row2.LEGAL_ENTITY_ID").alias('LEGAL_ENTITY_ID'),
    F.col("row2.REMIT_BANK_ACCT_USE_ID").alias('REMIT_BANK_ACCT_USE_ID'),
    F.col("row2.PAYMENT_TRXN_EXTENSION_ID").alias('PAYMENT_TRXN_EXTENSION_ID'),
    F.col("row2.AX_ACCOUNTED_FLAG").alias('AX_ACCOUNTED_FLAG'),
    F.col("row2.APPLICATION_ID").alias('APPLICATION_ID'),
    F.col("row2.PAYMENT_ATTRIBUTES").alias('PAYMENT_ATTRIBUTES'),
    F.col("row2.BILLING_DATE").alias('BILLING_DATE'),
    F.col("row2.INTEREST_HEADER_ID").alias('INTEREST_HEADER_ID'),
    F.col("row2.LATE_CHARGES_ASSESSED").alias('LATE_CHARGES_ASSESSED'),
    F.col("row2.TRAILER_NUMBER").alias('TRAILER_NUMBER'),
    F.col("row2.REV_REC_APPLICATION").alias('REV_REC_APPLICATION'),
    F.col("row2.DOCUMENT_TYPE_ID").alias('DOCUMENT_TYPE_ID'),
    F.col("row2.DOCUMENT_CREATION_DATE").alias('DOCUMENT_CREATION_DATE'),
    F.col("row2.SRC_INVOICING_RULE_ID").alias('SRC_INVOICING_RULE_ID'),
    F.col("row2.BILLING_EXT_REQUEST").alias('BILLING_EXT_REQUEST'),
    getCurrentDate().alias('etl_load_date')
)
    # --- tPostgresqlOutput tDBOutput_8 (output)
    _t = f"nivabupa_{env}_beacon_catalog.nivabupa_beacon_raw.{context.targettablename}"
    _res = write_delta(df_out2.select(F.col("CUSTOMER_TRX_ID").alias("CUSTOMER_TRX_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("CREATION_DATE").alias("CREATION_DATE"), F.col("CREATED_BY").alias("CREATED_BY"), F.col("LAST_UPDATE_LOGIN").alias("LAST_UPDATE_LOGIN"), F.col("TRX_NUMBER").alias("TRX_NUMBER"), F.col("CUST_TRX_TYPE_ID").alias("CUST_TRX_TYPE_ID"), F.col("TRX_DATE").alias("TRX_DATE"), F.col("SET_OF_BOOKS_ID").alias("SET_OF_BOOKS_ID"), F.col("BILL_TO_CONTACT_ID").alias("BILL_TO_CONTACT_ID"), F.col("BATCH_ID").alias("BATCH_ID"), F.col("BATCH_SOURCE_ID").alias("BATCH_SOURCE_ID"), F.col("REASON_CODE").alias("REASON_CODE"), F.col("SOLD_TO_CUSTOMER_ID").alias("SOLD_TO_CUSTOMER_ID"), F.col("SOLD_TO_CONTACT_ID").alias("SOLD_TO_CONTACT_ID"), F.col("SOLD_TO_SITE_USE_ID").alias("SOLD_TO_SITE_USE_ID"), F.col("BILL_TO_CUSTOMER_ID").alias("BILL_TO_CUSTOMER_ID"), F.col("BILL_TO_SITE_USE_ID").alias("BILL_TO_SITE_USE_ID"), F.col("SHIP_TO_CUSTOMER_ID").alias("SHIP_TO_CUSTOMER_ID"), F.col("SHIP_TO_CONTACT_ID").alias("SHIP_TO_CONTACT_ID"), F.col("SHIP_TO_SITE_USE_ID").alias("SHIP_TO_SITE_USE_ID"), F.col("SHIPMENT_ID").alias("SHIPMENT_ID"), F.col("REMIT_TO_ADDRESS_ID").alias("REMIT_TO_ADDRESS_ID"), F.col("TERM_ID").alias("TERM_ID"), F.col("TERM_DUE_DATE").alias("TERM_DUE_DATE"), F.col("PREVIOUS_CUSTOMER_TRX_ID").alias("PREVIOUS_CUSTOMER_TRX_ID"), F.col("PRIMARY_SALESREP_ID").alias("PRIMARY_SALESREP_ID"), F.col("PRINTING_ORIGINAL_DATE").alias("PRINTING_ORIGINAL_DATE"), F.col("PRINTING_LAST_PRINTED").alias("PRINTING_LAST_PRINTED"), F.col("PRINTING_OPTION").alias("PRINTING_OPTION"), F.col("PRINTING_COUNT").alias("PRINTING_COUNT"), F.col("PRINTING_PENDING").alias("PRINTING_PENDING"), F.col("PURCHASE_ORDER").alias("PURCHASE_ORDER"), F.col("PURCHASE_ORDER_REVISION").alias("PURCHASE_ORDER_REVISION"), F.col("PURCHASE_ORDER_DATE").alias("PURCHASE_ORDER_DATE"), F.col("CUSTOMER_REFERENCE").alias("CUSTOMER_REFERENCE"), F.col("CUSTOMER_REFERENCE_DATE").alias("CUSTOMER_REFERENCE_DATE"), F.col("COMMENTS").alias("COMMENTS"), F.col("INTERNAL_NOTES").alias("INTERNAL_NOTES"), F.col("EXCHANGE_RATE_TYPE").alias("EXCHANGE_RATE_TYPE"), F.col("EXCHANGE_DATE").alias("EXCHANGE_DATE"), F.col("EXCHANGE_RATE").alias("EXCHANGE_RATE"), F.col("TERRITORY_ID").alias("TERRITORY_ID"), F.col("INVOICE_CURRENCY_CODE").alias("INVOICE_CURRENCY_CODE"), F.col("INITIAL_CUSTOMER_TRX_ID").alias("INITIAL_CUSTOMER_TRX_ID"), F.col("AGREEMENT_ID").alias("AGREEMENT_ID"), F.col("END_DATE_COMMITMENT").alias("END_DATE_COMMITMENT"), F.col("START_DATE_COMMITMENT").alias("START_DATE_COMMITMENT"), F.col("LAST_PRINTED_SEQUENCE_NUM").alias("LAST_PRINTED_SEQUENCE_NUM"), F.col("ATTRIBUTE_CATEGORY").alias("ATTRIBUTE_CATEGORY"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("ORIG_SYSTEM_BATCH_NAME").alias("ORIG_SYSTEM_BATCH_NAME"), F.col("POST_REQUEST_ID").alias("POST_REQUEST_ID"), F.col("REQUEST_ID").alias("REQUEST_ID"), F.col("PROGRAM_APPLICATION_ID").alias("PROGRAM_APPLICATION_ID"), F.col("PROGRAM_ID").alias("PROGRAM_ID"), F.col("PROGRAM_UPDATE_DATE").alias("PROGRAM_UPDATE_DATE"), F.col("FINANCE_CHARGES").alias("FINANCE_CHARGES"), F.col("COMPLETE_FLAG").alias("COMPLETE_FLAG"), F.col("POSTING_CONTROL_ID").alias("POSTING_CONTROL_ID"), F.col("BILL_TO_ADDRESS_ID").alias("BILL_TO_ADDRESS_ID"), F.col("RA_POST_LOOP_NUMBER").alias("RA_POST_LOOP_NUMBER"), F.col("SHIP_TO_ADDRESS_ID").alias("SHIP_TO_ADDRESS_ID"), F.col("CREDIT_METHOD_FOR_RULES").alias("CREDIT_METHOD_FOR_RULES"), F.col("CREDIT_METHOD_FOR_INSTALLMENTS").alias("CREDIT_METHOD_FOR_INSTALLMENTS"), F.col("RECEIPT_METHOD_ID").alias("RECEIPT_METHOD_ID"), F.col("ATTRIBUTE11").alias("ATTRIBUTE11"), F.col("ATTRIBUTE12").alias("ATTRIBUTE12"), F.col("ATTRIBUTE13").alias("ATTRIBUTE13"), F.col("ATTRIBUTE14").alias("ATTRIBUTE14"), F.col("ATTRIBUTE15").alias("ATTRIBUTE15"), F.col("RELATED_CUSTOMER_TRX_ID").alias("RELATED_CUSTOMER_TRX_ID"), F.col("INVOICING_RULE_ID").alias("INVOICING_RULE_ID"), F.col("SHIP_VIA").alias("SHIP_VIA"), F.col("SHIP_DATE_ACTUAL").alias("SHIP_DATE_ACTUAL"), F.col("WAYBILL_NUMBER").alias("WAYBILL_NUMBER"), F.col("FOB_POINT").alias("FOB_POINT"), F.col("CUSTOMER_BANK_ACCOUNT_ID").alias("CUSTOMER_BANK_ACCOUNT_ID"), F.col("INTERFACE_HEADER_ATTRIBUTE1").alias("INTERFACE_HEADER_ATTRIBUTE1"), F.col("INTERFACE_HEADER_ATTRIBUTE2").alias("INTERFACE_HEADER_ATTRIBUTE2"), F.col("INTERFACE_HEADER_ATTRIBUTE3").alias("INTERFACE_HEADER_ATTRIBUTE3"), F.col("INTERFACE_HEADER_ATTRIBUTE4").alias("INTERFACE_HEADER_ATTRIBUTE4"), F.col("INTERFACE_HEADER_ATTRIBUTE5").alias("INTERFACE_HEADER_ATTRIBUTE5"), F.col("INTERFACE_HEADER_ATTRIBUTE6").alias("INTERFACE_HEADER_ATTRIBUTE6"), F.col("INTERFACE_HEADER_ATTRIBUTE7").alias("INTERFACE_HEADER_ATTRIBUTE7"), F.col("INTERFACE_HEADER_ATTRIBUTE8").alias("INTERFACE_HEADER_ATTRIBUTE8"), F.col("INTERFACE_HEADER_CONTEXT").alias("INTERFACE_HEADER_CONTEXT"), F.col("DEFAULT_USSGL_TRX_CODE_CONTEXT").alias("DEFAULT_USSGL_TRX_CODE_CONTEXT"), F.col("INTERFACE_HEADER_ATTRIBUTE10").alias("INTERFACE_HEADER_ATTRIBUTE10"), F.col("INTERFACE_HEADER_ATTRIBUTE11").alias("INTERFACE_HEADER_ATTRIBUTE11"), F.col("INTERFACE_HEADER_ATTRIBUTE12").alias("INTERFACE_HEADER_ATTRIBUTE12"), F.col("INTERFACE_HEADER_ATTRIBUTE13").alias("INTERFACE_HEADER_ATTRIBUTE13"), F.col("INTERFACE_HEADER_ATTRIBUTE14").alias("INTERFACE_HEADER_ATTRIBUTE14"), F.col("INTERFACE_HEADER_ATTRIBUTE15").alias("INTERFACE_HEADER_ATTRIBUTE15"), F.col("INTERFACE_HEADER_ATTRIBUTE9").alias("INTERFACE_HEADER_ATTRIBUTE9"), F.col("DEFAULT_USSGL_TRANSACTION_CODE").alias("DEFAULT_USSGL_TRANSACTION_CODE"), F.col("RECURRED_FROM_TRX_NUMBER").alias("RECURRED_FROM_TRX_NUMBER"), F.col("STATUS_TRX").alias("STATUS_TRX"), F.col("DOC_SEQUENCE_ID").alias("DOC_SEQUENCE_ID"), F.col("DOC_SEQUENCE_VALUE").alias("DOC_SEQUENCE_VALUE"), F.col("PAYING_CUSTOMER_ID").alias("PAYING_CUSTOMER_ID"), F.col("PAYING_SITE_USE_ID").alias("PAYING_SITE_USE_ID"), F.col("RELATED_BATCH_SOURCE_ID").alias("RELATED_BATCH_SOURCE_ID"), F.col("DEFAULT_TAX_EXEMPT_FLAG").alias("DEFAULT_TAX_EXEMPT_FLAG"), F.col("CREATED_FROM").alias("CREATED_FROM"), F.col("ORG_ID").alias("ORG_ID"), F.col("WH_UPDATE_DATE").alias("WH_UPDATE_DATE"), F.col("GLOBAL_ATTRIBUTE1").alias("GLOBAL_ATTRIBUTE1"), F.col("GLOBAL_ATTRIBUTE2").alias("GLOBAL_ATTRIBUTE2"), F.col("GLOBAL_ATTRIBUTE3").alias("GLOBAL_ATTRIBUTE3"), F.col("GLOBAL_ATTRIBUTE4").alias("GLOBAL_ATTRIBUTE4"), F.col("GLOBAL_ATTRIBUTE5").alias("GLOBAL_ATTRIBUTE5"), F.col("GLOBAL_ATTRIBUTE6").alias("GLOBAL_ATTRIBUTE6"), F.col("GLOBAL_ATTRIBUTE7").alias("GLOBAL_ATTRIBUTE7"), F.col("GLOBAL_ATTRIBUTE8").alias("GLOBAL_ATTRIBUTE8"), F.col("GLOBAL_ATTRIBUTE9").alias("GLOBAL_ATTRIBUTE9"), F.col("GLOBAL_ATTRIBUTE10").alias("GLOBAL_ATTRIBUTE10"), F.col("GLOBAL_ATTRIBUTE11").alias("GLOBAL_ATTRIBUTE11"), F.col("GLOBAL_ATTRIBUTE12").alias("GLOBAL_ATTRIBUTE12"), F.col("GLOBAL_ATTRIBUTE13").alias("GLOBAL_ATTRIBUTE13"), F.col("GLOBAL_ATTRIBUTE14").alias("GLOBAL_ATTRIBUTE14"), F.col("GLOBAL_ATTRIBUTE15").alias("GLOBAL_ATTRIBUTE15"), F.col("GLOBAL_ATTRIBUTE16").alias("GLOBAL_ATTRIBUTE16"), F.col("GLOBAL_ATTRIBUTE17").alias("GLOBAL_ATTRIBUTE17"), F.col("GLOBAL_ATTRIBUTE18").alias("GLOBAL_ATTRIBUTE18"), F.col("GLOBAL_ATTRIBUTE19").alias("GLOBAL_ATTRIBUTE19"), F.col("GLOBAL_ATTRIBUTE20").alias("GLOBAL_ATTRIBUTE20"), F.col("GLOBAL_ATTRIBUTE21").alias("GLOBAL_ATTRIBUTE21"), F.col("GLOBAL_ATTRIBUTE22").alias("GLOBAL_ATTRIBUTE22"), F.col("GLOBAL_ATTRIBUTE23").alias("GLOBAL_ATTRIBUTE23"), F.col("GLOBAL_ATTRIBUTE24").alias("GLOBAL_ATTRIBUTE24"), F.col("GLOBAL_ATTRIBUTE25").alias("GLOBAL_ATTRIBUTE25"), F.col("GLOBAL_ATTRIBUTE26").alias("GLOBAL_ATTRIBUTE26"), F.col("GLOBAL_ATTRIBUTE27").alias("GLOBAL_ATTRIBUTE27"), F.col("GLOBAL_ATTRIBUTE28").alias("GLOBAL_ATTRIBUTE28"), F.col("GLOBAL_ATTRIBUTE29").alias("GLOBAL_ATTRIBUTE29"), F.col("GLOBAL_ATTRIBUTE30").alias("GLOBAL_ATTRIBUTE30"), F.col("GLOBAL_ATTRIBUTE_CATEGORY").alias("GLOBAL_ATTRIBUTE_CATEGORY"), F.col("EDI_PROCESSED_FLAG").alias("EDI_PROCESSED_FLAG"), F.col("EDI_PROCESSED_STATUS").alias("EDI_PROCESSED_STATUS"), F.col("MRC_EXCHANGE_RATE_TYPE").alias("MRC_EXCHANGE_RATE_TYPE"), F.col("MRC_EXCHANGE_DATE").alias("MRC_EXCHANGE_DATE"), F.col("MRC_EXCHANGE_RATE").alias("MRC_EXCHANGE_RATE"), F.col("PAYMENT_SERVER_ORDER_NUM").alias("PAYMENT_SERVER_ORDER_NUM"), F.col("APPROVAL_CODE").alias("APPROVAL_CODE"), F.col("ADDRESS_VERIFICATION_CODE").alias("ADDRESS_VERIFICATION_CODE"), F.col("OLD_TRX_NUMBER").alias("OLD_TRX_NUMBER"), F.col("BR_AMOUNT").alias("BR_AMOUNT"), F.col("BR_UNPAID_FLAG").alias("BR_UNPAID_FLAG"), F.col("BR_ON_HOLD_FLAG").alias("BR_ON_HOLD_FLAG"), F.col("DRAWEE_ID").alias("DRAWEE_ID"), F.col("DRAWEE_CONTACT_ID").alias("DRAWEE_CONTACT_ID"), F.col("DRAWEE_SITE_USE_ID").alias("DRAWEE_SITE_USE_ID"), F.col("REMITTANCE_BANK_ACCOUNT_ID").alias("REMITTANCE_BANK_ACCOUNT_ID"), F.col("OVERRIDE_REMIT_ACCOUNT_FLAG").alias("OVERRIDE_REMIT_ACCOUNT_FLAG"), F.col("DRAWEE_BANK_ACCOUNT_ID").alias("DRAWEE_BANK_ACCOUNT_ID"), F.col("SPECIAL_INSTRUCTIONS").alias("SPECIAL_INSTRUCTIONS"), F.col("REMITTANCE_BATCH_ID").alias("REMITTANCE_BATCH_ID"), F.col("PREPAYMENT_FLAG").alias("PREPAYMENT_FLAG"), F.col("CT_REFERENCE").alias("CT_REFERENCE"), F.col("CONTRACT_ID").alias("CONTRACT_ID"), F.col("BILL_TEMPLATE_ID").alias("BILL_TEMPLATE_ID"), F.col("REVERSED_CASH_RECEIPT_ID").alias("REVERSED_CASH_RECEIPT_ID"), F.col("CC_ERROR_CODE").alias("CC_ERROR_CODE"), F.col("CC_ERROR_TEXT").alias("CC_ERROR_TEXT"), F.col("CC_ERROR_FLAG").alias("CC_ERROR_FLAG"), F.col("UPGRADE_METHOD").alias("UPGRADE_METHOD"), F.col("LEGAL_ENTITY_ID").alias("LEGAL_ENTITY_ID"), F.col("REMIT_BANK_ACCT_USE_ID").alias("REMIT_BANK_ACCT_USE_ID"), F.col("PAYMENT_TRXN_EXTENSION_ID").alias("PAYMENT_TRXN_EXTENSION_ID"), F.col("AX_ACCOUNTED_FLAG").alias("AX_ACCOUNTED_FLAG"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("PAYMENT_ATTRIBUTES").alias("PAYMENT_ATTRIBUTES"), F.col("BILLING_DATE").alias("BILLING_DATE"), F.col("INTEREST_HEADER_ID").alias("INTEREST_HEADER_ID"), F.col("LATE_CHARGES_ASSESSED").alias("LATE_CHARGES_ASSESSED"), F.col("TRAILER_NUMBER").alias("TRAILER_NUMBER"), F.col("REV_REC_APPLICATION").alias("REV_REC_APPLICATION"), F.col("DOCUMENT_TYPE_ID").alias("DOCUMENT_TYPE_ID"), F.col("DOCUMENT_CREATION_DATE").alias("DOCUMENT_CREATION_DATE"), F.col("SRC_INVOICING_RULE_ID").alias("SRC_INVOICING_RULE_ID"), F.col("BILLING_EXT_REQUEST").alias("BILLING_EXT_REQUEST"), F.col("etl_load_date").alias("etl_load_date")), _t, 'UPDATE_OR_INSERT', keys=['CUSTOMER_TRX_ID'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tOracleConnection tDBConnection_1
        # @@STUB:N6792d81cbc@@ non_delta_source: tOracleConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N6792d81cbc: tOracleConnection tDBConnection_1, see todo.json")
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
