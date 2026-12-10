# Databricks notebook source
# Translated from Talend job NIVA_BEACON_AP_INVOICES_ALL_STAGING 0.2 (NIVA_BEACON_AP_INVOICES_ALL_STAGING/process/NIVA_BEACON_AP_INVOICES_ALL_STAGING_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NIVA_BEACON_AP_INVOICES_ALL_STAGING'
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
 'source_table_name': 'AP_INVOICES_ALL',
 'sourcedbdatabase': None,
 'sourcedbmainschema': 'AP',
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
            ';consultant.surajvishwakarma@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;consultant.geethathota@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.abhishek.srivastava@nivabupa.com;Consultant.AvineeshRana@nivabupa.com;consultant.mahimasingla@nivabupa.com;consultant.srishtirathore@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;consultant.krishamakwana@nivabupa.com',
 'sourcedbport': None,
 'postgre_source_stg_AdditionalParams': None,
 'sourcedbusername': None,
 'postgretarget_AdditionalParams': None,
 'control': 'control',
 'stg_data_load_status': 'stg_data_load_status',
 'error_logs': 'error_logs',
 'targettablename': 'ap_invoices_all',
 'targetdbmainhistoryschema': 'history_beacon',
 'targethistorytablename': 'ap_invoices_all_history',
 'config_file_path': '"/home/nivanewbi/context_apinvoicesall.csv"'}  # non-secret values from the Talend context file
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
    # @@STUB:N8779cbd4c4@@ non_delta_source: tOracleClose is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N8779cbd4c4: tOracleClose tDBClose_1, see todo.json")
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
    # @@STUB:N4b96bdf9fb@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N4b96bdf9fb: tOracleInput tDBInput_3, see todo.json")
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row1.INVOICE_ID").alias('INVOICE_ID'),
    F.col("row1.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row1.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row1.VENDOR_ID").alias('VENDOR_ID'),
    F.col("row1.INVOICE_NUM").alias('INVOICE_NUM'),
    F.col("row1.SET_OF_BOOKS_ID").alias('SET_OF_BOOKS_ID'),
    F.col("row1.INVOICE_CURRENCY_CODE").alias('INVOICE_CURRENCY_CODE'),
    F.col("row1.PAYMENT_CURRENCY_CODE").alias('PAYMENT_CURRENCY_CODE'),
    F.col("row1.PAYMENT_CROSS_RATE").alias('PAYMENT_CROSS_RATE'),
    F.col("row1.INVOICE_AMOUNT").alias('INVOICE_AMOUNT'),
    F.col("row1.VENDOR_SITE_ID").alias('VENDOR_SITE_ID'),
    F.col("row1.AMOUNT_PAID").alias('AMOUNT_PAID'),
    F.col("row1.DISCOUNT_AMOUNT_TAKEN").alias('DISCOUNT_AMOUNT_TAKEN'),
    F.col("row1.INVOICE_DATE").alias('INVOICE_DATE'),
    F.col("row1.SOURCE").alias('SOURCE'),
    F.col("row1.INVOICE_TYPE_LOOKUP_CODE").alias('INVOICE_TYPE_LOOKUP_CODE'),
    F.col("row1.DESCRIPTION").alias('DESCRIPTION'),
    F.col("row1.BATCH_ID").alias('BATCH_ID'),
    F.col("row1.AMOUNT_APPLICABLE_TO_DISCOUNT").alias('AMOUNT_APPLICABLE_TO_DISCOUNT'),
    F.col("row1.TAX_AMOUNT").alias('TAX_AMOUNT'),
    F.col("row1.TERMS_ID").alias('TERMS_ID'),
    F.col("row1.TERMS_DATE").alias('TERMS_DATE'),
    F.col("row1.PAYMENT_METHOD_LOOKUP_CODE").alias('PAYMENT_METHOD_LOOKUP_CODE'),
    F.col("row1.PAY_GROUP_LOOKUP_CODE").alias('PAY_GROUP_LOOKUP_CODE'),
    F.col("row1.ACCTS_PAY_CODE_COMBINATION_ID").alias('ACCTS_PAY_CODE_COMBINATION_ID'),
    F.col("row1.PAYMENT_STATUS_FLAG").alias('PAYMENT_STATUS_FLAG'),
    F.col("row1.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row1.CREATED_BY").alias('CREATED_BY'),
    F.col("row1.BASE_AMOUNT").alias('BASE_AMOUNT'),
    F.col("row1.VAT_CODE").alias('VAT_CODE'),
    F.col("row1.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row1.EXCLUSIVE_PAYMENT_FLAG").alias('EXCLUSIVE_PAYMENT_FLAG'),
    F.col("row1.PO_HEADER_ID").alias('PO_HEADER_ID'),
    F.col("row1.FREIGHT_AMOUNT").alias('FREIGHT_AMOUNT'),
    F.col("row1.GOODS_RECEIVED_DATE").alias('GOODS_RECEIVED_DATE'),
    F.col("row1.INVOICE_RECEIVED_DATE").alias('INVOICE_RECEIVED_DATE'),
    F.col("row1.VOUCHER_NUM").alias('VOUCHER_NUM'),
    F.col("row1.APPROVED_AMOUNT").alias('APPROVED_AMOUNT'),
    F.col("row1.RECURRING_PAYMENT_ID").alias('RECURRING_PAYMENT_ID'),
    F.col("row1.EXCHANGE_RATE").alias('EXCHANGE_RATE'),
    F.col("row1.EXCHANGE_RATE_TYPE").alias('EXCHANGE_RATE_TYPE'),
    F.col("row1.EXCHANGE_DATE").alias('EXCHANGE_DATE'),
    F.col("row1.EARLIEST_SETTLEMENT_DATE").alias('EARLIEST_SETTLEMENT_DATE'),
    F.col("row1.ORIGINAL_PREPAYMENT_AMOUNT").alias('ORIGINAL_PREPAYMENT_AMOUNT'),
    F.col("row1.DOC_SEQUENCE_ID").alias('DOC_SEQUENCE_ID'),
    F.col("row1.DOC_SEQUENCE_VALUE").alias('DOC_SEQUENCE_VALUE'),
    F.col("row1.DOC_CATEGORY_CODE").alias('DOC_CATEGORY_CODE'),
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
    F.col("row1.ATTRIBUTE11").alias('ATTRIBUTE11'),
    F.col("row1.ATTRIBUTE12").alias('ATTRIBUTE12'),
    F.col("row1.ATTRIBUTE13").alias('ATTRIBUTE13'),
    F.col("row1.ATTRIBUTE14").alias('ATTRIBUTE14'),
    F.col("row1.ATTRIBUTE15").alias('ATTRIBUTE15'),
    F.col("row1.ATTRIBUTE_CATEGORY").alias('ATTRIBUTE_CATEGORY'),
    F.col("row1.APPROVAL_STATUS").alias('APPROVAL_STATUS'),
    F.col("row1.APPROVAL_DESCRIPTION").alias('APPROVAL_DESCRIPTION'),
    F.col("row1.INVOICE_DISTRIBUTION_TOTAL").alias('INVOICE_DISTRIBUTION_TOTAL'),
    F.col("row1.POSTING_STATUS").alias('POSTING_STATUS'),
    F.col("row1.PREPAY_FLAG").alias('PREPAY_FLAG'),
    F.col("row1.AUTHORIZED_BY").alias('AUTHORIZED_BY'),
    F.col("row1.CANCELLED_DATE").alias('CANCELLED_DATE'),
    F.col("row1.CANCELLED_BY").alias('CANCELLED_BY'),
    F.col("row1.CANCELLED_AMOUNT").alias('CANCELLED_AMOUNT'),
    F.col("row1.TEMP_CANCELLED_AMOUNT").alias('TEMP_CANCELLED_AMOUNT'),
    F.col("row1.PROJECT_ACCOUNTING_CONTEXT").alias('PROJECT_ACCOUNTING_CONTEXT'),
    F.col("row1.USSGL_TRANSACTION_CODE").alias('USSGL_TRANSACTION_CODE'),
    F.col("row1.USSGL_TRX_CODE_CONTEXT").alias('USSGL_TRX_CODE_CONTEXT'),
    F.col("row1.PROJECT_ID").alias('PROJECT_ID'),
    F.col("row1.TASK_ID").alias('TASK_ID'),
    F.col("row1.EXPENDITURE_TYPE").alias('EXPENDITURE_TYPE'),
    F.col("row1.EXPENDITURE_ITEM_DATE").alias('EXPENDITURE_ITEM_DATE'),
    F.col("row1.PA_QUANTITY").alias('PA_QUANTITY'),
    F.col("row1.EXPENDITURE_ORGANIZATION_ID").alias('EXPENDITURE_ORGANIZATION_ID'),
    F.col("row1.PA_DEFAULT_DIST_CCID").alias('PA_DEFAULT_DIST_CCID'),
    F.col("row1.VENDOR_PREPAY_AMOUNT").alias('VENDOR_PREPAY_AMOUNT'),
    F.col("row1.PAYMENT_AMOUNT_TOTAL").alias('PAYMENT_AMOUNT_TOTAL'),
    F.col("row1.AWT_FLAG").alias('AWT_FLAG'),
    F.col("row1.AWT_GROUP_ID").alias('AWT_GROUP_ID'),
    F.col("row1.REFERENCE_1").alias('REFERENCE_1'),
    F.col("row1.REFERENCE_2").alias('REFERENCE_2'),
    F.col("row1.ORG_ID").alias('ORG_ID'),
    F.col("row1.PRE_WITHHOLDING_AMOUNT").alias('PRE_WITHHOLDING_AMOUNT'),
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
    F.col("row1.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20'),
    F.col("row1.AUTO_TAX_CALC_FLAG").alias('AUTO_TAX_CALC_FLAG'),
    F.col("row1.PAYMENT_CROSS_RATE_TYPE").alias('PAYMENT_CROSS_RATE_TYPE'),
    F.col("row1.PAYMENT_CROSS_RATE_DATE").alias('PAYMENT_CROSS_RATE_DATE'),
    F.col("row1.PAY_CURR_INVOICE_AMOUNT").alias('PAY_CURR_INVOICE_AMOUNT'),
    F.col("row1.MRC_BASE_AMOUNT").alias('MRC_BASE_AMOUNT'),
    F.col("row1.MRC_EXCHANGE_RATE").alias('MRC_EXCHANGE_RATE'),
    F.col("row1.MRC_EXCHANGE_RATE_TYPE").alias('MRC_EXCHANGE_RATE_TYPE'),
    F.col("row1.MRC_EXCHANGE_DATE").alias('MRC_EXCHANGE_DATE'),
    F.col("row1.GL_DATE").alias('GL_DATE'),
    F.col("row1.AWARD_ID").alias('AWARD_ID'),
    F.col("row1.PAID_ON_BEHALF_EMPLOYEE_ID").alias('PAID_ON_BEHALF_EMPLOYEE_ID'),
    F.col("row1.AMT_DUE_CCARD_COMPANY").alias('AMT_DUE_CCARD_COMPANY'),
    F.col("row1.AMT_DUE_EMPLOYEE").alias('AMT_DUE_EMPLOYEE'),
    F.col("row1.APPROVAL_READY_FLAG").alias('APPROVAL_READY_FLAG'),
    F.col("row1.APPROVAL_ITERATION").alias('APPROVAL_ITERATION'),
    F.col("row1.WFAPPROVAL_STATUS").alias('WFAPPROVAL_STATUS'),
    F.col("row1.REQUESTER_ID").alias('REQUESTER_ID'),
    F.col("row1.VALIDATION_REQUEST_ID").alias('VALIDATION_REQUEST_ID'),
    F.col("row1.VALIDATED_TAX_AMOUNT").alias('VALIDATED_TAX_AMOUNT'),
    F.col("row1.QUICK_CREDIT").alias('QUICK_CREDIT'),
    F.col("row1.CREDITED_INVOICE_ID").alias('CREDITED_INVOICE_ID'),
    F.col("row1.DISTRIBUTION_SET_ID").alias('DISTRIBUTION_SET_ID'),
    F.col("row1.APPLICATION_ID").alias('APPLICATION_ID'),
    F.col("row1.PRODUCT_TABLE").alias('PRODUCT_TABLE'),
    F.col("row1.REFERENCE_KEY1").alias('REFERENCE_KEY1'),
    F.col("row1.REFERENCE_KEY2").alias('REFERENCE_KEY2'),
    F.col("row1.REFERENCE_KEY3").alias('REFERENCE_KEY3'),
    F.col("row1.REFERENCE_KEY4").alias('REFERENCE_KEY4'),
    F.col("row1.REFERENCE_KEY5").alias('REFERENCE_KEY5'),
    F.col("row1.TOTAL_TAX_AMOUNT").alias('TOTAL_TAX_AMOUNT'),
    F.col("row1.SELF_ASSESSED_TAX_AMOUNT").alias('SELF_ASSESSED_TAX_AMOUNT'),
    F.col("row1.TAX_RELATED_INVOICE_ID").alias('TAX_RELATED_INVOICE_ID'),
    F.col("row1.TRX_BUSINESS_CATEGORY").alias('TRX_BUSINESS_CATEGORY'),
    F.col("row1.USER_DEFINED_FISC_CLASS").alias('USER_DEFINED_FISC_CLASS'),
    F.col("row1.TAXATION_COUNTRY").alias('TAXATION_COUNTRY'),
    F.col("row1.DOCUMENT_SUB_TYPE").alias('DOCUMENT_SUB_TYPE'),
    F.col("row1.SUPPLIER_TAX_INVOICE_NUMBER").alias('SUPPLIER_TAX_INVOICE_NUMBER'),
    F.col("row1.SUPPLIER_TAX_INVOICE_DATE").alias('SUPPLIER_TAX_INVOICE_DATE'),
    F.col("row1.SUPPLIER_TAX_EXCHANGE_RATE").alias('SUPPLIER_TAX_EXCHANGE_RATE'),
    F.col("row1.TAX_INVOICE_RECORDING_DATE").alias('TAX_INVOICE_RECORDING_DATE'),
    F.col("row1.TAX_INVOICE_INTERNAL_SEQ").alias('TAX_INVOICE_INTERNAL_SEQ'),
    F.col("row1.LEGAL_ENTITY_ID").alias('LEGAL_ENTITY_ID'),
    F.col("row1.HISTORICAL_FLAG").alias('HISTORICAL_FLAG'),
    F.col("row1.FORCE_REVALIDATION_FLAG").alias('FORCE_REVALIDATION_FLAG'),
    F.col("row1.BANK_CHARGE_BEARER").alias('BANK_CHARGE_BEARER'),
    F.col("row1.REMITTANCE_MESSAGE1").alias('REMITTANCE_MESSAGE1'),
    F.col("row1.REMITTANCE_MESSAGE2").alias('REMITTANCE_MESSAGE2'),
    F.col("row1.REMITTANCE_MESSAGE3").alias('REMITTANCE_MESSAGE3'),
    F.col("row1.UNIQUE_REMITTANCE_IDENTIFIER").alias('UNIQUE_REMITTANCE_IDENTIFIER'),
    F.col("row1.URI_CHECK_DIGIT").alias('URI_CHECK_DIGIT'),
    F.col("row1.SETTLEMENT_PRIORITY").alias('SETTLEMENT_PRIORITY'),
    F.col("row1.PAYMENT_REASON_CODE").alias('PAYMENT_REASON_CODE'),
    F.col("row1.PAYMENT_REASON_COMMENTS").alias('PAYMENT_REASON_COMMENTS'),
    F.col("row1.PAYMENT_METHOD_CODE").alias('PAYMENT_METHOD_CODE'),
    F.col("row1.DELIVERY_CHANNEL_CODE").alias('DELIVERY_CHANNEL_CODE'),
    F.col("row1.QUICK_PO_HEADER_ID").alias('QUICK_PO_HEADER_ID'),
    F.col("row1.NET_OF_RETAINAGE_FLAG").alias('NET_OF_RETAINAGE_FLAG'),
    F.col("row1.RELEASE_AMOUNT_NET_OF_TAX").alias('RELEASE_AMOUNT_NET_OF_TAX'),
    F.col("row1.CONTROL_AMOUNT").alias('CONTROL_AMOUNT'),
    F.col("row1.PARTY_ID").alias('PARTY_ID'),
    F.col("row1.PARTY_SITE_ID").alias('PARTY_SITE_ID'),
    F.col("row1.PAY_PROC_TRXN_TYPE_CODE").alias('PAY_PROC_TRXN_TYPE_CODE'),
    F.col("row1.PAYMENT_FUNCTION").alias('PAYMENT_FUNCTION'),
    F.col("row1.CUST_REGISTRATION_CODE").alias('CUST_REGISTRATION_CODE'),
    F.col("row1.CUST_REGISTRATION_NUMBER").alias('CUST_REGISTRATION_NUMBER'),
    F.col("row1.PORT_OF_ENTRY_CODE").alias('PORT_OF_ENTRY_CODE'),
    F.col("row1.EXTERNAL_BANK_ACCOUNT_ID").alias('EXTERNAL_BANK_ACCOUNT_ID'),
    F.col("row1.VENDOR_CONTACT_ID").alias('VENDOR_CONTACT_ID'),
    F.col("row1.INTERNAL_CONTACT_EMAIL").alias('INTERNAL_CONTACT_EMAIL'),
    F.col("row1.DISC_IS_INV_LESS_TAX_FLAG").alias('DISC_IS_INV_LESS_TAX_FLAG'),
    F.col("row1.EXCLUDE_FREIGHT_FROM_DISCOUNT").alias('EXCLUDE_FREIGHT_FROM_DISCOUNT'),
    F.col("row1.PAY_AWT_GROUP_ID").alias('PAY_AWT_GROUP_ID'),
    F.col("row1.ORIGINAL_INVOICE_AMOUNT").alias('ORIGINAL_INVOICE_AMOUNT'),
    F.col("row1.DISPUTE_REASON").alias('DISPUTE_REASON'),
    F.col("row1.REMIT_TO_SUPPLIER_NAME").alias('REMIT_TO_SUPPLIER_NAME'),
    F.col("row1.REMIT_TO_SUPPLIER_ID").alias('REMIT_TO_SUPPLIER_ID'),
    F.col("row1.REMIT_TO_SUPPLIER_SITE").alias('REMIT_TO_SUPPLIER_SITE'),
    F.col("row1.REMIT_TO_SUPPLIER_SITE_ID").alias('REMIT_TO_SUPPLIER_SITE_ID'),
    F.col("row1.RELATIONSHIP_ID").alias('RELATIONSHIP_ID'),
    F.col("row1.PO_MATCHED_FLAG").alias('PO_MATCHED_FLAG'),
    F.col("row1.VALIDATION_WORKER_ID").alias('VALIDATION_WORKER_ID')
)
    # --- tPostgresqlOutput tDBOutput_7 (output)
    _t = f"nivabupa_{env}_beacon_catalog.nivabupa_beacon_raw.{context.targettablename}"
    create_table_if_not_exists(df_out1.select(F.col("etl_load_date").alias("etl_load_date"), F.col("INVOICE_ID").alias("INVOICE_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("VENDOR_ID").alias("VENDOR_ID"), F.col("INVOICE_NUM").alias("INVOICE_NUM"), F.col("SET_OF_BOOKS_ID").alias("SET_OF_BOOKS_ID"), F.col("INVOICE_CURRENCY_CODE").alias("INVOICE_CURRENCY_CODE"), F.col("PAYMENT_CURRENCY_CODE").alias("PAYMENT_CURRENCY_CODE"), F.col("PAYMENT_CROSS_RATE").alias("PAYMENT_CROSS_RATE"), F.col("INVOICE_AMOUNT").alias("INVOICE_AMOUNT"), F.col("VENDOR_SITE_ID").alias("VENDOR_SITE_ID"), F.col("AMOUNT_PAID").alias("AMOUNT_PAID"), F.col("DISCOUNT_AMOUNT_TAKEN").alias("DISCOUNT_AMOUNT_TAKEN"), F.col("INVOICE_DATE").alias("INVOICE_DATE"), F.col("SOURCE").alias("SOURCE"), F.col("INVOICE_TYPE_LOOKUP_CODE").alias("INVOICE_TYPE_LOOKUP_CODE"), F.col("DESCRIPTION").alias("DESCRIPTION"), F.col("BATCH_ID").alias("BATCH_ID"), F.col("AMOUNT_APPLICABLE_TO_DISCOUNT").alias("AMOUNT_APPLICABLE_TO_DISCOUNT"), F.col("TAX_AMOUNT").alias("TAX_AMOUNT"), F.col("TERMS_ID").alias("TERMS_ID"), F.col("TERMS_DATE").alias("TERMS_DATE"), F.col("PAYMENT_METHOD_LOOKUP_CODE").alias("PAYMENT_METHOD_LOOKUP_CODE"), F.col("PAY_GROUP_LOOKUP_CODE").alias("PAY_GROUP_LOOKUP_CODE"), F.col("ACCTS_PAY_CODE_COMBINATION_ID").alias("ACCTS_PAY_CODE_COMBINATION_ID"), F.col("PAYMENT_STATUS_FLAG").alias("PAYMENT_STATUS_FLAG"), F.col("CREATION_DATE").alias("CREATION_DATE"), F.col("CREATED_BY").alias("CREATED_BY"), F.col("BASE_AMOUNT").alias("BASE_AMOUNT"), F.col("VAT_CODE").alias("VAT_CODE"), F.col("LAST_UPDATE_LOGIN").alias("LAST_UPDATE_LOGIN"), F.col("EXCLUSIVE_PAYMENT_FLAG").alias("EXCLUSIVE_PAYMENT_FLAG"), F.col("PO_HEADER_ID").alias("PO_HEADER_ID"), F.col("FREIGHT_AMOUNT").alias("FREIGHT_AMOUNT"), F.col("GOODS_RECEIVED_DATE").alias("GOODS_RECEIVED_DATE"), F.col("INVOICE_RECEIVED_DATE").alias("INVOICE_RECEIVED_DATE"), F.col("VOUCHER_NUM").alias("VOUCHER_NUM"), F.col("APPROVED_AMOUNT").alias("APPROVED_AMOUNT"), F.col("RECURRING_PAYMENT_ID").alias("RECURRING_PAYMENT_ID"), F.col("EXCHANGE_RATE").alias("EXCHANGE_RATE"), F.col("EXCHANGE_RATE_TYPE").alias("EXCHANGE_RATE_TYPE"), F.col("EXCHANGE_DATE").alias("EXCHANGE_DATE"), F.col("EARLIEST_SETTLEMENT_DATE").alias("EARLIEST_SETTLEMENT_DATE"), F.col("ORIGINAL_PREPAYMENT_AMOUNT").alias("ORIGINAL_PREPAYMENT_AMOUNT"), F.col("DOC_SEQUENCE_ID").alias("DOC_SEQUENCE_ID"), F.col("DOC_SEQUENCE_VALUE").alias("DOC_SEQUENCE_VALUE"), F.col("DOC_CATEGORY_CODE").alias("DOC_CATEGORY_CODE"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("ATTRIBUTE11").alias("ATTRIBUTE11"), F.col("ATTRIBUTE12").alias("ATTRIBUTE12"), F.col("ATTRIBUTE13").alias("ATTRIBUTE13"), F.col("ATTRIBUTE14").alias("ATTRIBUTE14"), F.col("ATTRIBUTE15").alias("ATTRIBUTE15"), F.col("ATTRIBUTE_CATEGORY").alias("ATTRIBUTE_CATEGORY"), F.col("APPROVAL_STATUS").alias("APPROVAL_STATUS"), F.col("APPROVAL_DESCRIPTION").alias("APPROVAL_DESCRIPTION"), F.col("INVOICE_DISTRIBUTION_TOTAL").alias("INVOICE_DISTRIBUTION_TOTAL"), F.col("POSTING_STATUS").alias("POSTING_STATUS"), F.col("PREPAY_FLAG").alias("PREPAY_FLAG"), F.col("AUTHORIZED_BY").alias("AUTHORIZED_BY"), F.col("CANCELLED_DATE").alias("CANCELLED_DATE"), F.col("CANCELLED_BY").alias("CANCELLED_BY"), F.col("CANCELLED_AMOUNT").alias("CANCELLED_AMOUNT"), F.col("TEMP_CANCELLED_AMOUNT").alias("TEMP_CANCELLED_AMOUNT"), F.col("PROJECT_ACCOUNTING_CONTEXT").alias("PROJECT_ACCOUNTING_CONTEXT"), F.col("USSGL_TRANSACTION_CODE").alias("USSGL_TRANSACTION_CODE"), F.col("USSGL_TRX_CODE_CONTEXT").alias("USSGL_TRX_CODE_CONTEXT"), F.col("PROJECT_ID").alias("PROJECT_ID"), F.col("TASK_ID").alias("TASK_ID"), F.col("EXPENDITURE_TYPE").alias("EXPENDITURE_TYPE"), F.col("EXPENDITURE_ITEM_DATE").alias("EXPENDITURE_ITEM_DATE"), F.col("PA_QUANTITY").alias("PA_QUANTITY"), F.col("EXPENDITURE_ORGANIZATION_ID").alias("EXPENDITURE_ORGANIZATION_ID"), F.col("PA_DEFAULT_DIST_CCID").alias("PA_DEFAULT_DIST_CCID"), F.col("VENDOR_PREPAY_AMOUNT").alias("VENDOR_PREPAY_AMOUNT"), F.col("PAYMENT_AMOUNT_TOTAL").alias("PAYMENT_AMOUNT_TOTAL"), F.col("AWT_FLAG").alias("AWT_FLAG"), F.col("AWT_GROUP_ID").alias("AWT_GROUP_ID"), F.col("REFERENCE_1").alias("REFERENCE_1"), F.col("REFERENCE_2").alias("REFERENCE_2"), F.col("ORG_ID").alias("ORG_ID"), F.col("PRE_WITHHOLDING_AMOUNT").alias("PRE_WITHHOLDING_AMOUNT"), F.col("GLOBAL_ATTRIBUTE_CATEGORY").alias("GLOBAL_ATTRIBUTE_CATEGORY"), F.col("GLOBAL_ATTRIBUTE1").alias("GLOBAL_ATTRIBUTE1"), F.col("GLOBAL_ATTRIBUTE2").alias("GLOBAL_ATTRIBUTE2"), F.col("GLOBAL_ATTRIBUTE3").alias("GLOBAL_ATTRIBUTE3"), F.col("GLOBAL_ATTRIBUTE4").alias("GLOBAL_ATTRIBUTE4"), F.col("GLOBAL_ATTRIBUTE5").alias("GLOBAL_ATTRIBUTE5"), F.col("GLOBAL_ATTRIBUTE6").alias("GLOBAL_ATTRIBUTE6"), F.col("GLOBAL_ATTRIBUTE7").alias("GLOBAL_ATTRIBUTE7"), F.col("GLOBAL_ATTRIBUTE8").alias("GLOBAL_ATTRIBUTE8"), F.col("GLOBAL_ATTRIBUTE9").alias("GLOBAL_ATTRIBUTE9"), F.col("GLOBAL_ATTRIBUTE10").alias("GLOBAL_ATTRIBUTE10"), F.col("GLOBAL_ATTRIBUTE11").alias("GLOBAL_ATTRIBUTE11"), F.col("GLOBAL_ATTRIBUTE12").alias("GLOBAL_ATTRIBUTE12"), F.col("GLOBAL_ATTRIBUTE13").alias("GLOBAL_ATTRIBUTE13"), F.col("GLOBAL_ATTRIBUTE14").alias("GLOBAL_ATTRIBUTE14"), F.col("GLOBAL_ATTRIBUTE15").alias("GLOBAL_ATTRIBUTE15"), F.col("GLOBAL_ATTRIBUTE16").alias("GLOBAL_ATTRIBUTE16"), F.col("GLOBAL_ATTRIBUTE17").alias("GLOBAL_ATTRIBUTE17"), F.col("GLOBAL_ATTRIBUTE18").alias("GLOBAL_ATTRIBUTE18"), F.col("GLOBAL_ATTRIBUTE19").alias("GLOBAL_ATTRIBUTE19"), F.col("GLOBAL_ATTRIBUTE20").alias("GLOBAL_ATTRIBUTE20"), F.col("AUTO_TAX_CALC_FLAG").alias("AUTO_TAX_CALC_FLAG"), F.col("PAYMENT_CROSS_RATE_TYPE").alias("PAYMENT_CROSS_RATE_TYPE"), F.col("PAYMENT_CROSS_RATE_DATE").alias("PAYMENT_CROSS_RATE_DATE"), F.col("PAY_CURR_INVOICE_AMOUNT").alias("PAY_CURR_INVOICE_AMOUNT"), F.col("MRC_BASE_AMOUNT").alias("MRC_BASE_AMOUNT"), F.col("MRC_EXCHANGE_RATE").alias("MRC_EXCHANGE_RATE"), F.col("MRC_EXCHANGE_RATE_TYPE").alias("MRC_EXCHANGE_RATE_TYPE"), F.col("MRC_EXCHANGE_DATE").alias("MRC_EXCHANGE_DATE"), F.col("GL_DATE").alias("GL_DATE"), F.col("AWARD_ID").alias("AWARD_ID"), F.col("PAID_ON_BEHALF_EMPLOYEE_ID").alias("PAID_ON_BEHALF_EMPLOYEE_ID"), F.col("AMT_DUE_CCARD_COMPANY").alias("AMT_DUE_CCARD_COMPANY"), F.col("AMT_DUE_EMPLOYEE").alias("AMT_DUE_EMPLOYEE"), F.col("APPROVAL_READY_FLAG").alias("APPROVAL_READY_FLAG"), F.col("APPROVAL_ITERATION").alias("APPROVAL_ITERATION"), F.col("WFAPPROVAL_STATUS").alias("WFAPPROVAL_STATUS"), F.col("REQUESTER_ID").alias("REQUESTER_ID"), F.col("VALIDATION_REQUEST_ID").alias("VALIDATION_REQUEST_ID"), F.col("VALIDATED_TAX_AMOUNT").alias("VALIDATED_TAX_AMOUNT"), F.col("QUICK_CREDIT").alias("QUICK_CREDIT"), F.col("CREDITED_INVOICE_ID").alias("CREDITED_INVOICE_ID"), F.col("DISTRIBUTION_SET_ID").alias("DISTRIBUTION_SET_ID"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("PRODUCT_TABLE").alias("PRODUCT_TABLE"), F.col("REFERENCE_KEY1").alias("REFERENCE_KEY1"), F.col("REFERENCE_KEY2").alias("REFERENCE_KEY2"), F.col("REFERENCE_KEY3").alias("REFERENCE_KEY3"), F.col("REFERENCE_KEY4").alias("REFERENCE_KEY4"), F.col("REFERENCE_KEY5").alias("REFERENCE_KEY5"), F.col("TOTAL_TAX_AMOUNT").alias("TOTAL_TAX_AMOUNT"), F.col("SELF_ASSESSED_TAX_AMOUNT").alias("SELF_ASSESSED_TAX_AMOUNT"), F.col("TAX_RELATED_INVOICE_ID").alias("TAX_RELATED_INVOICE_ID"), F.col("TRX_BUSINESS_CATEGORY").alias("TRX_BUSINESS_CATEGORY"), F.col("USER_DEFINED_FISC_CLASS").alias("USER_DEFINED_FISC_CLASS"), F.col("TAXATION_COUNTRY").alias("TAXATION_COUNTRY"), F.col("DOCUMENT_SUB_TYPE").alias("DOCUMENT_SUB_TYPE"), F.col("SUPPLIER_TAX_INVOICE_NUMBER").alias("SUPPLIER_TAX_INVOICE_NUMBER"), F.col("SUPPLIER_TAX_INVOICE_DATE").alias("SUPPLIER_TAX_INVOICE_DATE"), F.col("SUPPLIER_TAX_EXCHANGE_RATE").alias("SUPPLIER_TAX_EXCHANGE_RATE"), F.col("TAX_INVOICE_RECORDING_DATE").alias("TAX_INVOICE_RECORDING_DATE"), F.col("TAX_INVOICE_INTERNAL_SEQ").alias("TAX_INVOICE_INTERNAL_SEQ"), F.col("LEGAL_ENTITY_ID").alias("LEGAL_ENTITY_ID"), F.col("HISTORICAL_FLAG").alias("HISTORICAL_FLAG"), F.col("FORCE_REVALIDATION_FLAG").alias("FORCE_REVALIDATION_FLAG"), F.col("BANK_CHARGE_BEARER").alias("BANK_CHARGE_BEARER"), F.col("REMITTANCE_MESSAGE1").alias("REMITTANCE_MESSAGE1"), F.col("REMITTANCE_MESSAGE2").alias("REMITTANCE_MESSAGE2"), F.col("REMITTANCE_MESSAGE3").alias("REMITTANCE_MESSAGE3"), F.col("UNIQUE_REMITTANCE_IDENTIFIER").alias("UNIQUE_REMITTANCE_IDENTIFIER"), F.col("URI_CHECK_DIGIT").alias("URI_CHECK_DIGIT"), F.col("SETTLEMENT_PRIORITY").alias("SETTLEMENT_PRIORITY"), F.col("PAYMENT_REASON_CODE").alias("PAYMENT_REASON_CODE"), F.col("PAYMENT_REASON_COMMENTS").alias("PAYMENT_REASON_COMMENTS"), F.col("PAYMENT_METHOD_CODE").alias("PAYMENT_METHOD_CODE"), F.col("DELIVERY_CHANNEL_CODE").alias("DELIVERY_CHANNEL_CODE"), F.col("QUICK_PO_HEADER_ID").alias("QUICK_PO_HEADER_ID"), F.col("NET_OF_RETAINAGE_FLAG").alias("NET_OF_RETAINAGE_FLAG"), F.col("RELEASE_AMOUNT_NET_OF_TAX").alias("RELEASE_AMOUNT_NET_OF_TAX"), F.col("CONTROL_AMOUNT").alias("CONTROL_AMOUNT"), F.col("PARTY_ID").alias("PARTY_ID"), F.col("PARTY_SITE_ID").alias("PARTY_SITE_ID"), F.col("PAY_PROC_TRXN_TYPE_CODE").alias("PAY_PROC_TRXN_TYPE_CODE"), F.col("PAYMENT_FUNCTION").alias("PAYMENT_FUNCTION"), F.col("CUST_REGISTRATION_CODE").alias("CUST_REGISTRATION_CODE"), F.col("CUST_REGISTRATION_NUMBER").alias("CUST_REGISTRATION_NUMBER"), F.col("PORT_OF_ENTRY_CODE").alias("PORT_OF_ENTRY_CODE"), F.col("EXTERNAL_BANK_ACCOUNT_ID").alias("EXTERNAL_BANK_ACCOUNT_ID"), F.col("VENDOR_CONTACT_ID").alias("VENDOR_CONTACT_ID"), F.col("INTERNAL_CONTACT_EMAIL").alias("INTERNAL_CONTACT_EMAIL"), F.col("DISC_IS_INV_LESS_TAX_FLAG").alias("DISC_IS_INV_LESS_TAX_FLAG"), F.col("EXCLUDE_FREIGHT_FROM_DISCOUNT").alias("EXCLUDE_FREIGHT_FROM_DISCOUNT"), F.col("PAY_AWT_GROUP_ID").alias("PAY_AWT_GROUP_ID"), F.col("ORIGINAL_INVOICE_AMOUNT").alias("ORIGINAL_INVOICE_AMOUNT"), F.col("DISPUTE_REASON").alias("DISPUTE_REASON"), F.col("REMIT_TO_SUPPLIER_NAME").alias("REMIT_TO_SUPPLIER_NAME"), F.col("REMIT_TO_SUPPLIER_ID").alias("REMIT_TO_SUPPLIER_ID"), F.col("REMIT_TO_SUPPLIER_SITE").alias("REMIT_TO_SUPPLIER_SITE"), F.col("REMIT_TO_SUPPLIER_SITE_ID").alias("REMIT_TO_SUPPLIER_SITE_ID"), F.col("RELATIONSHIP_ID").alias("RELATIONSHIP_ID"), F.col("PO_MATCHED_FLAG").alias("PO_MATCHED_FLAG"), F.col("VALIDATION_WORKER_ID").alias("VALIDATION_WORKER_ID")), _t)
    _res = write_delta(df_out1.select(F.col("etl_load_date").alias("etl_load_date"), F.col("INVOICE_ID").alias("INVOICE_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("VENDOR_ID").alias("VENDOR_ID"), F.col("INVOICE_NUM").alias("INVOICE_NUM"), F.col("SET_OF_BOOKS_ID").alias("SET_OF_BOOKS_ID"), F.col("INVOICE_CURRENCY_CODE").alias("INVOICE_CURRENCY_CODE"), F.col("PAYMENT_CURRENCY_CODE").alias("PAYMENT_CURRENCY_CODE"), F.col("PAYMENT_CROSS_RATE").alias("PAYMENT_CROSS_RATE"), F.col("INVOICE_AMOUNT").alias("INVOICE_AMOUNT"), F.col("VENDOR_SITE_ID").alias("VENDOR_SITE_ID"), F.col("AMOUNT_PAID").alias("AMOUNT_PAID"), F.col("DISCOUNT_AMOUNT_TAKEN").alias("DISCOUNT_AMOUNT_TAKEN"), F.col("INVOICE_DATE").alias("INVOICE_DATE"), F.col("SOURCE").alias("SOURCE"), F.col("INVOICE_TYPE_LOOKUP_CODE").alias("INVOICE_TYPE_LOOKUP_CODE"), F.col("DESCRIPTION").alias("DESCRIPTION"), F.col("BATCH_ID").alias("BATCH_ID"), F.col("AMOUNT_APPLICABLE_TO_DISCOUNT").alias("AMOUNT_APPLICABLE_TO_DISCOUNT"), F.col("TAX_AMOUNT").alias("TAX_AMOUNT"), F.col("TERMS_ID").alias("TERMS_ID"), F.col("TERMS_DATE").alias("TERMS_DATE"), F.col("PAYMENT_METHOD_LOOKUP_CODE").alias("PAYMENT_METHOD_LOOKUP_CODE"), F.col("PAY_GROUP_LOOKUP_CODE").alias("PAY_GROUP_LOOKUP_CODE"), F.col("ACCTS_PAY_CODE_COMBINATION_ID").alias("ACCTS_PAY_CODE_COMBINATION_ID"), F.col("PAYMENT_STATUS_FLAG").alias("PAYMENT_STATUS_FLAG"), F.col("CREATION_DATE").alias("CREATION_DATE"), F.col("CREATED_BY").alias("CREATED_BY"), F.col("BASE_AMOUNT").alias("BASE_AMOUNT"), F.col("VAT_CODE").alias("VAT_CODE"), F.col("LAST_UPDATE_LOGIN").alias("LAST_UPDATE_LOGIN"), F.col("EXCLUSIVE_PAYMENT_FLAG").alias("EXCLUSIVE_PAYMENT_FLAG"), F.col("PO_HEADER_ID").alias("PO_HEADER_ID"), F.col("FREIGHT_AMOUNT").alias("FREIGHT_AMOUNT"), F.col("GOODS_RECEIVED_DATE").alias("GOODS_RECEIVED_DATE"), F.col("INVOICE_RECEIVED_DATE").alias("INVOICE_RECEIVED_DATE"), F.col("VOUCHER_NUM").alias("VOUCHER_NUM"), F.col("APPROVED_AMOUNT").alias("APPROVED_AMOUNT"), F.col("RECURRING_PAYMENT_ID").alias("RECURRING_PAYMENT_ID"), F.col("EXCHANGE_RATE").alias("EXCHANGE_RATE"), F.col("EXCHANGE_RATE_TYPE").alias("EXCHANGE_RATE_TYPE"), F.col("EXCHANGE_DATE").alias("EXCHANGE_DATE"), F.col("EARLIEST_SETTLEMENT_DATE").alias("EARLIEST_SETTLEMENT_DATE"), F.col("ORIGINAL_PREPAYMENT_AMOUNT").alias("ORIGINAL_PREPAYMENT_AMOUNT"), F.col("DOC_SEQUENCE_ID").alias("DOC_SEQUENCE_ID"), F.col("DOC_SEQUENCE_VALUE").alias("DOC_SEQUENCE_VALUE"), F.col("DOC_CATEGORY_CODE").alias("DOC_CATEGORY_CODE"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("ATTRIBUTE11").alias("ATTRIBUTE11"), F.col("ATTRIBUTE12").alias("ATTRIBUTE12"), F.col("ATTRIBUTE13").alias("ATTRIBUTE13"), F.col("ATTRIBUTE14").alias("ATTRIBUTE14"), F.col("ATTRIBUTE15").alias("ATTRIBUTE15"), F.col("ATTRIBUTE_CATEGORY").alias("ATTRIBUTE_CATEGORY"), F.col("APPROVAL_STATUS").alias("APPROVAL_STATUS"), F.col("APPROVAL_DESCRIPTION").alias("APPROVAL_DESCRIPTION"), F.col("INVOICE_DISTRIBUTION_TOTAL").alias("INVOICE_DISTRIBUTION_TOTAL"), F.col("POSTING_STATUS").alias("POSTING_STATUS"), F.col("PREPAY_FLAG").alias("PREPAY_FLAG"), F.col("AUTHORIZED_BY").alias("AUTHORIZED_BY"), F.col("CANCELLED_DATE").alias("CANCELLED_DATE"), F.col("CANCELLED_BY").alias("CANCELLED_BY"), F.col("CANCELLED_AMOUNT").alias("CANCELLED_AMOUNT"), F.col("TEMP_CANCELLED_AMOUNT").alias("TEMP_CANCELLED_AMOUNT"), F.col("PROJECT_ACCOUNTING_CONTEXT").alias("PROJECT_ACCOUNTING_CONTEXT"), F.col("USSGL_TRANSACTION_CODE").alias("USSGL_TRANSACTION_CODE"), F.col("USSGL_TRX_CODE_CONTEXT").alias("USSGL_TRX_CODE_CONTEXT"), F.col("PROJECT_ID").alias("PROJECT_ID"), F.col("TASK_ID").alias("TASK_ID"), F.col("EXPENDITURE_TYPE").alias("EXPENDITURE_TYPE"), F.col("EXPENDITURE_ITEM_DATE").alias("EXPENDITURE_ITEM_DATE"), F.col("PA_QUANTITY").alias("PA_QUANTITY"), F.col("EXPENDITURE_ORGANIZATION_ID").alias("EXPENDITURE_ORGANIZATION_ID"), F.col("PA_DEFAULT_DIST_CCID").alias("PA_DEFAULT_DIST_CCID"), F.col("VENDOR_PREPAY_AMOUNT").alias("VENDOR_PREPAY_AMOUNT"), F.col("PAYMENT_AMOUNT_TOTAL").alias("PAYMENT_AMOUNT_TOTAL"), F.col("AWT_FLAG").alias("AWT_FLAG"), F.col("AWT_GROUP_ID").alias("AWT_GROUP_ID"), F.col("REFERENCE_1").alias("REFERENCE_1"), F.col("REFERENCE_2").alias("REFERENCE_2"), F.col("ORG_ID").alias("ORG_ID"), F.col("PRE_WITHHOLDING_AMOUNT").alias("PRE_WITHHOLDING_AMOUNT"), F.col("GLOBAL_ATTRIBUTE_CATEGORY").alias("GLOBAL_ATTRIBUTE_CATEGORY"), F.col("GLOBAL_ATTRIBUTE1").alias("GLOBAL_ATTRIBUTE1"), F.col("GLOBAL_ATTRIBUTE2").alias("GLOBAL_ATTRIBUTE2"), F.col("GLOBAL_ATTRIBUTE3").alias("GLOBAL_ATTRIBUTE3"), F.col("GLOBAL_ATTRIBUTE4").alias("GLOBAL_ATTRIBUTE4"), F.col("GLOBAL_ATTRIBUTE5").alias("GLOBAL_ATTRIBUTE5"), F.col("GLOBAL_ATTRIBUTE6").alias("GLOBAL_ATTRIBUTE6"), F.col("GLOBAL_ATTRIBUTE7").alias("GLOBAL_ATTRIBUTE7"), F.col("GLOBAL_ATTRIBUTE8").alias("GLOBAL_ATTRIBUTE8"), F.col("GLOBAL_ATTRIBUTE9").alias("GLOBAL_ATTRIBUTE9"), F.col("GLOBAL_ATTRIBUTE10").alias("GLOBAL_ATTRIBUTE10"), F.col("GLOBAL_ATTRIBUTE11").alias("GLOBAL_ATTRIBUTE11"), F.col("GLOBAL_ATTRIBUTE12").alias("GLOBAL_ATTRIBUTE12"), F.col("GLOBAL_ATTRIBUTE13").alias("GLOBAL_ATTRIBUTE13"), F.col("GLOBAL_ATTRIBUTE14").alias("GLOBAL_ATTRIBUTE14"), F.col("GLOBAL_ATTRIBUTE15").alias("GLOBAL_ATTRIBUTE15"), F.col("GLOBAL_ATTRIBUTE16").alias("GLOBAL_ATTRIBUTE16"), F.col("GLOBAL_ATTRIBUTE17").alias("GLOBAL_ATTRIBUTE17"), F.col("GLOBAL_ATTRIBUTE18").alias("GLOBAL_ATTRIBUTE18"), F.col("GLOBAL_ATTRIBUTE19").alias("GLOBAL_ATTRIBUTE19"), F.col("GLOBAL_ATTRIBUTE20").alias("GLOBAL_ATTRIBUTE20"), F.col("AUTO_TAX_CALC_FLAG").alias("AUTO_TAX_CALC_FLAG"), F.col("PAYMENT_CROSS_RATE_TYPE").alias("PAYMENT_CROSS_RATE_TYPE"), F.col("PAYMENT_CROSS_RATE_DATE").alias("PAYMENT_CROSS_RATE_DATE"), F.col("PAY_CURR_INVOICE_AMOUNT").alias("PAY_CURR_INVOICE_AMOUNT"), F.col("MRC_BASE_AMOUNT").alias("MRC_BASE_AMOUNT"), F.col("MRC_EXCHANGE_RATE").alias("MRC_EXCHANGE_RATE"), F.col("MRC_EXCHANGE_RATE_TYPE").alias("MRC_EXCHANGE_RATE_TYPE"), F.col("MRC_EXCHANGE_DATE").alias("MRC_EXCHANGE_DATE"), F.col("GL_DATE").alias("GL_DATE"), F.col("AWARD_ID").alias("AWARD_ID"), F.col("PAID_ON_BEHALF_EMPLOYEE_ID").alias("PAID_ON_BEHALF_EMPLOYEE_ID"), F.col("AMT_DUE_CCARD_COMPANY").alias("AMT_DUE_CCARD_COMPANY"), F.col("AMT_DUE_EMPLOYEE").alias("AMT_DUE_EMPLOYEE"), F.col("APPROVAL_READY_FLAG").alias("APPROVAL_READY_FLAG"), F.col("APPROVAL_ITERATION").alias("APPROVAL_ITERATION"), F.col("WFAPPROVAL_STATUS").alias("WFAPPROVAL_STATUS"), F.col("REQUESTER_ID").alias("REQUESTER_ID"), F.col("VALIDATION_REQUEST_ID").alias("VALIDATION_REQUEST_ID"), F.col("VALIDATED_TAX_AMOUNT").alias("VALIDATED_TAX_AMOUNT"), F.col("QUICK_CREDIT").alias("QUICK_CREDIT"), F.col("CREDITED_INVOICE_ID").alias("CREDITED_INVOICE_ID"), F.col("DISTRIBUTION_SET_ID").alias("DISTRIBUTION_SET_ID"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("PRODUCT_TABLE").alias("PRODUCT_TABLE"), F.col("REFERENCE_KEY1").alias("REFERENCE_KEY1"), F.col("REFERENCE_KEY2").alias("REFERENCE_KEY2"), F.col("REFERENCE_KEY3").alias("REFERENCE_KEY3"), F.col("REFERENCE_KEY4").alias("REFERENCE_KEY4"), F.col("REFERENCE_KEY5").alias("REFERENCE_KEY5"), F.col("TOTAL_TAX_AMOUNT").alias("TOTAL_TAX_AMOUNT"), F.col("SELF_ASSESSED_TAX_AMOUNT").alias("SELF_ASSESSED_TAX_AMOUNT"), F.col("TAX_RELATED_INVOICE_ID").alias("TAX_RELATED_INVOICE_ID"), F.col("TRX_BUSINESS_CATEGORY").alias("TRX_BUSINESS_CATEGORY"), F.col("USER_DEFINED_FISC_CLASS").alias("USER_DEFINED_FISC_CLASS"), F.col("TAXATION_COUNTRY").alias("TAXATION_COUNTRY"), F.col("DOCUMENT_SUB_TYPE").alias("DOCUMENT_SUB_TYPE"), F.col("SUPPLIER_TAX_INVOICE_NUMBER").alias("SUPPLIER_TAX_INVOICE_NUMBER"), F.col("SUPPLIER_TAX_INVOICE_DATE").alias("SUPPLIER_TAX_INVOICE_DATE"), F.col("SUPPLIER_TAX_EXCHANGE_RATE").alias("SUPPLIER_TAX_EXCHANGE_RATE"), F.col("TAX_INVOICE_RECORDING_DATE").alias("TAX_INVOICE_RECORDING_DATE"), F.col("TAX_INVOICE_INTERNAL_SEQ").alias("TAX_INVOICE_INTERNAL_SEQ"), F.col("LEGAL_ENTITY_ID").alias("LEGAL_ENTITY_ID"), F.col("HISTORICAL_FLAG").alias("HISTORICAL_FLAG"), F.col("FORCE_REVALIDATION_FLAG").alias("FORCE_REVALIDATION_FLAG"), F.col("BANK_CHARGE_BEARER").alias("BANK_CHARGE_BEARER"), F.col("REMITTANCE_MESSAGE1").alias("REMITTANCE_MESSAGE1"), F.col("REMITTANCE_MESSAGE2").alias("REMITTANCE_MESSAGE2"), F.col("REMITTANCE_MESSAGE3").alias("REMITTANCE_MESSAGE3"), F.col("UNIQUE_REMITTANCE_IDENTIFIER").alias("UNIQUE_REMITTANCE_IDENTIFIER"), F.col("URI_CHECK_DIGIT").alias("URI_CHECK_DIGIT"), F.col("SETTLEMENT_PRIORITY").alias("SETTLEMENT_PRIORITY"), F.col("PAYMENT_REASON_CODE").alias("PAYMENT_REASON_CODE"), F.col("PAYMENT_REASON_COMMENTS").alias("PAYMENT_REASON_COMMENTS"), F.col("PAYMENT_METHOD_CODE").alias("PAYMENT_METHOD_CODE"), F.col("DELIVERY_CHANNEL_CODE").alias("DELIVERY_CHANNEL_CODE"), F.col("QUICK_PO_HEADER_ID").alias("QUICK_PO_HEADER_ID"), F.col("NET_OF_RETAINAGE_FLAG").alias("NET_OF_RETAINAGE_FLAG"), F.col("RELEASE_AMOUNT_NET_OF_TAX").alias("RELEASE_AMOUNT_NET_OF_TAX"), F.col("CONTROL_AMOUNT").alias("CONTROL_AMOUNT"), F.col("PARTY_ID").alias("PARTY_ID"), F.col("PARTY_SITE_ID").alias("PARTY_SITE_ID"), F.col("PAY_PROC_TRXN_TYPE_CODE").alias("PAY_PROC_TRXN_TYPE_CODE"), F.col("PAYMENT_FUNCTION").alias("PAYMENT_FUNCTION"), F.col("CUST_REGISTRATION_CODE").alias("CUST_REGISTRATION_CODE"), F.col("CUST_REGISTRATION_NUMBER").alias("CUST_REGISTRATION_NUMBER"), F.col("PORT_OF_ENTRY_CODE").alias("PORT_OF_ENTRY_CODE"), F.col("EXTERNAL_BANK_ACCOUNT_ID").alias("EXTERNAL_BANK_ACCOUNT_ID"), F.col("VENDOR_CONTACT_ID").alias("VENDOR_CONTACT_ID"), F.col("INTERNAL_CONTACT_EMAIL").alias("INTERNAL_CONTACT_EMAIL"), F.col("DISC_IS_INV_LESS_TAX_FLAG").alias("DISC_IS_INV_LESS_TAX_FLAG"), F.col("EXCLUDE_FREIGHT_FROM_DISCOUNT").alias("EXCLUDE_FREIGHT_FROM_DISCOUNT"), F.col("PAY_AWT_GROUP_ID").alias("PAY_AWT_GROUP_ID"), F.col("ORIGINAL_INVOICE_AMOUNT").alias("ORIGINAL_INVOICE_AMOUNT"), F.col("DISPUTE_REASON").alias("DISPUTE_REASON"), F.col("REMIT_TO_SUPPLIER_NAME").alias("REMIT_TO_SUPPLIER_NAME"), F.col("REMIT_TO_SUPPLIER_ID").alias("REMIT_TO_SUPPLIER_ID"), F.col("REMIT_TO_SUPPLIER_SITE").alias("REMIT_TO_SUPPLIER_SITE"), F.col("REMIT_TO_SUPPLIER_SITE_ID").alias("REMIT_TO_SUPPLIER_SITE_ID"), F.col("RELATIONSHIP_ID").alias("RELATIONSHIP_ID"), F.col("PO_MATCHED_FLAG").alias("PO_MATCHED_FLAG"), F.col("VALIDATION_WORKER_ID").alias("VALIDATION_WORKER_ID")), _t, 'INSERT', keys=['INVOICE_ID'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tOracleInput tDBInput_4
    # @@STUB:N3e8a118a84@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N3e8a118a84: tOracleInput tDBInput_4, see todo.json")
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row2.INVOICE_ID").alias('INVOICE_ID'),
    F.col("row2.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row2.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row2.VENDOR_ID").alias('VENDOR_ID'),
    F.col("row2.INVOICE_NUM").alias('INVOICE_NUM'),
    F.col("row2.SET_OF_BOOKS_ID").alias('SET_OF_BOOKS_ID'),
    F.col("row2.INVOICE_CURRENCY_CODE").alias('INVOICE_CURRENCY_CODE'),
    F.col("row2.PAYMENT_CURRENCY_CODE").alias('PAYMENT_CURRENCY_CODE'),
    F.col("row2.PAYMENT_CROSS_RATE").alias('PAYMENT_CROSS_RATE'),
    F.col("row2.INVOICE_AMOUNT").alias('INVOICE_AMOUNT'),
    F.col("row2.VENDOR_SITE_ID").alias('VENDOR_SITE_ID'),
    F.col("row2.AMOUNT_PAID").alias('AMOUNT_PAID'),
    F.col("row2.DISCOUNT_AMOUNT_TAKEN").alias('DISCOUNT_AMOUNT_TAKEN'),
    F.col("row2.INVOICE_DATE").alias('INVOICE_DATE'),
    F.col("row2.SOURCE").alias('SOURCE'),
    F.col("row2.INVOICE_TYPE_LOOKUP_CODE").alias('INVOICE_TYPE_LOOKUP_CODE'),
    F.col("row2.DESCRIPTION").alias('DESCRIPTION'),
    F.col("row2.BATCH_ID").alias('BATCH_ID'),
    F.col("row2.AMOUNT_APPLICABLE_TO_DISCOUNT").alias('AMOUNT_APPLICABLE_TO_DISCOUNT'),
    F.col("row2.TAX_AMOUNT").alias('TAX_AMOUNT'),
    F.col("row2.TERMS_ID").alias('TERMS_ID'),
    F.col("row2.TERMS_DATE").alias('TERMS_DATE'),
    F.col("row2.PAYMENT_METHOD_LOOKUP_CODE").alias('PAYMENT_METHOD_LOOKUP_CODE'),
    F.col("row2.PAY_GROUP_LOOKUP_CODE").alias('PAY_GROUP_LOOKUP_CODE'),
    F.col("row2.ACCTS_PAY_CODE_COMBINATION_ID").alias('ACCTS_PAY_CODE_COMBINATION_ID'),
    F.col("row2.PAYMENT_STATUS_FLAG").alias('PAYMENT_STATUS_FLAG'),
    F.col("row2.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row2.CREATED_BY").alias('CREATED_BY'),
    F.col("row2.BASE_AMOUNT").alias('BASE_AMOUNT'),
    F.col("row2.VAT_CODE").alias('VAT_CODE'),
    F.col("row2.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row2.EXCLUSIVE_PAYMENT_FLAG").alias('EXCLUSIVE_PAYMENT_FLAG'),
    F.col("row2.PO_HEADER_ID").alias('PO_HEADER_ID'),
    F.col("row2.FREIGHT_AMOUNT").alias('FREIGHT_AMOUNT'),
    F.col("row2.GOODS_RECEIVED_DATE").alias('GOODS_RECEIVED_DATE'),
    F.col("row2.INVOICE_RECEIVED_DATE").alias('INVOICE_RECEIVED_DATE'),
    F.col("row2.VOUCHER_NUM").alias('VOUCHER_NUM'),
    F.col("row2.APPROVED_AMOUNT").alias('APPROVED_AMOUNT'),
    F.col("row2.RECURRING_PAYMENT_ID").alias('RECURRING_PAYMENT_ID'),
    F.col("row2.EXCHANGE_RATE").alias('EXCHANGE_RATE'),
    F.col("row2.EXCHANGE_RATE_TYPE").alias('EXCHANGE_RATE_TYPE'),
    F.col("row2.EXCHANGE_DATE").alias('EXCHANGE_DATE'),
    F.col("row2.EARLIEST_SETTLEMENT_DATE").alias('EARLIEST_SETTLEMENT_DATE'),
    F.col("row2.ORIGINAL_PREPAYMENT_AMOUNT").alias('ORIGINAL_PREPAYMENT_AMOUNT'),
    F.col("row2.DOC_SEQUENCE_ID").alias('DOC_SEQUENCE_ID'),
    F.col("row2.DOC_SEQUENCE_VALUE").alias('DOC_SEQUENCE_VALUE'),
    F.col("row2.DOC_CATEGORY_CODE").alias('DOC_CATEGORY_CODE'),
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
    F.col("row2.ATTRIBUTE11").alias('ATTRIBUTE11'),
    F.col("row2.ATTRIBUTE12").alias('ATTRIBUTE12'),
    F.col("row2.ATTRIBUTE13").alias('ATTRIBUTE13'),
    F.col("row2.ATTRIBUTE14").alias('ATTRIBUTE14'),
    F.col("row2.ATTRIBUTE15").alias('ATTRIBUTE15'),
    F.col("row2.ATTRIBUTE_CATEGORY").alias('ATTRIBUTE_CATEGORY'),
    F.col("row2.APPROVAL_STATUS").alias('APPROVAL_STATUS'),
    F.col("row2.APPROVAL_DESCRIPTION").alias('APPROVAL_DESCRIPTION'),
    F.col("row2.INVOICE_DISTRIBUTION_TOTAL").alias('INVOICE_DISTRIBUTION_TOTAL'),
    F.col("row2.POSTING_STATUS").alias('POSTING_STATUS'),
    F.col("row2.PREPAY_FLAG").alias('PREPAY_FLAG'),
    F.col("row2.AUTHORIZED_BY").alias('AUTHORIZED_BY'),
    F.col("row2.CANCELLED_DATE").alias('CANCELLED_DATE'),
    F.col("row2.CANCELLED_BY").alias('CANCELLED_BY'),
    F.col("row2.CANCELLED_AMOUNT").alias('CANCELLED_AMOUNT'),
    F.col("row2.TEMP_CANCELLED_AMOUNT").alias('TEMP_CANCELLED_AMOUNT'),
    F.col("row2.PROJECT_ACCOUNTING_CONTEXT").alias('PROJECT_ACCOUNTING_CONTEXT'),
    F.col("row2.USSGL_TRANSACTION_CODE").alias('USSGL_TRANSACTION_CODE'),
    F.col("row2.USSGL_TRX_CODE_CONTEXT").alias('USSGL_TRX_CODE_CONTEXT'),
    F.col("row2.PROJECT_ID").alias('PROJECT_ID'),
    F.col("row2.TASK_ID").alias('TASK_ID'),
    F.col("row2.EXPENDITURE_TYPE").alias('EXPENDITURE_TYPE'),
    F.col("row2.EXPENDITURE_ITEM_DATE").alias('EXPENDITURE_ITEM_DATE'),
    F.col("row2.PA_QUANTITY").alias('PA_QUANTITY'),
    F.col("row2.EXPENDITURE_ORGANIZATION_ID").alias('EXPENDITURE_ORGANIZATION_ID'),
    F.col("row2.PA_DEFAULT_DIST_CCID").alias('PA_DEFAULT_DIST_CCID'),
    F.col("row2.VENDOR_PREPAY_AMOUNT").alias('VENDOR_PREPAY_AMOUNT'),
    F.col("row2.PAYMENT_AMOUNT_TOTAL").alias('PAYMENT_AMOUNT_TOTAL'),
    F.col("row2.AWT_FLAG").alias('AWT_FLAG'),
    F.col("row2.AWT_GROUP_ID").alias('AWT_GROUP_ID'),
    F.col("row2.REFERENCE_1").alias('REFERENCE_1'),
    F.col("row2.REFERENCE_2").alias('REFERENCE_2'),
    F.col("row2.ORG_ID").alias('ORG_ID'),
    F.col("row2.PRE_WITHHOLDING_AMOUNT").alias('PRE_WITHHOLDING_AMOUNT'),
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
    F.col("row2.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20'),
    F.col("row2.AUTO_TAX_CALC_FLAG").alias('AUTO_TAX_CALC_FLAG'),
    F.col("row2.PAYMENT_CROSS_RATE_TYPE").alias('PAYMENT_CROSS_RATE_TYPE'),
    F.col("row2.PAYMENT_CROSS_RATE_DATE").alias('PAYMENT_CROSS_RATE_DATE'),
    F.col("row2.PAY_CURR_INVOICE_AMOUNT").alias('PAY_CURR_INVOICE_AMOUNT'),
    F.col("row2.MRC_BASE_AMOUNT").alias('MRC_BASE_AMOUNT'),
    F.col("row2.MRC_EXCHANGE_RATE").alias('MRC_EXCHANGE_RATE'),
    F.col("row2.MRC_EXCHANGE_RATE_TYPE").alias('MRC_EXCHANGE_RATE_TYPE'),
    F.col("row2.MRC_EXCHANGE_DATE").alias('MRC_EXCHANGE_DATE'),
    F.col("row2.GL_DATE").alias('GL_DATE'),
    F.col("row2.AWARD_ID").alias('AWARD_ID'),
    F.col("row2.PAID_ON_BEHALF_EMPLOYEE_ID").alias('PAID_ON_BEHALF_EMPLOYEE_ID'),
    F.col("row2.AMT_DUE_CCARD_COMPANY").alias('AMT_DUE_CCARD_COMPANY'),
    F.col("row2.AMT_DUE_EMPLOYEE").alias('AMT_DUE_EMPLOYEE'),
    F.col("row2.APPROVAL_READY_FLAG").alias('APPROVAL_READY_FLAG'),
    F.col("row2.APPROVAL_ITERATION").alias('APPROVAL_ITERATION'),
    F.col("row2.WFAPPROVAL_STATUS").alias('WFAPPROVAL_STATUS'),
    F.col("row2.REQUESTER_ID").alias('REQUESTER_ID'),
    F.col("row2.VALIDATION_REQUEST_ID").alias('VALIDATION_REQUEST_ID'),
    F.col("row2.VALIDATED_TAX_AMOUNT").alias('VALIDATED_TAX_AMOUNT'),
    F.col("row2.QUICK_CREDIT").alias('QUICK_CREDIT'),
    F.col("row2.CREDITED_INVOICE_ID").alias('CREDITED_INVOICE_ID'),
    F.col("row2.DISTRIBUTION_SET_ID").alias('DISTRIBUTION_SET_ID'),
    F.col("row2.APPLICATION_ID").alias('APPLICATION_ID'),
    F.col("row2.PRODUCT_TABLE").alias('PRODUCT_TABLE'),
    F.col("row2.REFERENCE_KEY1").alias('REFERENCE_KEY1'),
    F.col("row2.REFERENCE_KEY2").alias('REFERENCE_KEY2'),
    F.col("row2.REFERENCE_KEY3").alias('REFERENCE_KEY3'),
    F.col("row2.REFERENCE_KEY4").alias('REFERENCE_KEY4'),
    F.col("row2.REFERENCE_KEY5").alias('REFERENCE_KEY5'),
    F.col("row2.TOTAL_TAX_AMOUNT").alias('TOTAL_TAX_AMOUNT'),
    F.col("row2.SELF_ASSESSED_TAX_AMOUNT").alias('SELF_ASSESSED_TAX_AMOUNT'),
    F.col("row2.TAX_RELATED_INVOICE_ID").alias('TAX_RELATED_INVOICE_ID'),
    F.col("row2.TRX_BUSINESS_CATEGORY").alias('TRX_BUSINESS_CATEGORY'),
    F.col("row2.USER_DEFINED_FISC_CLASS").alias('USER_DEFINED_FISC_CLASS'),
    F.col("row2.TAXATION_COUNTRY").alias('TAXATION_COUNTRY'),
    F.col("row2.DOCUMENT_SUB_TYPE").alias('DOCUMENT_SUB_TYPE'),
    F.col("row2.SUPPLIER_TAX_INVOICE_NUMBER").alias('SUPPLIER_TAX_INVOICE_NUMBER'),
    F.col("row2.SUPPLIER_TAX_INVOICE_DATE").alias('SUPPLIER_TAX_INVOICE_DATE'),
    F.col("row2.SUPPLIER_TAX_EXCHANGE_RATE").alias('SUPPLIER_TAX_EXCHANGE_RATE'),
    F.col("row2.TAX_INVOICE_RECORDING_DATE").alias('TAX_INVOICE_RECORDING_DATE'),
    F.col("row2.TAX_INVOICE_INTERNAL_SEQ").alias('TAX_INVOICE_INTERNAL_SEQ'),
    F.col("row2.LEGAL_ENTITY_ID").alias('LEGAL_ENTITY_ID'),
    F.col("row2.HISTORICAL_FLAG").alias('HISTORICAL_FLAG'),
    F.col("row2.FORCE_REVALIDATION_FLAG").alias('FORCE_REVALIDATION_FLAG'),
    F.col("row2.BANK_CHARGE_BEARER").alias('BANK_CHARGE_BEARER'),
    F.col("row2.REMITTANCE_MESSAGE1").alias('REMITTANCE_MESSAGE1'),
    F.col("row2.REMITTANCE_MESSAGE2").alias('REMITTANCE_MESSAGE2'),
    F.col("row2.REMITTANCE_MESSAGE3").alias('REMITTANCE_MESSAGE3'),
    F.col("row2.UNIQUE_REMITTANCE_IDENTIFIER").alias('UNIQUE_REMITTANCE_IDENTIFIER'),
    F.col("row2.URI_CHECK_DIGIT").alias('URI_CHECK_DIGIT'),
    F.col("row2.SETTLEMENT_PRIORITY").alias('SETTLEMENT_PRIORITY'),
    F.col("row2.PAYMENT_REASON_CODE").alias('PAYMENT_REASON_CODE'),
    F.col("row2.PAYMENT_REASON_COMMENTS").alias('PAYMENT_REASON_COMMENTS'),
    F.col("row2.PAYMENT_METHOD_CODE").alias('PAYMENT_METHOD_CODE'),
    F.col("row2.DELIVERY_CHANNEL_CODE").alias('DELIVERY_CHANNEL_CODE'),
    F.col("row2.QUICK_PO_HEADER_ID").alias('QUICK_PO_HEADER_ID'),
    F.col("row2.NET_OF_RETAINAGE_FLAG").alias('NET_OF_RETAINAGE_FLAG'),
    F.col("row2.RELEASE_AMOUNT_NET_OF_TAX").alias('RELEASE_AMOUNT_NET_OF_TAX'),
    F.col("row2.CONTROL_AMOUNT").alias('CONTROL_AMOUNT'),
    F.col("row2.PARTY_ID").alias('PARTY_ID'),
    F.col("row2.PARTY_SITE_ID").alias('PARTY_SITE_ID'),
    F.col("row2.PAY_PROC_TRXN_TYPE_CODE").alias('PAY_PROC_TRXN_TYPE_CODE'),
    F.col("row2.PAYMENT_FUNCTION").alias('PAYMENT_FUNCTION'),
    F.col("row2.CUST_REGISTRATION_CODE").alias('CUST_REGISTRATION_CODE'),
    F.col("row2.CUST_REGISTRATION_NUMBER").alias('CUST_REGISTRATION_NUMBER'),
    F.col("row2.PORT_OF_ENTRY_CODE").alias('PORT_OF_ENTRY_CODE'),
    F.col("row2.EXTERNAL_BANK_ACCOUNT_ID").alias('EXTERNAL_BANK_ACCOUNT_ID'),
    F.col("row2.VENDOR_CONTACT_ID").alias('VENDOR_CONTACT_ID'),
    F.col("row2.INTERNAL_CONTACT_EMAIL").alias('INTERNAL_CONTACT_EMAIL'),
    F.col("row2.DISC_IS_INV_LESS_TAX_FLAG").alias('DISC_IS_INV_LESS_TAX_FLAG'),
    F.col("row2.EXCLUDE_FREIGHT_FROM_DISCOUNT").alias('EXCLUDE_FREIGHT_FROM_DISCOUNT'),
    F.col("row2.PAY_AWT_GROUP_ID").alias('PAY_AWT_GROUP_ID'),
    F.col("row2.ORIGINAL_INVOICE_AMOUNT").alias('ORIGINAL_INVOICE_AMOUNT'),
    F.col("row2.DISPUTE_REASON").alias('DISPUTE_REASON'),
    F.col("row2.REMIT_TO_SUPPLIER_NAME").alias('REMIT_TO_SUPPLIER_NAME'),
    F.col("row2.REMIT_TO_SUPPLIER_ID").alias('REMIT_TO_SUPPLIER_ID'),
    F.col("row2.REMIT_TO_SUPPLIER_SITE").alias('REMIT_TO_SUPPLIER_SITE'),
    F.col("row2.REMIT_TO_SUPPLIER_SITE_ID").alias('REMIT_TO_SUPPLIER_SITE_ID'),
    F.col("row2.RELATIONSHIP_ID").alias('RELATIONSHIP_ID'),
    F.col("row2.PO_MATCHED_FLAG").alias('PO_MATCHED_FLAG'),
    F.col("row2.VALIDATION_WORKER_ID").alias('VALIDATION_WORKER_ID')
)
    # --- tPostgresqlOutput tDBOutput_8 (output)
    _t = f"nivabupa_{env}_beacon_catalog.nivabupa_beacon_raw.{context.targettablename}"
    _res = write_delta(df_out2.select(F.col("etl_load_date").alias("etl_load_date"), F.col("INVOICE_ID").alias("INVOICE_ID"), F.col("LAST_UPDATE_DATE").alias("LAST_UPDATE_DATE"), F.col("LAST_UPDATED_BY").alias("LAST_UPDATED_BY"), F.col("VENDOR_ID").alias("VENDOR_ID"), F.col("INVOICE_NUM").alias("INVOICE_NUM"), F.col("SET_OF_BOOKS_ID").alias("SET_OF_BOOKS_ID"), F.col("INVOICE_CURRENCY_CODE").alias("INVOICE_CURRENCY_CODE"), F.col("PAYMENT_CURRENCY_CODE").alias("PAYMENT_CURRENCY_CODE"), F.col("PAYMENT_CROSS_RATE").alias("PAYMENT_CROSS_RATE"), F.col("INVOICE_AMOUNT").alias("INVOICE_AMOUNT"), F.col("VENDOR_SITE_ID").alias("VENDOR_SITE_ID"), F.col("AMOUNT_PAID").alias("AMOUNT_PAID"), F.col("DISCOUNT_AMOUNT_TAKEN").alias("DISCOUNT_AMOUNT_TAKEN"), F.col("INVOICE_DATE").alias("INVOICE_DATE"), F.col("SOURCE").alias("SOURCE"), F.col("INVOICE_TYPE_LOOKUP_CODE").alias("INVOICE_TYPE_LOOKUP_CODE"), F.col("DESCRIPTION").alias("DESCRIPTION"), F.col("BATCH_ID").alias("BATCH_ID"), F.col("AMOUNT_APPLICABLE_TO_DISCOUNT").alias("AMOUNT_APPLICABLE_TO_DISCOUNT"), F.col("TAX_AMOUNT").alias("TAX_AMOUNT"), F.col("TERMS_ID").alias("TERMS_ID"), F.col("TERMS_DATE").alias("TERMS_DATE"), F.col("PAYMENT_METHOD_LOOKUP_CODE").alias("PAYMENT_METHOD_LOOKUP_CODE"), F.col("PAY_GROUP_LOOKUP_CODE").alias("PAY_GROUP_LOOKUP_CODE"), F.col("ACCTS_PAY_CODE_COMBINATION_ID").alias("ACCTS_PAY_CODE_COMBINATION_ID"), F.col("PAYMENT_STATUS_FLAG").alias("PAYMENT_STATUS_FLAG"), F.col("CREATION_DATE").alias("CREATION_DATE"), F.col("CREATED_BY").alias("CREATED_BY"), F.col("BASE_AMOUNT").alias("BASE_AMOUNT"), F.col("VAT_CODE").alias("VAT_CODE"), F.col("LAST_UPDATE_LOGIN").alias("LAST_UPDATE_LOGIN"), F.col("EXCLUSIVE_PAYMENT_FLAG").alias("EXCLUSIVE_PAYMENT_FLAG"), F.col("PO_HEADER_ID").alias("PO_HEADER_ID"), F.col("FREIGHT_AMOUNT").alias("FREIGHT_AMOUNT"), F.col("GOODS_RECEIVED_DATE").alias("GOODS_RECEIVED_DATE"), F.col("INVOICE_RECEIVED_DATE").alias("INVOICE_RECEIVED_DATE"), F.col("VOUCHER_NUM").alias("VOUCHER_NUM"), F.col("APPROVED_AMOUNT").alias("APPROVED_AMOUNT"), F.col("RECURRING_PAYMENT_ID").alias("RECURRING_PAYMENT_ID"), F.col("EXCHANGE_RATE").alias("EXCHANGE_RATE"), F.col("EXCHANGE_RATE_TYPE").alias("EXCHANGE_RATE_TYPE"), F.col("EXCHANGE_DATE").alias("EXCHANGE_DATE"), F.col("EARLIEST_SETTLEMENT_DATE").alias("EARLIEST_SETTLEMENT_DATE"), F.col("ORIGINAL_PREPAYMENT_AMOUNT").alias("ORIGINAL_PREPAYMENT_AMOUNT"), F.col("DOC_SEQUENCE_ID").alias("DOC_SEQUENCE_ID"), F.col("DOC_SEQUENCE_VALUE").alias("DOC_SEQUENCE_VALUE"), F.col("DOC_CATEGORY_CODE").alias("DOC_CATEGORY_CODE"), F.col("ATTRIBUTE1").alias("ATTRIBUTE1"), F.col("ATTRIBUTE2").alias("ATTRIBUTE2"), F.col("ATTRIBUTE3").alias("ATTRIBUTE3"), F.col("ATTRIBUTE4").alias("ATTRIBUTE4"), F.col("ATTRIBUTE5").alias("ATTRIBUTE5"), F.col("ATTRIBUTE6").alias("ATTRIBUTE6"), F.col("ATTRIBUTE7").alias("ATTRIBUTE7"), F.col("ATTRIBUTE8").alias("ATTRIBUTE8"), F.col("ATTRIBUTE9").alias("ATTRIBUTE9"), F.col("ATTRIBUTE10").alias("ATTRIBUTE10"), F.col("ATTRIBUTE11").alias("ATTRIBUTE11"), F.col("ATTRIBUTE12").alias("ATTRIBUTE12"), F.col("ATTRIBUTE13").alias("ATTRIBUTE13"), F.col("ATTRIBUTE14").alias("ATTRIBUTE14"), F.col("ATTRIBUTE15").alias("ATTRIBUTE15"), F.col("ATTRIBUTE_CATEGORY").alias("ATTRIBUTE_CATEGORY"), F.col("APPROVAL_STATUS").alias("APPROVAL_STATUS"), F.col("APPROVAL_DESCRIPTION").alias("APPROVAL_DESCRIPTION"), F.col("INVOICE_DISTRIBUTION_TOTAL").alias("INVOICE_DISTRIBUTION_TOTAL"), F.col("POSTING_STATUS").alias("POSTING_STATUS"), F.col("PREPAY_FLAG").alias("PREPAY_FLAG"), F.col("AUTHORIZED_BY").alias("AUTHORIZED_BY"), F.col("CANCELLED_DATE").alias("CANCELLED_DATE"), F.col("CANCELLED_BY").alias("CANCELLED_BY"), F.col("CANCELLED_AMOUNT").alias("CANCELLED_AMOUNT"), F.col("TEMP_CANCELLED_AMOUNT").alias("TEMP_CANCELLED_AMOUNT"), F.col("PROJECT_ACCOUNTING_CONTEXT").alias("PROJECT_ACCOUNTING_CONTEXT"), F.col("USSGL_TRANSACTION_CODE").alias("USSGL_TRANSACTION_CODE"), F.col("USSGL_TRX_CODE_CONTEXT").alias("USSGL_TRX_CODE_CONTEXT"), F.col("PROJECT_ID").alias("PROJECT_ID"), F.col("TASK_ID").alias("TASK_ID"), F.col("EXPENDITURE_TYPE").alias("EXPENDITURE_TYPE"), F.col("EXPENDITURE_ITEM_DATE").alias("EXPENDITURE_ITEM_DATE"), F.col("PA_QUANTITY").alias("PA_QUANTITY"), F.col("EXPENDITURE_ORGANIZATION_ID").alias("EXPENDITURE_ORGANIZATION_ID"), F.col("PA_DEFAULT_DIST_CCID").alias("PA_DEFAULT_DIST_CCID"), F.col("VENDOR_PREPAY_AMOUNT").alias("VENDOR_PREPAY_AMOUNT"), F.col("PAYMENT_AMOUNT_TOTAL").alias("PAYMENT_AMOUNT_TOTAL"), F.col("AWT_FLAG").alias("AWT_FLAG"), F.col("AWT_GROUP_ID").alias("AWT_GROUP_ID"), F.col("REFERENCE_1").alias("REFERENCE_1"), F.col("REFERENCE_2").alias("REFERENCE_2"), F.col("ORG_ID").alias("ORG_ID"), F.col("PRE_WITHHOLDING_AMOUNT").alias("PRE_WITHHOLDING_AMOUNT"), F.col("GLOBAL_ATTRIBUTE_CATEGORY").alias("GLOBAL_ATTRIBUTE_CATEGORY"), F.col("GLOBAL_ATTRIBUTE1").alias("GLOBAL_ATTRIBUTE1"), F.col("GLOBAL_ATTRIBUTE2").alias("GLOBAL_ATTRIBUTE2"), F.col("GLOBAL_ATTRIBUTE3").alias("GLOBAL_ATTRIBUTE3"), F.col("GLOBAL_ATTRIBUTE4").alias("GLOBAL_ATTRIBUTE4"), F.col("GLOBAL_ATTRIBUTE5").alias("GLOBAL_ATTRIBUTE5"), F.col("GLOBAL_ATTRIBUTE6").alias("GLOBAL_ATTRIBUTE6"), F.col("GLOBAL_ATTRIBUTE7").alias("GLOBAL_ATTRIBUTE7"), F.col("GLOBAL_ATTRIBUTE8").alias("GLOBAL_ATTRIBUTE8"), F.col("GLOBAL_ATTRIBUTE9").alias("GLOBAL_ATTRIBUTE9"), F.col("GLOBAL_ATTRIBUTE10").alias("GLOBAL_ATTRIBUTE10"), F.col("GLOBAL_ATTRIBUTE11").alias("GLOBAL_ATTRIBUTE11"), F.col("GLOBAL_ATTRIBUTE12").alias("GLOBAL_ATTRIBUTE12"), F.col("GLOBAL_ATTRIBUTE13").alias("GLOBAL_ATTRIBUTE13"), F.col("GLOBAL_ATTRIBUTE14").alias("GLOBAL_ATTRIBUTE14"), F.col("GLOBAL_ATTRIBUTE15").alias("GLOBAL_ATTRIBUTE15"), F.col("GLOBAL_ATTRIBUTE16").alias("GLOBAL_ATTRIBUTE16"), F.col("GLOBAL_ATTRIBUTE17").alias("GLOBAL_ATTRIBUTE17"), F.col("GLOBAL_ATTRIBUTE18").alias("GLOBAL_ATTRIBUTE18"), F.col("GLOBAL_ATTRIBUTE19").alias("GLOBAL_ATTRIBUTE19"), F.col("GLOBAL_ATTRIBUTE20").alias("GLOBAL_ATTRIBUTE20"), F.col("AUTO_TAX_CALC_FLAG").alias("AUTO_TAX_CALC_FLAG"), F.col("PAYMENT_CROSS_RATE_TYPE").alias("PAYMENT_CROSS_RATE_TYPE"), F.col("PAYMENT_CROSS_RATE_DATE").alias("PAYMENT_CROSS_RATE_DATE"), F.col("PAY_CURR_INVOICE_AMOUNT").alias("PAY_CURR_INVOICE_AMOUNT"), F.col("MRC_BASE_AMOUNT").alias("MRC_BASE_AMOUNT"), F.col("MRC_EXCHANGE_RATE").alias("MRC_EXCHANGE_RATE"), F.col("MRC_EXCHANGE_RATE_TYPE").alias("MRC_EXCHANGE_RATE_TYPE"), F.col("MRC_EXCHANGE_DATE").alias("MRC_EXCHANGE_DATE"), F.col("GL_DATE").alias("GL_DATE"), F.col("AWARD_ID").alias("AWARD_ID"), F.col("PAID_ON_BEHALF_EMPLOYEE_ID").alias("PAID_ON_BEHALF_EMPLOYEE_ID"), F.col("AMT_DUE_CCARD_COMPANY").alias("AMT_DUE_CCARD_COMPANY"), F.col("AMT_DUE_EMPLOYEE").alias("AMT_DUE_EMPLOYEE"), F.col("APPROVAL_READY_FLAG").alias("APPROVAL_READY_FLAG"), F.col("APPROVAL_ITERATION").alias("APPROVAL_ITERATION"), F.col("WFAPPROVAL_STATUS").alias("WFAPPROVAL_STATUS"), F.col("REQUESTER_ID").alias("REQUESTER_ID"), F.col("VALIDATION_REQUEST_ID").alias("VALIDATION_REQUEST_ID"), F.col("VALIDATED_TAX_AMOUNT").alias("VALIDATED_TAX_AMOUNT"), F.col("QUICK_CREDIT").alias("QUICK_CREDIT"), F.col("CREDITED_INVOICE_ID").alias("CREDITED_INVOICE_ID"), F.col("DISTRIBUTION_SET_ID").alias("DISTRIBUTION_SET_ID"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("PRODUCT_TABLE").alias("PRODUCT_TABLE"), F.col("REFERENCE_KEY1").alias("REFERENCE_KEY1"), F.col("REFERENCE_KEY2").alias("REFERENCE_KEY2"), F.col("REFERENCE_KEY3").alias("REFERENCE_KEY3"), F.col("REFERENCE_KEY4").alias("REFERENCE_KEY4"), F.col("REFERENCE_KEY5").alias("REFERENCE_KEY5"), F.col("TOTAL_TAX_AMOUNT").alias("TOTAL_TAX_AMOUNT"), F.col("SELF_ASSESSED_TAX_AMOUNT").alias("SELF_ASSESSED_TAX_AMOUNT"), F.col("TAX_RELATED_INVOICE_ID").alias("TAX_RELATED_INVOICE_ID"), F.col("TRX_BUSINESS_CATEGORY").alias("TRX_BUSINESS_CATEGORY"), F.col("USER_DEFINED_FISC_CLASS").alias("USER_DEFINED_FISC_CLASS"), F.col("TAXATION_COUNTRY").alias("TAXATION_COUNTRY"), F.col("DOCUMENT_SUB_TYPE").alias("DOCUMENT_SUB_TYPE"), F.col("SUPPLIER_TAX_INVOICE_NUMBER").alias("SUPPLIER_TAX_INVOICE_NUMBER"), F.col("SUPPLIER_TAX_INVOICE_DATE").alias("SUPPLIER_TAX_INVOICE_DATE"), F.col("SUPPLIER_TAX_EXCHANGE_RATE").alias("SUPPLIER_TAX_EXCHANGE_RATE"), F.col("TAX_INVOICE_RECORDING_DATE").alias("TAX_INVOICE_RECORDING_DATE"), F.col("TAX_INVOICE_INTERNAL_SEQ").alias("TAX_INVOICE_INTERNAL_SEQ"), F.col("LEGAL_ENTITY_ID").alias("LEGAL_ENTITY_ID"), F.col("HISTORICAL_FLAG").alias("HISTORICAL_FLAG"), F.col("FORCE_REVALIDATION_FLAG").alias("FORCE_REVALIDATION_FLAG"), F.col("BANK_CHARGE_BEARER").alias("BANK_CHARGE_BEARER"), F.col("REMITTANCE_MESSAGE1").alias("REMITTANCE_MESSAGE1"), F.col("REMITTANCE_MESSAGE2").alias("REMITTANCE_MESSAGE2"), F.col("REMITTANCE_MESSAGE3").alias("REMITTANCE_MESSAGE3"), F.col("UNIQUE_REMITTANCE_IDENTIFIER").alias("UNIQUE_REMITTANCE_IDENTIFIER"), F.col("URI_CHECK_DIGIT").alias("URI_CHECK_DIGIT"), F.col("SETTLEMENT_PRIORITY").alias("SETTLEMENT_PRIORITY"), F.col("PAYMENT_REASON_CODE").alias("PAYMENT_REASON_CODE"), F.col("PAYMENT_REASON_COMMENTS").alias("PAYMENT_REASON_COMMENTS"), F.col("PAYMENT_METHOD_CODE").alias("PAYMENT_METHOD_CODE"), F.col("DELIVERY_CHANNEL_CODE").alias("DELIVERY_CHANNEL_CODE"), F.col("QUICK_PO_HEADER_ID").alias("QUICK_PO_HEADER_ID"), F.col("NET_OF_RETAINAGE_FLAG").alias("NET_OF_RETAINAGE_FLAG"), F.col("RELEASE_AMOUNT_NET_OF_TAX").alias("RELEASE_AMOUNT_NET_OF_TAX"), F.col("CONTROL_AMOUNT").alias("CONTROL_AMOUNT"), F.col("PARTY_ID").alias("PARTY_ID"), F.col("PARTY_SITE_ID").alias("PARTY_SITE_ID"), F.col("PAY_PROC_TRXN_TYPE_CODE").alias("PAY_PROC_TRXN_TYPE_CODE"), F.col("PAYMENT_FUNCTION").alias("PAYMENT_FUNCTION"), F.col("CUST_REGISTRATION_CODE").alias("CUST_REGISTRATION_CODE"), F.col("CUST_REGISTRATION_NUMBER").alias("CUST_REGISTRATION_NUMBER"), F.col("PORT_OF_ENTRY_CODE").alias("PORT_OF_ENTRY_CODE"), F.col("EXTERNAL_BANK_ACCOUNT_ID").alias("EXTERNAL_BANK_ACCOUNT_ID"), F.col("VENDOR_CONTACT_ID").alias("VENDOR_CONTACT_ID"), F.col("INTERNAL_CONTACT_EMAIL").alias("INTERNAL_CONTACT_EMAIL"), F.col("DISC_IS_INV_LESS_TAX_FLAG").alias("DISC_IS_INV_LESS_TAX_FLAG"), F.col("EXCLUDE_FREIGHT_FROM_DISCOUNT").alias("EXCLUDE_FREIGHT_FROM_DISCOUNT"), F.col("PAY_AWT_GROUP_ID").alias("PAY_AWT_GROUP_ID"), F.col("ORIGINAL_INVOICE_AMOUNT").alias("ORIGINAL_INVOICE_AMOUNT"), F.col("DISPUTE_REASON").alias("DISPUTE_REASON"), F.col("REMIT_TO_SUPPLIER_NAME").alias("REMIT_TO_SUPPLIER_NAME"), F.col("REMIT_TO_SUPPLIER_ID").alias("REMIT_TO_SUPPLIER_ID"), F.col("REMIT_TO_SUPPLIER_SITE").alias("REMIT_TO_SUPPLIER_SITE"), F.col("REMIT_TO_SUPPLIER_SITE_ID").alias("REMIT_TO_SUPPLIER_SITE_ID"), F.col("RELATIONSHIP_ID").alias("RELATIONSHIP_ID"), F.col("PO_MATCHED_FLAG").alias("PO_MATCHED_FLAG"), F.col("VALIDATION_WORKER_ID").alias("VALIDATION_WORKER_ID")), _t, 'UPDATE_OR_INSERT', keys=['INVOICE_ID'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tOracleConnection tDBConnection_1
        # @@STUB:N073e3a73ff@@ non_delta_source: tOracleConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N073e3a73ff: tOracleConnection tDBConnection_1, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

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
