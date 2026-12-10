# Databricks notebook source
# Translated from Talend job external_employee_master_sp_master 0.8 (external_employee_master_sp_master/process/external_employee_master_sp_master_0.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'external_employee_master_sp_master'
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
 'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'source_system2': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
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
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'hist_table_name': 'String',
 'rejected_records_table': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1990-01-01 00:00:00',
 'source_system': 'UNO',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'external_employee_master',
 'context_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'source_system2': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'UNO',
 'sourcedbmainschema2': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'config_file_path': '"/home/nivanewbi/context_external_employee_master_sp.txt"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'hist_table_name': None,
 'rejected_records_table': 'rejected_records'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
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
    if context.incrementalload:  # RunIf tJava_2 -> tJava_8
        sj_tJava_8()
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_2()  # SUBJOB_OK tJava_3 -> tJava_2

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
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    globalMap['recordCount'] = globalMap.get('tDBOutput_11_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_11_NB_LINE_UPDATED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_8 -> tDBInput_7
    sj_tSetGlobalVar_3()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_3

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tJava_1()  # SUBJOB_OK tJava_9 -> tJava_1

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (stg_tb_fl)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`upd_datetime_src`) AS last_load_date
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
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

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
    globalMap['tDBOutput_9_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_15_NB_LINE_INSERTED'] = int('0')
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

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

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (UNO mbh_bancaemployeeBase)
    df_row15 = by_position(read_sql(f"""
SELECT
  `mbh_firstname`,
  `mbh_middlename`,
  `mbh_lastname`,
  `mbh_name`,
  `mbh_mbrole`,
  partner_fls,
  `mbh_irdacertificatenumber`,
  `mbh_startdate`,
  `mbh_enddate`,
  `mbh_mbhicertificatenumber`,
  `mbh_mblg`,
  `mbh_mbsp`,
  `mbh_av`,
  `mbh_bancabranchcode`,
  `mbh_reportingmanager`,
  reporting_manager_name,
  `mbh_insurancemanager`,
  insurance_manager_name,
  `mbh_reportingtosp`,
  reporting_sp_name,
  `mbh_mblineofbusiness`,
  `CreatedOn`,
  `ModifiedOn`,
  `mbh_mbbrancheffectivedate`,
  `mbh_mbimeffectivedate`,
  `mbh_mbreportingmanagereffdate`,
  `mbh_rmefectivedate`,
  `mbh_roleeffectivedate`,
  `mbh_BranchCode`,
  e_branch_name,
  agent_code,
  `FullName`,
  emp_code,
  emp_name,
  fls_status
FROM (
  WITH ReportingManager /* CTE for Reporting Manager */ AS (
    SELECT
      `mbh_bancaemployeeId` AS reporting_manager_id,
      `mbh_name` AS reporting_manager_name
    FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_bancaemployeeBase
  ), InsuranceManager /* CTE for Insurance Manager */ AS (
    SELECT
      `mbh_bancaemployeeId` AS insurance_manager_id,
      `mbh_name` AS insurance_manager_name
    FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_bancaemployeeBase
  ), ReportingToSP /* CTE for Reporting to SP */ AS (
    SELECT
      `mbh_bancaemployeeId` AS reporting_sp_id,
      `mbh_name` AS reporting_sp_name
    FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_bancaemployeeBase
  )
  SELECT
    BancaEmp.`mbh_firstname` AS `mbh_firstname`,
    BancaEmp.`mbh_middlename` AS `mbh_middlename`,
    BancaEmp.`mbh_lastname` AS `mbh_lastname`,
    BancaEmp.`mbh_name` AS `mbh_name`,
    BancaEmp.`mbh_mbrole` AS `mbh_mbrole`,
    UPPER(TRIM(BancaEmp.`mbh_mb_employee_code`)) AS partner_fls,
    BancaEmp.`mbh_irdacertificatenumber` AS `mbh_irdacertificatenumber`,
    BancaEmp.`mbh_startdate` AS `mbh_startdate`,
    BancaEmp.`mbh_enddate` AS `mbh_enddate`,
    BancaEmp.`mbh_mbhicertificatenumber` AS `mbh_mbhicertificatenumber`,
    BancaEmp.`mbh_mblg` AS `mbh_mblg`,
    BancaEmp.`mbh_mbsp` AS `mbh_mbsp`,
    BancaEmp.`mbh_av` AS `mbh_av`,
    BancaEmp.`mbh_bancabranchcode` AS `mbh_bancabranchcode`,
    BancaEmp.`mbh_reportingmanager` AS `mbh_reportingmanager`,
    RM.reporting_manager_name AS reporting_manager_name,
    BancaEmp.`mbh_insurancemanager` AS `mbh_insurancemanager`,
    IM.insurance_manager_name AS insurance_manager_name,
    BancaEmp.`mbh_reportingtosp` AS `mbh_reportingtosp`,
    RTS.reporting_sp_name AS reporting_sp_name,
    BancaEmp.`mbh_mblineofbusiness` AS `mbh_mblineofbusiness`,
    BancaEmp.`CreatedOn` AS `CreatedOn`,
    BancaEmp.`ModifiedOn` AS `ModifiedOn`,
    BancaEmp.`mbh_mbbrancheffectivedate` AS `mbh_mbbrancheffectivedate`,
    BancaEmp.`mbh_mbimeffectivedate` AS `mbh_mbimeffectivedate`,
    BancaEmp.`mbh_mbreportingmanagereffdate` AS `mbh_mbreportingmanagereffdate`,
    BancaEmp.`mbh_rmefectivedate` AS `mbh_rmefectivedate`,
    BancaEmp.`mbh_roleeffectivedate` AS `mbh_roleeffectivedate`,
    BancaBranch.`mbh_BranchCode` AS `mbh_BranchCode`,
    BancaBranch.`mbh_name` AS e_branch_name,
    UPPER(TRIM(Con.`mbh_action`)) AS agent_code,
    Con.`FullName` AS `FullName`,
    Emple.`mbh_EmployeeCode` AS emp_code,
    Emple.`mbh_name` AS emp_name,
    bancaemployeestatus.`Value` AS fls_status,
    ROW_NUMBER() OVER (
      PARTITION BY UPPER(TRIM(Con.`mbh_action`)), UPPER(TRIM(BancaEmp.`mbh_mb_employee_code`))
      ORDER BY UPPER(TRIM(Con.`mbh_action`)) NULLS LAST, UPPER(TRIM(BancaEmp.`mbh_mb_employee_code`)) NULLS LAST, BancaEmp.`CreatedOn` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_bancaemployeeBase AS BancaEmp
  LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_branchBase AS BancaBranch
    ON BancaBranch.`mbh_branchId` = BancaEmp.`mbh_bankbranch`
  LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.ContactBase AS Con
    ON Con.`ContactId` = BancaEmp.`mbh_mbbankcode`
  LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_employeeBase AS Emple
    ON Emple.`mbh_employeeId` = BancaEmp.`mbh_maxbuparm`
  LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.StringMapBase AS bancaemployeestatus
    ON bancaemployeestatus.`AttributeName` = 'mbh_bancaemployeestatus'
    AND bancaemployeestatus.`AttributeValue` = BancaEmp.`mbh_bancaemployeestatus`
  /* Joining the CTEs for self-lookups */
  LEFT JOIN ReportingManager AS RM
    ON BancaEmp.`mbh_reportingmanager` = RM.reporting_manager_id
  LEFT JOIN InsuranceManager AS IM
    ON BancaEmp.`mbh_insurancemanager` = IM.insurance_manager_id
  LEFT JOIN ReportingToSP AS RTS
    ON BancaEmp.`mbh_reportingtosp` = RTS.reporting_sp_id
  WHERE
    BancaEmp.`statecode` = 0
    AND BancaEmp.`mbh_mb_employee_code` IS NOT NULL
    AND UPPER(TRIM(Con.`mbh_action`)) IS NOT NULL
) AS _t
WHERE
  _row_number = 1
"""), ['mbh_firstname', 'mbh_middlename', 'mbh_lastname', 'mbh_name', 'mbh_mbrole', 'partner_fls', 'mbh_irdacertificatenumber', 'mbh_startdate', 'mbh_enddate', 'mbh_mbhicertificatenumber', 'mbh_mblg', 'mbh_mbsp', 'mbh_av', 'mbh_bancabranchcode', 'mbh_reportingmanager', 'reporting_manager_name', 'mbh_insurancemanager', 'insurance_manager_name', 'mbh_reportingtosp', 'reporting_sp_name', 'mbh_mblineofbusiness', 'CreatedOn', 'ModifiedOn', 'mbh_mbbrancheffectivedate', 'mbh_mbimeffectivedate', 'mbh_mbreportingmanagereffdate', 'mbh_rmefectivedate', 'mbh_roleeffectivedate', 'mbh_BranchCode', 'e_branch_name', 'agent_code', 'FullName', 'emp_code', 'emp_name', 'fls_status'])
    df_row15 = talend_schema(df_row15, [('mbh_firstname', 'String'), ('mbh_middlename', 'String'), ('mbh_lastname', 'String'), ('mbh_name', 'String'), ('mbh_mbrole', 'String'), ('partner_fls', 'String'), ('mbh_irdacertificatenumber', 'String'), ('mbh_startdate', 'Date'), ('mbh_enddate', 'Date'), ('mbh_mbhicertificatenumber', 'String'), ('mbh_mblg', 'Boolean'), ('mbh_mbsp', 'Boolean'), ('mbh_av', 'Boolean'), ('mbh_bancabranchcode', 'String'), ('mbh_reportingmanager', 'String'), ('reporting_manager_name', 'String'), ('mbh_insurancemanager', 'String'), ('insurance_manager_name', 'String'), ('mbh_reportingtosp', 'String'), ('reporting_sp_name', 'String'), ('mbh_mblineofbusiness', 'String'), ('CreatedOn', 'Date'), ('ModifiedOn', 'Date'), ('mbh_mbbrancheffectivedate', 'Date'), ('mbh_mbimeffectivedate', 'Date'), ('mbh_mbreportingmanagereffdate', 'Date'), ('mbh_rmefectivedate', 'Date'), ('mbh_roleeffectivedate', 'Date'), ('mbh_BranchCode', 'String'), ('e_branch_name', 'String'), ('agent_code', 'String'), ('FullName', 'String'), ('emp_code', 'String'), ('emp_name', 'String'), ('fls_status', 'String')])
    # --- tPostgresqlOutput tDBOutput_1 (mandatory_rejected_records)
    # tPostgresqlOutput tDBOutput_1 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_9 (mandatory_rejected_records)
    # tPostgresqlOutput tDBOutput_9 is deactivated in Talend
    # --- tMap tMap_3
    # tMap tMap_3 is deactivated in Talend
    # --- tMap tMap_4
    # tMap tMap_4 is deactivated in Talend
    # --- tWriteJSONField tWriteJSONField_1
    # tWriteJSONField tWriteJSONField_1 is deactivated in Talend
    # --- tWriteJSONField tWriteJSONField_2
    # tWriteJSONField tWriteJSONField_2 is deactivated in Talend
    # --- tMap tMap_1
    _m = df_row15.alias('row15')
    df_output = _m.select(
    F.col("row15.mbh_firstname").alias('partner_fls_name1'),
    F.col("row15.mbh_middlename").alias('partner_fls_name2'),
    F.col("row15.mbh_lastname").alias('partner_fls_name3'),
    F.col("row15.mbh_name").alias('partner_fls_name'),
    F.col("row15.mbh_mbrole").alias('partner_fls_designation'),
    F.when((F.col("row15.partner_fls").isNull() | (TRIM(F.col("row15.partner_fls")) == F.lit(''))), F.lit('NA')).otherwise(F.col("row15.partner_fls")).alias('partner_fls'),
    F.col("row15.mbh_irdacertificatenumber").alias('sp_certificate_no'),
    F.col("row15.mbh_startdate").alias('sp_certificate_start_date'),
    F.col("row15.mbh_enddate").alias('sp_certificate_end_date'),
    F.col("row15.mbh_mbhicertificatenumber").alias('partner_employee_id'),
    F.col("row15.e_branch_name").alias('e_branch_name'),
    F.col("row15.mbh_bancabranchcode").alias('e_branch_code'),
    F.when((F.col("row15.agent_code").isNull() | (TRIM(F.col("row15.agent_code")) == F.lit(''))), F.lit('NA')).otherwise(F.col("row15.agent_code")).alias('agent_code'),
    F.col("row15.FullName").alias('agent_name'),
    F.col("row15.emp_code").alias('emp_code'),
    F.col("row15.emp_name").alias('emp_name'),
    F.col("row15.mbh_mbsp").alias('sp'),
    F.col("row15.mbh_mblg").alias('lg'),
    F.col("row15.mbh_av").alias('av'),
    F.col("row15.fls_status").alias('fls_status'),
    F.col("row15.reporting_manager_name").alias('external_reporting_manager_name'),
    F.col("row15.insurance_manager_name").alias('insurance_manager'),
    F.col("row15.mbh_mblineofbusiness").alias('external_lob'),
    F.col("row15.reporting_sp_name").alias('reporting_sp_name'),
    F.col("row15.CreatedOn").alias('create_datetime_src'),
    F.col("row15.ModifiedOn").alias('upd_datetime_src'),
    F.col("row15.mbh_mbbrancheffectivedate").alias('branch_effective_date_time'),
    F.col("row15.mbh_mbimeffectivedate").alias('ins_mgr_effective_date_time'),
    F.col("row15.mbh_mbreportingmanagereffdate").alias('ex_rm_eff_date_time'),
    F.col("row15.mbh_rmefectivedate").alias('rm_effective_date_time'),
    F.col("row15.mbh_roleeffectivedate").alias('role_eeffective_date_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # output mandatory_rejected is not connected
    # output invalid_rejected is not connected
    # --- tPostgresqlOutput tDBOutput_3 (external_employee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_output.select(F.col("partner_fls_name1").alias("partner_fls_name1"), F.col("partner_fls_name2").alias("partner_fls_name2"), F.col("partner_fls_name3").alias("partner_fls_name3"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("partner_fls_designation").alias("partner_fls_designation"), F.col("partner_fls").alias("partner_fls"), F.col("sp_certificate_no").alias("sp_certificate_no"), F.col("sp_certificate_start_date").alias("sp_certificate_start_date"), F.col("sp_certificate_end_date").alias("sp_certificate_end_date"), F.col("partner_employee_id").alias("partner_employee_id"), F.col("e_branch_name").alias("e_branch_name"), F.col("e_branch_code").alias("e_branch_code"), F.col("agent_code").alias("agent_code"), F.col("agent_name").alias("agent_name"), F.col("emp_code").alias("emp_code"), F.col("emp_name").alias("emp_name"), F.col("sp").alias("sp"), F.col("lg").alias("lg"), F.col("av").alias("av"), F.col("fls_status").alias("fls_status"), F.col("external_reporting_manager_name").alias("external_reporting_manager_name"), F.col("insurance_manager").alias("insurance_manager"), F.col("external_lob").alias("external_lob"), F.col("reporting_sp_name").alias("reporting_sp_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("branch_effective_date_time").alias("branch_effective_date_time"), F.col("ins_mgr_effective_date_time").alias("ins_mgr_effective_date_time"), F.col("ex_rm_eff_date_time").alias("ex_rm_eff_date_time"), F.col("rm_effective_date_time").alias("rm_effective_date_time"), F.col("role_eeffective_date_time").alias("role_eeffective_date_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT', keys=['partner_fls', 'agent_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (UNO mbh_bancaemployeeBase)
    df_row11 = by_position(read_sql(f"""
SELECT
  `mbh_firstname`,
  `mbh_middlename`,
  `mbh_lastname`,
  `mbh_name`,
  `mbh_mbrole`,
  partner_fls,
  `mbh_irdacertificatenumber`,
  `mbh_startdate`,
  `mbh_enddate`,
  `mbh_mbhicertificatenumber`,
  `mbh_mblg`,
  `mbh_mbsp`,
  `mbh_av`,
  `mbh_bancabranchcode`,
  `mbh_reportingmanager`,
  reporting_manager_name,
  `mbh_insurancemanager`,
  insurance_manager_name,
  `mbh_reportingtosp`,
  reporting_sp_name,
  `mbh_mblineofbusiness`,
  `CreatedOn`,
  `ModifiedOn`,
  `mbh_mbbrancheffectivedate`,
  `mbh_mbimeffectivedate`,
  `mbh_mbreportingmanagereffdate`,
  `mbh_rmefectivedate`,
  `mbh_roleeffectivedate`,
  `mbh_BranchCode`,
  e_branch_name,
  agent_code,
  `FullName`,
  emp_code,
  emp_name,
  fls_status
FROM (
  WITH ReportingManager /* CTE for Reporting Manager */ AS (
    SELECT
      `mbh_bancaemployeeId` AS reporting_manager_id,
      `mbh_name` AS reporting_manager_name
    FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_bancaemployeeBase
  ), InsuranceManager /* CTE for Insurance Manager */ AS (
    SELECT
      `mbh_bancaemployeeId` AS insurance_manager_id,
      `mbh_name` AS insurance_manager_name
    FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_bancaemployeeBase
  ), ReportingToSP /* CTE for Reporting to SP */ AS (
    SELECT
      `mbh_bancaemployeeId` AS reporting_sp_id,
      `mbh_name` AS reporting_sp_name
    FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_bancaemployeeBase
  )
  SELECT
    BancaEmp.`mbh_firstname` AS `mbh_firstname`,
    BancaEmp.`mbh_middlename` AS `mbh_middlename`,
    BancaEmp.`mbh_lastname` AS `mbh_lastname`,
    BancaEmp.`mbh_name` AS `mbh_name`,
    BancaEmp.`mbh_mbrole` AS `mbh_mbrole`,
    UPPER(TRIM(BancaEmp.`mbh_mb_employee_code`)) AS partner_fls,
    BancaEmp.`mbh_irdacertificatenumber` AS `mbh_irdacertificatenumber`,
    BancaEmp.`mbh_startdate` AS `mbh_startdate`,
    BancaEmp.`mbh_enddate` AS `mbh_enddate`,
    BancaEmp.`mbh_mbhicertificatenumber` AS `mbh_mbhicertificatenumber`,
    BancaEmp.`mbh_mblg` AS `mbh_mblg`,
    BancaEmp.`mbh_mbsp` AS `mbh_mbsp`,
    BancaEmp.`mbh_av` AS `mbh_av`,
    BancaEmp.`mbh_bancabranchcode` AS `mbh_bancabranchcode`,
    BancaEmp.`mbh_reportingmanager` AS `mbh_reportingmanager`,
    RM.reporting_manager_name AS reporting_manager_name,
    BancaEmp.`mbh_insurancemanager` AS `mbh_insurancemanager`,
    IM.insurance_manager_name AS insurance_manager_name,
    BancaEmp.`mbh_reportingtosp` AS `mbh_reportingtosp`,
    RTS.reporting_sp_name AS reporting_sp_name,
    BancaEmp.`mbh_mblineofbusiness` AS `mbh_mblineofbusiness`,
    BancaEmp.`CreatedOn` AS `CreatedOn`,
    BancaEmp.`ModifiedOn` AS `ModifiedOn`,
    BancaEmp.`mbh_mbbrancheffectivedate` AS `mbh_mbbrancheffectivedate`,
    BancaEmp.`mbh_mbimeffectivedate` AS `mbh_mbimeffectivedate`,
    BancaEmp.`mbh_mbreportingmanagereffdate` AS `mbh_mbreportingmanagereffdate`,
    BancaEmp.`mbh_rmefectivedate` AS `mbh_rmefectivedate`,
    BancaEmp.`mbh_roleeffectivedate` AS `mbh_roleeffectivedate`,
    BancaBranch.`mbh_BranchCode` AS `mbh_BranchCode`,
    BancaBranch.`mbh_name` AS e_branch_name,
    UPPER(TRIM(Con.`mbh_action`)) AS agent_code,
    Con.`FullName` AS `FullName`,
    Emple.`mbh_EmployeeCode` AS emp_code,
    Emple.`mbh_name` AS emp_name,
    bancaemployeestatus.`Value` AS fls_status,
    ROW_NUMBER() OVER (
      PARTITION BY UPPER(TRIM(Con.`mbh_action`)), UPPER(TRIM(BancaEmp.`mbh_mb_employee_code`))
      ORDER BY UPPER(TRIM(Con.`mbh_action`)) NULLS LAST, UPPER(TRIM(BancaEmp.`mbh_mb_employee_code`)) NULLS LAST, BancaEmp.`CreatedOn` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_bancaemployeeBase AS BancaEmp
  LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_branchBase AS BancaBranch
    ON BancaBranch.`mbh_branchId` = BancaEmp.`mbh_bankbranch`
  LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.ContactBase AS Con
    ON Con.`ContactId` = BancaEmp.`mbh_mbbankcode`
  LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_employeeBase AS Emple
    ON Emple.`mbh_employeeId` = BancaEmp.`mbh_maxbuparm`
  LEFT JOIN `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.StringMapBase AS bancaemployeestatus
    ON bancaemployeestatus.`AttributeName` = 'mbh_bancaemployeestatus'
    AND bancaemployeestatus.`AttributeValue` = BancaEmp.`mbh_bancaemployeestatus`
  /* Joining the CTEs for self-lookups */
  LEFT JOIN ReportingManager AS RM
    ON BancaEmp.`mbh_reportingmanager` = RM.reporting_manager_id
  LEFT JOIN InsuranceManager AS IM
    ON BancaEmp.`mbh_insurancemanager` = IM.insurance_manager_id
  LEFT JOIN ReportingToSP AS RTS
    ON BancaEmp.`mbh_reportingtosp` = RTS.reporting_sp_id
  WHERE
    BancaEmp.`statecode` = 0
    AND BancaEmp.`mbh_mb_employee_code` IS NOT NULL
    AND UPPER(TRIM(Con.`mbh_action`)) IS NOT NULL
    AND BancaEmp.`ModifiedOn` >= '{context.last_load_date}'
) AS _t
WHERE
  _row_number = 1
"""), ['mbh_firstname', 'mbh_middlename', 'mbh_lastname', 'mbh_name', 'mbh_mbrole', 'partner_fls', 'mbh_irdacertificatenumber', 'mbh_startdate', 'mbh_enddate', 'mbh_mbhicertificatenumber', 'mbh_mblg', 'mbh_mbsp', 'mbh_av', 'mbh_bancabranchcode', 'mbh_reportingmanager', 'reporting_manager_name', 'mbh_insurancemanager', 'insurance_manager_name', 'mbh_reportingtosp', 'reporting_sp_name', 'mbh_mblineofbusiness', 'CreatedOn', 'ModifiedOn', 'mbh_mbbrancheffectivedate', 'mbh_mbimeffectivedate', 'mbh_mbreportingmanagereffdate', 'mbh_rmefectivedate', 'mbh_roleeffectivedate', 'mbh_BranchCode', 'e_branch_name', 'agent_code', 'FullName', 'emp_code', 'emp_name', 'fls_status'])
    df_row11 = talend_schema(df_row11, [('mbh_firstname', 'String'), ('mbh_middlename', 'String'), ('mbh_lastname', 'String'), ('mbh_name', 'String'), ('mbh_mbrole', 'String'), ('partner_fls', 'String'), ('mbh_irdacertificatenumber', 'String'), ('mbh_startdate', 'Date'), ('mbh_enddate', 'Date'), ('mbh_mbhicertificatenumber', 'String'), ('mbh_mblg', 'Boolean'), ('mbh_mbsp', 'Boolean'), ('mbh_av', 'Boolean'), ('mbh_bancabranchcode', 'String'), ('mbh_reportingmanager', 'String'), ('reporting_manager_name', 'String'), ('mbh_insurancemanager', 'String'), ('insurance_manager_name', 'String'), ('mbh_reportingtosp', 'String'), ('reporting_sp_name', 'String'), ('mbh_mblineofbusiness', 'String'), ('CreatedOn', 'Date'), ('ModifiedOn', 'Date'), ('mbh_mbbrancheffectivedate', 'Date'), ('mbh_mbimeffectivedate', 'Date'), ('mbh_mbreportingmanagereffdate', 'Date'), ('mbh_rmefectivedate', 'Date'), ('mbh_roleeffectivedate', 'Date'), ('mbh_BranchCode', 'String'), ('e_branch_name', 'String'), ('agent_code', 'String'), ('FullName', 'String'), ('emp_code', 'String'), ('emp_name', 'String'), ('fls_status', 'String')])
    # --- tPostgresqlOutput tDBOutput_12 (mandatory_rejected_records)
    # tPostgresqlOutput tDBOutput_12 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_15 (mandatory_rejected_records)
    # tPostgresqlOutput tDBOutput_15 is deactivated in Talend
    # --- tMap tMap_10
    # tMap tMap_10 is deactivated in Talend
    # --- tMap tMap_7
    # tMap tMap_7 is deactivated in Talend
    # --- tWriteJSONField tWriteJSONField_3
    # tWriteJSONField tWriteJSONField_3 is deactivated in Talend
    # --- tWriteJSONField tWriteJSONField_4
    # tWriteJSONField tWriteJSONField_4 is deactivated in Talend
    # --- tMap tMap_6
    _m = df_row11.alias('row11')
    df_copyOfoutput_0 = _m.select(
    F.col("row11.mbh_firstname").alias('partner_fls_name1'),
    F.col("row11.mbh_middlename").alias('partner_fls_name2'),
    F.col("row11.mbh_lastname").alias('partner_fls_name3'),
    F.col("row11.mbh_name").alias('partner_fls_name'),
    F.col("row11.mbh_mbrole").alias('partner_fls_designation'),
    F.col("row11.partner_fls").alias('partner_fls'),
    F.col("row11.mbh_irdacertificatenumber").alias('sp_certificate_no'),
    F.col("row11.mbh_startdate").alias('sp_certificate_start_date'),
    F.col("row11.mbh_enddate").alias('sp_certificate_end_date'),
    F.col("row11.mbh_mbhicertificatenumber").alias('partner_employee_id'),
    F.col("row11.e_branch_name").alias('e_branch_name'),
    F.col("row11.mbh_bancabranchcode").alias('e_branch_code'),
    F.col("row11.agent_code").alias('agent_code'),
    F.col("row11.FullName").alias('agent_name'),
    F.col("row11.emp_code").alias('emp_code'),
    F.col("row11.emp_name").alias('emp_name'),
    F.col("row11.mbh_mbsp").alias('sp'),
    F.col("row11.mbh_mblg").alias('lg'),
    F.col("row11.mbh_av").alias('av'),
    F.col("row11.fls_status").alias('fls_status'),
    F.col("row11.reporting_manager_name").alias('external_reporting_manager_name'),
    F.col("row11.insurance_manager_name").alias('insurance_manager'),
    F.col("row11.mbh_mblineofbusiness").alias('external_lob'),
    F.col("row11.reporting_sp_name").alias('reporting_sp_name'),
    F.col("row11.CreatedOn").alias('create_datetime_src'),
    F.col("row11.ModifiedOn").alias('upd_datetime_src'),
    F.col("row11.mbh_mbbrancheffectivedate").alias('branch_effective_date_time'),
    F.col("row11.mbh_mbimeffectivedate").alias('ins_mgr_effective_date_time'),
    F.col("row11.mbh_mbreportingmanagereffdate").alias('ex_rm_eff_date_time'),
    F.col("row11.mbh_rmefectivedate").alias('rm_effective_date_time'),
    F.col("row11.mbh_roleeffectivedate").alias('role_eeffective_date_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # output copyOfmandatory_rejected_0 is not connected
    # output copyOfinvalid_rejected_0 is not connected
    # --- tPostgresqlOutput tDBOutput_11 (external_employee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfoutput_0.select(F.col("partner_fls_name1").alias("partner_fls_name1"), F.col("partner_fls_name2").alias("partner_fls_name2"), F.col("partner_fls_name3").alias("partner_fls_name3"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("partner_fls_designation").alias("partner_fls_designation"), F.col("partner_fls").alias("partner_fls"), F.col("sp_certificate_no").alias("sp_certificate_no"), F.col("sp_certificate_start_date").alias("sp_certificate_start_date"), F.col("sp_certificate_end_date").alias("sp_certificate_end_date"), F.col("partner_employee_id").alias("partner_employee_id"), F.col("e_branch_name").alias("e_branch_name"), F.col("e_branch_code").alias("e_branch_code"), F.col("agent_code").alias("agent_code"), F.col("agent_name").alias("agent_name"), F.col("emp_code").alias("emp_code"), F.col("emp_name").alias("emp_name"), F.col("sp").alias("sp"), F.col("lg").alias("lg"), F.col("av").alias("av"), F.col("fls_status").alias("fls_status"), F.col("external_reporting_manager_name").alias("external_reporting_manager_name"), F.col("insurance_manager").alias("insurance_manager"), F.col("external_lob").alias("external_lob"), F.col("reporting_sp_name").alias("reporting_sp_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("branch_effective_date_time").alias("branch_effective_date_time"), F.col("ins_mgr_effective_date_time").alias("ins_mgr_effective_date_time"), F.col("ex_rm_eff_date_time").alias("ex_rm_eff_date_time"), F.col("rm_effective_date_time").alias("rm_effective_date_time"), F.col("role_eeffective_date_time").alias("role_eeffective_date_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT_OR_UPDATE', keys=['partner_fls', 'agent_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v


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
