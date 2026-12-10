# Databricks notebook source
# Translated from Talend job member_benefit_premium_group 1.2 (member_benefit_premium_group/process/member_benefit_premium_group_1.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'member_benefit_premium_group'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'sourcedbport': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'sourcedbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'secretkey': 'String',
 'saltkey': 'String',
 'dbserver': 'String',
 'dbport': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'insert_count': 'Integer',
 'update_count': 'Integer',
 'last_load_date': 'String',
 'config_file_path': 'String',
 'target_table_name': 'String',
 'source_table_name': 'String',
 'source_system': 'String',
 'load_from_date': 'String',
 'targetetlerrorlogschema': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'table_name': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema': 'String',
 'sourcedbdatabase': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'incremental_end_datetime': 'String',
 'output': 'String',
 'cn': 'Integer',
 'schema1': 'String',
 'schema2': 'String',
 'schema3': 'String',
 'last_load_date2': 'String',
 'delta_table1': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'sourcedbport': '5432',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'sourcedbserver': '172.23.119.185',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_sales',
 'targetdblogschema': 'log_db',
 'secretkey': None,
 'saltkey': None,
 'dbserver': None,
 'dbport': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'insert_count': None,
 'update_count': None,
 'last_load_date': None,
 'config_file_path': '"/home/nivanewbi/context_member_benefit_premium_group.txt"',
 'target_table_name': 'member_benefit_premium_group',
 'source_table_name': None,
 'source_system': 'PHOENIX',
 'load_from_date': '2025-01-01 00:00:00',
 'targetetlerrorlogschema': None,
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'table_name': None,
 'source_system2': None,
 'sourcedbmainschema2': None,
 'endtime': None,
 'sourcedbmainschema': 'File_Staging',
 'sourcedbdatabase': 'postgres',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'incremental_end_datetime': None,
 'output': None,
 'cn': None,
 'schema1': None,
 'schema2': None,
 'schema3': None,
 'last_load_date2': None,
 'delta_table1': 'policy_member_premium_br_mbr_written_delta'}  # non-secret values from the Talend context file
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
    context.incrementalload = True
    globalMap['tDBOutput_5_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_INSERTED'] = int('0')
    context.target_table_name = 'member_benefit_premium_group'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_1 -> tJava_3

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # COMPONENT_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_2 -> tJava_4
        raise
    sj_tDBConnection_3()  # COMPONENT_OK tDBConnection_2 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (log_db)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_1()  # COMPONENT_ERROR tDBConnection_3 -> tDie_1
        raise
    sj_tDBConnection_4()  # COMPONENT_OK tDBConnection_3 -> tDBConnection_4

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_10()  # SUBJOB_OK tJava_3 -> tJava_10

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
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
) AS ab /* select '2025-02-25 15:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row2 = talend_schema(df_row2, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_5()  # COMPONENT_OK tJavaRow_1 -> tJava_5

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    try:
        # --- tSendMail tSendMail_1
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_2()  # COMPONENT_ERROR tSendMail_1 -> tDie_2
        raise

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_4 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    try:
        # --- tSendMail tSendMail_2
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tSendMail_2 -> tDie_3
        raise

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_8
        sj_tJava_8()
    sj_tJava_9()  # SUBJOB_OK tJava_6 -> tJava_9

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row1 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out10 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.pid").alias('pid'),
    F.col("row1.root_pid").alias('root_pid'),
    F.col("row1.father_pid").alias('father_pid'),
    F.col("row1.project").alias('project'),
    F.col("row1.job").alias('job'),
    F.col("row1.context").alias('context'),
    F.col("row1.priority").alias('priority'),
    F.col("row1.type").alias('type'),
    F.col("row1.origin").alias('origin'),
    F.col("row1.message").alias('message'),
    F.col("row1.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.job").alias('job_name'),
    F.col("row1.message").alias('message'),
    F.col("row1.root_pid").alias('root_pid')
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
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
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
    row1 = single_row(df_row1)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row1['message']
        job_name = row1['job']
        error_time = row1['moment']
        root_pid = row1['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tPostjob_2():
    """Talend subjob starting at tPostjob_2."""
    globalMap["__current_component"] = 'tPostjob_2'
    # --- tPostjob tPostjob_2
    # tPostjob tPostjob_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # COMPONENT_OK tPostjob_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_5()  # SUBJOB_OK tDBClose_4 -> tDBClose_5

def sj_tDBClose_5():
    """Talend subjob starting at tDBClose_5."""
    globalMap["__current_component"] = 'tDBClose_5'
    # --- tPostgresqlClose tDBClose_5 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_5: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_20()  # COMPONENT_OK tJava_7 -> tDBInput_20
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_10()  # COMPONENT_OK tJava_8 -> tDBInput_10
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_5_NB_LINE_UPDATED')

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_11()  # SUBJOB_OK tJava_9 -> tJava_11

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_3_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_17():
    """Talend subjob starting at tJava_17."""
    globalMap["__current_component"] = 'tJava_17'
    # --- tJava tJava_17
    pass  # only comments
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_17 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tDBInput_20():
    """Talend subjob starting at tDBInput_20."""
    globalMap["__current_component"] = 'tDBInput_20'
    # --- tPostgresqlInput tDBInput_19 (policy_member_premium)
    df_row8 = by_position(read_sql(f"""
WITH latest_records AS (
  SELECT
    transaction_date,
    transaction_reporting_date,
    nop,
    policy_nol,
    cont_no,
    cont_yymm,
    membership_id,
    transaction_id,
    nof,
    ROW_NUMBER() OVER (
      PARTITION BY `cont_no`, `cont_yymm`, `membership_id`, `transaction_id`
      ORDER BY `create_date_src` DESC NULLS FIRST
    ) AS rn
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    COALESCE(`transaction_status`, 'F') = 'F' AND source_application = 'Phoenix'
)
SELECT
  transaction_date,
  transaction_reporting_date,
  nop,
  policy_nol,
  `cont_no` || `cont_yymm` || `membership_id` || `transaction_id` AS KEY,
  nof
FROM latest_records
WHERE
  rn = 1
"""), ['transaction_date', 'transaction_reporting_date', 'nop', 'policy_nol', 'key', 'nof'])
    df_row8 = talend_schema(df_row8, [('transaction_date', 'Date'), ('transaction_reporting_date', 'Date'), ('nop', 'BigDecimal'), ('policy_nol', 'BigDecimal'), ('key', 'String'), ('nof', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_2 (New_Mapping_MHPDETAIL)
    df_row4 = by_position(read_sql(f"""
SELECT
  `mhp_detail_v2`,
  `benefit`
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.new_mapping_mhpdetail
"""), ['mhp_detail_v2', 'benefit'])
    df_row4 = talend_schema(df_row4, [('mhp_detail_v2', 'String'), ('benefit', 'String')])
    # --- tPostgresqlInput tDBInput_20 (BF_MBR_WRITTEN_DTL)
    df_row15 = by_position(read_sql(f"""
SELECT
  COALESCE(a.`DOC_NO`, 'NA') AS DOC_NO,
  a.`ADJ_CODE`,
  a.`MBRSHP_NO`,
  a.`MBR_NO`,
  a.`CONT_NO`,
  a.`CONT_YYMM`,
  SUM(a.`BENEFIT_RATE_AMT`) AS TOTAL_BENEFIT_RATE_AMT,
  MIN(a.`CRT_DATE`) AS MIN_CRT_DATE,
  MIN(a.`REPLICATIONDATETIME`) AS MIN_REPLICATIONDATETIME,
  MIN(a.`UPD_DATE`) AS MIN_UPD_DATE,
  a.`CONT_NO` /* Composite KEY */ || a.`CONT_YYMM` || a.`MBRSHP_NO` || COALESCE(a.`DOC_NO`, 'NA') AS KEY,
  a.`CONT_NO` /* Custom Contract ID logic */ || SUBSTRING(a.`CONT_YYMM`, 1, 4) || MR_CONTRACT.`RENEW_YEAR_NO` || SUBSTRING(
    CASE WHEN LENGTH(a.`MBR_NO`) < 10 THEN LPAD(a.`MBR_NO`, 10, '0') ELSE a.`MBR_NO` END,
    1,
    7
  ) AS CUSTOM_CONTRACT_ID,
  a.`BENEFIT`,
  MR_CONTRACT.`CONT_NO` || SUBSTRING(MR_CONTRACT.`CONT_YYMM`, 1, 4) || MR_CONTRACT.`RENEW_YEAR_NO` AS master_policy_number
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BF_MBR_WRITTEN_DTL AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT AS MR_CONTRACT
  ON a.`CONT_NO` = MR_CONTRACT.`CONT_NO` AND a.`CONT_YYMM` = MR_CONTRACT.`CONT_YYMM`
WHERE
  CAST(a.`CRT_DATE` AS DATE) > '2025-04-01' AND a.`DOC_NO` IS NOT NULL
GROUP BY
  a.`DOC_NO`,
  a.`CONT_NO`,
  a.`CONT_YYMM`,
  a.`ADJ_CODE`,
  a.`MBRSHP_NO`,
  a.`MBR_NO`,
  MR_CONTRACT.`RENEW_YEAR_NO`,
  a.`BENEFIT`,
  MR_CONTRACT.`CONT_NO`,
  MR_CONTRACT.`CONT_YYMM`,
  MR_CONTRACT.`RENEW_YEAR_NO`
"""), ['doc_no', 'ADJ_CODE', 'MBRSHP_NO', 'MBR_NO', 'CONT_NO', 'CONT_YYMM', 'total_benefit_rate_amt', 'min_crt_date', 'min_replicationdatetime', 'min_upd_date', 'KEY', 'CUSTOM_CONTRACT_ID', 'BENEFIT', 'master_policy_number'])
    df_row15 = talend_schema(df_row15, [('doc_no', 'String'), ('ADJ_CODE', 'String'), ('MBRSHP_NO', 'String'), ('MBR_NO', 'String'), ('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('total_benefit_rate_amt', 'BigDecimal'), ('min_crt_date', 'Date'), ('min_replicationdatetime', 'Date'), ('min_upd_date', 'Date'), ('KEY', 'String'), ('CUSTOM_CONTRACT_ID', 'String'), ('BENEFIT', 'String'), ('master_policy_number', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_21 (MR_CUSTOMER_TBL)
    df_row11 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  CASE
    WHEN CAST(a.`IS_MASTER_POLICY_CONCEPT` AS INT) IN (2, 4)
    THEN 'B2O'
    WHEN a.`IS_MASTER_POLICY_CONCEPT` IS NULL
    THEN 'B2B'
  END AS BUSINESS_MODEL
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CUSTOMER_TBL AS a
"""), ['CONT_NO', 'BUSINESS_MODEL'])
    df_row11 = talend_schema(df_row11, [('CONT_NO', 'String'), ('BUSINESS_MODEL', 'String')])
    # --- tPostgresqlInput tDBInput_22 (SY_SYS_CODE)
    df_row9 = by_position(read_sql(f"""
SELECT
  `EDESC`,
  `SYS_CODE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE
WHERE
  `SYS_TYPE` = 'BENEFIT_TYPE'
"""), ['EDESC', 'SYS_CODE'])
    df_row9 = talend_schema(df_row9, [('EDESC', 'String'), ('SYS_CODE', 'String')])
    # --- tMap tMap_3
    _m = df_row15.alias('row15')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.KEY")).eqNullSafe(F.col("row8.key")), 'left')
    _lk = df_row9.alias('row9')
    _lk = dedupe_lookup(_lk, ['SYS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.BENEFIT")).eqNullSafe(F.col("row9.SYS_CODE")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['CONT_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.CONT_NO")).eqNullSafe(F.col("row11.CONT_NO")), 'left')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['benefit'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.BENEFIT")).eqNullSafe(F.col("row4.benefit")), 'left')
    df_copyOfout1 = _m.select(
    F.col("row15.doc_no").alias('transaction_id'),
    F.col("row15.CUSTOM_CONTRACT_ID").alias('policy_no'),
    F.col("row15.ADJ_CODE").alias('adj_code'),
    F.col("row15.MBRSHP_NO").alias('membership_id'),
    F.col("row15.MBR_NO").alias('member_no'),
    F.col("row11.BUSINESS_MODEL").alias('business_model'),
    F.col("row15.master_policy_number").alias('master_policy_number'),
    F.lit('Benefit_Wise').alias('transaction_type'),
    F.col("row8.transaction_date").alias('transaction_date'),
    F.lit('MB_Bifurcation').alias('transaction_desc'),
    F.col("row4.mhp_detail_v2").alias('product_code'),
    F.col("row8.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("row9.EDESC").alias('benefit'),
    F.col("row15.CONT_NO").alias('cont_no'),
    F.col("row15.CONT_YYMM").alias('cont_yymm'),
    F.col("row8.nop").alias('nop'),
    F.col("row8.policy_nol").alias('policy_nol'),
    F.col("row15.total_benefit_rate_amt").alias('net_premium'),
    F.lit(Decimal(str(0))).alias('gross_premium'),
    F.lit('N').alias('deletion_status'),
    F.lit('PHOENIX').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row15.min_crt_date").alias('create_date_src'),
    F.col("row15.min_replicationdatetime").alias('replicationdatetime'),
    F.col("row15.min_upd_date").alias('upd_date_bf_txn'),
    F.col("row8.nof").alias('nof')
)
    # --- tPostgresqlOutput tDBOutput_10 (member_benefit_premium_group)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("transaction_id").alias("transaction_id"), F.col("policy_no").alias("policy_no"), F.col("adj_code").alias("adj_code"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("business_model").alias("business_model"), F.col("master_policy_number").alias("master_policy_number"), F.col("transaction_type").alias("transaction_type"), F.col("transaction_date").alias("transaction_date"), F.col("transaction_desc").alias("transaction_desc"), F.col("product_code").alias("product_code"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("benefit").alias("benefit"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("nop").alias("nop"), F.col("policy_nol").alias("policy_nol"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_date_src").alias("create_date_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("upd_date_bf_txn").alias("upd_date_bf_txn"), F.col("nof").alias("nof")), _t, 'INSERT', keys=['transaction_id', 'policy_no', 'adj_code', 'membership_id', 'member_no', 'benefit'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('The job has failed due to a connection error', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('The job has failed due to a connection error', 4)

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('The job has failed due to a connection error', 4)

def sj_tLogRow_2():
    """Talend subjob starting at tLogRow_2."""
    globalMap["__current_component"] = 'tLogRow_2'
    # --- tLogRow tLogRow_2
    # tLogRow tLogRow_2 is deactivated in Talend
    pass

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_9 (parameter)
    # tPostgresqlInput tDBInput_9 is deactivated in Talend
    pass

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tDBInput_13()  # COMPONENT_OK tJava_11 -> tDBInput_13
    sj_tJava_17()  # SUBJOB_OK tJava_11 -> tJava_17

def sj_tDBInput_13():
    """Talend subjob starting at tDBInput_13."""
    globalMap["__current_component"] = 'tDBInput_13'
    # --- tPostgresqlInput tDBInput_13 (max_date)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row17 = by_position(read_sql(f"""
SELECT
  MAX(upd_date_bf_txn) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}` /* WHERE source_application='PHOENIX' */
"""), ['last_load_date'])
    df_row17 = talend_schema(df_row17, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '2020-04-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDie_4():
    """Talend subjob starting at tDie_4."""
    globalMap["__current_component"] = 'tDie_4'
    # --- tDie tDie_4
    tDie('this job has been failed', 4)

def sj_tDie_5():
    """Talend subjob starting at tDie_5."""
    globalMap["__current_component"] = 'tDie_5'
    # --- tDie tDie_5
    tDie('this job has been failed', 4)

def sj_tDie_6():
    """Talend subjob starting at tDie_6."""
    globalMap["__current_component"] = 'tDie_6'
    # --- tDie tDie_6
    tDie('this job has been failed', 4)

def sj_tDie_7():
    """Talend subjob starting at tDie_7."""
    globalMap["__current_component"] = 'tDie_7'
    # --- tDie tDie_7
    tDie('this job has been failed', 4)

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    # COMPONENT_OK -> tFileInputExcel_1 is deactivated
    sj_tJava_6()  # SUBJOB_OK tJava_10 -> tJava_6

def sj_tFileInputExcel_1():
    """Talend subjob starting at tFileInputExcel_1."""
    globalMap["__current_component"] = 'tFileInputExcel_1'
    # --- tPostgresqlOutput tDBOutput_8 (member_benefit_premium_group_staging)
    # tPostgresqlOutput tDBOutput_8 is deactivated in Talend
    # --- tFileInputExcel tFileInputExcel_1
    # tFileInputExcel tFileInputExcel_1 is deactivated in Talend
    # --- tMap tMap_4
    # tMap tMap_4 is deactivated in Talend
    pass

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_3 (SY_SYS_CODE)
    df_row12 = by_position(read_sql(f"""
SELECT
  `EDESC`,
  `SYS_CODE`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE
WHERE
  `SYS_TYPE` = 'BENEFIT_TYPE'
"""), ['EDESC', 'SYS_CODE'])
    df_row12 = talend_schema(df_row12, [('EDESC', 'String'), ('SYS_CODE', 'String')])
    # --- tPostgresqlInput tDBInput_4 (policy_member_premium)
    df_row13 = by_position(read_sql(f"""
WITH latest_records AS (
  SELECT
    transaction_date,
    transaction_reporting_date,
    nop,
    policy_nol,
    cont_no,
    cont_yymm,
    membership_id,
    transaction_id,
    nof,
    ROW_NUMBER() OVER (
      PARTITION BY `cont_no`, `cont_yymm`, `membership_id`, `transaction_id`
      ORDER BY `create_date_src` DESC NULLS FIRST
    ) AS rn
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    COALESCE(`transaction_status`, 'F') = 'F' AND source_application = 'Phoenix'
)
SELECT
  transaction_date,
  transaction_reporting_date,
  nop,
  policy_nol,
  `cont_no` || `cont_yymm` || `membership_id` || `transaction_id` AS KEY,
  nof
FROM latest_records
WHERE
  rn = 1
"""), ['transaction_date', 'transaction_reporting_date', 'nop', 'policy_nol', 'key', 'nof'])
    df_row13 = talend_schema(df_row13, [('transaction_date', 'Date'), ('transaction_reporting_date', 'Date'), ('nop', 'BigDecimal'), ('policy_nol', 'BigDecimal'), ('key', 'String'), ('nof', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_5 (BF_MBR_WRITTEN_DTL)
    df_row14 = by_position(read_sql(f"""
SELECT
  COALESCE(a.`DOC_NO`, 'NA') AS DOC_NO,
  a.`ADJ_CODE`,
  a.`MBRSHP_NO`,
  a.`MBR_NO`,
  a.`CONT_NO`,
  a.`CONT_YYMM`,
  SUM(a.`BENEFIT_RATE_AMT`) AS TOTAL_BENEFIT_RATE_AMT,
  MIN(a.`CRT_DATE`) AS MIN_CRT_DATE,
  MIN(a.`REPLICATIONDATETIME`) AS MIN_REPLICATIONDATETIME,
  MIN(a.`UPD_DATE`) AS MIN_UPD_DATE,
  a.`CONT_NO` /* Composite KEY */ || a.`CONT_YYMM` || a.`MBRSHP_NO` || COALESCE(a.`DOC_NO`, 'NA') AS KEY,
  a.`CONT_NO` /* Custom Contract ID logic */ || SUBSTRING(a.`CONT_YYMM`, 1, 4) || MR_CONTRACT.`RENEW_YEAR_NO` || SUBSTRING(
    CASE WHEN LENGTH(a.`MBR_NO`) < 10 THEN LPAD(a.`MBR_NO`, 10, '0') ELSE a.`MBR_NO` END,
    1,
    7
  ) AS CUSTOM_CONTRACT_ID,
  a.`BENEFIT`,
  MR_CONTRACT.`CONT_NO` || SUBSTRING(MR_CONTRACT.`CONT_YYMM`, 1, 4) || MR_CONTRACT.`RENEW_YEAR_NO` AS master_policy_number
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BF_MBR_WRITTEN_DTL AS a
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CONTRACT AS MR_CONTRACT
  ON a.`CONT_NO` = MR_CONTRACT.`CONT_NO` AND a.`CONT_YYMM` = MR_CONTRACT.`CONT_YYMM`
WHERE
  a.`DOC_NO` IS NOT NULL
  AND a.`BENEFIT` IS NOT NULL
  AND (
    a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR (
      a.`CONT_NO` || a.`CONT_YYMM` || a.`MBRSHP_NO` || COALESCE(a.`DOC_NO`, 'NA')
    ) IN (
      SELECT
        key
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_member_premium_br_mbr_written_delta
    )
  )
GROUP BY
  a.`DOC_NO`,
  a.`CONT_NO`,
  a.`CONT_YYMM`,
  a.`ADJ_CODE`,
  a.`MBRSHP_NO`,
  a.`MBR_NO`,
  MR_CONTRACT.`RENEW_YEAR_NO`,
  a.`BENEFIT`,
  MR_CONTRACT.`CONT_NO`,
  MR_CONTRACT.`CONT_YYMM`,
  MR_CONTRACT.`RENEW_YEAR_NO`
"""), ['doc_no', 'ADJ_CODE', 'MBRSHP_NO', 'MBR_NO', 'CONT_NO', 'CONT_YYMM', 'total_benefit_rate_amt', 'min_crt_date', 'min_replicationdatetime', 'min_upd_date', 'KEY', 'CUSTOM_CONTRACT_ID', 'BENEFIT', 'master_policy_number'])
    df_row14 = talend_schema(df_row14, [('doc_no', 'String'), ('ADJ_CODE', 'String'), ('MBRSHP_NO', 'String'), ('MBR_NO', 'String'), ('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('total_benefit_rate_amt', 'BigDecimal'), ('min_crt_date', 'Date'), ('min_replicationdatetime', 'Date'), ('min_upd_date', 'Date'), ('KEY', 'String'), ('CUSTOM_CONTRACT_ID', 'String'), ('BENEFIT', 'String'), ('master_policy_number', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_7 (MR_CUSTOMER_TBL)
    df_row16 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  CASE
    WHEN CAST(a.`IS_MASTER_POLICY_CONCEPT` AS INT) IN (2, 4)
    THEN 'B2O'
    WHEN a.`IS_MASTER_POLICY_CONCEPT` IS NULL
    THEN 'B2B'
  END AS BUSINESS_MODEL
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.MR_CUSTOMER_TBL AS a
"""), ['CONT_NO', 'BUSINESS_MODEL'])
    df_row16 = talend_schema(df_row16, [('CONT_NO', 'String'), ('BUSINESS_MODEL', 'String')])
    # --- tPostgresqlInput tDBInput_8 (New_Mapping_MHPDETAIL)
    df_row18 = by_position(read_sql(f"""
SELECT
  `mhp_detail_v2`,
  `benefit`
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.new_mapping_mhpdetail
"""), ['mhp_detail_v2', 'benefit'])
    df_row18 = talend_schema(df_row18, [('mhp_detail_v2', 'String'), ('benefit', 'String')])
    # --- tMap tMap_2
    _m = df_row14.alias('row14')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.KEY")).eqNullSafe(F.col("row13.key")), 'inner')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['SYS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.BENEFIT")).eqNullSafe(F.col("row12.SYS_CODE")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['CONT_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.CONT_NO")).eqNullSafe(F.col("row16.CONT_NO")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['benefit'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.BENEFIT")).eqNullSafe(F.col("row18.benefit")), 'left')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row14.doc_no").alias('transaction_id'),
    F.col("row14.CUSTOM_CONTRACT_ID").alias('policy_no'),
    F.col("row14.ADJ_CODE").alias('adj_code'),
    F.col("row14.MBRSHP_NO").alias('membership_id'),
    F.col("row14.MBR_NO").alias('member_no'),
    F.col("row16.BUSINESS_MODEL").alias('business_model'),
    F.col("row14.master_policy_number").alias('master_policy_number'),
    F.lit('Benefit_Wise').alias('transaction_type'),
    F.col("row13.transaction_date").alias('transaction_date'),
    F.lit('MB_Bifurcation').alias('transaction_desc'),
    F.col("row18.mhp_detail_v2").alias('product_code'),
    F.col("row13.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("row12.EDESC").alias('benefit'),
    F.col("row14.CONT_NO").alias('cont_no'),
    F.col("row14.CONT_YYMM").alias('cont_yymm'),
    F.col("row13.nop").alias('nop'),
    F.col("row13.policy_nol").alias('policy_nol'),
    F.col("row14.total_benefit_rate_amt").alias('net_premium'),
    F.lit(Decimal(str(0))).alias('gross_premium'),
    F.lit('N').alias('deletion_status'),
    F.lit('PHOENIX').alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row14.min_crt_date").alias('create_date_src'),
    F.col("row14.min_replicationdatetime").alias('replicationdatetime'),
    F.col("row14.min_upd_date").alias('upd_date_bf_txn'),
    F.col("row13.nof").alias('nof')
)
    # --- tPostgresqlOutput tDBOutput_5 (member_benefit_premium_group)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("transaction_id").alias("transaction_id"), F.col("policy_no").alias("policy_no"), F.col("adj_code").alias("adj_code"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("business_model").alias("business_model"), F.col("master_policy_number").alias("master_policy_number"), F.col("transaction_type").alias("transaction_type"), F.col("transaction_date").alias("transaction_date"), F.col("transaction_desc").alias("transaction_desc"), F.col("product_code").alias("product_code"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("benefit").alias("benefit"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("nop").alias("nop"), F.col("policy_nol").alias("policy_nol"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_date_src").alias("create_date_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("upd_date_bf_txn").alias("upd_date_bf_txn"), F.col("nof").alias("nof")), _t, 'INSERT_OR_UPDATE', keys=['transaction_id', 'policy_no', 'adj_code', 'membership_id', 'member_no', 'benefit'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBInput_6()  # SUBJOB_OK tDBInput_5 -> tDBInput_6

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (BF_MBR_WRITTEN_DTL_history)
    df_row19 = by_position(read_sql(f"""
WITH filtered_mbr_written AS (
  SELECT
    a.`DOC_NO` AS transaction_id,
    a.`ADJ_CODE` AS adj_code,
    a.`MBRSHP_NO` AS membership_id,
    a.`MBR_NO` AS member_no,
    a.`CONT_NO` AS cont_no,
    a.`CONT_YYMM` AS cont_yymm,
    b.`EDESC` AS benefit,
    a.`header_change_oper`,
    ROW_NUMBER() OVER (
      PARTITION BY a.`DOC_NO`, a.`ADJ_CODE`, a.`MBRSHP_NO`, a.`MBR_NO`, a.`CONT_NO`, a.`CONT_YYMM`, b.`EDESC`
      ORDER BY a.`REPLICATIONDATETIME` DESC NULLS FIRST
    ) AS rwn
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.BF_MBR_WRITTEN_DTL_history AS a
  LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS b
    ON a.`BENEFIT` = b.`SYS_CODE`
  WHERE
    a.`DOC_NO` IS NOT NULL
    AND a.`BENEFIT` IS NOT NULL
    AND (
      a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR a.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
)
SELECT
  *
FROM filtered_mbr_written
WHERE
  header_change_oper = 'D' AND rwn = 1
"""), ['transaction_id', 'adj_code', 'membership_id', 'member_no', 'cont_no', 'cont_yymm', 'benefit', 'header_change_oper', 'rwn'])
    df_row19 = talend_schema(df_row19, [('transaction_id', 'String'), ('adj_code', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('benefit', 'String'), ('header_change_oper', 'String'), ('rwn', 'Integer')])
    # --- tMap tMap_5
    _m = df_row19.alias('row19')
    df_out1 = _m.select(
    F.col("row19.transaction_id").alias('transaction_id'),
    F.col("row19.adj_code").alias('adj_code'),
    F.col("row19.membership_id").alias('membership_id'),
    F.col("row19.member_no").alias('member_no'),
    F.col("row19.cont_no").alias('cont_no'),
    F.col("row19.cont_yymm").alias('cont_yymm'),
    F.col("row19.benefit").alias('benefit'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_9 (member_benefit_premium_group)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("transaction_id").alias("transaction_id"), F.col("adj_code").alias("adj_code"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("benefit").alias("benefit"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['transaction_id', 'adj_code', 'membership_id', 'member_no', 'cont_no', 'cont_yymm', 'benefit'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_10():
    """Talend subjob starting at tDBInput_10."""
    globalMap["__current_component"] = 'tDBInput_10'
    # --- tPostgresqlInput tDBInput_10 (policy_member_premium)
    df_row20 = by_position(read_sql(f"""
WITH latest_records AS (
  /* transaction_date,transaction_reporting_date,nop,policy_nol, */
  SELECT
    cont_no,
    cont_yymm,
    membership_id,
    transaction_id,
    ROW_NUMBER() OVER (
      PARTITION BY `cont_no`, `cont_yymm`, `membership_id`, `transaction_id`
      ORDER BY `create_date_src` DESC NULLS FIRST
    ) AS rn /* nof, */
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    COALESCE(`transaction_status`, 'F') = 'F'
    AND source_application = 'Phoenix'
    AND `last_upd_date` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
)
/* transaction_date,transaction_reporting_date,nop,policy_nol,nof, */
SELECT
  `cont_no` || `cont_yymm` || `membership_id` || `transaction_id` AS KEY
FROM latest_records
WHERE
  rn = 1
"""), ['key'])
    df_row20 = talend_schema(df_row20, [('key', 'String')])
    # --- tPostgresqlOutput tDBOutput_11 (member_benefit_premium_group)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table1}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row20.select(F.col("key").alias("key")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_10 -> tDBInput_5

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (postgre_stg)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_8()  # COMPONENT_ERROR tDBConnection_4 -> tDie_8
        raise

def sj_tDie_8():
    """Talend subjob starting at tDie_8."""
    globalMap["__current_component"] = 'tDie_8'
    # --- tDie tDie_8
    tDie('The job has failed due to a connection error', 4)


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
    except Exception as _exc:
        sj_tLogCatcher_1(_exc)
        raise
    finally:
        sj_tPostjob_2()


run_job(main)
