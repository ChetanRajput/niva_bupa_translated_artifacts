# Databricks notebook source
# Translated from Talend job claims_value_added_services_maximus 0.7 (claims_value_added_services_maximus/process/claims_value_added_services_maximus_0.7.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_value_added_services_maximus'
CONTEXT_TYPES = {'context_file_path': 'String',
 'dayscount': 'Integer',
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
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'last_load_date2': 'String',
 'max_rejection_id': 'Integer',
 'hist_table_name': 'String',
 'incremental_end_datetime': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String'}
CONTEXT_DEFAULTS = {'context_file_path': '"/home/nivanewbi/context_claims_value_added_services.csv"',
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'last_load_date': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'MAXIMUS',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'claims_value_added_services',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_claims',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'last_load_date2': None,
 'max_rejection_id': None,
 'hist_table_name': 'claims_value_added_services_hist',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs'}  # non-secret values from the Talend context file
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
    context.source_table_name = 'CL_CLM_VAS'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_4()  # SUBJOB_OK tJava_1 -> tJava_4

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
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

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
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_10
        sj_tJava_10()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_12
        sj_tJava_12()
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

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
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_3

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row17 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row17.alias('row17')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row17.moment").alias('moment'),
    F.col("row17.pid").alias('pid'),
    F.col("row17.root_pid").alias('root_pid'),
    F.col("row17.father_pid").alias('father_pid'),
    F.col("row17.project").alias('project'),
    F.col("row17.job").alias('job'),
    F.col("row17.context").alias('context'),
    F.col("row17.priority").alias('priority'),
    F.col("row17.type").alias('type'),
    F.col("row17.origin").alias('origin'),
    F.col("row17.message").alias('message'),
    F.col("row17.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row17.moment").alias('moment'),
    F.col("row17.job").alias('job_name'),
    F.col("row17.message").alias('message'),
    F.col("row17.root_pid").alias('root_pid')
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
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tJavaRow tJavaRow_2
    row17 = single_row(df_row17)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row17['message']
        job_name = row17['job']
        error_time = row17['moment']
        root_pid = row17['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row18 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row18.collect():  # Talend sends one mail per incoming row
        row18 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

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

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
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
) AS ab
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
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

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_10 -> tDBInput_2
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_10 -> tSetGlobalVar_1

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (CL_CLM_VAS)
    df_row3 = by_position(read_sql(f"""
SELECT
  CV.`BOOKED_ID`,
  CV.`BENEFIT_TYPE`,
  CV.`CLAIM_TYPE`,
  COALESCE(CAST(CV.`PREAUTH_ID` AS STRING), 'NA') AS `PREAUTH_ID`,
  COALESCE(CV.`VOU_NO`, 'NA') AS `VOU_NO`,
  CV.`BOOKED_AMT`,
  CV.`PREAUTH_APP_AMT`,
  CV.`CLAIM_APP_AMT`,
  CV.`POLICY_NO`,
  CV.`MBRSHP_NO`,
  CV.`MEMBER_NAME`,
  CV.`BOOKED_DATE`,
  CV.`CONSULTATION_DATE`,
  CV.`INV_DATE`,
  CV.`APPROVER`,
  CV.`DC_NAME`,
  CV.`REPLICATIONDATETIME`,
  CV.`CRT_DATE`,
  CV.`UPD_DATE`,
  PDV.`PAY_DATE`,
  PDV.`SUBMIT_BY`,
  PDV.`PAY_AMT`,
  SC1.`EDESC` AS `VAL_CLAIM_STATUS`,
  SC2.`EDESC` AS `PAYMENT_TYPE`,
  PDV.`CHQ_NO`,
  PDV.`PAY_METHOD`,
  PDV.`PAY_DESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_VAS AS CV
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_PAY_DTL_VAS AS PDV
  ON CV.`VOU_NO` = PDV.`VOU_NO`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS SC1
  ON CV.`STATUS` = SC1.`SYS_CODE` AND SC1.`SYS_TYPE` = 'VAS_STATUS'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS SC2
  ON PDV.`PAY_TYPE` = SC2.`SYS_CODE`
  AND SC2.`SYS_TYPE` = 'PAY_TYPE' /* WHERE CV.\"PREAUTH_ID\"='11215903' */
"""), ['BOOKED_ID', 'BENEFIT_TYPE', 'CLAIM_TYPE', 'PREAUTH_ID', 'VOU_NO', 'BOOKED_AMT', 'PREAUTH_APP_AMT', 'CLAIM_APP_AMT', 'POLICY_NO', 'MBRSHP_NO', 'MEMBER_NAME', 'BOOKED_DATE', 'CONSULTATION_DATE', 'INV_DATE', 'APPROVER', 'DC_NAME', 'REPLICATIONDATETIME', 'CRT_DATE', 'UPD_DATE', 'PAY_DATE', 'SUBMIT_BY', 'PAY_AMT', 'VAL_CLAIM_STATUS', 'PAYMENT_TYPE', 'CHQ_NO', 'PAY_METHOD', 'PAY_DESC'])
    df_row3 = talend_schema(df_row3, [('BOOKED_ID', 'String'), ('BENEFIT_TYPE', 'String'), ('CLAIM_TYPE', 'String'), ('PREAUTH_ID', 'String'), ('VOU_NO', 'String'), ('BOOKED_AMT', 'BigDecimal'), ('PREAUTH_APP_AMT', 'BigDecimal'), ('CLAIM_APP_AMT', 'BigDecimal'), ('POLICY_NO', 'String'), ('MBRSHP_NO', 'String'), ('MEMBER_NAME', 'String'), ('BOOKED_DATE', 'Date'), ('CONSULTATION_DATE', 'Date'), ('INV_DATE', 'Date'), ('APPROVER', 'String'), ('DC_NAME', 'String'), ('REPLICATIONDATETIME', 'Date'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('PAY_DATE', 'Date'), ('SUBMIT_BY', 'String'), ('PAY_AMT', 'BigDecimal'), ('VAL_CLAIM_STATUS', 'String'), ('PAYMENT_TYPE', 'String'), ('CHQ_NO', 'String'), ('PAY_METHOD', 'String'), ('PAY_DESC', 'String')])
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_row3, ['PREAUTH_ID', 'VOU_NO'], case_sensitive=False)
    df_row1 = _uniq
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.BOOKED_ID").alias('booked_id'),
    F.col("row1.BENEFIT_TYPE").alias('benefit_type'),
    F.col("row1.CLAIM_TYPE").alias('claim_type'),
    F.col("row1.VAL_CLAIM_STATUS").alias('val_claim_status'),
    F.col("row1.PREAUTH_ID").alias('preauth_id'),
    F.col("row1.VOU_NO").alias('claim_id'),
    F.col("row1.BOOKED_AMT").alias('booked_amount'),
    F.col("row1.PREAUTH_APP_AMT").alias('preauth_app_amount'),
    F.col("row1.CLAIM_APP_AMT").alias('claim_app_amount'),
    F.col("row1.POLICY_NO").alias('policy_number'),
    F.col("row1.MBRSHP_NO").alias('membership_number'),
    F.col("row1.MEMBER_NAME").alias('member_name'),
    F.col("row1.BOOKED_DATE").alias('booked_date'),
    F.col("row1.CONSULTATION_DATE").alias('consultation_date'),
    F.col("row1.INV_DATE").alias('invoice_date'),
    F.col("row1.APPROVER").alias('approver_name'),
    F.col("row1.DC_NAME").alias('provider_name'),
    F.col("row1.PAY_DATE").alias('payment_date'),
    F.col("row1.PAYMENT_TYPE").alias('payment_type'),
    F.col("row1.PAY_AMT").alias('payment_amount'),
    F.col("row1.SUBMIT_BY").alias('claim_submitted_by'),
    F.lit(context.source_system).alias('source_application'),
    F.col("row1.REPLICATIONDATETIME").alias('replicationdatetime'),
    getCurrentDate().alias('creation_date_and_time'),
    F.col("row1.CRT_DATE").alias('create_datetime_src'),
    F.col("row1.UPD_DATE").alias('upd_datetime_src'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('no').alias('deletion_status'),
    F.col("row1.CHQ_NO").alias('cheque_number'),
    F.col("row1.PAY_METHOD").alias('payment_method'),
    F.col("row1.PAY_DESC").alias('payment_desc')
)
    # --- tPostgresqlOutput tDBOutput_6 (claims_value_added_services)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("booked_id").alias("booked_id"), F.col("benefit_type").alias("benefit_type"), F.col("claim_type").alias("claim_type"), F.col("val_claim_status").alias("val_claim_status"), F.col("preauth_id").alias("preauth_id"), F.col("claim_id").alias("claim_id"), F.col("booked_amount").alias("booked_amount"), F.col("preauth_app_amount").alias("preauth_app_amount"), F.col("claim_app_amount").alias("claim_app_amount"), F.col("policy_number").alias("policy_number"), F.col("membership_number").alias("membership_number"), F.col("member_name").alias("member_name"), F.col("booked_date").alias("booked_date"), F.col("consultation_date").alias("consultation_date"), F.col("invoice_date").alias("invoice_date"), F.col("approver_name").alias("approver_name"), F.col("provider_name").alias("provider_name"), F.col("payment_date").alias("payment_date"), F.col("payment_type").alias("payment_type"), F.col("payment_amount").alias("payment_amount"), F.col("claim_submitted_by").alias("claim_submitted_by"), F.col("source_application").alias("source_application"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("cheque_number").alias("cheque_number"), F.col("payment_method").alias("payment_method"), F.col("payment_desc").alias("payment_desc")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_6_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (claims_value_added_services)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`upd_datetime_src`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_value_added_services
WHERE
  `source_application` = 'MAXIMUS'
"""), ['last_load_date2'])
    df_row9 = talend_schema(df_row9, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_3 -> tDBRow_1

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

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_12 -> tDBInput_6
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_12 -> tSetGlobalVar_2

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (CL_CLM_VAS)
    df_row2 = by_position(read_sql(f"""
SELECT
  CV.`BOOKED_ID`,
  CV.`BENEFIT_TYPE`,
  CV.`CLAIM_TYPE`,
  COALESCE(CAST(CV.`PREAUTH_ID` AS STRING), 'NA') AS `PREAUTH_ID`,
  COALESCE(CV.`VOU_NO`, 'NA') AS `VOU_NO`,
  CV.`BOOKED_AMT`,
  CV.`PREAUTH_APP_AMT`,
  CV.`CLAIM_APP_AMT`,
  CV.`POLICY_NO`,
  CV.`MBRSHP_NO`,
  CV.`MEMBER_NAME`,
  CV.`BOOKED_DATE`,
  CV.`CONSULTATION_DATE`,
  CV.`INV_DATE`,
  CV.`APPROVER`,
  CV.`DC_NAME`,
  CV.`REPLICATIONDATETIME`,
  CV.`CRT_DATE`,
  CV.`UPD_DATE`,
  PDV.`PAY_DATE`,
  PDV.`SUBMIT_BY`,
  PDV.`PAY_AMT`,
  SC1.`EDESC` AS `VAL_CLAIM_STATUS`,
  SC2.`EDESC` AS `PAYMENT_TYPE`,
  PDV.`CHQ_NO`,
  PDV.`PAY_METHOD`,
  PDV.`PAY_DESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_VAS AS CV
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_PAY_DTL_VAS AS PDV
  ON CV.`VOU_NO` = PDV.`VOU_NO`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS SC1
  ON CV.`STATUS` = SC1.`SYS_CODE` AND SC1.`SYS_TYPE` = 'VAS_STATUS'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS SC2
  ON PDV.`PAY_TYPE` = SC2.`SYS_CODE` AND SC2.`SYS_TYPE` = 'PAY_TYPE'
/* WHERE CV.\"PREAUTH_ID\"='11215903' */
/* WHERE CV.\"REPLICATIONDATETIME\">='{context.last_load_date}' OR */
/* PDV.\"REPLICATIONDATETIME\">='{context.last_load_date}' */
WHERE
  (
    CV.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR PDV.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['BOOKED_ID', 'BENEFIT_TYPE', 'CLAIM_TYPE', 'PREAUTH_ID', 'VOU_NO', 'BOOKED_AMT', 'PREAUTH_APP_AMT', 'CLAIM_APP_AMT', 'POLICY_NO', 'MBRSHP_NO', 'MEMBER_NAME', 'BOOKED_DATE', 'CONSULTATION_DATE', 'INV_DATE', 'APPROVER', 'DC_NAME', 'REPLICATIONDATETIME', 'CRT_DATE', 'UPD_DATE', 'PAY_DATE', 'SUBMIT_BY', 'PAY_AMT', 'VAL_CLAIM_STATUS', 'PAYMENT_TYPE', 'CHQ_NO', 'PAY_METHOD', 'PAY_DESC'])
    df_row2 = talend_schema(df_row2, [('BOOKED_ID', 'String'), ('BENEFIT_TYPE', 'String'), ('CLAIM_TYPE', 'String'), ('PREAUTH_ID', 'String'), ('VOU_NO', 'String'), ('BOOKED_AMT', 'BigDecimal'), ('PREAUTH_APP_AMT', 'BigDecimal'), ('CLAIM_APP_AMT', 'BigDecimal'), ('POLICY_NO', 'String'), ('MBRSHP_NO', 'String'), ('MEMBER_NAME', 'String'), ('BOOKED_DATE', 'Date'), ('CONSULTATION_DATE', 'Date'), ('INV_DATE', 'Date'), ('APPROVER', 'String'), ('DC_NAME', 'String'), ('REPLICATIONDATETIME', 'Date'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('PAY_DATE', 'Date'), ('SUBMIT_BY', 'String'), ('PAY_AMT', 'BigDecimal'), ('VAL_CLAIM_STATUS', 'String'), ('PAYMENT_TYPE', 'String'), ('CHQ_NO', 'String'), ('PAY_METHOD', 'String'), ('PAY_DESC', 'String')])
    # --- tUniqRow tUniqRow_2
    _uniq, _dups = tUniqRow(df_row2, ['PREAUTH_ID', 'VOU_NO'], case_sensitive=False)
    df_row4 = _uniq
    # --- tMap tMap_4
    _m = df_row4.alias('row4')
    df_copyOfout1 = _m.select(
    F.col("row4.BOOKED_ID").alias('booked_id'),
    F.col("row4.BENEFIT_TYPE").alias('benefit_type'),
    F.col("row4.CLAIM_TYPE").alias('claim_type'),
    F.col("row4.VAL_CLAIM_STATUS").alias('val_claim_status'),
    F.col("row4.PREAUTH_ID").alias('preauth_id'),
    F.col("row4.VOU_NO").alias('claim_id'),
    F.col("row4.BOOKED_AMT").alias('booked_amount'),
    F.col("row4.PREAUTH_APP_AMT").alias('preauth_app_amount'),
    F.col("row4.CLAIM_APP_AMT").alias('claim_app_amount'),
    F.col("row4.POLICY_NO").alias('policy_number'),
    F.col("row4.MBRSHP_NO").alias('membership_number'),
    F.col("row4.MEMBER_NAME").alias('member_name'),
    F.col("row4.BOOKED_DATE").alias('booked_date'),
    F.col("row4.CONSULTATION_DATE").alias('consultation_date'),
    F.col("row4.INV_DATE").alias('invoice_date'),
    F.col("row4.APPROVER").alias('approver_name'),
    F.col("row4.DC_NAME").alias('provider_name'),
    F.col("row4.PAY_DATE").alias('payment_date'),
    F.col("row4.PAYMENT_TYPE").alias('payment_type'),
    F.col("row4.PAY_AMT").alias('payment_amount'),
    F.col("row4.SUBMIT_BY").alias('claim_submitted_by'),
    F.lit(context.source_system).alias('source_application'),
    F.col("row4.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.col("row4.CRT_DATE").alias('create_datetime_src'),
    F.col("row4.UPD_DATE").alias('upd_datetime_src'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('no').alias('deletion_status'),
    F.col("row4.CHQ_NO").alias('cheque_number'),
    F.col("row4.PAY_METHOD").alias('payment_method'),
    F.col("row4.PAY_DESC").alias('payment_desc')
)
    # --- tPostgresqlOutput tDBOutput_8 (claims_value_added_services)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("booked_id").alias("booked_id"), F.col("benefit_type").alias("benefit_type"), F.col("claim_type").alias("claim_type"), F.col("val_claim_status").alias("val_claim_status"), F.col("preauth_id").alias("preauth_id"), F.col("claim_id").alias("claim_id"), F.col("booked_amount").alias("booked_amount"), F.col("preauth_app_amount").alias("preauth_app_amount"), F.col("claim_app_amount").alias("claim_app_amount"), F.col("policy_number").alias("policy_number"), F.col("membership_number").alias("membership_number"), F.col("member_name").alias("member_name"), F.col("booked_date").alias("booked_date"), F.col("consultation_date").alias("consultation_date"), F.col("invoice_date").alias("invoice_date"), F.col("approver_name").alias("approver_name"), F.col("provider_name").alias("provider_name"), F.col("payment_date").alias("payment_date"), F.col("payment_type").alias("payment_type"), F.col("payment_amount").alias("payment_amount"), F.col("claim_submitted_by").alias("claim_submitted_by"), F.col("source_application").alias("source_application"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("cheque_number").alias("cheque_number"), F.col("payment_method").alias("payment_method"), F.col("payment_desc").alias("payment_desc")), _t, 'UPDATE_OR_INSERT', keys=['preauth_id', 'claim_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_8_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_8_NB_LINE_UPDATED')

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (claims_value_added_services_hist)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.hist_table_name}` (
  booked_id,
  benefit_type,
  claim_type,
  val_claim_status,
  preauth_id,
  claim_id,
  booked_amount,
  preauth_app_amount,
  claim_app_amount,
  policy_number,
  membership_number,
  member_name,
  booked_date,
  consultation_date,
  invoice_date,
  approver_name,
  provider_name,
  payment_date,
  payment_type,
  payment_amount,
  claim_submitted_by,
  source_application,
  replicationdatetime,
  creation_date_and_time,
  create_datetime_src,
  upd_datetime_src,
  last_updated_date_and_time,
  deletion_status,
  cheque_number,
  payment_method,
  payment_desc
)
SELECT
  booked_id,
  benefit_type,
  claim_type,
  val_claim_status,
  preauth_id,
  claim_id,
  booked_amount,
  preauth_app_amount,
  claim_app_amount,
  policy_number,
  membership_number,
  member_name,
  booked_date,
  consultation_date,
  invoice_date,
  approver_name,
  provider_name,
  payment_date,
  payment_type,
  payment_amount,
  claim_submitted_by,
  source_application,
  replicationdatetime,
  creation_date_and_time,
  create_datetime_src,
  upd_datetime_src,
  last_updated_date_and_time,
  deletion_status,
  cheque_number,
  payment_method,
  payment_desc
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  `source_application` = 'MAXIMUS' AND last_updated_date_and_time > '{context.last_load_date}'
""")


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
