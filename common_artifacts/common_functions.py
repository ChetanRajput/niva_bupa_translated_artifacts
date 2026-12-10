"""Shared helpers for jobs translated from Talend to Databricks (PySpark + Delta).

Hand-maintained (not generated). Generated jobs do:

    from common_functions import *

Naming:
  * Talend routine functions keep their Talend names (getCurrentDate, formatDate,
    ISNULL, UPCASE, safeBigDecimal, isEmailValid, ...) so a translated tMap/tJava
    expression reads like the original. They take and return Spark Columns.
  * Job-framework helpers (context, globalMap, watermark, status/error logging,
    Delta writes) use snake_case because Talend has no function for them; they
    replace whole component patterns.

Semantics notes (checked by the sample-data comparison, not by eye):
  * Talend/Java date patterns are SimpleDateFormat; Spark's datetime patterns
    agree for the patterns used in this repo (yyyy-MM-dd, HH:mm:ss, dd/MM/yyyy ...).
  * Java string concatenation turns null into "null"; Spark concat returns null.
    Use concat_java() where a translated expression depends on the Java behaviour.

Status: skeleton. Functions marked "# TODO(design)" wait on the decisions listed
in the engine repo HANDOFF.md (log_db table locations, alerting).
"""
from __future__ import annotations

import datetime
import json
import re
from decimal import Decimal, InvalidOperation

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


JOB_TIMEZONE = "Asia/Kolkata"  # decision D8: keep IST like the Talend JVMs


def set_job_timezone(tz: str = JOB_TIMEZONE) -> None:
    """Make Spark (session time zone) and the driver (datetime.now, naive datetimes) use the Talend time zone."""
    import os
    import time
    os.environ["TZ"] = tz
    if hasattr(time, "tzset"):
        time.tzset()
    s = _spark()
    s.conf.set("spark.sql.session.timeZone", tz)
    # New Delta tables use the proleptic Gregorian calendar; without this, Talend defaults such as
    # '1900-01-01 00:00:00' IST (1899 in UTC) fail with WRITE_ANCIENT_DATETIME.
    for key in ("spark.sql.parquet.datetimeRebaseModeInWrite", "spark.sql.parquet.int96RebaseModeInWrite"):
        s.conf.set(key, "CORRECTED")


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _col(c) -> Column:
    return c if isinstance(c, Column) else F.col(c)


# ---------------------------------------------------------------------------
# Talend: TalendDate
# ---------------------------------------------------------------------------

def getCurrentDate() -> Column:
    """TalendDate.getCurrentDate(): current timestamp (fixed per query in Spark)."""
    return F.current_timestamp()


def getDate(pattern: str) -> Column:
    """TalendDate.getDate("yyyy-MM-dd"): current date-time formatted as string."""
    return F.date_format(F.current_timestamp(), pattern)


def formatDate(pattern: str, date) -> Column:
    """TalendDate.formatDate(pattern, date) -> string."""
    return F.date_format(_col(date), pattern)


def parseDate(pattern: str, string) -> Column:
    """TalendDate.parseDate(pattern, string) -> timestamp (null if unparsable; Talend throws)."""
    return F.to_timestamp(_col(string), pattern)


_SECONDS = {"HH": 3600, "mm": 60, "ss": 1}


def addDate(date, n, unit: str) -> Column:
    """TalendDate.addDate(date, n, "yyyy"|"MM"|"dd"|"HH"|"mm"|"ss") -> timestamp."""
    d = _col(date).cast("timestamp")
    n = n if isinstance(n, Column) else F.lit(n)
    if unit == "yyyy":
        return F.add_months(d, n * 12).cast("timestamp") + (d - F.date_trunc("day", d))
    if unit == "MM":
        return F.add_months(d, n).cast("timestamp") + (d - F.date_trunc("day", d))
    if unit == "dd":
        return d + F.expr("INTERVAL 1 DAY") * n
    return F.timestamp_seconds(F.unix_timestamp(d) + n * _SECONDS[unit])


def diffDate(date1, date2, unit: str = "dd") -> Column:
    """TalendDate.diffDate(d1, d2, unit): d1 - d2 in whole units.

    Talend computes "dd" from milliseconds / 86400000 (truncated), so it is
    time-of-day sensitive; this matches that, not Spark's calendar datediff.
    """
    secs = F.unix_timestamp(_col(date1)) - F.unix_timestamp(_col(date2))
    if unit == "dd":
        return (secs / 86400).cast("long")
    if unit in _SECONDS:
        return (secs / _SECONDS[unit]).cast("long")
    months = F.months_between(_col(date1), _col(date2))
    return (months if unit == "MM" else months / 12).cast("long")


# ---------------------------------------------------------------------------
# Talend: Relational / StringHandling
# ---------------------------------------------------------------------------

def ISNULL(c) -> Column:
    """Relational.ISNULL(x)."""
    return _col(c).isNull()


def UPCASE(c) -> Column:
    return F.upper(_col(c))


def DOWNCASE(c) -> Column:
    return F.lower(_col(c))


def TRIM(c) -> Column:
    """StringHandling.TRIM. Java trim() strips all chars <= U+0020; Spark trim strips spaces only."""
    return F.regexp_replace(_col(c), r"^[\x00-\x20]+|[\x00-\x20]+$", "")


def LEFT(c, n: int) -> Column:
    return F.substring(_col(c), 1, n)


def RIGHT(c, n: int) -> Column:
    return F.substring(_col(c), -n, n)


def LEN(c) -> Column:
    return F.length(_col(c))


def concat_java(*parts) -> Column:
    """Java "a" + b: a null operand becomes the text "null" instead of nulling the result.

    Pass Columns for columns and plain Python values for literals.
    """
    return F.concat(*[F.coalesce(p.cast("string"), F.lit("null")) if isinstance(p, Column) else F.lit(str(p))
                      for p in parts])


# ---------------------------------------------------------------------------
# Talend: Numeric
# ---------------------------------------------------------------------------

_sequences: dict[str, int] = {}


def sequence(df: DataFrame, out_col: str, seq_name: str, start: int = 1, step: int = 1,
             order_by: list | None = None) -> DataFrame:
    """Numeric.sequence(name, start, step) applied to a whole DataFrame.

    Talend numbers rows in flow order and keeps the counter per name for the
    whole job run; here the counter continues across calls with the same name.
    Row order is only deterministic if order_by is given.
    """
    offset = _sequences.get(seq_name, start)
    w = Window.orderBy(*(order_by or [F.monotonically_increasing_id()]))
    out = df.withColumn(out_col, (F.lit(offset) + (F.row_number().over(w) - 1) * step).cast("long"))
    _sequences[seq_name] = offset + out.count() * step
    return out


def resetSequence(seq_name: str, start: int = 1) -> None:
    _sequences[seq_name] = start


# ---------------------------------------------------------------------------
# Custom routines from the Talend project (code/routines)
# ---------------------------------------------------------------------------

def _safe_big_decimal(raw) -> Decimal:
    if raw is None:
        return Decimal(0)
    s = str(raw).strip()
    for ch in ("₹", "$", "€", ",", " ", " ", "\t"):
        s = s.replace(ch, "")
    s = re.sub(r"[^0-9.\-]", "", s)
    if s in ("", "-", ".", "-."):
        return Decimal(0)
    d = s.find(".")
    if d != -1:
        s = s[: d + 1] + s[d + 1:].replace(".", "")
    if s.rfind("-") > 0:
        s = s.replace("-", "")
    try:
        return Decimal(s)
    except InvalidOperation:
        print("[safeBigDecimal] BAD VALUE raw='%s' cleaned='%s'" % (raw, s))
        return Decimal(0)


# Executors cannot import this module (it is on the driver's sys.path only), so the UDF is
# pickled by value: cloudpickle does that for functions whose module is "__main__".
_safe_big_decimal.__module__ = "__main__"
_safe_big_decimal_udf = F.udf(_safe_big_decimal, T.DecimalType(38, 10))


def safeBigDecimal(c) -> Column:
    """NumberUtils.safeBigDecimal: strip currency/garbage, null/bad -> 0.

    Python UDF for exact parity with the Java routine (6 uses in the repo).
    """
    return _safe_big_decimal_udf(_col(c).cast("string"))


_EMAIL_RE = r"^(?!.*\.\.)([\w\-.]+)@[\w\-.]+\.[a-zA-Z]{2,15}$"
_DATE_RE = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"
_MOBILE_RE = r"^\+?(\d{1,3})?[-.\s]?\(?(\d{1,4})?\)?[-.\s]?\d{1,4}[-.\s]?\d{1,9}$"


def isEmailValid(c) -> Column:
    """data_quality.isEmailValid (Java matches() = full match; trims input)."""
    return F.trim(_col(c)).rlike(_EMAIL_RE)


def isdateValid(c) -> Column:
    """data_quality.isdateValid: 'yyyy-MM-dd HH:mm:ss' shape check only."""
    return _col(c).rlike(_DATE_RE)


def isMobilevalid(c) -> Column:
    """data_quality.isMobilevalid."""
    return _col(c).rlike(_MOBILE_RE)


def extractLast10Digit(c) -> Column:
    """data_quality.extractLast10Digit: last 10 chars of the trimmed value if longer than 10."""
    t = F.trim(_col(c))
    return F.when(F.length(t) > 10, F.substring(t, -10, 10)).otherwise(t)


# ---------------------------------------------------------------------------
# More Talend column functions (used by translated tMap expressions)
# ---------------------------------------------------------------------------

def isDate(c, pattern: str) -> Column:
    """TalendDate.isDate(string, pattern): parsable with the pattern."""
    return F.to_timestamp(_col(c).cast("string"), pattern).isNotNull()


def diffDateFloor(date1, date2, unit: str = "yyyy") -> Column:
    """TalendDate.diffDateFloor: whole units between d2 and d1, rounded down (e.g. age in years)."""
    months = F.months_between(_col(date1), _col(date2))
    if unit == "yyyy":
        return F.floor(months / 12).cast("long")
    if unit == "MM":
        return F.floor(months).cast("long")
    secs = F.unix_timestamp(_col(date1)) - F.unix_timestamp(_col(date2))
    return F.floor(secs / {"dd": 86400, "HH": 3600, "mm": 60, "ss": 1}[unit]).cast("long")


def getFirstDayOfMonth(c) -> Column:
    return F.trunc(_col(c), "month").cast("timestamp")


def getLastDayOfMonth(c) -> Column:
    return F.last_day(_col(c)).cast("timestamp")


def INDEX(c, sub: str) -> Column:
    """StringHandling.INDEX: 0-based position of sub, -1 if absent (Java indexOf)."""
    return F.instr(_col(c), sub) - 1


def jcompare_col(a, b) -> Column:
    """Java compareTo / TalendDate.compareDate: -1, 0, 1 (null if either side is null)."""
    a, b = _col(a), _col(b)
    return F.when(a.isNull() | b.isNull(), F.lit(None)).when(a < b, -1).when(a > b, 1).otherwise(0)


def sequence_col(name: str, start: int, step: int) -> Column:
    """Numeric.sequence(name, start, step) as an unconditional column.

    Numbers rows in DataFrame order (monotonically_increasing_id), like Talend's
    flow order. The counter does not continue across calls; use sequence() for that.
    """
    w = Window.orderBy(F.monotonically_increasing_id())
    return (F.lit(start) + (F.row_number().over(w) - 1) * F.lit(step)).cast("long")


# ---------------------------------------------------------------------------
# Driver-side (scalar) Talend classes and Java-semantics helpers
#   Used for context, globalMap, RUN_IF conditions, tFixedFlowInput values,
#   tJava code: anything evaluated once, not per row.
# ---------------------------------------------------------------------------



_JAVA_TOKEN = re.compile(r"'[^']*'|y+|M+|d+|H+|h+|m+|s+|S+|E+|a|Z+|z+|X+")


def _java_format(pattern: str, value: datetime.datetime) -> str:
    out, pos = [], 0
    for m in _JAVA_TOKEN.finditer(pattern):
        out.append(pattern[pos:m.start()])
        t, n = m.group(), len(m.group())
        c = t[0]
        if c == "'":
            out.append(t[1:-1] or "'")
        elif c == "y":
            out.append(("%04d" % value.year)[-2:] if n == 2 else "%0*d" % (n, value.year))
        elif c == "M":
            out.append(value.strftime("%B") if n >= 4 else value.strftime("%b") if n == 3 else "%0*d" % (n, value.month))
        elif c == "d":
            out.append("%0*d" % (n, value.day))
        elif c == "H":
            out.append("%0*d" % (n, value.hour))
        elif c == "h":
            out.append("%0*d" % (n, (value.hour % 12) or 12))
        elif c == "m":
            out.append("%0*d" % (n, value.minute))
        elif c == "s":
            out.append("%0*d" % (n, value.second))
        elif c == "S":
            out.append(("%06d" % value.microsecond)[:3].ljust(n, "0")[:n] if n <= 3 else "%0*d" % (n, value.microsecond // 1000))
        elif c == "E":
            out.append(value.strftime("%A") if n >= 4 else value.strftime("%a"))
        elif c == "a":
            out.append(value.strftime("%p"))
        else:  # zones: render as local offset if known
            out.append(value.strftime("%z") if c in "ZX" else value.strftime("%Z"))
        pos = m.end()
    out.append(pattern[pos:])
    return "".join(out)


_STRP = {"yyyy": "%Y", "yy": "%y", "MMMM": "%B", "MMM": "%b", "MM": "%m", "M": "%m", "dd": "%d", "d": "%d",
         "HH": "%H", "H": "%H", "hh": "%I", "h": "%I", "mm": "%M", "m": "%M", "ss": "%S", "s": "%S",
         "SSS": "%f", "SS": "%f", "S": "%f", "EEEE": "%A", "EEE": "%a", "a": "%p", "Z": "%z", "XXX": "%z", "zzz": "%Z"}


def _java_parse(pattern: str, text: str) -> datetime.datetime:
    fmt, pos = [], 0
    for m in _JAVA_TOKEN.finditer(pattern):
        fmt.append(pattern[pos:m.start()].replace("%", "%%"))
        t = m.group()
        fmt.append(t[1:-1].replace("%", "%%") if t[0] == "'" else _STRP.get(t, t))
        pos = m.end()
    fmt.append(pattern[pos:].replace("%", "%%"))
    text = text.strip()
    try:
        return datetime.datetime.strptime(text, "".join(fmt))
    except ValueError as exc:
        # SimpleDateFormat.parse(String) stops at the end of the pattern and ignores trailing text
        m = re.match(r"unconverted data remains: (.*)$", str(exc), re.S)
        if not m:
            raise
        return datetime.datetime.strptime(text[:len(text) - len(m.group(1))], "".join(fmt))


_TIMEDELTA_UNIT = {"dd": "days", "HH": "hours", "mm": "minutes", "ss": "seconds"}


class TalendDate:
    """Scalar TalendDate (same names as Talend)."""

    @staticmethod
    def getCurrentDate():
        return datetime.datetime.now()

    @staticmethod
    def formatDate(pattern, date):
        return None if date is None else _java_format(pattern, date)

    @staticmethod
    def parseDate(pattern, text):
        """Talend throws on bad input; so does this (the job fails like the original)."""
        return None if text is None else _java_parse(pattern, str(text))

    @staticmethod
    def getDate(pattern):
        return _java_format(pattern, datetime.datetime.now())

    @staticmethod
    def isDate(text, pattern):
        try:
            _java_parse(pattern, str(text))
            return True
        except (ValueError, TypeError):
            return False

    @staticmethod
    def addDate(date, n, unit):
        if date is None:
            return None
        if unit in ("yyyy", "MM"):
            months = date.month - 1 + n * (12 if unit == "yyyy" else 1)
            year, month = date.year + months // 12, months % 12 + 1
            import calendar
            return date.replace(year=year, month=month, day=min(date.day, calendar.monthrange(year, month)[1]))
        return date + datetime.timedelta(**{_TIMEDELTA_UNIT[unit]: n})

    @staticmethod
    def diffDate(d1, d2, unit="dd"):
        secs = (d1 - d2).total_seconds()
        if unit in ("yyyy", "MM"):
            months = (d1.year - d2.year) * 12 + d1.month - d2.month
            return int(months / 12) if unit == "yyyy" else months
        return int(secs / {"dd": 86400, "HH": 3600, "mm": 60, "ss": 1}[unit])

    @staticmethod
    def compareDate(d1, d2, pattern=None):
        if pattern:
            d1, d2 = TalendDate.formatDate(pattern, d1), TalendDate.formatDate(pattern, d2)
        return (d1 > d2) - (d1 < d2)

    @staticmethod
    def getFirstDayOfMonth(date):
        return date.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


class StringHandling:
    UPCASE = staticmethod(lambda s: None if s is None else s.upper())
    DOWNCASE = staticmethod(lambda s: None if s is None else s.lower())
    TRIM = staticmethod(lambda s: None if s is None else s.strip(" \t\r\n\x00\x0b\x0c"))
    LEFT = staticmethod(lambda s, n: None if s is None else s[:n])
    RIGHT = staticmethod(lambda s, n: None if s is None else s[-n:] if n else "")
    LEN = staticmethod(lambda s: None if s is None else len(s))
    INDEX = staticmethod(lambda s, sub: s.find(sub))


class Relational:
    ISNULL = staticmethod(lambda v: v is None)


class Numeric:
    @staticmethod
    def sequence(name, start, step):
        """Scalar Numeric.sequence: first call returns start, then start+step, ..."""
        value = _sequences.get(name, start)
        _sequences[name] = value + step
        return value

    @staticmethod
    def resetSequence(name, start):
        _sequences[name] = start


def jstr(v) -> str:
    """Java String.valueOf / "" + v: None -> "null", booleans lower-case, dates as Java toString-ish."""
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def jconcat(*parts) -> str:
    return "".join(jstr(p) for p in parts)


def jequals(a, b) -> bool:
    return a is not None and b is not None and a == b


def jequals_ic(a, b) -> bool:
    return a is not None and b is not None and str(a).lower() == str(b).lower()


def jint(v):
    return None if v is None else int(v)


def jint_div(a, b):
    """Java integer division truncates toward zero."""
    q = abs(a) // abs(b)
    return q if (a >= 0) == (b >= 0) else -q


def jbool(v) -> bool:
    return v is not None and str(v).lower() == "true"


def jmillis(d=None) -> int:
    d = d or datetime.datetime.now()
    return int(d.timestamp() * 1000)


def jsysprop(name):
    import os
    return {"user.dir": os.getcwd(), "line.separator": "\n", "file.separator": "/"}.get(name)


def jreplace_all(s, regex, repl):
    if s is None:
        return None
    return re.sub(regex, re.sub(r"\$(\d)", r"\\\1", repl), s)


def jmatches(s, regex) -> bool:
    return s is not None and re.fullmatch(regex, s) is not None


def jcompare(a, b) -> int:
    return (a > b) - (a < b)


# ---------------------------------------------------------------------------
# Job framework: context and globalMap
# ---------------------------------------------------------------------------

class Context(dict):
    """Talend `context`: attribute access over Lakeflow job parameters.

    Values come from Databricks job/task parameters (dbutils.widgets); defaults
    come from the generated job and the old Talend context file (non-secret keys
    only). Secrets are read with get_secret(), never from parameters.
    """

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError("context.%s is not defined" % name)

    def __setattr__(self, name, value):
        self[name] = value


def _coerce(value, talend_type: str | None):
    """Context values arrive as strings (job parameters / context file): convert like Talend does."""
    if value is None or not isinstance(value, str):
        return value
    t = (talend_type or "String").replace("id_", "")
    try:
        if t in ("Integer", "Long", "Short", "int", "long"):
            return int(value.strip())
        if t in ("Double", "Float", "BigDecimal"):
            return Decimal(value.strip()) if t == "BigDecimal" else float(value.strip())
        if t in ("Boolean", "boolean"):
            return value.strip().lower() == "true"
        if t == "Date":
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d"):
                try:
                    return datetime.datetime.strptime(value.strip(), fmt)
                except ValueError:
                    pass
    except (ValueError, InvalidOperation):
        raise ValueError("context value %r is not a valid %s" % (value, t))
    return value


def load_context(defaults: dict, dbutils=None, types: dict | None = None) -> Context:
    """Talend context: defaults (context file) overridden by Lakeflow job parameters, typed."""
    types = types or {}
    ctx = Context()
    for key, value in defaults.items():
        if dbutils is not None:
            try:
                param = dbutils.widgets.get(key)
                if param != "":
                    value = param
            except Exception:
                pass
        ctx[key] = _coerce(value, types.get(key))
    return ctx


def job_param(dbutils, name: str, default=None):
    if dbutils is None:
        return default
    try:
        value = dbutils.widgets.get(name)
        return value if value != "" else default
    except Exception:
        return default


def run_ids(dbutils) -> tuple[str, str, str]:
    """Talend pid / rootPid / fatherPid. A job started by tRunJob gets its own pid, the root job's id as rootPid
    and its parent's pid as fatherPid (passed by run_child_job); a top-level job has all three equal, using the
    Lakeflow run ids when available."""
    parent_root, parent_pid = _widget(dbutils, CHILD_ROOT_PID), _widget(dbutils, CHILD_FATHER_PID)
    try:
        tags = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson())["attributes"]
        run_id = str(tags.get("currentRunId") or tags.get("runId") or "") or _local_pid()
        root = str(tags.get("rootRunId") or tags.get("multitaskParentRunId") or run_id)
    except Exception:
        run_id = root = _local_pid()
    ids = (run_id, parent_root or parent_pid, parent_pid) if parent_pid else (run_id, root, root)
    globalMap["__talend_run_ids"] = ids
    return ids


CHILD_ROOT_PID, CHILD_FATHER_PID = "talend_root_pid", "talend_father_pid"


def _widget(dbutils, name):
    try:
        return dbutils.widgets.get(name) or None
    except Exception:
        return None


def child_job_args(context, transmit_whole_context: bool = True, params: dict | None = None) -> dict:
    """Arguments a tRunJob passes to its child: the context (if transmitted), explicit parameters, and the
    parent's run ids so the child's rootPid/fatherPid match Talend's."""
    args = {k: jstr(v) for k, v in context.items() if v is not None} if transmit_whole_context else {}
    args.update({k: jstr(v) for k, v in (params or {}).items()})
    ids = globalMap.get("__talend_run_ids")
    if ids:
        args[CHILD_ROOT_PID], args[CHILD_FATHER_PID] = ids[1], ids[0]
    return args


def _local_pid() -> str:
    import uuid
    return uuid.uuid4().hex[:16]


def single_row(df: DataFrame) -> dict:
    """The current row of a flow that Talend Java code reads outside its own input (exact for 1-row flows)."""
    rows = df.limit(2).collect()
    if len(rows) != 1:
        raise RuntimeError("expected exactly one row in an upstream flow read by Java code, got %d" % len(rows))
    return rows[0].asDict()


class JobExit(BaseException):
    """System.exit inside Talend Java: ends the job at once. BaseException, so tLogCatcher
    (except Exception) does not see it and tPostjob does not run, like Talend (the JVM exits)."""

    def __init__(self, code):
        super().__init__(code)
        self.code = int(code)


def job_exit(code=0):
    raise JobExit(code)


def run_job(main):
    """Notebook entry point: System.exit(0) ends the run successfully, any other code fails it."""
    try:
        main()
    except JobExit as exc:
        if exc.code != 0:
            raise RuntimeError("System.exit(%d)" % exc.code) from None
        print("System.exit(0): job ended early (as in Talend)")


def _stub(stub_id: str):
    """Placeholder for an expression the translator could not convert (see todo.json)."""
    raise NotImplementedError("%s: untranslated expression, see todo.json" % stub_id)


_SPARK_DDL = {"string": T.StringType(), "int": T.IntegerType(), "long": T.LongType(), "short": T.ShortType(),
              "byte": T.ByteType(), "double": T.DoubleType(), "float": T.FloatType(),
              "decimal(38,10)": T.DecimalType(38, 10), "boolean": T.BooleanType(), "timestamp": T.TimestampType(),
              "binary": T.BinaryType()}


def _to_type(value, spark_type: str):
    if value is None:
        return None
    if spark_type == "string":
        return jstr(value) if not isinstance(value, str) else value
    if spark_type in ("int", "long", "short", "byte"):
        return int(value)
    if spark_type in ("double", "float"):
        return float(value)
    if spark_type.startswith("decimal"):
        return value if isinstance(value, Decimal) else Decimal(str(value))
    if spark_type == "boolean":
        return value if isinstance(value, bool) else str(value).lower() == "true"
    if spark_type == "timestamp" and isinstance(value, str):
        return _coerce(value, "Date")
    return value


def fixed_flow(columns: list, rows: list) -> DataFrame:
    """tFixedFlowInput / rows built on the driver -> DataFrame with the Talend schema [(name, spark type)]."""
    # Timestamps travel as text and are cast by Spark (session time zone, D8): PySpark's own
    # datetime conversion uses time.mktime, which fails for pre-1970 values on Windows.
    ts = {n for n, t in columns if t == "timestamp"}
    schema = T.StructType([T.StructField(n, T.StringType() if n in ts else _SPARK_DDL[t], True) for n, t in columns])
    data = [tuple(_ts_text(_to_type(v, t)) if n in ts else _to_type(v, t) for v, (n, t) in zip(r, columns)) for r in rows]
    df = _spark().createDataFrame(data, schema)
    return df.select(*[F.col(n).cast("timestamp").alias(n) if n in ts else F.col(n) for n, _ in columns]) if ts else df


def _ts_text(v):
    if v is None:
        return None
    if isinstance(v, datetime.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(v, datetime.date):
        return v.strftime("%Y-%m-%d 00:00:00")
    return str(v)


def dedupe_lookup(df: DataFrame, keys: list, keep: str = "last") -> DataFrame:
    """tMap UNIQUE_MATCH (last row per key wins, like Talend's hash map) / FIRST_MATCH."""
    order = F.monotonically_increasing_id()
    w = Window.partitionBy(*keys).orderBy(order.desc() if keep == "last" else order)
    return df.withColumn("__rn", F.row_number().over(w)).filter("__rn = 1").drop("__rn")


_LOG_CATCHER_COLUMNS = [("moment", "timestamp"), ("pid", "string"), ("root_pid", "string"), ("father_pid", "string"),
                        ("project", "string"), ("job", "string"), ("context", "string"), ("priority", "int"),
                        ("type", "string"), ("origin", "string"), ("message", "string"), ("code", "int")]


def log_catcher_row(exc: Exception, job_name: str, pid: str, root_pid: str, father_pid: str, origin) -> DataFrame:
    """The single row Talend's tLogCatcher emits for an uncaught error."""
    kind = "tDie" if isinstance(exc, RuntimeError) and str(exc).startswith("tDie(") else "Java Exception"
    priority = 5 if kind == "tDie" else 6
    row = (datetime.datetime.now(), pid, root_pid, father_pid, "NIVA", job_name, "Default", priority, kind,
           origin, "%s: %s" % (type(exc).__name__, exc), 1)
    return fixed_flow(_LOG_CATCHER_COLUMNS, [row])


def run_child_job(path: str, context: Context, dbutils, transmit_whole_context: bool = True,
                  params: dict | None = None, die_on_error: bool = True, timeout_seconds: int = 0):
    """tRunJob: run the child notebook with the parent's context (interim, docs/DECISIONS.md P7)."""
    args = child_job_args(context, transmit_whole_context, params)
    try:
        return dbutils.notebook.run(path, timeout_seconds, args)
    except Exception:
        if die_on_error:
            raise
        return None


SECRET_SCOPE = "sc-kv-nivabupa-{env}-aps1-001"  # interim, see engine repo docs/DECISIONS.md P4


def get_secret(dbutils, key: str, env: str, scope: str = SECRET_SCOPE) -> str:
    """Replacement for password context variables; key = the Talend context variable name."""
    return dbutils.secrets.get(scope=scope.format(env=env), key=key)


def _secret_aes_key(key: str, env: str, scope: str) -> str:
    """SQL for a 256-bit AES key derived (SHA-256) from a secret. On Databricks the secret is read inside Spark
    with secret(), so it is never in the notebook or the query text; elsewhere (local tests) it comes from the
    environment variable NB_SECRET_<KEY>."""
    import os
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        src = "secret('%s', '%s')" % (scope.format(env=env), key)
    else:
        value = os.environ.get("NB_SECRET_" + key.upper())
        if value is None:
            raise RuntimeError("secret %s: set NB_SECRET_%s to run off Databricks" % (key, key.upper()))
        src = "'%s'" % value.replace("\\", "\\\\").replace("'", "\\'")
    return "unhex(sha2(%s, 256))" % src


def pgp_encrypt_col(col_name: str, key: str, env: str, scope: str = SECRET_SCOPE) -> Column:
    """tPostgresqlOutput additional column `pgp_sym_encrypt(?, context.<key>)::varchar` replacing a column.

    Delta has no pgcrypto: AES-GCM with a key derived from the same secret, stored as base64 text. NULL stays NULL.
    NOT readable with Postgres pgp_sym_decrypt; use pgp_decrypt_col. (engine repo docs/DECISIONS.md P8)
    """
    return F.expr("base64(aes_encrypt(cast(`%s` as string), %s, 'GCM'))"
                  % (col_name.replace("`", "``"), _secret_aes_key(key, env, scope)))


def pgp_decrypt_col(col_name: str, key: str, env: str, scope: str = SECRET_SCOPE) -> Column:
    """Reads a column written by pgp_encrypt_col."""
    return F.expr("cast(aes_decrypt(unbase64(`%s`), %s, 'GCM') as string)"
                  % (col_name.replace("`", "``"), _secret_aes_key(key, env, scope)))


globalMap: dict = {}


def set_task_value(dbutils, key: str, value) -> None:
    """globalMap values that a later Lakeflow task needs (tRunJob return / RunIf)."""
    globalMap[key] = value
    if dbutils is not None:
        dbutils.jobs.taskValues.set(key=key, value=value)


# ---------------------------------------------------------------------------
# Job framework: Delta I/O (replaces tPostgresqlInput / Output / Row)
# ---------------------------------------------------------------------------

def read_sql(query: str) -> DataFrame:
    """tPostgresqlInput with a query: the query is already converted to Spark SQL over Delta tables."""
    return _spark().sql(query)


def by_position(df: DataFrame, cols: list) -> DataFrame:
    """Name the result columns after the Talend schema, by position, as Talend's JDBC read does. Result columns
    beyond the schema are not read (e.g. the ROW_NUMBER column of a SELECT * over a ranked subquery); schema
    columns beyond the result are null (Talend: if (colQtyInRs < i) row.col = null)."""
    n = len(df.columns)
    df = df.toDF(*["__pos_%d" % i for i in range(n)])      # positional names first: result names may repeat
    return df.select(*[(F.col("__pos_%d" % i) if i < n else F.lit(None)).alias(c) for i, c in enumerate(cols)])


_TALEND_READ_TYPES = {"String": "string", "Character": "string", "Integer": "int", "Long": "bigint", "Short": "smallint",
                      "Date": "timestamp", "Double": "double", "Float": "float", "Boolean": "boolean",
                      "BigDecimal": "decimal(38,10)"}


def talend_schema(df: DataFrame, schema: list) -> DataFrame:
    """Give each result column its Talend schema type, as Talend's JDBC read does (getString on a date column
    gives text, getInt on numeric gives int, ...). schema = [(name, talend_type)], same order as the columns.
    A column already of the right kind is left alone (a decimal stays at its own precision)."""
    out, changed = [], False
    for (name, ttype), field in zip(schema, df.schema.fields):
        want = _TALEND_READ_TYPES.get(ttype)
        have = field.dataType.simpleString()
        if want is None or have == want or (ttype == "BigDecimal" and have.startswith("decimal")):
            out.append(F.col("`%s`" % field.name))
        else:
            out.append(F.col("`%s`" % field.name).cast(want).alias(field.name))
            changed = True
    return df.select(*out) if changed else df


def java_trim(df: DataFrame, cols: list) -> DataFrame:
    """tPostgresqlInput "Trim all the String/Char columns" (or per-column TRIM): Java String.trim(), which strips
    every character up to U+0020 at both ends (Spark's trim strips spaces only). NULL stays NULL."""
    return df.withColumns({c: F.regexp_replace(F.col("`%s`" % c), r"^[\x00-\x20]+|[\x00-\x20]+$", "") for c in cols})


def read_table(table: str) -> DataFrame:
    return _spark().table(table)


def run_sql(statement: str) -> None:
    """tPostgresqlRow: one Spark SQL statement against Delta."""
    _spark().sql(statement)


def _align_to_table(df: DataFrame, table: str) -> DataFrame:
    """Cast flow columns to the target table's column types, as Postgres does for Talend's INSERT/UPDATE
    (e.g. a decimal(20,0) sum into a numeric(38,10) column). Columns the table lacks are left for Delta to reject."""
    try:
        target = {f.name.lower(): f.dataType for f in _spark().table(table).schema.fields}
    except Exception:
        return df                      # table not there yet (created by the write itself)
    out, changed = [], False
    for f in df.schema.fields:
        t = target.get(f.name.lower())
        if t is not None and t != f.dataType:
            out.append(F.col("`%s`" % f.name).cast(t).alias(f.name))
            changed = True
        else:
            out.append(F.col("`%s`" % f.name))
    return df.select(*out) if changed else df


def write_delta(df: DataFrame, table: str, action: str = "INSERT", keys: list[str] | None = None,
                update_cols: list[str] | None = None) -> dict:
    """tPostgresqlOutput "Action on data" on a Delta table.

    INSERT            -> append
    UPDATE            -> MERGE ... WHEN MATCHED UPDATE
    INSERT_OR_UPDATE  -> MERGE ... WHEN MATCHED UPDATE WHEN NOT MATCHED INSERT
    UPDATE_OR_INSERT  -> same as INSERT_OR_UPDATE (Talend only changes the try order)
    DELETE            -> MERGE ... WHEN MATCHED DELETE
    Returns Talend-style counters (NB_LINE_INSERTED, NB_LINE_UPDATED, NB_LINE_DELETED).
    """
    from delta.tables import DeltaTable

    action = action.upper()
    df = _align_to_table(df, table)
    if action == "INSERT":
        n = df.count()
        df.write.format("delta").mode("append").saveAsTable(table)
        return {"NB_LINE": n, "NB_LINE_INSERTED": n, "NB_LINE_UPDATED": 0, "NB_LINE_DELETED": 0}
    if not keys:
        raise ValueError("write_delta(%s): action %s needs key columns" % (table, action))

    target = DeltaTable.forName(_spark(), table)
    cond = " AND ".join("t.`%s` <=> s.`%s`" % (k, k) for k in keys)
    cols = update_cols or [c for c in df.columns if c not in keys]
    merge = target.alias("t").merge(df.alias("s"), cond)
    if action == "UPDATE":
        merge = merge.whenMatchedUpdate(set={c: "s.`%s`" % c for c in cols})
    elif action in ("INSERT_OR_UPDATE", "UPDATE_OR_INSERT"):
        # Talend inserts only the flow's columns; other table columns get their default (NULL).
        merge = merge.whenMatchedUpdate(set={c: "s.`%s`" % c for c in cols}).whenNotMatchedInsert(
            values={c: "s.`%s`" % c for c in df.columns})
    elif action == "DELETE":
        merge = merge.whenMatchedDelete()
    else:
        raise ValueError("write_delta: unsupported action %s" % action)
    merge.execute()
    m = target.history(1).select("operationMetrics").first()[0] or {}
    return {
        "NB_LINE": int(m.get("numSourceRows", 0)),
        "NB_LINE_INSERTED": int(m.get("numTargetRowsInserted", 0)),
        "NB_LINE_UPDATED": int(m.get("numTargetRowsUpdated", 0)),
        "NB_LINE_DELETED": int(m.get("numTargetRowsDeleted", 0)),
    }


# ---------------------------------------------------------------------------
# Job framework: standard Talend job skeleton (see docs/analysis_README.md §2, §6)
# ---------------------------------------------------------------------------

_hash_store: dict = {}


def hash_put(name: str, df: DataFrame, append: bool = True) -> None:
    """tHashOutput: materialise the flow now (Talend copies rows into memory), appending across iterations."""
    df = df.cache()
    df.count()
    _hash_store[name] = _hash_store[name].unionByName(df) if append and name in _hash_store else df


def hash_get(name: str) -> DataFrame:
    """tHashInput linked to a tHashOutput."""
    if name not in _hash_store:
        raise RuntimeError("tHashInput: %s has no data yet" % name)
    return _hash_store[name]


def write_json_field(df: DataFrame, json_col: str, root_tag: str, remove_root: bool,
                     elements: list, groups: list) -> DataFrame:
    """tWriteJSONField, flat shape: one JSON object per group.

    elements: [(tag, column, is_loop)] in document order. A loop element collects the
    group's values: one value -> JSON scalar, several -> JSON array (Talend's XML -> JSON rule).
    Branch elements take the first row's value. groups: [(output column, input column)].
    """
    order = F.monotonically_increasing_id()
    d = df.withColumn("__ord", order)
    aggs = []
    for i, (tag, colname, is_loop) in enumerate(elements):
        if colname is None:
            aggs.append(F.lit(None).alias("__e%d" % i))
        elif is_loop:
            aggs.append(F.expr("transform(array_sort(collect_list(struct(__ord, `%s`))), x -> x.`%s`)" % (colname, colname))
                        .alias("__e%d" % i))
        else:
            aggs.append(F.min_by(F.col(colname), F.col("__ord")).alias("__e%d" % i))
    gcols = [F.col(i).alias(o) for o, i in groups]
    agg = d.groupBy(*gcols).agg(*aggs) if gcols else d.agg(*aggs)
    parts = []
    for i, (tag, colname, is_loop) in enumerate(elements):
        e = F.col("__e%d" % i)
        if is_loop:
            value = F.when(F.size(e) == 1, F.regexp_extract(F.to_json(e), r"^\[(.*)\]$", 1)).otherwise(F.to_json(e))
        else:
            value = F.regexp_extract(F.to_json(F.array(e)), r"^\[(.*)\]$", 1)
        parts += [F.lit('"%s":' % tag), value]
        if i < len(elements) - 1:
            parts.append(F.lit(","))
    body = F.concat(F.lit("{"), *parts, F.lit("}"))
    if not remove_root:
        body = F.concat(F.lit('{"%s":' % root_tag), body, F.lit("}"))
    return agg.withColumn(json_col, body).drop(*["__e%d" % i for i in range(len(elements))])


class TalendString:
    """Scalar TalendString functions used in this repo."""

    @staticmethod
    def getAsciiRandomString(length: int) -> str:
        import random
        import string
        return "".join(random.choice(string.ascii_letters + string.digits) for _ in range(int(length)))


def create_table_if_not_exists(df: DataFrame, table: str) -> None:
    """tPostgresqlOutput TABLE_ACTION=CREATE_IF_NOT_EXISTS: empty Delta table with the flow's schema."""
    if not _spark().catalog.tableExists(table):
        df.limit(0).write.format("delta").saveAsTable(table)


def tUniqRow(df: DataFrame, keys: list[str], case_sensitive: bool = True) -> tuple[DataFrame, DataFrame]:
    """tUniqRow: (uniques, duplicates). Keeps the first row per key in input order."""
    order = F.monotonically_increasing_id()
    key_cols = [F.col(k) if case_sensitive else F.lower(F.col(k)) for k in keys]
    w = Window.partitionBy(*key_cols).orderBy(order)
    ranked = df.withColumn("__rn", F.row_number().over(w))
    return (ranked.filter("__rn = 1").drop("__rn"), ranked.filter("__rn > 1").drop("__rn"))


def get_watermark(job_name: str, default_from_date, control_table: str) -> tuple[object, bool]:
    """Watermark read + tJavaRow default (218 jobs).

    Returns (last_load_date, incrementalload). If no row exists, uses the
    context default and incrementalload = False, exactly like the Talend tJavaRow.
    """  # TODO(design): control_table location in Unity Catalog
    row = _spark().sql(
        "SELECT max(last_load_date) AS d FROM %s WHERE job_name = '%s'" % (control_table, job_name.replace("'", "''"))
    ).first()
    if row is None or row["d"] is None:
        return default_from_date, False
    return row["d"], True


def write_load_status(status_table: str, values: dict) -> None:
    """tFixedFlowInput -> ods_data_load_status (started / finished / failed rows)."""  # TODO(design)
    _spark().createDataFrame([values]).write.format("delta").mode("append").saveAsTable(status_table)


def write_error_log(error_table: str, values: dict) -> None:
    """tLogCatcher -> error_logs."""  # TODO(design)
    _spark().createDataFrame([values]).write.format("delta").mode("append").saveAsTable(error_table)


def tSendMail(to: str, from_: str, subject: str, message: str,
              smtp_host: str = "mail.nivabupa.com", smtp_port: int = 25,
              cc: str | None = None, bcc: str | None = None, text_subtype: str = "html",
              auth: bool = False, dbutils=None, env: str | None = None, die_on_error: bool = True,
              encoding: str = "ISO-8859-15") -> bool:
    """tSendMail over SMTP (interim, see engine repo docs/DECISIONS.md P3).

    Address lists are ';'-separated like the Talend context values. With
    auth=True the credentials come from secrets smtp_username / smtp_password.
    """
    import smtplib
    from email.mime.text import MIMEText

    def split(value):
        return [a.strip() for a in (value or "").replace(",", ";").split(";") if a.strip()]

    if not split(to) + split(cc) + split(bcc):
        # addresses come from per-environment job parameters; an interactive run may have none
        print("[tSendMail] no recipients configured, not sent: %s" % subject)
        return False
    msg = MIMEText(message, text_subtype, encoding)
    msg["Subject"], msg["From"], msg["To"] = subject, from_, ", ".join(split(to))
    if cc:
        msg["Cc"] = ", ".join(split(cc))
    try:
        with smtplib.SMTP(smtp_host, int(smtp_port), timeout=60) as server:
            if auth:
                server.starttls()
                server.login(get_secret(dbutils, "smtp_username", env), get_secret(dbutils, "smtp_password", env))
            server.sendmail(from_, split(to) + split(cc) + split(bcc), msg.as_string())
        return True
    except Exception as exc:
        if die_on_error:
            raise
        print("[tSendMail] failed: %s" % exc)
        return False


def tDie(message: str, code: int = 1):
    """tDie: stop the job with an error; the Lakeflow task fails and its notifications fire."""
    raise RuntimeError("tDie(%s): %s" % (code, message))
