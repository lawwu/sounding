"""SQL and wording for comparing two versions of a query's result; no network calls.

One aggregate query answers everything. It stacks both results, groups them by the key and
returns a single row of counts and totals, so no row of either result ever leaves BigQuery.
Stacking and grouping, rather than joining, reads each query once and pairs NULL keys.
"""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from .errors import SoundingError

DEFAULT_MAX_BYTES = 1024**3
MAX_BYTES = 1024**4
MIN_BYTES = 10 * 1024**2
MAX_COLUMNS = 300
MAX_KEYS = 10
FLOAT_TOLERANCE = 1e-9  # relative; reordering a sum moves the last digits of a FLOAT64

_ALIASES = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL", "RECORD": "STRUCT"}
_NUMBERS = {"INT64", "NUMERIC", "BIGNUMERIC", "FLOAT64"}
_PLAIN = _NUMBERS | {"STRING", "BOOL", "BYTES", "DATE", "DATETIME", "TIME", "TIMESTAMP"}
_UNITS = {"": 1, "B": 1, "KB": 10**3, "MB": 10**6, "GB": 10**9, "TB": 10**12,
          "KIB": 2**10, "MIB": 2**20, "GIB": 2**30, "TIB": 2**40}


def byte_size(value: str) -> int:
    """'500MB', '2 GiB' or a plain number of bytes."""
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([A-Za-z]*)\s*", value)
    if not match or match[2].upper() not in _UNITS:
        raise ValueError(f"not a size: {value!r}")
    return int(Decimal(match[1]) * _UNITS[match[2].upper()])


@dataclass(frozen=True)
class Column:
    name: str       # as the new query spells it
    old_name: str   # BigQuery column names ignore case, so the old query may differ
    old_type: str
    new_type: str

    @property
    def number(self) -> bool:
        return self.old_type in _NUMBERS and self.new_type in _NUMBERS

    @property
    def inexact(self) -> bool:
        return self.number and "FLOAT64" in (self.old_type, self.new_type)

    @property
    def comparable(self) -> bool:
        return self.old_type == self.new_type or self.number


@dataclass(frozen=True)
class Plan:
    keys: list[Column]
    columns: list[Column]   # compared value by value
    added: list[str]
    removed: list[str]
    retyped: list[Column]   # includes numeric changes, which are still compared

    @property
    def not_compared(self) -> list[str]:
        return [c.name for c in self.retyped if not c.comparable]


def column_type(field) -> str:
    kind = _ALIASES.get(field.field_type.upper(), field.field_type.upper())
    if kind == "STRUCT":
        kind = f"STRUCT<{', '.join(f'{f.name} {column_type(f)}' for f in field.fields)}>"
    return f"ARRAY<{kind}>" if field.mode == "REPEATED" else kind


def plan(old: Sequence, new: Sequence, key: list[str]) -> Plan:
    """Match the two schemas by name and decide what can be compared."""
    olds, news = ({f.name.lower(): f for f in fields} for fields in (old, new))
    wanted = [k.strip().lower() for k in key if k.strip()]
    if not wanted or len(wanted) > MAX_KEYS or len(set(wanted)) != len(wanted):
        raise SoundingError(f"Name 1 to {MAX_KEYS} different key columns that identify a row.")
    for side, fields in (("old", olds), ("new", news)):
        missing = [k for k in wanted if k not in fields]
        if missing:
            raise SoundingError(f"The {side} query has no column named {', '.join(missing)}. "
                                "The key must be in both results.")
    shared = {n: Column(f.name, olds[n].name, column_type(olds[n]), column_type(f))
              for n, f in news.items() if n in olds}
    for name in wanted:
        c = shared[name]
        if c.old_type != c.new_type or c.new_type not in _PLAIN - {"FLOAT64"}:
            raise SoundingError(f"{c.name} cannot be a key: it is {c.old_type} in the old result and {c.new_type} "
                                "in the new one. A key needs one exact, simple type, such as INT64 or STRING.")
    values = [c for n, c in shared.items() if n not in wanted]
    columns = [c for c in values if c.comparable]
    if len(columns) > MAX_COLUMNS:
        raise SoundingError(f"The results share {len(columns)} columns; at most {MAX_COLUMNS} can be compared. "
                            "Select fewer columns in both queries.")
    return Plan([shared[n] for n in wanted], columns,
                added=[f.name for n, f in news.items() if n not in olds],
                removed=[f.name for n, f in olds.items() if n not in news],
                retyped=[c for c in values if c.old_type != c.new_type])


def _value(column: Column, name: str, quote) -> str:
    """A form that MAX and equality accept. Arrays, structs and JSON have neither, so use their text."""
    if column.inexact:
        return f"CAST({quote(name)} AS FLOAT64)"
    return quote(name) if column.old_type in _PLAIN else f"TO_JSON_STRING({quote(name)})"


def comparison_sql(old_sql: str, new_sql: str, p: Plan, tolerance: float, totals: bool, quote) -> str:
    """Each query keeps its own lines, so a trailing comment cannot swallow the closing bracket."""
    def side(number, table, attribute):
        keys = [f"{quote(getattr(c, attribute))} AS k{i}" for i, c in enumerate(p.keys)]
        values = [f"{_value(c, getattr(c, attribute), quote)} AS c{i}" for i, c in enumerate(p.columns)]
        return f"  SELECT {number} AS side, " + ", ".join(keys + values) + f" FROM {table}"

    keys = [f"k{i}" for i in range(len(p.keys))]
    grouped = [*keys, "COUNTIF(side = 0) AS n_old", "COUNTIF(side = 1) AS n_new"]
    flags = ["n_old", "n_new", "n_old = 1 AND n_new = 1 AS paired",
             " OR ".join(f"{k} IS NULL" for k in keys) + " AS null_key"]
    out = ["COALESCE(SUM(n_old), 0) AS rows_old", "COALESCE(SUM(n_new), 0) AS rows_new",
           "COUNTIF(n_old > 0) AS keys_old", "COUNTIF(n_new > 0) AS keys_new",
           "COUNTIF(n_old = 0) AS keys_added", "COUNTIF(n_new = 0) AS keys_lost",
           "COUNTIF(n_old > 1) AS keys_repeated_old", "COUNTIF(n_new > 1) AS keys_repeated_new",
           "COUNTIF(n_old > 0 AND n_new > n_old) AS keys_multiplied",
           "COUNTIF(n_new > 0 AND n_new < n_old) AS keys_reduced",
           "COUNTIF(null_key) AS keys_null", "COUNTIF(paired) AS keys_compared",
           "COUNTIF(n_old > 0 AND n_new > 0 AND NOT paired) AS keys_not_compared"]
    for i, c in enumerate(p.columns):
        a, b = f"a{i}", f"b{i}"
        grouped += [f"MAX(IF(side = 0, c{i}, NULL)) AS {a}", f"MAX(IF(side = 1, c{i}, NULL)) AS {b}"]
        same = f"{a} IS NOT DISTINCT FROM {b}"
        if c.inexact:  # text equality pairs NaN with NaN, and infinity only with itself
            same = (f"CAST({a} AS STRING) IS NOT DISTINCT FROM CAST({b} AS STRING) OR "
                    f"COALESCE(ABS({a} - {b}) <= {tolerance!r} * GREATEST(ABS({a}), ABS({b}))"
                    f" AND ABS({a} - {b}) < CAST('inf' AS FLOAT64), FALSE)")
        flags += [f"NOT ({same}) AS d{i}", f"{a} IS NOT NULL AND {b} IS NULL AS lost{i}",
                  f"{a} IS NULL AND {b} IS NOT NULL AS found{i}"]
        out += [f"COUNTIF(paired AND d{i}) AS changed_{i}", f"COUNTIF(paired AND lost{i}) AS became_null_{i}",
                f"COUNTIF(paired AND found{i}) AS became_value_{i}"]
        if totals and c.number:
            exact = f"c{i}" if c.inexact else f"CAST(c{i} AS {'BIGNUMERIC' if 'BIGNUMERIC' in (c.old_type, c.new_type) else 'NUMERIC'})"
            grouped += [f"SUM(IF(side = 0, {exact}, NULL)) AS s{i}", f"SUM(IF(side = 1, {exact}, NULL)) AS t{i}"]
            flags += [f"s{i}", f"t{i}"]
            out += [f"SUM(s{i}) AS total_old_{i}", f"SUM(t{i}) AS total_new_{i}"]
    any_change = " OR ".join(f"d{i}" for i in range(len(p.columns)))
    out.append(f"COUNTIF(paired AND ({any_change})) AS keys_changed" if any_change else "0 AS keys_changed")
    join = ",\n    ".join
    return (f"WITH sounding_old AS (\n{_body(old_sql)}\n),\nsounding_new AS (\n{_body(new_sql)}\n),\n"
            f"sounding_rows AS (\n{side(0, 'sounding_old', 'old_name')}\n  UNION ALL\n"
            f"{side(1, 'sounding_new', 'name')}\n),\n"
            f"sounding_keys AS (\n  SELECT\n    {join(grouped)}\n  FROM sounding_rows GROUP BY {', '.join(keys)}\n),\n"
            f"sounding_flags AS (\n  SELECT\n    {join(flags)}\n  FROM sounding_keys\n)\n"
            f"SELECT\n    {join(out)}\nFROM sounding_flags")


def _body(sql: str) -> str:
    return sql.strip().rstrip(";").rstrip()


COUNTS = ("rows_old", "rows_new", "keys_old", "keys_new", "keys_added", "keys_lost", "keys_repeated_old",
          "keys_repeated_new", "keys_multiplied", "keys_reduced", "keys_null", "keys_compared",
          "keys_not_compared", "keys_changed")


def schema_changes(p: Plan) -> dict:
    return {"added": p.added, "removed": p.removed, "not_compared": p.not_compared,
            "retyped": [{"column": c.name, "old_type": c.old_type, "new_type": c.new_type} for c in p.retyped]}


def summarize(p: Plan, row: dict, tolerance: float) -> dict:
    """Turn the one result row into counts, per-column changes, a verdict and plain findings."""
    counts = {name: int(row[name] or 0) for name in COUNTS}
    columns = []
    for i, c in enumerate(p.columns):
        item: dict[str, Any] = {"column": c.name, "type": c.new_type, "changed": int(row[f"changed_{i}"] or 0),
                                "became_null": int(row[f"became_null_{i}"] or 0),
                                "became_value": int(row[f"became_value_{i}"] or 0)}
        if f"total_old_{i}" in row:
            old, new = row[f"total_old_{i}"], row[f"total_new_{i}"]
            item |= {"total_old": old, "total_new": new, "total_changed": not _close(old, new, c.inexact, tolerance)}
        columns.append(item)
    moved = any(counts[n] for n in ("keys_added", "keys_lost", "keys_multiplied", "keys_reduced", "keys_changed"))
    if moved or p.added or p.removed or p.retyped or any(c.get("total_changed") for c in columns):
        verdict = "different"
    else:
        verdict = "inconclusive" if counts["keys_not_compared"] else "same"
    return {"verdict": verdict, "counts": counts, "columns": columns, "findings": _findings(p, counts, columns)}


def _close(old, new, inexact: bool, tolerance: float) -> bool:
    if old is None or new is None or not inexact:
        return old == new
    return repr(old) == repr(new) or math.isclose(old, new, rel_tol=tolerance)


def _findings(p: Plan, n: dict, columns: list[dict]) -> list[str]:
    out = []
    if n["keys_multiplied"]:
        out.append(f"{_count(n['keys_multiplied'], 'key')} {_have(n['keys_multiplied'])} more rows than before. "
                   "A join may be repeating rows.")
    if n["keys_reduced"]:
        out.append(f"{_count(n['keys_reduced'], 'key')} {_have(n['keys_reduced'])} fewer rows than before.")
    if n["keys_lost"]:
        out.append(f"{_count(n['keys_lost'], 'key')} disappeared. Check for a stricter join or filter.")
    if n["keys_added"]:
        out.append(f"{_count(n['keys_added'], 'key')} {'is' if n['keys_added'] == 1 else 'are'} new. "
                   "Check for a looser join or filter.")
    for c in columns:
        if c["became_null"]:
            out.append(f"{_code(c['column'])} became NULL in {_count(c['became_null'], 'row')}.")
    if p.not_compared:
        out.append(f"Not compared, because the type changed: {', '.join(map(_code, p.not_compared))}.")
    if n["keys_not_compared"]:
        out.append(f"{_count(n['keys_not_compared'], 'key')} could not be compared value by value, because the key "
                   "repeats within a result." + (" Choose a key that identifies one row." if n["keys_repeated_old"] else ""))
    if n["keys_null"]:
        out.append(f"{_count(n['keys_null'], 'key')} {'has' if n['keys_null'] == 1 else 'have'} a NULL in the key.")
    return out


def _count(n: int, noun: str) -> str:
    return f"{n:,} {noun}{'' if n == 1 else 's'}"


def _have(n: int) -> str:
    return "has" if n == 1 else "have"


def _code(name: str) -> str:
    return "`" + name.replace("`", "'").replace("|", "\\|") + "`"


def _number(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, float) and not (value - value == 0):  # NaN or infinity
        return str(value)
    text = f"{Decimal(repr(value) if isinstance(value, float) else value):,.4f}"
    return text.rstrip("0").rstrip(".")


def _signed(old, new) -> str:
    if old is None or new is None:
        return "–"
    text = _number(new - old)
    if text in ("0", "-0"):
        return "about 0" if new != old else "0"
    return text if text.startswith("-") else "+" + text


VERDICTS = {"same": "✅ Same result", "different": "⚠️ Results differ", "inconclusive": "❔ Not fully compared"}


def markdown(report: dict) -> str:
    """A short summary to paste into a pull request. Counts and totals only."""
    schema, status = report["schema"], report["status"]
    lines = [f"### {VERDICTS[report['verdict']] if status == 'complete' else 'Query comparison: ' + status}", ""]
    if status == "complete":
        n = report["counts"]
        lines += ["| | Old | New | Change |", "| --- | ---: | ---: | ---: |"]
        for label, name in (("Rows", "rows"), ("Keys", "keys")):
            old, new = n[f"{name}_old"], n[f"{name}_new"]
            lines.append(f"| {label} | {old:,} | {new:,} | {_signed(old, new)} |")
        lines += ["", f"Key: {', '.join(map(_code, report['key']))}. Of {_count(n['keys_compared'], 'key')} compared "
                  f"value by value, {n['keys_changed']:,} changed."]
        if report["findings"]:
            lines += [""] + [f"- {f}" for f in report["findings"]]
        shown = [c for c in report["columns"] if c["changed"] or c.get("total_changed")]
        if shown:
            lines += ["", "| Column | Rows changed | Old total | New total | Change |",
                      "| --- | ---: | ---: | ---: | ---: |"]
            for c in shown:
                totals = ([_number(c["total_old"]), _number(c["total_new"]), _signed(c["total_old"], c["total_new"])]
                          if "total_old" in c else ["", "", ""])
                lines.append(f"| {_code(c['column'])} | {c['changed']:,} | " + " | ".join(totals) + " |")
        rest = len(report["columns"]) - len(shown)
        if rest and report["verdict"] != "inconclusive":
            lines += ["", f"No change found in the other {_count(rest, 'column')}." if shown
                      else f"No value changed in {_count(rest, 'shared column')}."]
    if report.get("error"):
        lines += [report["error"], ""]
    for label, names in (("Columns added", schema["added"]), ("Columns removed", schema["removed"])):
        if names:
            lines += ["", f"{label}: {', '.join(map(_code, names))}."]
    if schema["retyped"]:
        lines += ["", "Types changed: " + ", ".join(
            f"{_code(c['column'])} {c['old_type']} → {c['new_type']}" for c in schema["retyped"]) + "."]
    scans = report["scans"]
    known = any(size is not None for size in scans.values())
    lines += ["", (f"Estimated scan: old {_size(scans['old'])}, new {_size(scans['new'])}, "
                   f"this comparison {_size(scans['comparison'])}. " if known else "Scan sizes are unknown. ") + _billing(report)]
    if status != "complete":
        lines += [""] + [f"- {w}" for w in report["warnings"]]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines))


def _billing(report: dict) -> str:
    if report["status"] == "preview":
        return ("Nothing ran. Add `--allow-billed` to compare the results, "
                f"with a limit of {_size(report['max_bytes_billed'])}.")
    if report["status"] == "blocked":
        return "Nothing ran."
    billed = report["receipt"]["billed_bytes"]
    return "Billed bytes are unknown." if billed is None else f"Billed: {_size(billed)}."


def _size(value: int | None) -> str:
    if value is None:
        return "unknown"
    size = float(value)
    for unit in ("bytes", "KB", "MB", "GB"):
        if size < 1000:
            return f"{size:,.0f} {unit}" if unit == "bytes" else f"{size:,.1f} {unit}"
        size /= 1000
    return f"{size:,.1f} TB"
