"""Transform: Bronze CSV -> typed, deduplicated, validated Silver Parquet (+ quarantine).

Before anything is built, each Bronze file is checked against its data contract
(pipeline/quality/contracts/statcast_csv.yml, pipeline/quality/contract.py). Partition-level isolation: a file
that breaks it (a required column missing, renamed or retyped) is isolated, the other days carry on. For an
isolated day:
- no Silver is written, and Gold keeps the last good version;
- the reason is written to s3://silver/_quarantine/game_date=.../contract_violation.json;
- the day is listed under "blocked" in the run manifest, so load never sees it;
- its FAIL goes to dq.check_results, where the final `dq all` gate turns it into a failed pipeline run.
Row-level data-quality rules, thresholds and severities are in pipeline/transform/quality_rules.py. The observed
schema per day goes to dq.schema_snapshots.

    python -m pipeline.transform.build_silver                           # dates from the last extract run
    python -m pipeline.transform.build_silver --start-date 2026-03-25 --end-date 2026-03-31

Silver layout:
    s3://silver/statcast/game_date=YYYY-MM-DD/statcast.parquet       kept rows + `qc_flags` (WARN rules), one per day
    s3://silver/_quarantine/game_date=YYYY-MM-DD/quarantine.parquet  rejected rows + `reason` (ERROR rules)
    s3://silver/_quarantine/game_date=YYYY-MM-DD/contract_violation.json  why a whole day was isolated
    s3://silver/_state/last_transform_run.json                       dates written (load's input), dates blocked, run_id

Each day's files are fully rewritten on every run, so reruns are idempotent. Exit code 0 when the run itself
completed, even if days were isolated (they are recorded as FAIL and reported by `dq all`, the final gate);
a crash still exits non-zero.
"""

import argparse
import io
import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

import numpy as np
import pandas as pd
import psycopg
import pyarrow as pa

from pipeline.common import config, storage
from pipeline.common.dates import date_range, parse_date
from pipeline.load.migrate import migrate
from pipeline.quality import contract as data_contract
from pipeline.quality.results import PASS, WARNED, CheckResult, new_run_id, record, write_schema_snapshot
from pipeline.transform.quality_rules import ERROR, NATURAL_KEY, RULES, WARN, rule_name, severity, violations

log = logging.getLogger("transform")

# The curated Silver columns and their types come from the data contract
# (pipeline/quality/contracts/statcast_csv.yml), so the Bronze check and the Silver typing can never disagree.
# Names are the CSV export headers.
CONTRACT = data_contract.load_contract()
COLUMNS: dict[str, str] = {c.name: c.type for c in CONTRACT.columns}
REQUIRED = frozenset(c.name for c in CONTRACT.columns if c.required)
KEY = NATURAL_KEY

# Nullable dtypes: a missing exit velocity stays <NA> instead of turning an int column into floats.
PANDAS_DTYPES = {"int": "Int64", "float": "Float64", "str": "string", "date": pd.ArrowDtype(pa.date32())}


@dataclass
class SilverDay:
    valid: pd.DataFrame  # kept rows, with qc_flags (WARN rule names, possibly empty)
    quarantine: pd.DataFrame  # rejected rows, with reason (ERROR rules) and qc_flags
    duplicates: int  # rows dropped by natural-key dedupe
    errors: Counter = field(default_factory=Counter)  # quarantined rows per ERROR rule
    warnings: Counter = field(default_factory=Counter)  # kept rows per WARN rule


def enforce_types(
    raw: pd.DataFrame, null_columns: frozenset[str] = frozenset()
) -> tuple[pd.DataFrame, dict[str, pd.Series]]:
    """Cast the curated columns. Returns (typed frame, {"unparseable_value(column)": mask of rows that failed}).

    Values that can't be parsed are NOT silently turned into nulls: the row is flagged so it gets quarantined.
    `null_columns` are optional columns the contract check found missing or retyped: they load as NULL.
    """
    missing_required = [c for c in COLUMNS if c not in raw.columns and c in REQUIRED]
    if missing_required:
        raise ValueError(f"Bronze CSV is missing required columns: {missing_required}")

    typed = pd.DataFrame(index=raw.index)
    failures: dict[str, pd.Series] = {}
    for column, kind in COLUMNS.items():
        if column in null_columns or column not in raw.columns:
            if column in REQUIRED:
                raise ValueError(f"required column {column} can't be loaded as NULL")
            typed[column] = pd.Series(pd.NA, index=raw.index, dtype=PANDAS_DTYPES[kind])
            continue
        source = raw[column].astype("string").str.strip().replace("", pd.NA)
        if kind == "str":
            typed[column] = source
            continue
        if kind == "date":
            parsed = pd.to_datetime(source, format="%Y-%m-%d", errors="coerce")
        else:
            parsed = pd.to_numeric(source, errors="coerce")
        bad = source.notna() & parsed.isna()
        if kind == "int":
            whole = parsed.notna() & (parsed % 1 == 0)
            bad |= parsed.notna() & ~whole
            parsed = parsed.where(whole)
        failures[f"unparseable_value({column})"] = bad.fillna(False).astype(bool)
        typed[column] = parsed.astype(PANDAS_DTYPES[kind])
    return typed, failures


def build_silver(raw: pd.DataFrame, null_columns: frozenset[str] = frozenset()) -> SilverDay:
    """Bronze rows -> typed, deduplicated rows split by the rules in quality_rules.py."""
    typed, parse_failures = enforce_types(raw, null_columns)

    # Rows without a complete key can't be deduplicated; they are kept aside and quarantined by the rules below.
    key_missing = typed[KEY].isna().any(axis=1)

    # Dedupe on the natural key. keep="last": if Savant ever repeats a pitch, the later line wins.
    keyed = typed[~key_missing]
    duplicate = keyed.duplicated(subset=KEY, keep="last")
    deduped = pd.concat([typed[key_missing], keyed[~duplicate]]).sort_index()

    masks = {name: mask.loc[deduped.index] for name, mask in parse_failures.items()}
    masks.update(violations(deduped))
    error_entries = [name for name in masks if severity(name) == ERROR]
    warn_entries = [name for name in masks if severity(name) == WARN]
    reasons = _labels(masks, error_entries, deduped.index)
    flags = _labels(masks, warn_entries, deduped.index)

    invalid = pd.Series([bool(r) for r in reasons], index=deduped.index)
    out = deduped.assign(qc_flags=flags)
    valid = out[~invalid].sort_values(KEY).reset_index(drop=True)
    quarantine = out[invalid].assign(reason=["; ".join(r) for r in reasons[invalid]]).reset_index(drop=True)

    return SilverDay(
        valid=valid,
        quarantine=quarantine,
        duplicates=int(duplicate.sum()),
        errors=Counter(rule_name(e) for r in reasons[invalid] for e in r),
        warnings=Counter(w for f in valid["qc_flags"] for w in f),
    )


def _labels(masks: dict[str, pd.Series], names: list[str], index: pd.Index) -> pd.Series:
    """Per row, the list of rule names (from `names`) whose mask is true."""
    if not names:
        return pd.Series([[] for _ in index], index=index, dtype=object)
    matrix = np.column_stack([masks[n].to_numpy(dtype=bool) for n in names])
    labels = np.array(names, dtype=object)
    return pd.Series([list(labels[row]) for row in matrix], index=index, dtype=object)


def to_parquet_bytes(df: pd.DataFrame) -> bytes:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    return buffer.getvalue()


@dataclass
class DayOutcome:
    day: date
    report: data_contract.ContractReport
    silver: SilverDay | None  # None when the contract stopped the day
    bronze_rows: int

    @property
    def results(self) -> list[CheckResult]:
        extra = [] if self.silver is None else [row_rules_result(self.silver, self.day.isoformat())]
        return self.report.results + extra


def row_rules_result(day: SilverDay, subject: str) -> CheckResult:
    """Day-level summary of the row rules: quarantined rows mean data was held back, so the day warns."""
    quarantined = len(day.quarantine)
    return CheckResult(
        check_name="row_rules.quarantine",
        layer="silver",
        subject=subject,
        severity=WARN,
        status=WARNED if quarantined else PASS,
        observed=f"{quarantined} quarantined, {sum(day.warnings.values())} flags on kept rows",
        expected="0 quarantined",
        details={"errors": dict(day.errors), "warnings": dict(day.warnings), "duplicates_dropped": day.duplicates},
    )


def violation_key(day: date) -> str:
    return storage.partition_key("_quarantine", day, "contract_violation.json")


def process_day(client, day: date, run_id: str = "") -> DayOutcome | None:
    body = storage.get_bytes(client, config.BRONZE_BUCKET, storage.partition_key("statcast", day, "statcast.csv"))
    if body is None:
        log.info("Silver %s: no Bronze file (no games that day), skipped", day)
        return None
    # Read everything as text: the contract inspects the raw shape, then enforce_types decides what each column becomes.
    raw = pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False, encoding="utf-8-sig")
    report = data_contract.validate(raw, day.isoformat(), CONTRACT)
    for r in report.results:
        if r.status != PASS:
            level = logging.ERROR if r.status == "fail" else logging.WARNING
            log.log(level, "Contract %s %s: %s %s", day, r.status.upper(), r.check_name, r.observed)
    if report.blocked:
        log.error(
            "Silver %s: STOPPED by the data contract (v%s); nothing written, Gold keeps its last good version. "
            "Failing checks: %s",
            day,
            CONTRACT.version,
            ", ".join(f"{r.check_name} ({r.observed})" for r in report.failures),
        )
        storage.put_json(
            client,
            config.SILVER_BUCKET,
            violation_key(day),
            {
                "game_date": day.isoformat(),
                "reason": "; ".join(f"{r.check_name}: {r.observed}" for r in report.failures),
                "contract_version": CONTRACT.version,
                "bronze_rows": len(raw),
                "run_id": run_id,
                "failures": [
                    {"check": r.check_name, "observed": r.observed, "details": r.details} for r in report.failures
                ],
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        return DayOutcome(day=day, report=report, silver=None, bronze_rows=len(raw))

    storage.delete(client, config.SILVER_BUCKET, violation_key(day))  # the day passes now: clear an old isolation

    result = build_silver(raw, frozenset(report.null_columns))

    storage.put_bytes(
        client,
        config.SILVER_BUCKET,
        storage.partition_key("statcast", day, "statcast.parquet"),
        to_parquet_bytes(result.valid),
        "application/vnd.apache.parquet",
    )
    quarantine_key = storage.partition_key("_quarantine", day, "quarantine.parquet")
    if result.quarantine.empty:
        storage.delete(client, config.SILVER_BUCKET, quarantine_key)  # drop a stale file from an earlier run
    else:
        storage.put_bytes(
            client,
            config.SILVER_BUCKET,
            quarantine_key,
            to_parquet_bytes(result.quarantine),
            "application/vnd.apache.parquet",
        )

    log.info(
        "Silver %s: bronze=%s valid=%s quarantined=%s duplicates_dropped=%s errors=%s warnings=%s",
        day,
        len(raw),
        len(result.valid),
        len(result.quarantine),
        result.duplicates,
        dict(result.errors),
        dict(result.warnings),
    )
    return DayOutcome(day=day, report=report, silver=result, bronze_rows=len(raw))


def summary(totals: Counter, errors: Counter, warnings: Counter) -> str:
    """Run summary: every rule from the config, so a zero count is visible too."""
    lines = [
        f"Silver run summary: dates={totals['dates']} bronze={totals['bronze']} valid={totals['valid']} "
        f"quarantined={totals['quarantined']} duplicates_dropped={totals['duplicates']}",
        f"  {'severity':<8} {'rule':<30} {'rows':>8}",
    ]
    for name, rule in RULES.items():
        count = (errors if rule["severity"] == ERROR else warnings)[name]
        lines.append(f"  {rule['severity'].upper():<8} {name:<30} {count:>8}")
    return "\n".join(lines)


def dates_to_process(client, start: date | None, end: date | None) -> list[date]:
    if start and end:
        return date_range(start, end)
    if start or end:
        raise SystemExit("Pass both --start-date and --end-date, or neither")
    manifest = storage.get_json(client, config.BRONZE_BUCKET, "_state/last_extract_run.json")
    if manifest is None:
        raise SystemExit("No extract run found in Bronze; run extract first or pass a date range")
    return [parse_date(d) for d in manifest["dates"]]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-date", type=parse_date)
    parser.add_argument("--end-date", type=parse_date)
    args = parser.parse_args()

    client = storage.s3_client()
    days = dates_to_process(client, args.start_date, args.end_date)
    run_id = new_run_id()
    written: list[str] = []
    blocked: list[str] = []
    checks: list[CheckResult] = []
    schemas: dict[str, dict] = {}
    totals, errors, warnings = Counter(), Counter(), Counter()
    for day in days:
        outcome = process_day(client, day, run_id)
        if outcome is None:
            continue
        checks.extend(outcome.results)
        schemas[day.isoformat()] = outcome.report.schema
        result = outcome.silver
        if result is None:
            blocked.append(day.isoformat())
            continue
        written.append(day.isoformat())
        totals.update(
            dates=1,
            bronze=len(result.valid) + len(result.quarantine) + result.duplicates,
            valid=len(result.valid),
            quarantined=len(result.quarantine),
            duplicates=result.duplicates,
        )
        errors.update(result.errors)
        warnings.update(result.warnings)

    storage.put_json(
        client,
        config.SILVER_BUCKET,
        "_state/last_transform_run.json",
        {
            "dates": written,
            "blocked": blocked,
            "run_id": run_id,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    log.info("%s", summary(totals, errors, warnings))

    with psycopg.connect(config.postgres_conninfo(), autocommit=True) as conn:
        migrate(conn)
        for game_date, schema in schemas.items():
            write_schema_snapshot(conn, game_date, schema)
        record(conn, checks, run_id)

    if blocked:
        # Exit 0 on purpose: the good days are in Silver and load should run on them. The isolated days are
        # recorded as FAIL; `dq all` (the last step) reports them and fails the pipeline run.
        log.error(
            "%s day(s) isolated by the data contract (not written, reason in s3://%s/_quarantine/): %s",
            len(blocked),
            config.SILVER_BUCKET,
            ", ".join(blocked),
        )


if __name__ == "__main__":
    main()
