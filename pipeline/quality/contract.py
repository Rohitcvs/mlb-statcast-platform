"""Validate a Bronze Statcast CSV against its data contract (contracts/statcast_csv.yml) and detect schema drift.

Runs in transform BEFORE Silver is built. Input is the file read as text (every value a string), exactly as
Bronze stores it. Output is a ContractReport: check results for dq.check_results, the schema that was observed
(recorded per day in dq.schema_snapshots), whether the day must stop, and which optional columns to load as NULL.

Schema drift = the file's header or column types differ from what the contract promises. Classes:
    missing_required  a required column is missing (or renamed: a close new name is suggested)  ERROR, day stops
    type_change       a column's observed type is incompatible with the contract                ERROR if required,
                                                                                                 WARN if optional
    new_column        a column the contract doesn't know                                         WARN, keep loading
    missing_optional  an optional column is missing (loaded as NULL)                             WARN
    missing_unused    a known-but-unused column is missing                                       WARN
Value checks (the contract's nullable/allowed/min/max promises), measured as a share of the file's rows:
    nullability / domains  above policy.max_violation_rate on a required column -> ERROR (the column's meaning
                           changed); any smaller violation -> WARN (the row rules quarantine the bad rows)
"""

import difflib
import hashlib
import json
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

import pandas as pd
import yaml

from pipeline.quality.results import ERROR, FAIL, PASS, WARN, WARNED, CheckResult

CONTRACT_PATH = Path(__file__).resolve().parent / "contracts" / "statcast_csv.yml"
TYPES = ("int", "float", "str", "date")

INT_PATTERN = r"-?\d+"
DATE_PATTERN = r"\d{4}-\d{2}-\d{2}"


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    type: str
    required: bool
    nullable: bool
    allowed: tuple | None = None
    min: float | None = None
    max: float | None = None
    description: str | None = None


@dataclass(frozen=True)
class Contract:
    name: str
    version: str
    columns: tuple[ColumnSpec, ...]
    unused: frozenset[str]
    type_inference_min_share: float
    max_violation_rate: float

    @property
    def by_name(self) -> dict[str, ColumnSpec]:
        return {c.name: c for c in self.columns}


def parse_contract(document: dict) -> Contract:
    columns = []
    for raw in document["columns"]:
        spec = ColumnSpec(
            name=raw["name"],
            type=raw["type"],
            required=bool(raw["required"]),
            nullable=bool(raw["nullable"]),
            allowed=tuple(str(v) for v in raw["allowed"]) if "allowed" in raw else None,
            min=raw.get("min"),
            max=raw.get("max"),
            description=raw.get("description"),
        )
        if spec.type not in TYPES:
            raise ValueError(f"contract column {spec.name}: unknown type {spec.type!r}")
        columns.append(spec)
    names = [c.name for c in columns]
    unused = frozenset(document.get("unused", []))
    duplicates = {n for n in names if names.count(n) > 1} | (set(names) & unused)
    if duplicates:
        raise ValueError(f"contract lists these columns twice: {sorted(duplicates)}")
    policy = document["policy"]
    return Contract(
        name=document["contract"],
        version=str(document["version"]),
        columns=tuple(columns),
        unused=unused,
        type_inference_min_share=float(policy["type_inference_min_share"]),
        max_violation_rate=float(policy["max_violation_rate"]),
    )


@cache
def load_contract(path: Path = CONTRACT_PATH) -> Contract:
    return parse_contract(yaml.safe_load(path.read_text(encoding="utf-8")))


# ---------------------------------------------------------------- type inference


def infer_type(values: pd.Series, min_share: float) -> str:
    """Narrowest type that at least `min_share` of the non-empty values parse as: int < float < date < str.

    Returns "empty" for a column with no values (compatible with any type).
    """
    present = values[values != ""]
    if present.empty:
        return "empty"
    n = len(present)
    if present.str.fullmatch(INT_PATTERN).sum() / n >= min_share:
        return "int"
    if pd.to_numeric(present, errors="coerce").notna().sum() / n >= min_share:
        return "float"
    if present.str.fullmatch(DATE_PATTERN).sum() / n >= min_share:
        return "date"
    return "str"


def compatible(expected: str, observed: str) -> bool:
    """Can a column of the observed type be loaded as the expected type without losing meaning?"""
    if observed == "empty" or expected == "str":
        return True
    if expected == "float":
        return observed in ("int", "float")
    return expected == observed


# ---------------------------------------------------------------- the report


@dataclass
class ContractReport:
    results: list[CheckResult]
    schema: dict  # {"columns": [{"name", "type"}...], "schema_hash", "contract_version"}
    blocked: bool  # an ERROR fired: build nothing for this day
    null_columns: set[str] = field(default_factory=set)  # optional columns to load as NULL (missing or retyped)

    @property
    def failures(self) -> list[CheckResult]:
        return [r for r in self.results if r.status == FAIL]


def observed_schema(raw: pd.DataFrame, contract: Contract) -> dict:
    columns = [{"name": c, "type": infer_type(raw[c], contract.type_inference_min_share)} for c in raw.columns]
    digest = hashlib.sha256(json.dumps(columns, sort_keys=True).encode()).hexdigest()[:16]
    return {"columns": columns, "schema_hash": digest, "contract_version": contract.version}


def _result(name, subject, severity, status, observed, expected, details=None) -> CheckResult:
    return CheckResult(
        check_name=f"schema_drift.{name}" if not name.startswith("contract.") else name,
        layer="bronze",
        subject=subject,
        severity=severity,
        status=status,
        observed=observed,
        expected=expected,
        details=details or {},
    )


def validate(raw: pd.DataFrame, subject: str, contract: Contract | None = None) -> ContractReport:
    """Check one Bronze file (all values as strings) against the contract."""
    contract = contract or load_contract()
    spec = contract.by_name
    schema = observed_schema(raw, contract)
    observed_types = {c["name"]: c["type"] for c in schema["columns"]}
    header = set(raw.columns)
    results: list[CheckResult] = []
    null_columns: set[str] = set()

    # 1. Header drift ------------------------------------------------------------------------------------------
    unknown = sorted(header - set(spec) - contract.unused)
    missing_required = [c.name for c in contract.columns if c.required and c.name not in header]
    missing_optional = [c.name for c in contract.columns if not c.required and c.name not in header]
    missing_unused = sorted(contract.unused - header)
    null_columns.update(missing_optional)

    renames = {m: difflib.get_close_matches(m, unknown, n=1, cutoff=0.6) for m in missing_required}
    hints = [f"{m} (renamed to {r[0]}?)" if r else m for m, r in renames.items()]
    results.append(
        _result(
            "missing_required",
            subject,
            ERROR,
            FAIL if missing_required else PASS,
            ", ".join(hints) if missing_required else "all present",
            f"{sum(c.required for c in contract.columns)} required columns",
            {"missing": missing_required, "possible_renames": {m: r[0] for m, r in renames.items() if r}},
        )
    )
    results.append(
        _result(
            "new_column",
            subject,
            WARN,
            WARNED if unknown else PASS,
            ", ".join(unknown) if unknown else "none",
            "only contract columns",
            {"new": unknown},
        )
    )
    results.append(
        _result(
            "missing_optional",
            subject,
            WARN,
            WARNED if missing_optional else PASS,
            ", ".join(missing_optional) if missing_optional else "all present",
            "optional columns present (missing ones load as NULL)",
            {"missing": missing_optional},
        )
    )
    results.append(
        _result(
            "missing_unused",
            subject,
            WARN,
            WARNED if missing_unused else PASS,
            ", ".join(missing_unused) if missing_unused else "all present",
            f"{len(contract.unused)} known unused columns",
            {"missing": missing_unused},
        )
    )

    # 2. Type drift ----------------------------------------------------------------------------------------------
    changed = {
        c.name: {"expected": c.type, "observed": observed_types[c.name], "required": c.required}
        for c in contract.columns
        if c.name in header and not compatible(c.type, observed_types[c.name])
    }
    required_changed = [n for n, d in changed.items() if d["required"]]
    optional_changed = [n for n, d in changed.items() if not d["required"]]
    null_columns.update(optional_changed)
    status = FAIL if required_changed else WARNED if optional_changed else PASS
    results.append(
        _result(
            "type_change",
            subject,
            ERROR,
            status,
            ", ".join(f"{n}: {d['observed']} (expected {d['expected']})" for n, d in changed.items()) or "none",
            "contract types",
            {"changed": changed},
        )
    )

    # 3. Value promises (only on columns that are present and still have the right type) ---------------------------
    rows = max(len(raw), 1)
    checkable = [c for c in contract.columns if c.name in header and c.name not in changed]
    null_counts = {c.name: int((raw[c.name] == "").sum()) for c in checkable if not c.nullable}
    domain_counts = {c.name: _domain_violations(raw[c.name], c) for c in checkable}
    for check, counts in (("contract.nullability", null_counts), ("contract.domains", domain_counts)):
        bad = {name: n for name, n in counts.items() if n}
        broken = [n for n, k in bad.items() if spec[n].required and k / rows > contract.max_violation_rate]
        status = FAIL if broken else WARNED if bad else PASS
        results.append(
            _result(
                check,
                subject,
                ERROR,
                status,
                ", ".join(f"{n}: {k} rows ({k / rows:.2%})" for n, k in bad.items()) or "0 violations",
                f"<= {contract.max_violation_rate:.0%} of rows per required column",
                {"violations": bad, "rows": len(raw), "broken_columns": broken},
            )
        )

    blocked = any(r.status == FAIL for r in results)
    return ContractReport(results=results, schema=schema, blocked=blocked, null_columns=null_columns)


def _domain_violations(values: pd.Series, spec: ColumnSpec) -> int:
    present = values[values != ""]
    if present.empty or (spec.allowed is None and spec.min is None and spec.max is None):
        return 0
    if spec.allowed is not None:
        if spec.type in ("int", "float"):
            numbers = pd.to_numeric(present, errors="coerce")
            allowed = {float(a) for a in spec.allowed}
            return int((numbers.notna() & ~numbers.isin(allowed)).sum())
        return int((~present.isin(spec.allowed)).sum())
    numbers = pd.to_numeric(present, errors="coerce")  # unparseable values are the type check's job
    bad = pd.Series(False, index=numbers.index)
    if spec.min is not None:
        bad |= numbers < spec.min
    if spec.max is not None:
        bad |= numbers > spec.max
    return int(bad.sum())
