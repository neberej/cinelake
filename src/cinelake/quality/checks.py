from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    details: str


def require_non_empty(df: DataFrame, name: str) -> CheckResult:
    has_rows = len(df.take(1)) > 0
    return CheckResult(name=name, passed=has_rows, details="non-empty" if has_rows else "empty")


def require_no_nulls(df: DataFrame, columns: list[str], name: str) -> CheckResult:
    null_predicate = None
    for column in columns:
        term = F.col(column).isNull()
        null_predicate = term if null_predicate is None else null_predicate | term
    bad_count = df.where(null_predicate).limit(1).count() if null_predicate is not None else 0
    return CheckResult(name=name, passed=bad_count == 0, details=f"bad_rows_sampled={bad_count}")


def assert_checks(results: list[CheckResult]) -> None:
    failed = [result for result in results if not result.passed]
    for result in results:
        status = "PASS" if result.passed else "FAIL"
        print(f"[{status}] {result.name}: {result.details}")
    if failed:
        names = ", ".join(result.name for result in failed)
        raise RuntimeError(f"data quality checks failed: {names}")
