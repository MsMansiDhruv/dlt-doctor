"""PySpark DataFrame and Catalyst execution plan diagnostics."""

from __future__ import annotations

import ast
import enum
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from dlt_doctor.config import DoctorConfig


class DiagnosticSeverity(str, enum.Enum):
    """Severity classification for pipeline bottlenecks."""

    CRITICAL = "CRITICAL"
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"
    INFO = "INFO"


@dataclass
class DiagnosticFinding:
    """An individual performance or anti-pattern bottleneck identified."""

    rule_id: str
    severity: DiagnosticSeverity
    title: str
    impact_summary: str
    recommendation: str
    line_number: int | str | None = None
    estimated_dbu_impact: str = "Low"
    code_snippet: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "severity": self.severity.value,
            "title": self.title,
            "impact_summary": self.impact_summary,
            "recommendation": self.recommendation,
            "line_number": self.line_number,
            "estimated_dbu_impact": self.estimated_dbu_impact,
            "code_snippet": self.code_snippet,
        }


# A handful of withColumn calls is normal and cheap. Planning cost and
# StackOverflowError risk only become real for long chains.
WITHCOLUMN_CHAIN_THRESHOLD = 10
WITHCOLUMN_CHAIN_HIGH = 30


class PySparkCodeVisitor(ast.NodeVisitor):
    """AST visitor traversing PySpark source code for anti-patterns."""

    def __init__(
        self, config: DoctorConfig | None = None, source_lines: list[str] | None = None
    ) -> None:
        self.findings: list[DiagnosticFinding] = []
        self.config = config
        self._source_lines = source_lines or []
        self._decorator_call_ids: set[int] = set()
        self._processed_with_column_ids: set[int] = set()

    def _snippet(self, lineno: int) -> str:
        """The offending source line, trimmed, so a finding shows what it points at."""
        if 1 <= lineno <= len(self._source_lines):
            return self._source_lines[lineno - 1].strip()[:160]
        return ""

    def _visit_loop(self, node: ast.For | ast.While | ast.AsyncFor) -> None:
        """withColumn inside a loop adds one plan node per iteration."""
        loop_calls = [
            n
            for stmt in node.body
            for n in ast.walk(stmt)
            if isinstance(n, ast.Call)
            and isinstance(n.func, ast.Attribute)
            and n.func.attr == "withColumn"
        ]
        if loop_calls:
            for n in loop_calls:
                self._processed_with_column_ids.add(id(n))
            self.findings.append(
                DiagnosticFinding(
                    rule_id="PYSPARK-002",
                    severity=DiagnosticSeverity.MEDIUM,
                    title="withColumn inside a loop",
                    impact_summary=(
                        "df.withColumn(...) inside a loop adds one projection to the query plan "
                        "per iteration. With many columns this slows planning and can raise "
                        "StackOverflowError (Spark's own docs warn about this pattern)."
                    ),
                    recommendation=(
                        "Build the columns first and add them in one step: "
                        "df.withColumns({name: expr, ...}) (Spark 3.3+) or df.select('*', *exprs)."
                    ),
                    line_number=node.lineno,
                    code_snippet=self._snippet(node.lineno),
                    estimated_dbu_impact="Medium",
                )
            )
        self.generic_visit(node)

    def visit_For(self, node: ast.For) -> None:
        self._visit_loop(node)

    def visit_AsyncFor(self, node: ast.AsyncFor) -> None:
        self._visit_loop(node)

    def visit_While(self, node: ast.While) -> None:
        self._visit_loop(node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        # Register decorator calls to avoid duplicate visit_Call findings
        for decorator in node.decorator_list:
            if isinstance(decorator, ast.Call):
                self._decorator_call_ids.add(id(decorator))
            dec_name = ""
            if isinstance(decorator, ast.Name):
                dec_name = decorator.id
            elif isinstance(decorator, ast.Call) and isinstance(decorator.func, ast.Name):
                dec_name = decorator.func.id
            elif isinstance(decorator, ast.Attribute):
                dec_name = decorator.attr
            elif isinstance(decorator, ast.Call) and isinstance(decorator.func, ast.Attribute):
                dec_name = decorator.func.attr

            if dec_name.lower() == "udf":
                dec_lineno = getattr(decorator, "lineno", node.lineno)
                self.findings.append(
                    DiagnosticFinding(
                        rule_id="PYSPARK-001",
                        severity=DiagnosticSeverity.CRITICAL,
                        title="Python UDF serialization overhead",
                        impact_summary=(
                            f"Function '{node.name}' uses standard Python @udf. "
                            "Forces row-by-row JVM-to-Python socket serialization, "
                            "disabling Whole-Stage CodeGen and Catalyst vectorization."
                        ),
                        recommendation=(
                            "Rewrite using native PySpark built-in functions (F.when, F.coalesce), "
                            "Spark SQL expressions, or an Apache Arrow vectorized @pandas_udf."
                        ),
                        line_number=dec_lineno,
                        estimated_dbu_impact="High (10x-50x slower processing)",
                        code_snippet=f"def {node.name}(...)",
                    )
                )
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        # Skip if this call is part of a function decorator (already handled in visit_FunctionDef)
        if id(node) in self._decorator_call_ids:
            self.generic_visit(node)
            return

        # Check for udf(...) function call assignment
        if isinstance(node.func, ast.Name) and node.func.id.lower() == "udf":
            self.findings.append(
                DiagnosticFinding(
                    rule_id="PYSPARK-001",
                    severity=DiagnosticSeverity.CRITICAL,
                    title="Inline Python UDF assignment",
                    impact_summary=(
                        "udf(...) call forces Python daemon IPC serialization across workers."
                    ),
                    recommendation="Replace with native F functions or @pandas_udf.",
                    line_number=node.lineno,
                    code_snippet=self._snippet(node.lineno),
                    estimated_dbu_impact="High",
                )
            )

        # Check for .crossJoin()
        if isinstance(node.func, ast.Attribute) and node.func.attr == "crossJoin":
            self.findings.append(
                DiagnosticFinding(
                    rule_id="PYSPARK-006",
                    severity=DiagnosticSeverity.CRITICAL,
                    title="Explicit Cartesian crossJoin",
                    impact_summary=(
                        "crossJoin produces M * N record multiplication, risking executor OOM "
                        "and massive shuffle spill to disk."
                    ),
                    recommendation="Ensure a selective equi-join condition is provided.",
                    line_number=node.lineno,
                    code_snippet=self._snippet(node.lineno),
                    estimated_dbu_impact="Critical",
                )
            )

        # Check for .repartition() right before write
        if isinstance(node.func, ast.Attribute) and node.func.attr == "repartition":
            first = node.args[0] if node.args else None
            if isinstance(first, ast.Constant) and first.value == 1 and len(node.args) == 1:
                self.findings.append(
                    DiagnosticFinding(
                        rule_id="PYSPARK-004",
                        severity=DiagnosticSeverity.INFO,
                        title="repartition(1) funnels all data through one task",
                        impact_summary=(
                            ".repartition(1) shuffles all data into a single partition, so the "
                            "final write runs in one task. That is fine for small outputs and a "
                            "bottleneck for large ones."
                        ),
                        recommendation=(
                            "If you need one output file from a small result, keep it. For large "
                            "data, write with several partitions. .coalesce(1) avoids the shuffle "
                            "but makes everything before it run in one task, so it is not "
                            "automatically faster."
                        ),
                        line_number=node.lineno,
                        code_snippet=self._snippet(node.lineno),
                        estimated_dbu_impact="Low",
                    )
                )
            elif len(node.args) >= 1:
                self.findings.append(
                    DiagnosticFinding(
                        rule_id="PYSPARK-004",
                        severity=DiagnosticSeverity.INFO,
                        title="Explicit repartition triggers a shuffle",
                        impact_summary=(
                            "Explicit .repartition() forces a full shuffle across the cluster."
                        ),
                        recommendation=(
                            "Expected when you need more parallelism or to redistribute skewed "
                            "data. If you only reduce the partition count, .coalesce(n) skips the "
                            "shuffle, but check that the work before it still gets enough parallelism."
                        ),
                        line_number=node.lineno,
                        code_snippet=self._snippet(node.lineno),
                        estimated_dbu_impact="Low",
                    )
                )

        # Check for chained withColumn calls (only report once on outermost call in chain)
        if (
            isinstance(node.func, ast.Attribute)
            and node.func.attr == "withColumn"
            and id(node) not in self._processed_with_column_ids
        ):
            chain = [node]
            curr = node
            while isinstance(curr.func, ast.Attribute) and curr.func.attr == "withColumn":
                if (
                    isinstance(curr.func.value, ast.Call)
                    and isinstance(curr.func.value.func, ast.Attribute)
                    and curr.func.value.func.attr == "withColumn"
                ):
                    curr = curr.func.value
                    chain.append(curr)
                else:
                    break
            for c in chain:
                self._processed_with_column_ids.add(id(c))

            chain_depth = len(chain)
            if chain_depth >= WITHCOLUMN_CHAIN_THRESHOLD:
                self.findings.append(
                    DiagnosticFinding(
                        rule_id="PYSPARK-002",
                        severity=(
                            DiagnosticSeverity.HIGH
                            if chain_depth >= WITHCOLUMN_CHAIN_HIGH
                            else DiagnosticSeverity.MEDIUM
                        ),
                        title="Deep withColumn cascade",
                        impact_summary=(
                            f"Detected {chain_depth} chained .withColumn() calls. "
                            "Each call adds a Project node to Catalyst query plan, "
                            "causing linear plan compilation degradation and potential StackOverflowError."
                        ),
                        recommendation=(
                            "Consolidate into a single df.withColumns({...}) call (Spark 3.3+) "
                            "or a single df.select('*', ...)."
                        ),
                        line_number=node.lineno,
                        code_snippet=self._snippet(node.lineno),
                        estimated_dbu_impact="High"
                        if chain_depth >= WITHCOLUMN_CHAIN_HIGH
                        else "Medium",
                    )
                )

        self.generic_visit(node)


class PlanDoctor:
    """Diagnoses Catalyst execution plans and PySpark code patterns."""

    def __init__(self) -> None:
        pass

    def analyze_source_code(
        self,
        source_code: str,
        config: DoctorConfig | None = None,
        file_name: str | None = None,
    ) -> list[DiagnosticFinding]:
        """Statically inspect PySpark / Lakeflow source code without starting a JVM cluster."""
        from dlt_doctor.expectations_rules import ExpectationAstVisitor

        file_ignores: set[str] = set()
        for line in source_code.splitlines():
            m = re.search(r"#\s*dlt-doctor:\s*ignore-file\[([^\]]+)\]", line)
            if m:
                for r in m.group(1).split(","):
                    file_ignores.add(r.strip().upper())

        # If file is SQL or starts with SQL keyword, audit via SQL scanner
        if (file_name and file_name.lower().endswith(".sql")) or re.match(
            r"^\s*(SELECT|CREATE|MERGE|WITH|INSERT|ALTER|DROP)\b",
            source_code,
            re.IGNORECASE,
        ):
            from dlt_doctor.expectations_rules import audit_sql_source

            return audit_sql_source(source_code, config=config)

        try:
            tree = ast.parse(source_code)
        except SyntaxError as e:
            if "SYNTAX-001" in file_ignores:
                return []
            return [
                DiagnosticFinding(
                    rule_id="SYNTAX-001",
                    severity=DiagnosticSeverity.CRITICAL,
                    title="Python Syntax Error",
                    impact_summary=str(e),
                    recommendation="Correct Python syntax before running pipeline.",
                    line_number=e.lineno,
                    estimated_dbu_impact="N/A",
                )
            ]

        visitor = PySparkCodeVisitor(config=config, source_lines=source_code.splitlines())
        visitor.visit(tree)

        # Audit expectation patterns (DD001, DD002, DD003)
        exp_visitor = ExpectationAstVisitor(source_code, config=config)
        exp_visitor.visit(tree)
        exp_visitor.finalize()
        visitor.findings.extend(exp_visitor.findings)

        # Check for missing cache on repeated actions
        action_findings = self._detect_repeated_actions(source_code)
        visitor.findings.extend(action_findings)

        # Apply inline suppressions (# dlt-doctor: ignore[RULE_ID])
        lines = source_code.splitlines()
        filtered_findings: list[DiagnosticFinding] = []
        for finding in visitor.findings:
            if finding.rule_id.upper() in file_ignores:
                continue
            if config and not config.is_rule_enabled(finding.rule_id, file_name):
                continue
            is_suppressed = False
            if finding.line_number:
                cand_lines: list[int] = []
                if isinstance(finding.line_number, int):
                    cand_lines = [finding.line_number]
                else:
                    m_num = re.search(r"line\s+(\d+)", str(finding.line_number))
                    if m_num:
                        cand_lines = [int(m_num.group(1))]

                for l_num in cand_lines:
                    for offset in (0, -1, 1):
                        idx = l_num - 1 + offset
                        if 0 <= idx < len(lines):
                            m = re.search(r"#\s*dlt-doctor:\s*ignore\[([^\]]+)\]", lines[idx])
                            if m:
                                suppressed_rules = [
                                    r.strip().upper() for r in m.group(1).split(",")
                                ]
                                if (
                                    finding.rule_id.upper() in suppressed_rules
                                    or "ALL" in suppressed_rules
                                ):
                                    is_suppressed = True
                                    break
                    if is_suppressed:
                        break

            if is_suppressed:
                continue
            filtered_findings.append(finding)

        return filtered_findings

    def analyze_plan_string(self, plan_str: str) -> list[DiagnosticFinding]:
        """Analyze Catalyst explain plan output (from df.explain(True) or .toString())."""
        findings: list[DiagnosticFinding] = []
        lowered = plan_str.lower()

        # Check for CartesianProduct
        if "cartesianproduct" in lowered:
            findings.append(
                DiagnosticFinding(
                    rule_id="PLAN-001",
                    severity=DiagnosticSeverity.CRITICAL,
                    title="Catalyst CartesianProduct operator in execution plan",
                    impact_summary=(
                        "Physical plan contains CartesianProduct without join condition. "
                        "Causes quadratic memory explosion and massive shuffle spill."
                    ),
                    recommendation="Add explicit join keys or filter predicates.",
                    estimated_dbu_impact="Critical",
                )
            )

        # Check for SortMergeJoin on small tables where BroadcastExchange was possible
        if "sortmergejoin" in lowered and "broadcastnestedloopjoin" not in lowered:
            findings.append(
                DiagnosticFinding(
                    rule_id="PLAN-002",
                    severity=DiagnosticSeverity.MEDIUM,
                    title="SortMergeJoin utilized without Broadcast hints",
                    impact_summary=(
                        "Plan uses SortMergeJoin requiring full shuffle and sort on both sides. "
                        "If one table is a small dimension table (< 100MB), this burns cluster network bandwidth."
                    ),
                    recommendation="Wrap dimension DataFrame in broadcast(dim_df).",
                    estimated_dbu_impact="Medium",
                )
            )

        # Check for BatchEvalPython (indicates standard Python UDF executed)
        if "batchevalpython" in lowered:
            findings.append(
                DiagnosticFinding(
                    rule_id="PLAN-003",
                    severity=DiagnosticSeverity.HIGH,
                    title="BatchEvalPython operator detected in physical plan",
                    impact_summary=(
                        "Catalyst is shipping rows across socket to Python worker daemon. "
                        "Disables native Tungsten off-heap memory processing."
                    ),
                    recommendation="Replace Python UDF with native Spark expressions or Arrow Pandas UDF.",
                    estimated_dbu_impact="High",
                )
            )

        # Check for Full Table Scan on partitioned table without PartitionFilters
        if "partitionfilters: []" in lowered or "partitionfilters: [none]" in lowered:
            findings.append(
                DiagnosticFinding(
                    rule_id="PLAN-004",
                    severity=DiagnosticSeverity.HIGH,
                    title="Empty PartitionFilters on partitioned table scan",
                    impact_summary=(
                        "Query scans partitioned table without partition pruning. "
                        "Catalyst will scan all partition directories and Parquet files."
                    ),
                    recommendation="Add filter predicates on the table partition column.",
                    estimated_dbu_impact="High",
                )
            )

        return findings

    _ACTION_ATTRS = frozenset({"count", "show", "collect", "take", "first", "head", "toPandas"})
    _CACHE_ATTRS = frozenset({"cache", "persist"})

    def _detect_repeated_actions(self, source_code: str) -> list[DiagnosticFinding]:
        """Flag a DataFrame variable that runs 2+ actions without being cached.

        Counting is per variable and per function scope, so unrelated DataFrames do not
        add up, and a ``.cache()`` on one DataFrame does not hide another.
        """
        try:
            tree = ast.parse(source_code)
        except SyntaxError:
            return []

        findings: list[DiagnosticFinding] = []
        module_aliases = self._functions_module_aliases(tree)
        scopes: list[ast.AST] = [tree]
        scopes.extend(
            n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
        )

        for scope in scopes:
            actions: dict[str, list[tuple[int, str]]] = {}
            cached: set[str] = set()
            for node in self._walk_scope(scope):
                if isinstance(node, ast.Assign) and self._is_cache_call(node.value):
                    cached.update(t.id for t in node.targets if isinstance(t, ast.Name))
                if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                    continue
                target = node.func.value
                if not isinstance(target, ast.Name) or target.id in module_aliases:
                    continue
                if node.func.attr in self._CACHE_ATTRS:
                    cached.add(target.id)
                elif node.func.attr in self._ACTION_ATTRS:
                    actions.setdefault(target.id, []).append((node.lineno, node.func.attr))

            for name, calls in sorted(actions.items()):
                if len(calls) < 2 or name in cached:
                    continue
                calls.sort()
                kinds = ", ".join(f".{attr}()" for _, attr in calls)
                findings.append(
                    DiagnosticFinding(
                        rule_id="PYSPARK-005",
                        severity=DiagnosticSeverity.HIGH,
                        title="Multiple action calls without DataFrame caching",
                        impact_summary=(
                            f"DataFrame '{name}' runs {len(calls)} actions ({kinds}) without "
                            ".cache() or .persist(). Each action re-executes its lineage "
                            "from source."
                        ),
                        recommendation=(
                            f"Persist '{name}' before the first action: "
                            f"{name} = {name}.persist(StorageLevel.MEMORY_AND_DISK), "
                            "and unpersist it when done."
                        ),
                        line_number=calls[1][0],
                        estimated_dbu_impact="High",
                    )
                )

        return findings

    @staticmethod
    def _functions_module_aliases(tree: ast.AST) -> set[str]:
        """Names bound to pyspark.sql.functions (e.g. F). F.count() is not a DataFrame action."""
        aliases = {"F", "functions", "sf"}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "pyspark.sql":
                aliases.update(a.asname or a.name for a in node.names if a.name == "functions")
            elif isinstance(node, ast.Import):
                aliases.update(
                    a.asname for a in node.names if a.name == "pyspark.sql.functions" and a.asname
                )
        return aliases

    @staticmethod
    def _is_cache_call(node: ast.AST) -> bool:
        return (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in PlanDoctor._CACHE_ATTRS
        )

    @staticmethod
    def _walk_scope(scope: ast.AST) -> Iterator[ast.AST]:
        """Yield nodes of one scope, without descending into nested function bodies."""
        stack = list(ast.iter_child_nodes(scope))
        while stack:
            node = stack.pop()
            yield node
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
                continue
            stack.extend(ast.iter_child_nodes(node))
