from typing import Dict, Any, List


class ThresholdMessageTemplates:
    """Templates for rendering threshold evaluation outcomes as human-readable messages."""

    HEADER = "[Threshold Evaluation] Batch={batch_id} | Status={status} | Failed Checks={failed_count}"

    FAILURE_ITEM = (
        "  - Table: {table} | Rule: {rule} | Actual: {actual} | Expected: {expected}"
        "{extra_info}"
    )

    ALL_PASSED = (
        "[Threshold Evaluation] Batch={batch_id} | Status=PASSED | "
        "All configured thresholds passed across {tables_checked} table(s)."
    )

    NO_METRICS = (
        "[Threshold Evaluation] Batch={batch_id} | Status=SKIPPED | "
        "No monitor metric table locations configured in pipe_project.json."
    )

    @classmethod
    def render(cls, result: Dict[str, Any]) -> str:
        batch_id = result.get("batch_id")
        violations: List[Dict[str, Any]] = result.get("violations", [])
        tables_checked = result.get("tables_checked", 0)

        if result.get("status") == "SKIPPED":
            return cls.NO_METRICS.format(batch_id=batch_id)

        if not violations:
            return cls.ALL_PASSED.format(
                batch_id=batch_id,
                tables_checked=tables_checked,
            )

        lines = [
            cls.HEADER.format(
                batch_id=batch_id,
                status="FAILED",
                failed_count=len(violations),
            )
        ]

        for v in violations:
            extra = f" | Detail: {v['detail']}" if v.get("detail") else ""
            lines.append(
                cls.FAILURE_ITEM.format(
                    table=v.get("table", "unknown"),
                    rule=v.get("rule", "unknown"),
                    actual=v.get("actual"),
                    expected=v.get("expected"),
                    extra_info=extra,
                )
            )

        return "\n".join(lines)