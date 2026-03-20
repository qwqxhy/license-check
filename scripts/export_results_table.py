#!/usr/bin/env python3
"""将许可证分析 JSON 的 results 转为中文表格 Markdown 报告。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


def _list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _code(value: Any) -> str:
    if value is None:
        return "`-`"
    text = str(value).strip()
    return f"`{text}`" if text else "`-`"


def _licenses_text(licenses: list[Any]) -> str:
    names = [str(x) for x in licenses if str(x).strip()]
    return ", ".join(names) if names else "-"


def _to_int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _flatten_conflicts(conflicts: list[Any]) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for item in conflicts:
        if not isinstance(item, dict):
            continue
        pfile = str(item.get("pfile", "")).strip() or "-"
        cfile = str(item.get("cfile", "")).strip() or "-"
        detail = _list(item.get("conflict"))
        if not detail:
            rows.append(
                {
                    "pfile": pfile,
                    "cfile": cfile,
                    "plicense": "-",
                    "clicense": "-",
                    "term": "-",
                }
            )
            continue
        for sub in detail:
            if not isinstance(sub, dict):
                continue
            terms = [str(x).strip() for x in _list(sub.get("term")) if str(x).strip()]
            rows.append(
                {
                    "pfile": pfile,
                    "cfile": cfile,
                    "plicense": str(sub.get("plicense", "")).strip() or "-",
                    "clicense": str(sub.get("clicense", "")).strip() or "-",
                    "term": " | ".join(terms) if terms else "-",
                }
            )
    return rows


def render_report(src_path: Path, payload: dict[str, Any]) -> str:
    results = payload.get("results")
    if not isinstance(results, dict):
        raise ValueError("missing object field: results")

    repo_url = payload.get("repo_url", "-")
    finished_at = payload.get("finished_at", "-")
    duration_sec = payload.get("duration_sec", "-")
    success = payload.get("success", "-")
    message = payload.get("message", "-")

    root_licenses = _list(results.get("license:"))
    file_number = _to_int(results.get("file_number"))
    has_license = _to_int(results.get("has_license:"))
    no_license = _to_int(results.get("no_license:"))
    license_kind = _to_int(results.get("license_kind:"))
    license_total = _to_int(results.get("license_total:"))
    license_file = results.get("license_file:", "-")
    dual_license = results.get("dual_license:", "-")

    license_count = _list(results.get("license_count:"))
    conflict_items = _list(results.get("license_conflict:"))
    conflict_rows = _flatten_conflicts(conflict_items)

    lines: list[str] = []
    lines.append(f"# {src_path.stem} 许可证结果表")
    lines.append("")
    lines.append(f"来源 JSON：`{src_path}`")
    lines.append("")
    lines.append("## 1）任务概览")
    lines.append("")
    lines.append("| 字段 | 值 |")
    lines.append("|---|---|")
    lines.append(f"| repo_url | {_code(repo_url)} |")
    lines.append(f"| success | {_code(success)} |")
    lines.append("")

    lines.append("## 2）许可证总览")
    lines.append("")
    lines.append("| 指标 | 值 |")
    lines.append("|---|---|")
    lines.append(f"| 顶层许可证（`license:`） | {_code(_licenses_text(root_licenses))} |")
    lines.append(f"| 许可证文件（`license_file:`） | {_code(license_file)} |")
    lines.append(f"| 是否双许可证（`dual_license:`） | {_code(dual_license)} |")
    lines.append(f"| 文件总数（`file_number`） | {_code(file_number)} |")
    lines.append(f"| 有许可证文件数（`has_license:`） | {_code(has_license)} |")
    lines.append(f"| 无许可证文件数（`no_license:`） | {_code(no_license)} |")
    lines.append(f"| 许可证种类数（`license_kind:`） | {_code(license_kind)} |")
    lines.append(f"| 许可证出现总数（`license_total:`） | {_code(license_total)} |")
    lines.append("")

    lines.append("## 3）许可证清单（有哪些）")
    lines.append("")
    lines.append("| 许可证 | 类别 |")
    lines.append("|---|---|")
    if license_count:
        for item in license_count:
            if not isinstance(item, dict):
                continue
            name = item.get("name", "-")
            category = item.get("category", "-")
            lines.append(f"| {_code(name)} | {_code(category)} |")
    else:
        lines.append("| `-` | `-` |")
    lines.append("")

    lines.append("## 4）冲突明细")
    lines.append("")
    lines.append("| 序号 | 父文件路径 | 子文件路径 | 父许可证 | 子许可证 |")
    lines.append("|---|---|---|---|---|")
    if conflict_rows:
        for idx, row in enumerate(conflict_rows, start=1):
            lines.append(
                f"| {idx} | {_code(row['pfile'])} | {_code(row['cfile'])} | "
                f"{_code(row['plicense'])} | {_code(row['clicense'])} |"
            )
    else:
        lines.append("| 1 | `无冲突` | `无冲突` | `-` | `-` |")
    lines.append("")
    return "\n".join(lines)


def convert_one(input_path: Path, output_path: Path | None = None) -> Path:
    with input_path.open("r", encoding="utf-8") as fp:
        payload = json.load(fp)

    if output_path is None:
        output_path = input_path.with_name(f"{input_path.stem}.results.table.md")

    report = render_report(input_path, payload)
    output_path.write_text(report, encoding="utf-8")
    return output_path


def main() -> int:
    parser = argparse.ArgumentParser(
        description="把包含 results 字段的许可证分析 JSON 转成中文表格 Markdown。"
    )
    parser.add_argument("inputs", nargs="+", help="输入 JSON 路径（可多个）")
    parser.add_argument(
        "-o",
        "--output",
        help="输出 Markdown 路径（仅单输入时可用）",
    )
    args = parser.parse_args()

    inputs = [Path(p).resolve() for p in args.inputs]
    for p in inputs:
        if not p.exists():
            raise FileNotFoundError(f"输入文件不存在: {p}")

    if args.output and len(inputs) != 1:
        raise ValueError("--output 仅能在单个输入 JSON 时使用")

    out_override = Path(args.output).resolve() if args.output else None
    for idx, src in enumerate(inputs):
        out_path = out_override if idx == 0 else None
        written = convert_one(src, out_path)
        print(f"已写入: {written}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
