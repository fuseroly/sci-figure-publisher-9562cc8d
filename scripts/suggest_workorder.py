#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Natural-language task -> structured figure work order (deterministic suggestion).

Usage:
  python3 -B scripts/suggest_workorder.py --case /input/case.json --out /app/work/case.json

The output preserves case_id, dataset references and output_contract, and records
all assumptions in ``workorder_assumptions``.  Review the suggestions before use;
the main pipeline also calls the same deterministic suggester automatically when
figure_requests are absent.
"""
import argparse
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import pipeline as P  # noqa: E402
import workorder as W  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--case", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    case_path = os.path.abspath(args.case)
    raw = P.jload(case_path)
    case, norm_notes = P.normalize_case(raw)
    case_id = case.get("case_id") or "unknown-case"
    task_text = str(case.get("task_instruction") or "")
    local_task = os.path.join(os.path.dirname(case_path), "task.md")
    if os.path.isfile(local_task):
        try:
            t2 = open(local_task, "r", encoding="utf-8").read()
            task_text = (task_text + "\n" + t2).strip()
        except Exception:
            pass
    case_dir = os.path.dirname(case_path)
    work_dir = os.path.dirname(os.path.abspath(args.out))
    dataset = case.get("dataset") or {}
    # Resolve data
    data_path, tried = P.resolve_data_path(case, case_dir, work_dir)
    cols = rows = None
    if data_path:
        try:
            cols, rows = P.load_table_file(
                data_path,
                table_hint=(dataset.get("table") if isinstance(dataset, dict) else None) or
                           (dataset.get("table_name") if isinstance(dataset, dict) else None),
                query=(dataset.get("query") if isinstance(dataset, dict) else None),
            )
        except Exception:
            pass
    if cols is None:
        loaded = P.load_dataset(dataset)
        if loaded is not None:
            cols, rows = loaded
    if cols is None:
        print(json.dumps({"ok": False, "error": "无法读取数据表", "tried_paths": tried}, ensure_ascii=False))
        return 1
    dictionary = case.get("data_dictionary") or {}
    if not isinstance(dictionary, dict):
        dictionary = {}
    # map dictionary keys to actual columns through the same normalized matching
    col_map, map_notes = P.build_col_map(cols, dictionary)
    mapped_dict = dict(dictionary)
    for k, actual in col_map.items():
        if k != actual:
            mapped_dict[actual] = dictionary[k]
    info = W.infer_types(cols, rows, mapped_dict)
    figures, assumptions = W.suggest(task_text, info, cols, rows)
    work = dict(case)
    # freeze dataset path to an existing absolute file when possible so the work
    # case remains runnable after being written to /app/work
    if data_path and isinstance(work.get("dataset"), dict):
        ds = dict(work["dataset"])
        for k in ("path", "file", "source", "table_path", "dataset_path", "data_path",
                  "csv_path", "sqlite_path", "database_path"):
            if ds.get(k):
                ds[k] = data_path
        work["dataset"] = ds
    elif data_path and not isinstance(work.get("dataset"), (dict, str)):
        work["dataset"] = {"path": data_path}
    work["figure_requests"] = figures
    work["workorder_assumptions"] = assumptions
    work["workorder_source"] = {
        "generator": "scripts/suggest_workorder.py (deterministic; review before reuse)",
        "task_text_chars": len(task_text), "columns_inferred": info,
        "data_source": data_path, "tried_paths": tried[:30], "normalization_notes": norm_notes + map_notes,
    }
    out = os.path.abspath(args.out)
    os.makedirs(os.path.dirname(out), exist_ok=True)
    P.jdump(work, out)
    print(json.dumps({"ok": True, "work_case": out, "figures": len(figures),
                      "purposes": [f.get("purpose") for f in figures],
                      "assumptions": assumptions}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
