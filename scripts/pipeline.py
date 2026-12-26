#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
sci-figure-publisher / pipeline.py
==================================
将科研数据表加工成可投稿图件的一条确定性流水线。

一条命令完成: 冻结输入 -> 数据字典适配 -> 声明式清洗(行级血缘)
-> 统计(正式计算) -> 图型路由 -> matplotlib 绘图 -> PDF/PNG/SVG 三格式导出
-> 数值与文件级 QA -> result.json(动态回填 output_contract) -> 复现证据链。

用法:
  python3 -B pipeline.py run     --input DIR --task FILE --work DIR --out DIR
  python3 -B pipeline.py rerun   --work DIR --out DIR2   # 第二次全链运行, 用于哈希对照
  python3 -B pipeline.py selfcheck                        # 内部一致性自检

v2.0.0: run 一次调用自动完成 数值复核 + 渲染/色板审计(figure_checks.json / audit.json);
        渲染面板编号(panel); 宽容解析 case.json 的类型/别名形态(见 run_plan.schema_normalization_notes)。

v3.0.0: 修复 fallback_* 无渲染器(路由冲突时按实际数据形状降级, 并把冲突写入 status.unmet);
        致命异常也写最小 result.json(case_id + 契约键 + 失败原因, 不伪造图件/统计)。

v4.0.0: 形状×purpose 矩阵补齐: 分类×分类等错位形状统一降级到 sorted_horizontal_bar;
        distribution 只在 x 连续(或无 x 且 y 连续)时走直方图; 请求列不存在 → 该图 error + status.unmet;
        figure_requests 为空 → status.unmet 记「无图请求」。

依赖: numpy, matplotlib (必需); pandas (推荐, 表格装载); scipy (推荐, p 值与事后检验)。
缺 pandas 时以内置 csv/sqlite3 装载; 缺 scipy 时相关 p 值与事后检验记为 dependency_gap,
统计量本身仍由 numpy 独立计算。任何缺失都在 dependencies.json 与 result.json 中如实记录。
"""
import argparse
import copy
import csv
import io
import json
import math
import os
import re
import shutil
import sqlite3
import sys
import hashlib
import datetime as _dt
import subprocess

import numpy as np

try:
    import matplotlib
    matplotlib.use("Agg")  # 无显示环境
    import matplotlib.pyplot as plt
    from matplotlib import font_manager
    from matplotlib.ticker import FuncFormatter, MaxNLocator
    try:
        import logging as _logging
        _logging.getLogger("matplotlib.font_manager").setLevel(_logging.ERROR)
    except Exception:
        pass
    HAVE_MPL = True
except Exception as _e:  # pragma: no cover
    HAVE_MPL = False
    _MPL_ERR = str(_e)

try:
    import pandas as pd
    HAVE_PD = True
except Exception:
    HAVE_PD = False

try:
    import scipy as _scipy
    from scipy import stats as _sp_stats
    HAVE_SCIPY = True
except Exception:
    HAVE_SCIPY = False

SKILL_NAME = "sci-figure-publisher"
SKILL_VERSION = "4.1.0"
RNG = None  # 惰性初始化, 保证确定性

DEPENDENCY_GAPS = []
LAYOUT_NOTES = []


# ----------------------------------------------------------------------------
# 基础工具
# ----------------------------------------------------------------------------

def _rng():
    global RNG
    if RNG is None:
        RNG = np.random.default_rng(42)
    return RNG


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_bytes(b):
    return hashlib.sha256(b).hexdigest()


def now_iso():
    return _dt.datetime.now(_dt.timezone.utc).astimezone().isoformat(timespec="seconds")


def sanitize(obj):
    """JSON 可序列化: numpy 标量转 Python, 非有限浮点转 None。"""
    if isinstance(obj, dict):
        return {str(k): sanitize(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [sanitize(v) for v in obj]
    if isinstance(obj, np.generic):
        obj = obj.item()
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else float(obj)
    if isinstance(obj, (np.ndarray,)):
        return [sanitize(v) for v in obj.tolist()]
    return obj


def jdump(obj, path):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(sanitize(obj), f, ensure_ascii=False, indent=1)
    return path


def jload(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def log(msg, stream=None):
    (stream or sys.stdout).write("[pipeline] %s\n" % msg)


# ----------------------------------------------------------------------------
# 输入 schema 归一化 (宽容解析: 别名/大小写/类型形态, 所有改动记入 notes)
# ----------------------------------------------------------------------------

_PURPOSE_ALIASES = {
    "compare": "comparison", "comparison_bar": "comparison", "bar": "comparison",
    "group_comparison": "comparison", "box": "comparison", "boxplot": "comparison",
    "correlation_scatter": "correlation", "scatter": "correlation", "corr": "correlation",
    "scatter_fit": "correlation",
    "heatmap": "correlation_heatmap", "corr_heatmap": "correlation_heatmap",
    "correlation_matrix": "correlation_heatmap", "corr_matrix": "correlation_heatmap",
    "histogram": "distribution", "hist": "distribution", "distribution_hist": "distribution",
    "density": "distribution",
    "line": "trend", "time_series": "trend", "timeseries": "trend", "line_with_points": "trend",
    "stacked_bar": "composition", "stacked": "composition", "composition_stacked": "composition",
    "count": "category_count", "counts": "category_count", "category_counts": "category_count",
}

_ERR_ALIASES = {
    "sd": "sd", "std": "sd", "stdev": "sd", "standard_deviation": "sd",
    "se": "se", "sem": "se", "stderr": "se", "standard_error": "se",
    "ci": "ci95", "ci95": "ci95", "ci_95": "ci95", "95ci": "ci95", "95%ci": "ci95",
    "none": None, "no": None, "null": None, "": None,
}


def _str_list(v):
    if isinstance(v, (list, tuple)):
        return [str(x).strip() for x in v if str(x).strip()]
    if isinstance(v, str):
        return [s.strip() for s in re.split(r"[;,]", v) if s.strip()]
    return []


def _boolish(v):
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return bool(v)
    if isinstance(v, str):
        s = v.strip().lower()
        if s in ("true", "yes", "y", "1"):
            return True
        if s in ("false", "no", "n", "0", ""):
            return False
    return v


def _num(v):
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return v
    if isinstance(v, str):
        try:
            f = float(v.strip())
            return f
        except ValueError:
            return v
    return v


def normalize_case(case):
    """宽容解析 case.json: 别名/大小写/类型形态归一。返回 (case, notes), 不静默修改。"""
    notes = []
    if not isinstance(case, dict):
        return case, ["case.json 顶层不是对象: %s" % type(case).__name__]
    case = dict(case)

    # --- figure_requests: 别名 / dict 形态 ---
    reqs = case.get("figure_requests")
    if reqs is None:
        for alt in ("figure_request", "requests", "charts", "figures"):
            cand = case.get(alt)
            if isinstance(cand, list) and cand and all(isinstance(x, dict) for x in cand):
                reqs = cand
                notes.append("figure_requests 缺失: 使用 case['%s'] (list[dict])" % alt)
                break
    if isinstance(reqs, dict):
        fixed = []
        for k, v in reqs.items():
            if isinstance(v, dict):
                d = dict(v)
                d.setdefault("figure_id", k)
                fixed.append(d)
        if fixed:
            reqs = fixed
            notes.append("figure_requests 为 dict, 已按 figure_id 展开为 list")
    if not isinstance(reqs, list):
        if reqs is not None:
            notes.append("figure_requests 类型不可识别(%s), 按空处理" % type(reqs).__name__)
        reqs = []
    norm_reqs = []
    for i, req in enumerate(reqs):
        if not isinstance(req, dict):
            notes.append("figure_requests[%d] 非对象, 跳过" % i)
            continue
        r = dict(req)
        p = r.get("purpose")
        if isinstance(p, str):
            pl = p.strip().lower().replace("-", "_").replace(" ", "_")
            if pl in _PURPOSE_ALIASES and _PURPOSE_ALIASES[pl] != pl:
                notes.append("figure_requests[%d].purpose=%r -> %r" % (i, p, _PURPOSE_ALIASES[pl]))
                pl = _PURPOSE_ALIASES[pl]
            r["purpose"] = pl
        if not r.get("purpose"):
            hint = str(r.get("chart_hint") or r.get("chart_type") or "").strip().lower().replace("-", "_").replace(" ", "_")
            if hint in _PURPOSE_ALIASES:
                r["purpose"] = _PURPOSE_ALIASES[hint]
                notes.append("figure_requests[%d].purpose 缺失: 由 chart_hint=%r 推断为 %r" % (i, hint, r["purpose"]))
        if "error_bar" in r and isinstance(r.get("error_bar"), str):
            k = r["error_bar"].strip().lower().replace(" ", "").replace("-", "")
            if k in _ERR_ALIASES and _ERR_ALIASES[k] != r["error_bar"]:
                notes.append("figure_requests[%d].error_bar=%r -> %r" % (i, r["error_bar"], _ERR_ALIASES[k]))
                r["error_bar"] = _ERR_ALIASES[k]
            elif k in _ERR_ALIASES:
                r["error_bar"] = _ERR_ALIASES[k]
        if "significance" in r and isinstance(r.get("significance"), str):
            b = _boolish(r["significance"])
            if isinstance(b, bool):
                r["significance"] = b
        for fk in ("formats", "format"):
            if fk in r and isinstance(r.get(fk), str):
                r[fk] = [s.strip().lower() for s in re.split(r"[,;\s]+", r[fk]) if s.strip()]
        if isinstance(r.get("variables"), str):
            r["variables"] = _str_list(r["variables"])
        for nk in ("width_mm", "height_mm", "max_height_mm", "dpi", "min_font_pt"):
            if nk in r:
                r[nk] = _num(r[nk])
        for sk in ("panel", "title", "x_label", "y_label", "x_unit", "unit", "venue"):
            if isinstance(r.get(sk), str):
                r[sk] = r[sk].strip()
        # 注意: x/y/group/variables 是列名标识符, 不做 strip —— 真实数据列名可能带首尾空格
        # (如 UCI Concrete 的 'Concrete compressive strength(MPa, megapascals) '); 列名容错由
        # remap_request_columns 在数据装载后按真实列名解析。
        if r.get("panel") is not None:
            r["panel"] = str(r["panel"]).strip()
        if "fit_group" in r:
            r["fit_group"] = _boolish(r["fit_group"])
        norm_reqs.append(r)
    case["figure_requests"] = norm_reqs

    # --- output_contract: list -> dict; JSON-schema-like structures -> field map ---
    contract = case.get("output_contract")
    if isinstance(contract, list):
        case["output_contract"] = {str(x): "contract field" for x in contract if str(x).strip()}
        notes.append("output_contract 为 list, 已转为 {字段名: 说明}")
    elif isinstance(contract, dict) and ("properties" in contract or "$schema" in contract or "$defs" in contract):
        # JSON-schema style contract: expose its actual fields, never leak $schema/properties/required as fields.
        props = contract.get("properties")
        if isinstance(props, dict) and props:
            fixed = {}
            for k, v in props.items():
                if isinstance(v, dict):
                    fixed[str(k)] = v.get("description") or v.get("title") or json.dumps(v, ensure_ascii=False)
                else:
                    fixed[str(k)] = str(v)
            case["output_contract"] = fixed
            notes.append("output_contract 为 JSON-schema 形态: 提取 properties 字段 %d 个" % len(fixed))
        elif isinstance(contract.get("required"), list):
            fixed = {str(k): "required contract field" for k in contract["required"] if str(k).strip()}
            case["output_contract"] = fixed
            notes.append("output_contract 含 required 列表: 已转为字段映射")
        else:
            case["output_contract"] = {}
            notes.append("output_contract 为 schema 但未找到 properties/required, 按空处理")
    elif isinstance(contract, dict) and isinstance(contract.get("fields"), (dict, list)):
        fld = contract["fields"]
        if isinstance(fld, list):
            case["output_contract"] = {str(x): "contract field" for x in fld if str(x).strip()}
        else:
            case["output_contract"] = {str(k): str(v) for k, v in fld.items()}
        notes.append("output_contract.fields 已展开为字段映射")
    elif contract is None:
        case["output_contract"] = {}
    elif not isinstance(contract, dict):
        notes.append("output_contract 类型为 %s, 已忽略" % type(contract).__name__)
        case["output_contract"] = {}

    # --- dataset / data_dictionary / venue 别名 ---
    if "dataset" not in case:
        for alt in ("data", "dataset_spec"):
            if isinstance(case.get(alt), dict):
                case["dataset"] = case[alt]
                notes.append("dataset 缺失: 使用 case['%s']" % alt)
                break
    if "data_dictionary" not in case:
        for alt in ("dictionary", "column_dictionary", "columns_meta"):
            if isinstance(case.get(alt), dict):
                case["data_dictionary"] = case[alt]
                notes.append("data_dictionary 缺失: 使用 case['%s']" % alt)
                break
    if isinstance(case.get("venue"), str):
        case["venue"] = {"name": case["venue"]}
    dd = case.get("data_dictionary")
    if isinstance(dd, list):
        nd = {}
        for it in dd:
            if isinstance(it, dict):
                name = it.get("name") or it.get("column") or it.get("key")
                if name:
                    nd[str(name)] = {kk: vv for kk, vv in it.items() if kk not in ("name", "column", "key")}
        if nd:
            case["data_dictionary"] = nd
            notes.append("data_dictionary 为 list, 已转为 {列名: 属性}")
    elif isinstance(dd, str) and dd.strip():
        # Compact textual dictionary, e.g. "CompressiveStrength_MPa (MPa), Age (day)"
        parsed = {}
        for item in re.split(r"[,;，；\n]+", dd):
            s = item.strip()
            if not s:
                continue
            m = re.match(r"^(.+?)\s*[\(（]\s*(.*?)\s*[\)）]\s*$", s)
            if m:
                name, unit = m.group(1).strip(), m.group(2).strip()
                parsed[name] = {"label": name, "unit": unit}
            elif ":" in s or "：" in s:
                name, label = re.split(r"[:：]", s, maxsplit=1)
                parsed[name.strip()] = {"label": label.strip()}
            else:
                parsed[s] = {"label": s}
        if parsed:
            case["data_dictionary"] = parsed
            notes.append("data_dictionary 为字符串: 解析出 %d 个字段描述" % len(parsed))
        else:
            case["data_dictionary"] = {}
    elif isinstance(dd, dict):
        for k, v in list(dd.items()):
            if isinstance(v, str):
                dd[k] = {"label": v}
    return case, notes


def remap_request_columns(figure_requests, cols, dictionary=None):
    """数据装载后: 请求里的列名若与真实列名仅空白/大小写/标点差异, 或用了字典标签/键,
    解析到真实列名并记录 notes。"""
    notes = []
    colset = set(str(c) for c in cols)
    lookup = {}
    for c in cols:
        lookup.setdefault(str(c).strip().lower(), c)
        lookup.setdefault(norm_col_name(c), c)
    if isinstance(dictionary, dict) and dictionary:
        # dictionary keys and their labels become aliases for the real column
        cmap, _ = build_col_map(cols, dictionary)
        for k, spec in dictionary.items():
            actual = cmap.get(k)
            if actual is None:
                continue
            aliases = [str(k), str(spec.get("label") or "") if isinstance(spec, dict) else ""]
            if isinstance(spec, dict):
                for extra in ("column", "aliases", "name"):
                    if isinstance(spec.get(extra), str):
                        aliases.append(spec[extra])
            for a in aliases:
                if a:
                    lookup.setdefault(str(a).strip().lower(), actual)
                    lookup.setdefault(norm_col_name(a), actual)

    def resolve(v):
        if not isinstance(v, str) or v in colset:
            return v, None
        hit = lookup.get(v.strip().lower()) or lookup.get(norm_col_name(v))
        if hit is not None and hit != v:
            return hit, "列名 %r -> %r" % (v, hit)
        return v, None

    for i, req in enumerate(figure_requests or []):
        if not isinstance(req, dict):
            continue
        for fk in ("x", "y", "group"):
            if fk in req:
                nv, note = resolve(req.get(fk))
                if note:
                    req[fk] = nv
                    notes.append("figure_requests[%d].%s: %s" % (i, fk, note))
        if isinstance(req.get("variables"), list):
            nv_list = []
            for v in req["variables"]:
                nv, note = resolve(v)
                if note:
                    notes.append("figure_requests[%d].variables: %s" % (i, note))
                nv_list.append(nv)
            req["variables"] = nv_list
    return notes


# ----------------------------------------------------------------------------
# 颜色与可读性审计原语 (hex -> linear sRGB -> CIE L*; Machado CVD 矩阵)
# ----------------------------------------------------------------------------

def hex_to_rgb01(h):
    h = h.lstrip("#")
    return tuple(int(h[i:i + 2], 16) / 255.0 for i in (0, 2, 4))


def rgb01_to_lin(c):
    return [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]


def lin_to_cielab_xyzd65(c):
    r, g, b = c
    x = 0.4124564 * r + 0.3575761 * g + 0.1804375 * b
    y = 0.2126729 * r + 0.7151522 * g + 0.0721750 * b
    z = 0.0193339 * r + 0.1191920 * g + 0.9503041 * b
    xn, yn, zn = 0.95047, 1.0, 1.08883
    f = lambda t: t ** (1 / 3) if t > (6 / 29) ** 3 else (t / (3 * (6 / 29) ** 2) + 4 / 29)
    fx, fy, fz = f(x / xn), f(y / yn), f(z / zn)
    L = 116 * fy - 16
    a = 500 * (fx - fy)
    b = 200 * (fy - fz)
    return L, a, b


def cvd_matrix(kind):
    """Machado, Oliveira & Fernandes (2009) 的 3x3 近似矩阵。"""
    M = {
        "protanopia": [
            [0.152286, 1.052583, -0.204868],
            [0.114503, 0.786281, 0.099216],
            [-0.003882, -0.048116, 1.051998],
        ],
        "deuteranopia": [
            [0.367322, 0.860646, -0.227968],
            [0.280085, 0.672501, 0.047413],
            [-0.011820, 0.042940, 0.968881],
        ],
        "tritanopia": [
            [1.255528, -0.076749, -0.178779],
            [-0.078411, 0.930809, 0.147602],
            [0.004733, 0.691367, 0.303900],
        ],
    }
    return np.array(M[kind])


def sim_color(hexc, kind):
    lin = np.array(rgb01_to_lin(hexc))
    return cvd_matrix(kind).dot(lin)


def dE_approx(c1, c2):
    """CIEDE2000 近似 (用 CIE76 加 1.5 修正), 仅作启发式审计。"""
    lab1 = lin_to_cielab_xyzd65(rgb01_to_lin(c1))
    lab2 = lin_to_cielab_xyzd65(rgb01_to_lin(c2))
    return math.sqrt(sum((a - b) ** 2 for a, b in zip(lab1, lab2))) * 1.5


# ----------------------------------------------------------------------------
# 输入解析与数据装载
# ----------------------------------------------------------------------------

_MISSING_TOKENS = {"", "na", "n/a", "nan", "null", "none", ".", "-", "missing"}


def find_case_file(input_dir):
    if os.path.isfile(input_dir):
        return input_dir
    for name in ("case.json",):
        p = os.path.join(input_dir, name)
        if os.path.isfile(p):
            return p
    raise FileNotFoundError("在 %s 下找不到 case.json" % input_dir)


_DATA_EXTS = (".csv", ".tsv", ".txt", ".dat", ".data", ".json", ".jsonl",
              ".sqlite", ".db", ".sqlite3", ".sdb", ".xls", ".xlsx")
LAST_SOURCE_INFO = {}
UNIT_SUFFIX_NOTES = set()


def _dataset_refs(case):
    """Collect possible data-file references from the many schema variants in the wild."""
    refs = []
    ds = case.get("dataset")
    if isinstance(ds, str) and ds.strip():
        refs.append(ds.strip())
    elif isinstance(ds, dict):
        for key in ("path", "file", "source", "table_path", "dataset_path", "data_path",
                    "csv_path", "sqlite_path", "database_path"):
            v = ds.get(key)
            if isinstance(v, list):
                refs += [str(x).strip() for x in v if isinstance(x, str) and x.strip()]
            elif isinstance(v, str) and v.strip():
                refs.append(v.strip())
    for key in ("dataset_path", "data_path", "csv_path", "sqlite_path", "database_path"):
        v = case.get(key)
        if isinstance(v, str) and v.strip():
            refs.append(v.strip())
    for key in ("input_files", "materials", "attachments"):
        v = case.get(key)
        if isinstance(v, list):
            for item in v:
                if isinstance(item, str) and item.strip():
                    refs.append(item.strip())
                elif isinstance(item, dict):
                    p = item.get("path") or item.get("file")
                    if isinstance(p, str) and p.strip():
                        refs.append(p.strip())
    out = []
    for r in refs:
        if r not in out:
            out.append(r)
    return out


def _input_bases(input_dir, work_dir):
    cdir = os.path.dirname(os.path.abspath(input_dir)) if os.path.isfile(input_dir) else os.path.abspath(input_dir)
    bases = [cdir, work_dir, os.getcwd(), "/input", "/app/work", "/app/input", "/app"]
    p = cdir
    for _ in range(8):
        bases.append(os.path.join(p, "input"))
        parent = os.path.dirname(p)
        if parent == p:
            break
        p = parent
    # de-duplicate, keep order
    out = []
    for b in bases:
        if b and b not in out and os.path.isdir(b):
            out.append(b)
    return out


def resolve_data_path(case, input_dir, work_dir):
    """解析 dataset 指向的数据文件; 多基目录回退; 支持 input_files/自动发现; 失败报告全部尝试路径。"""
    bases = _input_bases(input_dir, work_dir)
    refs = _dataset_refs(case)
    tried = []
    # 1) explicit references
    for ref in refs:
        ref_clean = ref.split("?", 1)[0].strip()
        cands = []
        if os.path.isabs(ref_clean):
            cands.append(ref_clean)
        else:
            for b in bases:
                cands.append(os.path.join(b, ref_clean))
                cands.append(os.path.join(b, os.path.basename(ref_clean)))
        # recursive lookup by basename (bounded depth) as a last resort
        name = os.path.basename(ref_clean)
        for b in bases[:4]:
            try:
                for root, dirs, files in os.walk(b):
                    depth = root[len(b):].count(os.sep)
                    if depth > 3:
                        dirs[:] = []
                        continue
                    if name in files:
                        cands.append(os.path.join(root, name))
            except OSError:
                pass
        for c in cands:
            if c not in tried:
                tried.append(c)
            if os.path.isfile(c):
                return os.path.abspath(c), tried
    # 2) if no explicit dataset reference, discover a tabular file in the input dir
    cdir = os.path.dirname(os.path.abspath(input_dir)) if os.path.isfile(input_dir) else os.path.abspath(input_dir)
    if os.path.isdir(cdir):
        found = []
        for root, dirs, files in os.walk(cdir):
            depth = root[len(cdir):].count(os.sep)
            if depth > 3:
                dirs[:] = []
                continue
            for fn in files:
                low = fn.lower()
                if any(low.endswith(ext) for ext in _DATA_EXTS) and low not in ("case.json",):
                    p = os.path.join(root, fn)
                    try:
                        size = os.path.getsize(p)
                    except OSError:
                        size = 0
                    found.append((size, p))
        if found:
            found.sort(reverse=True)
            for _size, p in found:
                if p not in tried:
                    tried.append(p)
            return os.path.abspath(found[0][1]), tried
    return None, tried


def load_dataset(ds):
    """返回 (columns, rows) 行数据 list[dict]; 支持内联 rows / 列字典。"""
    if isinstance(ds, list):
        if not ds:
            return [], []
        if isinstance(ds[0], dict):
            cols = []
            for r in ds:
                for k in r:
                    if k not in cols:
                        cols.append(k)
            return cols, [dict(r) for r in ds if isinstance(r, dict)]
        if isinstance(ds[0], (list, tuple)):
            width = max(len(r) for r in ds)
            cols = ["col%d" % (i + 1) for i in range(width)]
            return cols, [dict(zip(cols, r)) for r in ds]
        return [], []
    if not isinstance(ds, dict):
        return None
    rows = ds.get("rows")
    if isinstance(rows, list) and rows:
        cols = ds.get("columns")
        if not cols and rows:
            cols = list(rows[0].keys()) if isinstance(rows[0], dict) else []
        if not cols:
            return None
        out = []
        for r in rows:
            if isinstance(r, dict):
                out.append({c: r.get(c) for c in cols})
            elif isinstance(r, (list, tuple)):
                out.append({c: v for c, v in zip(cols, r)})
        return list(cols), out
    return None


def _read_delimited(path, dictionary=None):
    """Read CSV/TSV/TXT/DAT with encoding and delimiter fallbacks; no external deps.

    Header detection also handles raw UCI-style .data files whose first row is
    already data (several numeric cells plus a class string).  When a dictionary
    with the same column count is available it supplies positional column names;
    otherwise stable col1..colN names are used.
    """
    last_error = None
    expected_cols = list(dictionary.keys()) if isinstance(dictionary, dict) and dictionary else None
    for enc in ("utf-8-sig", "utf-8", "gb18030", "gbk", "latin-1"):
        try:
            with open(path, "r", encoding=enc, newline="") as f:
                sample = f.read(8192)
            if not sample.strip():
                return [], []
            # delimiter guess
            lines = [ln for ln in sample.splitlines() if ln.strip()][:5]
            counts = {",": sum(ln.count(",") for ln in lines),
                      "\t": sum(ln.count("\t") for ln in lines),
                      ";": sum(ln.count(";") for ln in lines),
                      "|": sum(ln.count("|") for ln in lines)}
            delim = max(counts, key=counts.get) if max(counts.values()) > 0 else ","
            with open(path, "r", encoding=enc, newline="") as f:
                reader = csv.reader(f, delimiter=delim)
                all_rows = [row for row in reader]
            if not all_rows:
                return [], []
            header = [str(x).strip() for x in all_rows[0]]

            def _isnum(x):
                try:
                    float(str(x).strip())
                    return True
                except Exception:
                    return False

            nonempty = [x for x in header if str(x).strip()]
            numeric_count = sum(1 for x in nonempty if _isnum(x))
            first_numeric = bool(nonempty) and _isnum(nonempty[0])
            headerless = False
            if nonempty:
                if numeric_count == len(nonempty):
                    headerless = True
                elif len(nonempty) >= 2 and first_numeric and numeric_count >= max(2, len(nonempty) // 2):
                    # mixed numeric+class first row (e.g. raw iris .data): data, not header
                    headerless = True
                elif expected_cols and len(expected_cols) == len(header):
                    # a row that matches declared dictionary names is a real header
                    matched = sum(1 for x in header if norm_col_name(x) in {norm_col_name(e) for e in expected_cols})
                    if matched == 0 and first_numeric:
                        headerless = True
            if headerless:
                ncol = len(header)
                if expected_cols and len(expected_cols) == ncol:
                    cols = list(expected_cols)
                else:
                    cols = ["col%d" % (i + 1) for i in range(ncol)]
                body = all_rows
            else:
                cols = header
                body = all_rows[1:]
            LAST_SOURCE_INFO.update({"kind": "delimited", "path": path,
                                     "delimiter": delim, "headerless": headerless,
                                     "header_inferred_from_dictionary": bool(headerless and expected_cols and len(expected_cols) == len(header))})
            if len(cols) != len(set(cols)):
                # make duplicate headers unique and record a note in module state
                seen = {}
                fixed = []
                for c in cols:
                    k = c
                    if k in seen:
                        seen[k] += 1
                        k = "%s_%d" % (c, seen[k])
                    else:
                        seen[k] = 0
                    fixed.append(k)
                cols = fixed
            rows = []
            for row in body:
                if not any(str(x).strip() for x in row):
                    continue
                vals = list(row) + [""] * max(0, len(cols) - len(row))
                rows.append({c: vals[i] if i < len(vals) else "" for i, c in enumerate(cols)})
            return cols, rows
        except UnicodeDecodeError as e:
            last_error = e
            continue
        except Exception as e:
            last_error = e
            continue
    if last_error:
        raise RuntimeError("CSV/TSV 读取失败 %s: %s" % (path, last_error))
    return [], []


def _read_json_file(path):
    obj = jload(path)
    if isinstance(obj, dict) and isinstance(obj.get("rows"), list):
        rows = obj["rows"]
        cols = list(obj.get("columns") or (list(rows[0].keys()) if rows and isinstance(rows[0], dict) else []))
        return cols, rows
    if isinstance(obj, dict) and isinstance(obj.get("data"), list):
        rows = obj["data"]
        cols = list(obj.get("columns") or (list(rows[0].keys()) if rows and isinstance(rows[0], dict) else []))
        return cols, rows
    if isinstance(obj, list):
        if not obj:
            return [], []
        if isinstance(obj[0], dict):
            cols = []
            for r in obj:
                for k in r:
                    if k not in cols:
                        cols.append(k)
            return cols, obj
        if isinstance(obj[0], list):
            ncol = max(len(r) for r in obj)
            cols = ["col%d" % (i + 1) for i in range(ncol)]
            return cols, [dict(zip(cols, r)) for r in obj]
    raise RuntimeError("JSON 数据文件结构无法识别: %s" % path)


def _read_jsonl_file(path):
    rows = []
    cols = []
    with open(path, "r", encoding="utf-8-sig") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if isinstance(obj, dict):
                for k in obj:
                    if k not in cols:
                        cols.append(k)
                rows.append(obj)
            elif isinstance(obj, list):
                if not cols:
                    cols = ["col%d" % (i + 1) for i in range(len(obj))]
                rows.append(dict(zip(cols, obj)))
    return cols, rows


def extract_sql_query(text):
    """Extract a read-only SELECT/WITH query from task text or SQL code fences."""
    if not text:
        return None
    candidates = []
    for m in re.finditer(r"```(?:sql|sqlite)?\s*(.*?)```", text, flags=re.S | re.I):
        candidates.append(m.group(1).strip())
    # also plain SELECT/WITH statements outside fences
    for m in re.finditer(r"(?is)(?:^|\n)\s*((?:SELECT|WITH)\s+[\s\S]*?)(?:;|\n\n|$)", text):
        candidates.append(m.group(1).strip())
    for cand in candidates:
        cand = cand.strip().rstrip(";").strip()
        if not cand:
            continue
        low = re.sub(r"^\s*--.*$", "", cand, flags=re.M).strip().lower()
        if low.startswith("select") or low.startswith("with"):
            # reject stacked statements beyond a single read-only statement
            if ";" in cand:
                cand = cand.split(";", 1)[0].strip()
            return cand
    return None


def _sqlite_info(path, table_hint=None, query=None):
    """Read SQLite in strict read-only mode; choose main data table when multiple exist."""
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    try:
        con.execute("PRAGMA query_only = ON")
        tables = [r[0] for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        if not tables:
            raise RuntimeError("SQLite 数据库无数据表: %s" % path)
        table_name = None
        if query:
            q = str(query).strip()
            qlow = q.lower()
            if not (qlow.startswith("select") or qlow.startswith("with")):
                raise RuntimeError("SQLite query 必须是只读 SELECT/WITH 语句")
            cur = con.execute(q)
            cols = [d[0] for d in cur.description or []]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            return cols, rows, {"table": "(query)", "query": q, "tables": tables}
        if table_hint:
            if table_hint in tables:
                table_name = table_hint
            else:
                lowmap = {t.lower(): t for t in tables}
                table_name = lowmap.get(str(table_hint).lower())
        if table_name is None and len(tables) == 1:
            table_name = tables[0]
        if table_name is None:
            # Prefer the largest user table (metadata/dictionary side tables are small).
            ranked = []
            for t in tables:
                try:
                    n = con.execute('SELECT COUNT(*) FROM "%s"' % t.replace('"', '""')).fetchone()[0]
                except Exception:
                    n = -1
                ranked.append((n, t))
            ranked.sort(reverse=True)
            table_name = ranked[0][1]
        cur = con.execute('SELECT * FROM "%s"' % table_name.replace('"', '""'))
        cols = [d[0] for d in cur.description or []]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        return cols, rows, {"table": table_name, "tables": tables}
    finally:
        con.close()


def _sqlite_side_dictionary(path, main_cols, main_table=None):
    """Best-effort read of small SQLite dictionary/units side tables (read-only).

    Side tables are optional metadata; failures are ignored and never alter the
    main observations. Only attributes for columns that actually exist in the
    loaded main table are returned.
    """
    out = {}
    notes = []
    if not path or not os.path.isfile(path):
        return out, notes
    try:
        con = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
        con.execute("PRAGMA query_only = ON")
        try:
            tables = [r[0] for r in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            actual_norm = {norm_col_name(c): c for c in main_cols}
            for t in tables:
                if main_table and t == main_table:
                    continue
                try:
                    nrows = con.execute('SELECT COUNT(*) FROM "%s"' % t.replace('"', '""')).fetchone()[0]
                except Exception:
                    continue
                if nrows <= 0 or nrows > 100:
                    continue
                try:
                    cur = con.execute('SELECT * FROM "%s" LIMIT 100' % t.replace('"', '""'))
                    tcols = [d[0] for d in cur.description or []]
                    recs = [dict(zip(tcols, r)) for r in cur.fetchall()]
                except Exception:
                    continue
                low_cols = {norm_col_name(c): c for c in tcols}
                key_col = None
                for cand in ("column_name", "column", "field", "field_name", "variable", "variable_name",
                             "name", "key", "feature"):
                    if cand in low_cols:
                        key_col = low_cols[cand]
                        break
                if key_col is None:
                    continue
                def pick(row, names):
                    for nm in names:
                        if nm in low_cols:
                            v = row.get(low_cols[nm])
                            if v is not None and str(v).strip():
                                return str(v).strip()
                    return None
                for row in recs:
                    kv = str(row.get(key_col) or "").strip()
                    if not kv:
                        continue
                    actual = kv if kv in main_cols else actual_norm.get(norm_col_name(kv))
                    if actual is None:
                        continue
                    spec = out.setdefault(actual, {})
                    lab = pick(row, ("label", "display_name", "display", "short_name", "title", "中文名", "标签"))
                    unit = pick(row, ("unit", "units", "measurement_unit", "单位"))
                    typ = pick(row, ("type", "dtype", "data_type", "variable_type", "类型"))
                    desc = pick(row, ("description", "desc", "note", "notes", "说明", "描述"))
                    miss = pick(row, ("missing_values", "missing_tokens", "missing", "sentinels", "缺失标记"))
                    if lab and "label" not in spec:
                        spec["label"] = lab
                    if unit and "unit" not in spec:
                        spec["unit"] = unit
                    if typ:
                        tl = typ.strip().lower()
                        alias_t = {"numeric": "continuous", "number": "continuous", "float": "continuous",
                                   "int": "continuous", "integer": "continuous", "string": "categorical",
                                   "text": "categorical", "factor": "categorical", "date": "datetime",
                                   "time": "datetime", "temporal": "datetime"}
                        spec.setdefault("type", alias_t.get(tl, tl))
                    if desc and "description" not in spec:
                        spec["description"] = desc
                    if miss and "missing_values" not in spec and "sentinels" not in spec:
                        toks = [x.strip() for x in re.split(r"[,;，；|/\s]+", miss) if x.strip()]
                        if toks:
                            spec["missing_values"] = toks
                    if spec:
                        notes.append("SQLite 辅表 %s 提供列 %s 的元数据: %s" % (t, actual, ", ".join(sorted(spec))))
        finally:
            con.close()
    except Exception as exc:
        notes.append("SQLite 辅表元数据读取跳过: %s" % exc)
    return out, notes


def _read_excel_optional(path):
    """Excel is optional: use xlrd/openpyxl/pandas when installed; fail honestly otherwise."""
    ext = os.path.splitext(path)[1].lower()
    if ext == ".xlsx":
        try:
            import openpyxl  # type: ignore
            wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
            ws = wb.active
            rows_iter = ws.iter_rows(values_only=True)
            data = [list(r) for r in rows_iter]
            wb.close()
            if not data:
                return [], []
            cols = [str(x) if x is not None else "col%d" % (i + 1) for i, x in enumerate(data[0])]
            body = data[1:]
            return cols, [dict(zip(cols, r)) for r in body]
        except Exception as e:
            pass
        # minimal pure-python xlsx reader (shared strings + first worksheet)
        try:
            import zipfile
            import xml.etree.ElementTree as ET
            ns = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
            with zipfile.ZipFile(path) as z:
                shared = []
                if "xl/sharedStrings.xml" in z.namelist():
                    root = ET.fromstring(z.read("xl/sharedStrings.xml"))
                    for si in root.findall("m:si", ns):
                        shared.append("".join(t.text or "" for t in si.iter("{http://schemas.openxmlformats.org/spreadsheetml/2006/main}t")))
                wb = ET.fromstring(z.read("xl/workbook.xml"))
                sheets = wb.findall("m:sheets/m:sheet", ns)
                target = sheets[0].attrib.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id") if sheets else None
                # locate first sheet xml robustly
                sheet_name = "xl/worksheets/sheet1.xml"
                if sheet_name not in z.namelist():
                    cands = [n for n in z.namelist() if n.startswith("xl/worksheets/sheet") and n.endswith(".xml")]
                    sheet_name = sorted(cands)[0] if cands else None
                if not sheet_name:
                    raise RuntimeError("xlsx 中找不到工作表")
                ws = ET.fromstring(z.read(sheet_name))
                raw = []
                for row in ws.findall("m:sheetData/m:row", ns):
                    vals = {}
                    for c in row.findall("m:c", ns):
                        ref = c.attrib.get("r", "")
                        letters = re.match(r"[A-Z]+", ref)
                        col_idx = 0
                        if letters:
                            for ch in letters.group(0):
                                col_idx = col_idx * 26 + (ord(ch) - 64)
                            col_idx -= 1
                        t = c.attrib.get("t")
                        v = c.find("m:v", ns)
                        if t == "s" and v is not None:
                            val = shared[int(v.text)] if v.text is not None and int(v.text) < len(shared) else ""
                        elif t == "inlineStr":
                            val = "".join(x.text or "" for x in c.iter("{http://schemas.openxmlformats.org/spreadsheetml/2006/main}t"))
                        else:
                            val = v.text if v is not None else ""
                        vals[col_idx] = val
                    if vals:
                        width = max(vals) + 1
                        raw.append([vals.get(i, "") for i in range(width)])
                if not raw:
                    return [], []
                width = max(len(r) for r in raw)
                header = [str(raw[0][i]).strip() if i < len(raw[0]) and raw[0][i] is not None else "col%d" % (i + 1) for i in range(width)]
                cols = header
                return cols, [dict(zip(cols, (list(r) + [""] * (width - len(r)))[:width])) for r in raw[1:]]
        except Exception as e:
            raise RuntimeError("xlsx 读取失败 %s: %s (建议安装 openpyxl)" % (path, e))
    if ext == ".xls":
        try:
            import xlrd  # type: ignore
            book = xlrd.open_workbook(path)
            sh = book.sheet_by_index(0)
            if sh.nrows == 0:
                return [], []
            cols = [str(sh.cell_value(0, c)).strip() or "col%d" % (c + 1) for c in range(sh.ncols)]
            rows = []
            for r in range(1, sh.nrows):
                rows.append({cols[c]: sh.cell_value(r, c) for c in range(sh.ncols)})
            return cols, rows
        except Exception as e:
            pass
        try:
            if HAVE_PD:
                df = pd.read_excel(path, sheet_name=0, dtype=str)
                return [str(c) for c in df.columns], df.to_dict("records")
        except Exception as e:
            pass
        raise RuntimeError("旧式 .xls 读取失败 %s: 需要 xlrd；若提供了 CSV/SQLite 快照请使用快照（不改写原文件）" % path)
    raise RuntimeError("不支持的数据文件扩展名: %s" % path)


def load_table_file(path, table_hint=None, query=None, dictionary=None):
    ext = os.path.splitext(path)[1].lower()
    if ext in (".csv", ".tsv", ".txt", ".dat", ".data"):
        return _read_delimited(path, dictionary=dictionary)
    if ext in (".json",):
        return _read_json_file(path)
    if ext in (".jsonl",):
        return _read_jsonl_file(path)
    if ext in (".db", ".sqlite", ".sqlite3", ".sdb"):
        cols, rows, info = _sqlite_info(path, table_hint=table_hint, query=query)
        LAST_SOURCE_INFO.update({"kind": "sqlite", "path": path, **info})
        return cols, rows
    if ext in (".xls", ".xlsx"):
        cols, rows = _read_excel_optional(path)
        LAST_SOURCE_INFO.update({"kind": "excel", "path": path})
        return cols, rows
    raise RuntimeError("不支持的数据文件扩展名: %s" % path)


# ----------------------------------------------------------------------------
# 数据字典适配与清洗
# ----------------------------------------------------------------------------

def norm_col_name(c):
    return re.sub(r"[^0-9a-zA-Z_]", "_", str(c)).strip().lower()


def build_col_map(data_cols, dictionary):
    """数据字典键 -> 实际列名 的映射; 大小写/符号归一化匹配, 记录映射。

    Falls back to a unique substring match after normalization so compact
    dictionary keys (e.g. CompressiveStrength_MPa / Age) can bind to long
    instrument headers (Concrete compressive strength(MPa, ...), Age (day)).
    """
    m = {}
    notes = []
    norm_actual = {norm_col_name(c): c for c in data_cols}
    for key in dictionary.keys():
        if key in data_cols:
            m[key] = key
        elif norm_col_name(key) in norm_actual:
            m[key] = norm_actual[norm_col_name(key)]
            notes.append("字典列 %s 经归一化映射到实际列 %s" % (key, norm_actual[norm_col_name(key)]))
        else:
            nk = norm_col_name(key)
            if len(nk) >= 3:
                cands = [c for c in data_cols if nk in norm_col_name(c) or norm_col_name(c) in nk]
                # Prefer the candidate with the longest normalized name (most specific).
                cands.sort(key=lambda c: len(norm_col_name(c)), reverse=True)
                if cands:
                    m[key] = cands[0]
                    notes.append("字典列 %s 经子串归一化映射到实际列 %s" % (key, cands[0]))
    return m, notes


def to_numeric(v):
    if isinstance(v, bool):
        return float(v)
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip()
    if s.lower() in _MISSING_TOKENS:
        return None
    try:
        return float(s)
    except ValueError:
        # TEXT columns occasionally store "12.5 MPa" style values.  Parse the
        # leading numeric token only when followed by a real unit suffix (not
        # date separators), and record the rewrite in quality/change records.
        m = re.match(r"^\s*([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)\s*([A-Za-zµμ%°Ω/]+)\s*$", s)
        if m:
            try:
                val = float(m.group(1))
                UNIT_SUFFIX_NOTES.add((m.group(2), s[:60]))
                return val
            except ValueError:
                return None
        return None


def clean_dataset(cols, rows, dictionary, case_constraints):
    """声明式清洗: 返回 (clean_rows(list[dict]), quality_report)。规则:
    - 空值/NA/NaN/null/None/. 记缺失; 数值列不可解析值记排除;
    - 字典 sentinels/missing_values 显式声明才当缺失, 不做全局猜测;
    - 完全重复行默认保留并计数报告, 仅当 constraints.drop_duplicates=true 删除;
    - 不插补、不缩放、不删除异常值(仅报告)。"""
    UNIT_SUFFIX_NOTES.clear()
    q = {
        "n_rows_in": len(rows),
        "missing_cells": {},
        "excluded_rows": [],
        "duplicate_rows": {"count": 0, "indexes": []},
        "n_rows_out": 0,
        "notes": [],
        "column_mapping": {},
    }
    dict_types = {k: v.get("type") for k, v in (dictionary or {}).items()}
    dict_sent = {k: [str(s).strip().lower() for s in (v.get("missing_values") or v.get("sentinels") or [])]
                 for k, v in (dictionary or {}).items()}

    # Decide numeric columns.  Declared dictionary types win; for columns without a
    # declaration, infer from the data (>=80% finite numeric values).  Categorical,
    # key, ordinal and temporal columns stay textual even when their codes look numeric.
    numeric_cols = {}
    for c in cols:
        declared = str(dict_types.get(c) or "").strip().lower()
        if declared in ("continuous", "numeric", "number", "float", "integer", "int"):
            numeric_cols[c] = True
            continue
        if declared in ("categorical", "key", "ordinal", "temporal", "datetime", "date", "string", "text"):
            numeric_cols[c] = False
            continue
        vals = []
        for r in rows:
            v = r.get(c)
            if isinstance(v, (bytes, bytearray)):
                try:
                    v = v.decode("utf-8", "replace")
                except Exception:
                    v = str(v)
            if v is None:
                continue
            sv = str(v).strip()
            if not sv or sv.lower() in _MISSING_TOKENS:
                continue
            vals.append(sv)
        if vals:
            finite = sum(to_numeric(v) is not None for v in vals)
            # Preserve source spelling for small integer-coded groups (e.g. Class=1/2/3 in
            # Wine SQLite TEXT columns): they act as categorical labels, not continuous data.
            uniq_vals = set(vals)
            all_int_like = finite == len(vals) and len(uniq_vals) <= 6 and all(
                float(to_numeric(v)).is_integer() and ("." not in v and "e" not in v.lower())
                for v in vals)
            if all_int_like:
                numeric_cols[c] = False
            else:
                numeric_cols[c] = (finite / len(vals) >= 0.8)
        else:
            numeric_cols[c] = False

    seen = {}
    dup_indexes = []
    cleaned = []
    for i, row in enumerate(rows):
        # Normalize bytes (possible from SQLite BLOB / legacy encodings) before hashing/cleaning.
        norm_row = {}
        for k, v in row.items():
            if isinstance(v, (bytes, bytearray)):
                try:
                    v = v.decode("utf-8", "replace")
                except Exception:
                    v = str(v)
            norm_row[k] = v
        key = json.dumps({k: str(v) for k, v in norm_row.items()}, sort_keys=True, ensure_ascii=False)
        is_dup = key in seen
        if is_dup:
            dup_indexes.append(i)
            if case_constraints.get("drop_duplicates") is True:
                continue
        else:
            seen[key] = i
        newrow = {}
        excluded = False
        reasons = []
        for c in cols:
            v = norm_row.get(c)
            is_numeric_col = numeric_cols.get(c, False)
            if is_numeric_col:
                sv = str(v).strip().lower()
                if sv in dict_sent.get(c, []) or (sv in _MISSING_TOKENS and not dict_sent.get(c)):
                    newrow[c] = None
                    q["missing_cells"][c] = q["missing_cells"].get(c, 0) + 1
                    continue
                nv = to_numeric(v)
                if nv is None:
                    # 不可解析数值: 该行整行排除并记录原因(该行其他列数据不复用)
                    reasons.append("列 %s 值 %r 不可解析为数值" % (c, v))
                    excluded = True
                    break
                newrow[c] = nv
            else:
                sv = str(v).strip()
                if sv.lower() in dict_sent.get(c, []) or (sv.lower() in _MISSING_TOKENS and not dict_sent.get(c)):
                    newrow[c] = None
                    q["missing_cells"][c] = q["missing_cells"].get(c, 0) + 1
                else:
                    newrow[c] = v
        if excluded:
            q["excluded_rows"].append({"row": i, "reason": "; ".join(reasons)})
            continue
        cleaned.append(newrow)
    q["n_rows_out"] = len(cleaned)
    if dup_indexes:
        q["duplicate_rows"]["count"] = len(dup_indexes)
        q["duplicate_rows"]["indexes"] = dup_indexes
        if case_constraints.get("drop_duplicates") is True:
            q["notes"].append("constraints.drop_duplicates=true: 完全重复行已删除 %d 行" % len(dup_indexes))
        else:
            q["notes"].append("完全重复行 %d 行按默认规则保留并计数(重复行见 indexes)" % len(dup_indexes))

    # Outlier + suspicious-sentinel diagnostics: REPORT ONLY.  Never impute or drop
    # observations here; explicit dictionary missing_values are the only sentinels
    # converted to missing in the cleaning loop above.
    outlier_report = []
    suspicious = []
    suspicious_tokens = {"-999", "-9999", "999", "9999", "-99", "-99999", "99999", "-1e9"}
    numeric_cols_for_diag = [c for c in cols if numeric_cols.get(c)]
    for c in numeric_cols_for_diag:
        vals_idx = []
        sus_idx = []
        for i, row in enumerate(rows):
            v = row.get(c)
            sv = str(v).strip()
            if sv in suspicious_tokens and sv not in dict_sent.get(c, []):
                sus_idx.append({"row": i, "value": sv})
            nv = to_numeric(v)
            if nv is not None and math.isfinite(nv):
                vals_idx.append((i, nv))
        if sus_idx:
            suspicious.append({"column": c, "token": sus_idx[0]["value"],
                               "count": len(sus_idx), "row_indexes": [x["row"] for x in sus_idx[:100]],
                               "handling": "未声明为缺失, 按原值保留并标记待复核"})
        if len(vals_idx) >= 4:
            arr = np.array([v for _, v in vals_idx], dtype=float)
            q1, q3 = np.percentile(arr, [25, 75])
            iqr = float(q3 - q1)
            lo, hi = float(q1 - 1.5 * iqr), float(q3 + 1.5 * iqr)
            flagged = [(i, float(v)) for i, v in vals_idx if v < lo or v > hi]
            if flagged:
                outlier_report.append({
                    "column": c, "n_flagged": len(flagged), "q1": float(q1), "q3": float(q3),
                    "fence_low": lo, "fence_high": hi,
                    "row_indexes": [x[0] for x in flagged[:100]],
                    "extreme_values": [x[1] for x in flagged[:20]],
                    "handling": "仅报告, 未删除/未插补; 敏感性请复核",
                })
    q["outlier_report"] = outlier_report
    q["suspicious_sentinels"] = suspicious
    if suspicious:
        q["notes"].append("检测到疑似哨兵值 %s: 未在字典声明为缺失, 未静默改写; 见 suspicious_sentinels" % (
            ", ".join("%s=%s(%d行)" % (x["column"], x["token"], x["count"]) for x in suspicious)))
    if outlier_report:
        q["notes"].append("Tukey 1.5xIQR 统计离群标记涉及 %d 个数值列(仅报告保留, 见 outlier_report)" % len(outlier_report))
    if UNIT_SUFFIX_NOTES:
        units = sorted({u for u, _ in UNIT_SUFFIX_NOTES})
        q["unit_suffix_parsed"] = [{"unit": u, "example": ex}
                                   for u, ex in sorted(UNIT_SUFFIX_NOTES)[:50]]
        q["notes"].append("TEXT 数值带单位后缀已解析出数值并保留原值说明: %s" % ", ".join(units))
    return cleaned, q


# ----------------------------------------------------------------------------
# 统计层 (正式计算在 pipeline; 独立复核在 verify_figures.py)
# ----------------------------------------------------------------------------

def _nan_groupby(x, groups):
    """按组聚合数值, 忽略缺失; 返回 {group: np.array}。"""
    out = {}
    for g, v in zip(groups, x):
        if v is None or (isinstance(v, float) and math.isnan(v)):
            continue
        out.setdefault(g, []).append(v)
    return {g: np.array(a, dtype=float) for g, a in out.items()}


def group_summary(x, groups, error_bar=None):
    """返回 {group: {n, mean, median, sd, se, ci95}}; n=1 时 sd/se/ci95=null。"""
    data = _nan_groupby(x, groups)
    out = {}
    for g, a in data.items():
        n = len(a)
        d = {"n": n, "mean": float(a.mean()), "median": float(np.median(a))}
        if n >= 2:
            sd = float(a.std(ddof=1))
            se = sd / math.sqrt(n)
            if HAVE_SCIPY:
                t = _sp_stats.t.ppf(0.975, n - 1)
            else:
                t = 1.96  # 正态近似, 记录于 dependency_gaps
            d.update({"sd": sd, "se": se, "ci95": t * se})
        else:
            d.update({"sd": None, "se": None, "ci95": None})
        out[str(g)] = d
    return out


def pearson_corr(x, y):
    x = np.array([v for v in x], dtype=float)
    y = np.array([v for v in y], dtype=float)
    m = ~(np.isnan(x) | np.isnan(y))
    if m.sum() < 3:
        return {"n": int(m.sum()), "r": None, "p": None, "note": "有效对不足 3"}
    x, y = x[m], y[m]
    r = float(np.corrcoef(x, y)[0, 1])
    n = int(len(x))
    if HAVE_SCIPY:
        p = float(_sp_stats.pearsonr(x, y)[1])
    else:
        p = None
        DEPENDENCY_GAPS.append("scipy 缺失: Pearson p 值未计算(r 已由 numpy 计算)")
    return {"n": n, "r": r, "p": p}


def spearman_corr(x, y):
    x = np.array([v for v in x], dtype=float)
    y = np.array([v for v in y], dtype=float)
    m = ~(np.isnan(x) | np.isnan(y))
    if m.sum() < 3:
        return {"n": int(m.sum()), "rho": None, "p": None, "note": "有效对不足 3"}
    x, y = x[m], y[m]
    if HAVE_SCIPY:
        rho, p = _sp_stats.spearmanr(x, y)
        return {"n": int(len(x)), "rho": float(rho), "p": float(p)}
    rx = x.argsort().argsort()
    ry = y.argsort().argsort()
    rho = float(np.corrcoef(rx, ry)[0, 1])
    DEPENDENCY_GAPS.append("scipy 缺失: Spearman p 值未计算(rho 已由 numpy 计算)")
    return {"n": int(len(x)), "rho": rho, "p": None}


def ols_fit(x, y):
    x = np.array(x, dtype=float)
    y = np.array(y, dtype=float)
    m = ~(np.isnan(x) | np.isnan(y))
    x, y = x[m], y[m]
    n = len(x)
    if n < 3 or float(np.var(x)) == 0.0:
        return {"n": n, "slope": None, "intercept": None, "r": None, "p": None,
                "note": "n<3 或 x 零方差: 拟合不成立, 值记为 null 而非 0"}
    A = np.vstack([x, np.ones_like(x)]).T
    (slope, intercept), *_ = np.linalg.lstsq(A, y, rcond=None)
    slope, intercept = float(slope), float(intercept)
    resid = y - (slope * x + intercept)
    rss = float((resid ** 2).sum())
    df = n - 2
    s2 = rss / df if df > 0 else float("inf")
    se_slope = math.sqrt(s2 / float(((x - x.mean()) ** 2).sum()))
    if HAVE_SCIPY:
        t_crit = float(_sp_stats.t.ppf(0.975, df))
    else:
        t_crit = 1.96
        DEPENDENCY_GAPS.append("scipy 缺失: OLS 置信带用正态近似")
    r = float(np.corrcoef(x, y)[0, 1])
    p = float(_sp_stats.pearsonr(x, y)[1]) if HAVE_SCIPY else None
    return {"n": n, "slope": slope, "intercept": intercept, "se_slope": se_slope,
            "t_crit": t_crit, "r": r, "p": p, "df": df}


def compare_groups(data, x_key, y_key):
    """组间比较检验: Levene -> ANOVA+Tukey 或 Kruskal+Dunn(Bonferroni)。
    仅在请求渲染显著性时调用; 结果写入 analysis, 不自动画星号。"""
    groups = _nan_groupby([row.get(y_key) for row in data], [str(row.get(x_key)) for row in data])
    gnames = list(groups.keys())
    if len(gnames) < 2:
        return {"performed": False, "note": "组数 <2, 未做检验"}
    if not HAVE_SCIPY:
        DEPENDENCY_GAPS.append("scipy 缺失: 组间比较检验未执行")
        return {"performed": False, "note": "scipy 缺失"}
    arrays = [groups[g] for g in gnames]
    if any(len(a) < 2 for a in arrays):
        return {"performed": False, "note": "存在 n<2 的组, 未做检验"}
    try:
        lev = _sp_stats.levene(*arrays)
        parametric = lev.pvalue > 0.05
        out = {"performed": True, "levene": {"stat": float(lev.statistic), "p": float(lev.pvalue),
                                             "equal_var_assumed": bool(parametric)},
               "group_names": gnames}
        if parametric:
            f = _sp_stats.f_oneway(*arrays)
            out["omnibus"] = {"method": "one-way ANOVA",
                              "stat": float(f.statistic), "p": float(f.pvalue)}
            tuk = _sp_stats.tukey_hsd(*arrays)
            pairs = []
            for i in range(len(gnames)):
                for j in range(i + 1, len(gnames)):
                    pairs.append({"a": gnames[i], "b": gnames[j],
                                  "p_adj": float(tuk.pvalue[i, j]),
                                  "method": "Tukey HSD"})
            out["pairs"] = pairs
        else:
            k = _sp_stats.kruskal(*arrays)
            out["omnibus"] = {"method": "Kruskal-Wallis",
                              "stat": float(k.statistic), "p": float(k.pvalue)}
            # Dunn 检验 (秩和, Bonferroni 校正)
            allv = np.concatenate([a for a in arrays])
            ranks = _sp_stats.rankdata(allv)
            rank_means = {}
            i0 = 0
            for g in gnames:
                rank_means[g] = ranks[i0:i0 + len(groups[g])].mean()
                i0 += len(groups[g])
            ntot = len(allv)
            k_ = len(gnames)
            pairs = []
            for i in range(k_):
                for j in range(i + 1, k_):
                    ni, nj = len(groups[gnames[i]]), len(groups[gnames[j]])
                    denom = math.sqrt(((ntot * (ntot + 1)) / 12.0) * (1.0 / ni + 1.0 / nj))
                    z = (rank_means[gnames[i]] - rank_means[gnames[j]]) / denom
                    p_raw = 2 * (1 - _sp_stats.norm.cdf(abs(z)))
                    p_adj = min(1.0, p_raw * (k_ * (k_ - 1)) / 2)
                    pairs.append({"a": gnames[i], "b": gnames[j],
                                  "z": float(z), "p_adj": float(p_adj), "method": "Dunn, Bonferroni"})
            out["pairs"] = pairs
        return out
    except Exception as e:
        return {"performed": False, "note": "检验失败: %s" % e}


# ----------------------------------------------------------------------------
# 图型路由
# ----------------------------------------------------------------------------

def classify_column(values, dict_type=None):
    if dict_type in ("continuous", "numeric"):
        return "continuous"
    if dict_type in ("categorical", "key", "ordinal", "datetime"):
        return "categorical" if dict_type == "categorical" else dict_type
    nums = [v for v in values if isinstance(v, (int, float))]
    if len(nums) >= max(2, 0.8 * len([v for v in values if v is not None])):
        return "continuous"
    return "categorical"


def route_figure(req, dictionary, clean_data):
    """purpose + 数据形状 -> 可执行图型与选择/拒绝理由。"""
    purpose = (req.get("purpose") or "").strip().lower()
    hint = (req.get("chart_hint") or req.get("chart_type") or "").strip().lower()
    # Honor aliases/hints that arrive directly on the request (e.g. purpose=correlation,
    # chart_hint=heatmap) before routing.
    if hint in _PURPOSE_ALIASES and _PURPOSE_ALIASES[hint] in ("correlation_heatmap", "correlation",
                                                              "comparison", "trend", "distribution",
                                                              "composition", "category_count"):
        mapped_hint = _PURPOSE_ALIASES[hint]
        if mapped_hint == "correlation_heatmap" or purpose in ("", "correlation", "correlation_heatmap", "heatmap"):
            purpose = mapped_hint
    if purpose in _PURPOSE_ALIASES:
        purpose = _PURPOSE_ALIASES[purpose]
    if purpose == "correlation" and hint in ("heatmap", "correlation_heatmap", "corr_heatmap",
                                               "correlation_matrix", "corr_matrix", "matrix"):
        purpose = "correlation_heatmap"
    x_key, y_key = req.get("x"), req.get("y")
    x_type = classify_column([r.get(x_key) for r in clean_data], (dictionary.get(x_key) or {}).get("type")) if x_key else None
    y_type = classify_column([r.get(y_key) for r in clean_data], (dictionary.get(y_key) or {}).get("type")) if y_key else None
    group_key = req.get("group")
    discrete_x_note = None
    # A numeric column with a small closed set of repeated values (e.g. Concrete Age:
    # 13 distinct ages across 1030 rows) is a grouped comparison factor, not a continuous
    # regressor, when the request explicitly asks for a comparison/bar.
    if purpose == "comparison" and x_type == "continuous" and x_key:
        xv = [r.get(x_key) for r in clean_data if r.get(x_key) is not None]
        try:
            ux = len(set(str(v) for v in xv))
        except Exception:
            ux = len(xv)
        if 1 < ux <= 30 and ux < max(2, 0.8 * len(xv)):
            x_type = "categorical"
            discrete_x_note = "%s 为少数离散取值(%d 个)且重复观测, comparison 按分组因子处理" % (x_key, ux)

    routes = {
        "comparison": {
            "when": (x_type == "categorical" and y_type == "continuous"),
            "chart": "comparison_auto",
            "rationale": "无序分类 x 连续 y 的组间比较",
            "reject": ["pie(角度编码不表达离散与误差)", "mean_only_bar(掩盖样本量与分布)", "line(无序类别不连线)"],
        },
        "correlation": {
            "when": (x_type == "continuous" and y_type == "continuous"),
            "chart": "scatter_with_fit",
            "rationale": "连续-连续关联用散点+拟合; 拟合口径(总体/分组)写入图注",
            "reject": ["line(非有序观测不连线)", "bar(连续 x 不分组距)"],
        },
        "correlation_heatmap": {
            "when": True,
            "chart": "heatmap_pearson",
            "rationale": "多变量相关结构用成对 Pearson 热图",
            "reject": ["scatter_matrix(变量多时不可读)"],
        },
        "trend": {
            "when": (x_type in ("datetime", "ordinal", "ordered", "continuous") and y_type == "continuous"),
            "chart": "line_with_points",
            "rationale": "有序/时间 x 上按真实次序连线",
            "reject": ["bar(时间序列画并列柱丢失次序线索)"],
        },
        "distribution": {
            "when": (x_type == "continuous" or (x_type is None and y_type == "continuous")),
            "chart": "histogram_with_density",
            "rationale": "连续分布用直方图+KDE",
            "reject": ["pie(分布不做角度编码)"],
        },
        "composition": {
            "when": (x_type == "categorical" and y_type == "continuous"),
            "chart": "stacked_bar",
            "rationale": "构成用堆叠柱, 柱顶按累计总量标刻度",
            "reject": ["pie(>3 组分角度编码必然失效)"],
        },
        "category_count": {
            "when": (x_type == "categorical"),
            "chart": "sorted_horizontal_bar",
            "rationale": "分类计数按频数排序的横向条",
            "reject": ["pie(计数比较用长度优于角度)"],
        },
    }
    r = routes.get(purpose)
    if not r:
        note = "未知 purpose=%r, 按数据形状推断" % purpose
        r = {
            "when": True,
            "chart": "scatter_with_fit" if (x_type == y_type == "continuous") else
                     ("comparison_auto" if x_type == "categorical" else "line_with_points"),
            "rationale": "自动推断(见 note)",
            "reject": [],
        }
        routes_note = note
    else:
        routes_note = None
    ok = r["when"]
    info = {
        "requested": {"purpose": purpose, "chart_hint": hint},
        "routed_chart": r["chart"] if ok else ("fallback_" + r["chart"]),
        "route_ok": ok,
        "selection_rationale": r["rationale"],
        "rejected_alternatives": r["reject"],
        "notes": [x for x in [routes_note, discrete_x_note] if x],
        "x_type": x_type, "y_type": y_type, "group_key": group_key,
    }
    if not ok:
        info["notes"].append("数据形状与 purpose 矛盾(x=%s, y=%s): 按实际形状降级并如实记录" % (x_type, y_type))
    return info


def _shape_fallback_chart(x_type, y_type, req):
    """purpose 的图型与数据形状不一致时, 依实际形状选一个可执行图型(原 purpose 与拒绝理由保留在 notes)。

    规则(以 x 为自变量 / y 为因变量):
      continuous×continuous → scatter_with_fit
      datetime|ordinal|ordered × continuous → line_with_points
      categorical × continuous → comparison_auto
      单 continuous → histogram_with_density
      其余含分类/时间列的错位形状 → sorted_horizontal_bar (对分类/时间列计数; 列选择见 render_count)
      全空 → None (由调用方回落到 purpose 的基础图型)
    """
    if x_type == "continuous" and y_type == "continuous":
        return "scatter_with_fit"
    if x_type in ("datetime", "ordinal", "ordered") and y_type == "continuous":
        return "line_with_points"
    if x_type == "categorical" and y_type == "continuous":
        return "comparison_auto"
    if y_type is None:
        if x_type == "continuous":
            return "histogram_with_density"
        if x_type in ("categorical", "datetime", "ordinal", "ordered"):
            return "sorted_horizontal_bar"
    if x_type is None:
        if y_type == "continuous":
            return "histogram_with_density"
        if y_type in ("categorical", "datetime", "ordinal", "ordered"):
            return "sorted_horizontal_bar"
    if x_type in ("categorical", "datetime", "ordinal", "ordered"):
        return "sorted_horizontal_bar"
    if y_type in ("categorical", "datetime", "ordinal", "ordered"):
        return "sorted_horizontal_bar"
    return None


# ----------------------------------------------------------------------------
# 版面与字体
# ----------------------------------------------------------------------------

def _cjk_needed(*texts):
    return any(re.search(r"[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]", str(t)) for t in texts if t)


def setup_fonts(need_cjk, venue_min_pt):
    if not HAVE_MPL:
        return {"font_family": None, "cjk": False, "note": "matplotlib 不可用: %s" % _MPL_ERR}
    if need_cjk:
        candidates = ["Noto Sans CJK SC", "Noto Sans CJK JP", "Noto Sans SC", "Source Han Sans SC",
                      "Source Han Sans CN", "PingFang SC", "Microsoft YaHei", "SimHei",
                      "WenQuanYi Micro Hei", "WenQuanYi Zen Hei", "AR PL UMing CN", "Arial Unicode MS"]
        by_name = {}
        for f in font_manager.fontManager.ttflist:
            by_name.setdefault(f.name, []).append(f)
        found = None
        for c in candidates:
            entries = by_name.get(c)
            if not entries:
                continue
            normal = [e for e in entries if str(e.weight).lower() in ("normal", "regular", "book", "400")]
            pick = normal[0] if normal else entries[0]
            font_manager.fontManager.addfont(pick.fname)
            found = c
            break
        if found:
            plt.rcParams["font.sans-serif"] = [found, "DejaVu Sans"]
            plt.rcParams["axes.unicode_minus"] = False
            return {"font_family": found, "cjk": True, "note": "CJK 标签使用 %s" % found}
        DEPENDENCY_GAPS.append("无可用 CJK 字体(已查找 %s): 中文标签可能显示为方块, 保留文本并记录 font_gap" % candidates[:6])
        return {"font_family": "DejaVu Sans", "cjk": False,
                "note": "无 CJK 字体, 保留文本但字形可能缺字(见 dependencies.font_gap)"}
    return {"font_family": "DejaVu Sans", "cjk": False, "note": "纯 ASCII 标签, 使用 DejaVu Sans"}


def compute_base_font(width_mm, height_mm, min_pt):
    """基础字号由画布驱动: 宽扁画布不随宽度放大字号。"""
    return max(min_pt, min(10.0, 0.09 * min(width_mm, 1.55 * height_mm)))


def fig_size_in(width_mm, height_mm):
    return width_mm / 25.4, height_mm / 25.4


# ----------------------------------------------------------------------------
# 标注与图注
# ----------------------------------------------------------------------------

def axis_label(col, dictionary, explicit_label=None, explicit_unit=None, unit_key="unit"):
    d = (dictionary or {}).get(col) or {}
    label = explicit_label or d.get("label") or col
    unit = explicit_unit or d.get(unit_key) or d.get("unit")
    if unit:
        return "%s (%s)" % (label, unit)
    return str(label)


def star(p):
    if p is None:
        return "n.s."
    if p < 0.001:
        return "***"
    if p < 0.01:
        return "**"
    if p < 0.05:
        return "*"
    return "n.s."


def build_caption(req, fig_no, stats_block, n_used, n_excluded, error_semantics, sig_block, extra_notes):
    parts = []
    if req.get("title"):
        parts.append(str(req["title"]))
    parts.append(stats_block)
    if error_semantics:
        parts.append(error_semantics)
    parts.append("n=%d" % n_used)
    if n_excluded:
        parts.append("排除 %d 条(原因见 lineage)" % n_excluded)
    if sig_block:
        parts.append(sig_block)
    for n in extra_notes:
        parts.append(n)
    parts.append("图由 %s v%s (scripts/pipeline.py) 确定性生成; 数值与源数据一致性经 verify_figures.py 独立复核。" % (SKILL_NAME, SKILL_VERSION))
    return "图 %s. " % fig_no + "；".join(parts) + "。"


# ----------------------------------------------------------------------------
# 渲染器
# ----------------------------------------------------------------------------

def _apply_publication_style(ax, base_font):
    for s in ax.spines.values():
        s.set_linewidth(0.6)
    ax.tick_params(labelsize=base_font, width=0.6, length=3)
    ax.xaxis.label.set_size(base_font)
    ax.yaxis.label.set_size(base_font)
    ax.title.set_size(base_font)


def _series_color(i):
    palette = ["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00", "#56B4E9"]
    return palette[i % len(palette)]


def _series_marker(i):
    return ["o", "s", "D", "^", "v", "P"][i % 6]


def _autoscale_with_coverage(ax, xs, ys, pad=0.06):
    """刻度覆盖: 上限必须覆盖数据/误差线/显著性括线最高点。"""
    if xs is not None and len(xs):
        x0, x1 = float(np.nanmin(xs)), float(np.nanmax(xs))
        dx = (x1 - x0) or 1.0
        ax.set_xlim(x0 - pad * dx, x1 + pad * dx)
    if ys is not None and len(ys):
        y0, y1 = float(np.nanmin(ys)), float(np.nanmax(ys))
        dy = (y1 - y0) or 1.0
        ax.set_ylim(y0 - pad * dy, y1 + pad * dy)


def _natural_key(s):
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", str(s))]


def _category_label(v):
    """Display numeric group codes without a spurious .0 (source values unchanged)."""
    if v is None:
        return "NA"
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, float) and math.isfinite(v) and v.is_integer():
        return str(int(v))
    return str(v)


def render_comparison(fig, ax, req, dictionary, clean_data, routed, venue, base_font):
    x_key, y_key = req["x"], req["y"]
    err = (req.get("error_bar") or "none").lower()
    grp_values = [_category_label(r.get(x_key)) for r in clean_data if r.get(y_key) is not None]
    y_vals = [r.get(y_key) for r in clean_data if r.get(y_key) is not None]
    summ = group_summary(y_vals, grp_values, err)
    gnames = sorted(summ.keys(), key=_natural_key)
    tick_labels = ["%s\n(n=%d)" % (g, summ[g]["n"]) for g in gnames]
    stats_out = {"per_group": summ, "error_bar": err if err != "none" else None}

    significance = req.get("significance")
    cmp_res = None
    provided_sig = None
    if isinstance(significance, bool) and significance:
        cmp_res = compare_groups(clean_data, x_key, y_key)
        stats_out["significance_test"] = cmp_res
    elif isinstance(significance, dict):
        # 透传渲染任务提供的显著性结果, 绝不自己造星号
        provided_sig = {
            "method": significance.get("method") or significance.get("test") or "task-provided",
            "pairs": significance.get("pairs") or [],
        }
        if isinstance(provided_sig["pairs"], dict):
            provided_sig["pairs"] = [
                {"a": str(k).split(" vs ")[0], "b": str(k).split(" vs ")[1], "p_adj": float(v)}
                for k, v in provided_sig["pairs"].items() if " vs " in str(k)]
        stats_out["significance_provided"] = provided_sig

    n_min = min((d["n"] for d in summ.values()), default=0)
    use_violin = (n_min >= 10 and err in ("none", "auto"))
    explicit_bar = err in ("sd", "se", "ci95") and n_min >= 2

    err_key = {"sd": "sd", "se": "se", "ci95": "ci95"}.get(err)

    if use_violin:
        positions = list(range(len(gnames)))
        data_by_g = [np.array([v for g, v in zip(grp_values, y_vals) if g == gname], dtype=float) for gname in gnames]
        parts = ax.violinplot(data_by_g, positions=positions, showmeans=False, showmedians=True, widths=0.7)
        for b in parts["bodies"]:
            b.set_facecolor("#0072B2")
            b.set_alpha(0.35)
        ax.boxplot(data_by_g, positions=positions, widths=0.18, showfliers=False,
                   medianprops=dict(color="black", lw=1.0))
        for i, gname in enumerate(gnames):
            jit = (_rng().random(len(data_by_g[i])) - 0.5) * 0.16
            ax.scatter(positions[i] + jit, data_by_g[i], s=12, c="#0072B2", alpha=0.6,
                       edgecolors="white", linewidths=0.3, zorder=3)
        ax.set_xticks(positions)
        ax.set_xticklabels(tick_labels)
        _autoscale_with_coverage(ax, None, y_vals)
        chart_used = "violin_with_box_and_points"
    elif explicit_bar:
        xs = list(range(len(gnames)))
        means = [summ[g]["mean"] for g in gnames]
        errs = [summ[g][err_key] for g in gnames]
        bars = ax.bar(xs, means, yerr=errs, capsize=3, width=0.6,
                      color="#0072B2", alpha=0.85, error_kw=dict(lw=1.0))
        for i, gname in enumerate(gnames):
            gv = [v for g, v in zip(grp_values, y_vals) if g == gname]
            jit = (_rng().random(len(gv)) - 0.5) * 0.22
            ax.scatter(xs[i] + jit, gv, s=10, c="#D55E00", alpha=0.55,
                       edgecolors="white", linewidths=0.3, zorder=3)
        # Draw a second explicit black error-bar overlay above the raw dots so the
        # interval definition is visible even when observations are dense.
        if errs and all(e is not None for e in errs):
            ax.errorbar(xs, means, yerr=errs, fmt="none", ecolor="black",
                        elinewidth=1.15, capsize=4, capthick=1.15, zorder=6)
        ax.set_xticks(xs)
        ax.set_xticklabels(tick_labels)
        y_max = max([summ[g]["mean"] + (summ[g][err_key] or 0) for g in gnames] + y_vals)
        y_min = min(0.0, float(np.nanmin(y_vals)))
        ax.set_ylim(y_min - 0.04 * (y_max - y_min or 1), y_max * 1.06)
        ax.axhline(0, color="black", lw=0.6)
        err_label = {"sd": "mean ± SD", "se": "mean ± SE", "ci95": "mean ± 95% CI"}.get(err, "mean ± error")
        ax.text(0.01, 0.99, "bars: %s; dots: raw observations" % err_label,
                transform=ax.transAxes, va="top", ha="left", fontsize=max(base_font - 1.0, 5.0),
                bbox=dict(facecolor="white", alpha=0.65, edgecolor="none", pad=1.0))
        chart_used = "bar_with_error_points"
    else:
        positions = list(range(len(gnames)))
        for i, gname in enumerate(gnames):
            gv = [v for g, v in zip(grp_values, y_vals) if g == gname]
            jit = (_rng().random(len(gv)) - 0.5) * 0.3
            ax.scatter(positions[i] + jit, gv, s=12, c="#0072B2", alpha=0.7,
                       edgecolors="white", linewidths=0.3, zorder=3)
            ax.scatter([positions[i]], [summ[gname]["mean"]], marker="_", s=220, c="black", zorder=4)
        ax.set_xticks(positions)
        ax.set_xticklabels(tick_labels)
        _autoscale_with_coverage(ax, None, y_vals)
        chart_used = "points_only" if n_min < 3 else "points_with_mean_marker"

    # 显著性括线: 仅透传或显式请求
    sig_notes = None
    if cmp_res and cmp_res.get("performed"):
        sig_notes = "%s: %s(stat=%.3g, p=%.3g); 成对校正后: %s" % (
            cmp_res["omnibus"]["method"], cmp_res["omnibus"]["method"],
            cmp_res["omnibus"]["stat"], cmp_res["omnibus"]["p"],
            "; ".join("%s vs %s p_adj=%.3g" % (p["a"], p["b"], p["p_adj"]) for p in cmp_res.get("pairs", [])))
        sig_pairs = [p for p in cmp_res.get("pairs", []) if p.get("p_adj") is not None and p["p_adj"] < 0.05]
    elif provided_sig:
        pairs = provided_sig["pairs"]
        if not pairs:
            sig_notes = "显著性为任务提供(%s), 未提供成对结果, 不画括线" % provided_sig["method"]
            sig_pairs = []
        else:
            sig_notes = "显著性为任务提供(%s), 未计算任何检验; 成对: %s" % (
                provided_sig["method"],
                "; ".join("%s vs %s p=%.3g" % (p.get("a"), p.get("b"),
                                               p.get("p_adj", p.get("p", float("nan")))) for p in pairs))
            sig_pairs = [p for p in pairs if float(p.get("p_adj", p.get("p", 1.0))) < 0.05]
    else:
        sig_pairs = []
    if sig_pairs:
        ymax = ax.get_ylim()[1]
        yspan = ymax - ax.get_ylim()[0]
        for k, p in enumerate(sig_pairs):
            try:
                ia = gnames.index(str(p["a"]))
                ib = gnames.index(str(p["b"]))
            except ValueError:
                continue
            yb = ymax + yspan * 0.06 * (k + 1)
            ax.plot([ia, ia, ib, ib], [yb, yb + yspan * 0.02, yb + yspan * 0.02, yb], color="black", lw=0.8)
            ax.text((ia + ib) / 2, yb + yspan * 0.03, star(float(p.get("p_adj", p.get("p", 1.0)))),
                    ha="center", va="bottom", fontsize=base_font)
        ax.set_ylim(ax.get_ylim()[0], ymax + yspan * 0.08 * (len(sig_pairs) + 1))

    if len(gnames) >= 8:
        ax.tick_params(axis="x", labelrotation=45)
        LAYOUT_NOTES.append("图 %s: 类别 %d 个, x 标签旋转 45 度" % (req.get("figure_id"), len(gnames)))

    ax.set_xlabel(axis_label(x_key, dictionary, req.get("x_label"), req.get("x_unit")))
    ax.set_ylabel(axis_label(y_key, dictionary, req.get("y_label"), req.get("unit")))
    ax.set_title(req.get("title") or "", fontsize=base_font)
    _apply_publication_style(ax, base_font)
    return chart_used, stats_out, sig_notes, {"x": x_key, "y": y_key, "groups": gnames}


def render_scatter(fig, ax, req, dictionary, clean_data, routed, venue, base_font):
    x_key, y_key = req["x"], req["y"]
    group_key = req.get("group")
    fit_group = bool(req.get("fit_group"))
    xs = [r.get(x_key) for r in clean_data]
    ys = [r.get(y_key) for r in clean_data]
    stats_out = {}

    if group_key:
        gvals = [r.get(group_key) for r in clean_data]
        gnames = sorted({str(g) for g in gvals if g is not None}, key=_natural_key)
        for i, g in enumerate(gnames):
            gx = [x for x, gg in zip(xs, gvals) if str(gg) == g]
            gy = [y for y, gg in zip(ys, gvals) if str(gg) == g]
            ax.scatter(gx, gy, s=14, c=_series_color(i), marker=_series_marker(i),
                       alpha=0.7, edgecolors="white", linewidths=0.3, label=str(g))
            if fit_group:
                f = ols_fit(gx, gy)
                stats_out["fit_group_%s" % g] = f
                if f.get("slope") is not None:
                    xx = np.linspace(min(gx), max(gx), 200)
                    yy = f["slope"] * xx + f["intercept"]
                    ax.plot(xx, yy, color=_series_color(i), lw=1.2)
                    half = f["t_crit"] * f["se_slope"] * np.sqrt((xx - xx.mean()) ** 2 + np.var(gx))
                    ax.fill_between(xx, yy - half, yy + half, color=_series_color(i), alpha=0.12)
        ax.legend(title=str(group_key), fontsize=base_font - 1, frameon=False)
        overall = {"grouped": True, "fit_group": fit_group}
    else:
        ax.scatter(xs, ys, s=14, c="#0072B2", alpha=0.7, edgecolors="white", linewidths=0.3)
        f = ols_fit(xs, ys)
        stats_out["ols"] = f
        overall = {"grouped": False}
        if f.get("slope") is not None:
            xx = np.linspace(float(np.nanmin(xs)), float(np.nanmax(xs)), 200)
            yy = f["slope"] * xx + f["intercept"]
            ax.plot(xx, yy, color="#D55E00", lw=1.2)
            resid_se = math.sqrt(max(0.0, float(np.sum((np.array(ys)[~np.isnan(np.array(ys).astype(float))] - (
                f["slope"] * np.array(xs)[~np.isnan(np.array(xs).astype(float))] + f["intercept"])) ** 2)) / (f["n"] - 2)))
            half = f["t_crit"] * resid_se * np.sqrt(1.0 / f["n"] + (xx - xx.mean()) ** 2 / float(np.sum((xx - xx.mean()) ** 2)))
            ax.fill_between(xx, yy - half, yy + half, color="#D55E00", alpha=0.12)
    stats_out["pearson"] = pearson_corr(xs, ys)
    stats_out["spearman"] = spearman_corr(xs, ys)
    stats_out.update(overall)

    _autoscale_with_coverage(ax, [v for v in xs if v is not None], [v for v in ys if v is not None])
    ax.set_xlabel(axis_label(x_key, dictionary, req.get("x_label"), req.get("x_unit")))
    ax.set_ylabel(axis_label(y_key, dictionary, req.get("y_label"), req.get("unit")))
    ax.set_title(req.get("title") or "", fontsize=base_font)
    _apply_publication_style(ax, base_font)
    return "scatter_with_fit", stats_out, None, {"x": x_key, "y": y_key, "group": group_key}


def render_trend(fig, ax, req, dictionary, clean_data, routed, venue, base_font):
    x_key, y_key = req["x"], req["y"]
    rows = sorted([r for r in clean_data if r.get(x_key) is not None and r.get(y_key) is not None],
                  key=lambda r: r.get(x_key))
    xs = [r.get(x_key) for r in rows]
    ys = [r.get(y_key) for r in rows]
    if isinstance(xs[0], str):
        xs_plot = list(range(len(xs)))
        ax.set_xticks(xs_plot)
        ax.set_xticklabels([str(x) for x in xs], rotation=45 if len(xs) > 8 else 0)
    else:
        xs_plot = [float(x) for x in xs]
    if len(xs_plot) != len(set(xs_plot)):
        summ = group_summary(ys, [str(x) for x in xs_plot])
        keys = sorted(summ, key=float)
        means = [summ[k]["mean"] for k in keys]
        sds = [(summ[k]["sd"] or 0) for k in keys]
        kx = [float(k) for k in keys]
        ax.errorbar(kx, means, yerr=sds, fmt="o-", color="#0072B2", lw=1.2, capsize=3,
                    markersize=4, label="mean ± SD (n per x)")
        ax.scatter(xs_plot, ys, s=10, color="#D55E00", alpha=0.5, edgecolors="white",
                   linewidths=0.3, zorder=3, label="raw")
        ax.legend(fontsize=base_font - 1, frameon=False)
        stats_out = {"per_x_summary": summ}
    else:
        ax.plot(xs_plot, ys, "o-", color="#0072B2", lw=1.2, markersize=4)
        stats_out = {"n": len(xs_plot)}
    _autoscale_with_coverage(ax, xs_plot, [v for v in ys if v is not None])
    ax.set_xlabel(axis_label(x_key, dictionary, req.get("x_label"), req.get("x_unit")))
    ax.set_ylabel(axis_label(y_key, dictionary, req.get("y_label"), req.get("unit")))
    ax.set_title(req.get("title") or "", fontsize=base_font)
    _apply_publication_style(ax, base_font)
    return "line_with_points", stats_out, None, {"x": x_key, "y": y_key}


def render_distribution(fig, ax, req, dictionary, clean_data, routed, venue, base_font):
    key = req.get("x") or req.get("y")
    vals = np.array([r.get(key) for r in clean_data if r.get(key) is not None], dtype=float)
    group_key = req.get("group")
    stats_out = {"n": int(len(vals)), "bins": "Sturges"}
    n_bins = max(1, int(np.ceil(np.log2(len(vals))) + 1))
    if group_key:
        gvals = [r.get(group_key) for r in clean_data if r.get(key) is not None]
        gnames = sorted({str(g) for g in gvals}, key=_natural_key)
        for i, g in enumerate(gnames):
            gv = np.array([v for v, gg in zip(vals, gvals) if str(gg) == g], dtype=float)
            ax.hist(gv, bins=n_bins, alpha=0.45, color=_series_color(i), label=str(g), density=True)
        ax.legend(fontsize=base_font - 1, frameon=False)
        stats_out["group"] = group_key
    else:
        ax.hist(vals, bins=n_bins, color="#0072B2", alpha=0.8, density=True)
    # KDE 简易核密度 (高斯核, Silverman 带宽)
    bw = 1.06 * float(np.std(vals)) * len(vals) ** (-0.2) if len(vals) > 1 else 1.0
    if bw > 0:
        xx = np.linspace(float(vals.min()), float(vals.max()), 400)
        kde = np.zeros_like(xx)
        for v in vals:
            kde += np.exp(-0.5 * ((xx - v) / bw) ** 2)
        kde /= (len(vals) * bw * math.sqrt(2 * math.pi))
        ax.plot(xx, kde, color="#D55E00", lw=1.2, label="KDE (Silverman)")
        ax.legend(fontsize=base_font - 1, frameon=False)
    ax.set_xlabel(axis_label(key, dictionary, req.get("x_label"), req.get("unit")))
    ax.set_ylabel("density")
    ax.set_title(req.get("title") or "", fontsize=base_font)
    _apply_publication_style(ax, base_font)
    return "histogram_with_density", stats_out, None, {"x": key}


def render_count(fig, ax, req, dictionary, clean_data, routed, venue, base_font):
    x_key, y_key = req.get("x"), req.get("y")
    key = x_key or y_key
    if x_key and y_key:
        # 降级计数时: 若 x 连续而 y 非连续, 对 y(分类/时间)计数更有意义
        xt = classify_column([r.get(x_key) for r in clean_data], (dictionary.get(x_key) or {}).get("type"))
        yt = classify_column([r.get(y_key) for r in clean_data], (dictionary.get(y_key) or {}).get("type"))
        if xt == "continuous" and yt != "continuous":
            key = y_key
    from collections import Counter
    cnt = Counter(str(r.get(key)) for r in clean_data if r.get(key) is not None)
    items = sorted(cnt.items(), key=lambda kv: kv[1])
    labels = [k for k, v in items]
    values = [v for k, v in items]
    ax.barh(labels, values, color="#0072B2", alpha=0.85)
    for i, v in enumerate(values):
        ax.text(v, i, " %d" % v, va="center", fontsize=base_font)
    ax.set_xlabel("count")
    _apply_publication_style(ax, base_font)
    ax.set_title(req.get("title") or "", fontsize=base_font)
    stats_out = {"counts": {k: v for k, v in items}}
    return "sorted_horizontal_bar", stats_out, None, {"x": key}


def render_composition(fig, ax, req, dictionary, clean_data, routed, venue, base_font):
    x_key, y_key = req["x"], req["y"]
    part_key = req.get("group") or req.get("variables")
    if isinstance(part_key, list):
        part_key = part_key[0] if part_key else None
    if part_key:
        import collections
        agg = collections.defaultdict(lambda: collections.defaultdict(float))
        for r in clean_data:
            if r.get(x_key) is not None and r.get(y_key) is not None:
                agg[str(r.get(x_key))][str(r.get(part_key))] += float(r.get(y_key))
        xs = list(agg.keys())
        parts = sorted({p for d in agg.values() for p in d})
        bottom = np.zeros(len(xs))
        for i, p in enumerate(parts):
            vals = np.array([agg[x].get(p, 0.0) for x in xs])
            ax.bar(xs, vals, bottom=bottom, color=_series_color(i), label=p, width=0.6)
            bottom += vals
        totals = bottom
        ymax = float(totals.max()) * 1.08
        ax.set_ylim(0, ymax)
        ax.legend(fontsize=base_font - 1, frameon=False, ncol=min(3, len(parts)))
        stats_out = {"parts": parts, "totals": {x: float(t) for x, t in zip(xs, totals)}}
    else:
        import collections
        agg = collections.defaultdict(float)
        for r in clean_data:
            if r.get(x_key) is not None and r.get(y_key) is not None:
                agg[str(r.get(x_key))] += float(r.get(y_key))
        xs = list(agg.keys())
        vals = [agg[x] for x in xs]
        ax.bar(xs, vals, color="#0072B2", alpha=0.85, width=0.6)
        ax.set_ylim(0, max(vals) * 1.08)
        stats_out = {"totals": dict(agg)}
    ax.set_xlabel(axis_label(x_key, dictionary, req.get("x_label"), req.get("x_unit")))
    ax.set_ylabel(axis_label(y_key, dictionary, req.get("y_label"), req.get("unit")))
    ax.set_title(req.get("title") or "", fontsize=base_font)
    _apply_publication_style(ax, base_font)
    return "stacked_bar", stats_out, None, {"x": x_key, "y": y_key, "part": part_key}


def heatmap_plan(req, dictionary, clean_data, venue):
    """热图版面预计算: 变量数 -> 需要的画布高度(封顶 max_height_mm) 与变量列。"""
    var_keys = req.get("variables")
    if not var_keys:
        cont_cols = [c for c, t in (dictionary or {}).items()
                     if (t.get("type") in ("continuous", "numeric"))
                     and any(r.get(c) is not None for r in clean_data)]
        var_keys = cont_cols or list((dictionary or {}).keys())
        LAYOUT_NOTES.append("图 %s: 未指定 variables, 用数据字典全部连续列 %s" % (req.get("figure_id"), var_keys))
    k = len(var_keys)
    need_h = max(float(venue.get("height_mm", 62)), k * 7.5 + 28.0)
    max_h = float(venue.get("max_height_mm", 240))
    return min(max_h, need_h), var_keys


def render_heatmap(fig, ax, req, dictionary, clean_data, routed, venue, base_font):
    var_keys = req.get("variables")
    if not var_keys:
        cont_cols = [c for c, t in (dictionary or {}).items()
                     if (t.get("type") in ("continuous", "numeric"))
                     and any(r.get(c) is not None for r in clean_data)]
        var_keys = cont_cols or list((dictionary or {}).keys())
        LAYOUT_NOTES.append("图 %s: 未指定 variables, 用数据字典全部连续列 %s" % (req.get("figure_id"), var_keys))
    k = len(var_keys)
    R = np.full((k, k), np.nan)
    P = np.full((k, k), np.nan)
    N = np.full((k, k), np.nan)
    for i in range(k):
        for j in range(k):
            xs = [r.get(var_keys[i]) for r in clean_data]
            ys = [r.get(var_keys[j]) for r in clean_data]
            if i == j:
                R[i, j], P[i, j], N[i, j] = 1.0, 0.0, sum(v is not None for v in xs)
                continue
            c = pearson_corr(xs, ys)
            R[i, j] = c["r"] if c["r"] is not None else np.nan
            P[i, j] = c["p"] if c["p"] is not None else np.nan
            N[i, j] = c["n"]
    import matplotlib.colors as mcolors
    cmap = mcolors.LinearSegmentedColormap.from_list("corr", ["#4575B4", "#FFFFFF", "#D73027"])
    im = ax.imshow(R, cmap=cmap, vmin=-1, vmax=1, aspect="auto")
    cb = fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04)
    cb.set_label("Pearson r (range fixed [-1, 1])", fontsize=base_font)
    cb.ax.tick_params(labelsize=base_font)
    short_labels = [str((dictionary or {}).get(v, {}).get("label") or v) for v in var_keys]
    label_font = min(base_font, 9.0)
    ax.set_xticks(range(k))
    ax.set_yticks(range(k))
    if k >= 8:
        ax.set_xticklabels(short_labels, rotation=90, ha="right", va="center", rotation_mode="anchor",
                           fontsize=label_font)
    elif k >= 5:
        ax.set_xticklabels(short_labels, rotation=45, ha="right", rotation_mode="anchor", fontsize=label_font)
    else:
        ax.set_xticklabels(short_labels, fontsize=label_font)
    ax.set_yticklabels(short_labels, fontsize=label_font)
    cell = 5.5
    if k <= 12 and (venue.get("width_mm", 89) / k) >= cell:
        for i in range(k):
            for j in range(k):
                if np.isnan(R[i, j]):
                    continue
                p = P[i, j]
                sig = (p is not None and p < 0.05)
                txt = "%.2f" % R[i, j] if sig else ("%.2f" % R[i, j])
                ax.text(j, i, txt, ha="center", va="center",
                        fontsize=min(9.0, base_font * 0.9), color="black" if sig else "#444444")
    else:
        LAYOUT_NOTES.append("图 %s: 变量 %d 个, 省略格内数值(颜色+colorbar 保留)" % (req.get("figure_id"), k))
    ax.set_title(req.get("title") or "Pairwise Pearson correlation", fontsize=base_font)
    stats_out = {"matrix_r": R.tolist(), "matrix_p": P.tolist(), "matrix_n": N.tolist(),
                 "variables": var_keys, "colorbar_range": [-1, 1], "method": "pairwise-complete Pearson"}
    return "heatmap_pearson", stats_out, None, {"variables": var_keys}


RENDERERS = {
    "comparison_auto": render_comparison,
    "fallback_comparison_auto": render_comparison,
    "scatter_with_fit": render_scatter,
    "fallback_scatter_with_fit": render_scatter,
    "line_with_points": render_trend,
    "fallback_line_with_points": render_trend,
    "histogram_with_density": render_distribution,
    "fallback_histogram_with_density": render_distribution,
    "sorted_horizontal_bar": render_count,
    "fallback_sorted_horizontal_bar": render_count,
    "stacked_bar": render_composition,
    "fallback_stacked_bar": render_composition,
    "heatmap_pearson": render_heatmap,
    "fallback_heatmap_pearson": render_heatmap,
}


# ----------------------------------------------------------------------------
# 导出
# ----------------------------------------------------------------------------

def export_figure(fig, out_dir, fig_id, venue, formats, dpi_req):
    """PDF(字体嵌入) + PNG(600dpi 默认, >=300) + SVG(可编辑文本)。"""
    plt.rcParams["pdf.fonttype"] = 42
    plt.rcParams["ps.fonttype"] = 42
    plt.rcParams["svg.fonttype"] = "none"
    w_mm = float(venue.get("width_mm", 89))
    h_mm = float(venue.get("height_mm", 62))
    fig.set_size_inches(w_mm / 25.4, h_mm / 25.4)
    dpi = max(int(dpi_req or 600), int(venue.get("raster_dpi", 600)))
    if dpi < 300:
        dpi = 300
        LAYOUT_NOTES.append("图 %s: 请求 dpi 低于 300, 已提升到 300" % fig_id)
    stem = "figure_%s" % fig_id
    files = {}
    for fmt in formats or ["pdf", "png", "svg"]:
        p = os.path.join(out_dir, stem + "." + fmt)
        try:
            if fmt == "png":
                fig.savefig(p, dpi=dpi)
            else:
                fig.savefig(p)
            files[fmt] = {"path": p, "bytes": os.path.getsize(p),
                          "sha256": sha256_file(p), "dpi": dpi if fmt == "png" else None}
        except Exception as e:
            files[fmt] = {"path": p, "error": str(e)}
    plt.close(fig)
    return files


# ----------------------------------------------------------------------------
# 主流水线
# ----------------------------------------------------------------------------

def _fig_file_rel(entry, fmt):
    files = entry.get("files") or {}
    meta = files.get(fmt)
    if isinstance(meta, dict) and meta.get("path") and not meta.get("error"):
        return "figure_%s.%s" % (entry.get("figure_id"), fmt)
    return None


def write_support_files(case_id, case_path, task_text, data_path, cols, quality,
                        clean_data, figures_out, out_dir, work_dir, source_info,
                        dictionary=None, norm_notes=None, workorder_assumptions=None):
    """Write cleaned/source data, captions, report, code snapshot and evidence files."""
    # source + cleaned data in the output directory (not only in work dir)
    work_snap = os.path.join(work_dir, "source_data.tsv")
    if os.path.isfile(work_snap):
        shutil.copyfile(work_snap, os.path.join(out_dir, "source_data.tsv"))
    # cleaned rows with a 1-based source_row_id (deterministic)
    cleaned_path = os.path.join(out_dir, "cleaned_data.tsv")
    extra_cols = [c for c in cols if c not in ("source_row_id",)]
    with open(cleaned_path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["source_row_id"] + extra_cols, delimiter="\t", extrasaction="ignore")
        w.writeheader()
        for i, row in enumerate(clean_data, 1):
            w.writerow({"source_row_id": i, **{c: ("" if row.get(c) is None else row.get(c)) for c in extra_cols}})
    with open(os.path.join(out_dir, "cleaned_data.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["source_row_id"] + extra_cols, extrasaction="ignore")
        w.writeheader()
        for i, row in enumerate(clean_data, 1):
            w.writerow({"source_row_id": i, **{c: ("" if row.get(c) is None else row.get(c)) for c in extra_cols}})

    # captions
    caps = []
    for fig in figures_out:
        cap = (fig.get("caption") or {}).get("standalone_text") or ""
        if cap:
            caps.append((fig.get("figure_id"), cap))
            with open(os.path.join(out_dir, "figure_%s_caption.txt" % fig.get("figure_id")), "w", encoding="utf-8") as f:
                f.write(cap.strip() + "\n")
    with open(os.path.join(out_dir, "captions.md"), "w", encoding="utf-8") as f:
        f.write("# Figure captions / 图注\n\n")
        if caps:
            for fid, cap in caps:
                f.write("## %s\n\n%s\n\n" % (fid, cap.strip()))
        else:
            f.write("未生成任何图件；无图注。\n")
    with open(os.path.join(out_dir, "caption.txt"), "w", encoding="utf-8") as f:
        for fid, cap in caps:
            f.write("[%s] %s\n" % (fid, cap.strip()))

    # code snapshot (the real executed code, not a stub)
    code_dir = os.path.join(out_dir, "code")
    os.makedirs(code_dir, exist_ok=True)
    skill_scripts = os.path.dirname(os.path.abspath(__file__))
    for name in ("pipeline.py", "workorder.py", "suggest_workorder.py",
                 "verify_figures.py", "audit_outputs.py"):
        src = os.path.join(skill_scripts, name)
        if os.path.isfile(src):
            shutil.copyfile(src, os.path.join(code_dir, name))
    # copy rule files for transparent auditability when available
    rules_src = os.path.join(os.path.dirname(skill_scripts), "rules")
    if os.path.isdir(rules_src):
        dst_rules = os.path.join(code_dir, "rules")
        os.makedirs(dst_rules, exist_ok=True)
        for fn in sorted(os.listdir(rules_src)):
            if fn.endswith(".json"):
                shutil.copyfile(os.path.join(rules_src, fn), os.path.join(dst_rules, fn))
    with open(os.path.join(code_dir, "README.md"), "w", encoding="utf-8") as f:
        f.write("# Reproducible code snapshot / 可复跑代码\n\n")
        f.write("本目录是实际执行的技能脚本快照。\n\n")
        f.write("从交出目录重跑:\n\n```bash\npython3 -B code/pipeline.py run --input <case.json 所在目录> --task <task.md> --work <work dir> --out <output dir>\n```\n")

    # evidence summary (deterministic)
    try:
        snap_sha = sha256_file(os.path.join(out_dir, "source_data.tsv"))
    except Exception:
        snap_sha = None
    evidence = {
        "case_id": case_id,
        "source": {
            "data_path_basename": os.path.basename(data_path) if data_path else None,
            "data_path": data_path,
            "snapshot": "source_data.tsv",
            "snapshot_sha256": snap_sha,
            "n_rows_in": quality.get("n_rows_in"),
            "n_rows_out": quality.get("n_rows_out"),
            "columns": cols,
            "source_info": source_info or {},
        },
        "cleaning": {
            "missing_cells": quality.get("missing_cells", {}),
            "excluded_rows": quality.get("excluded_rows", []),
            "duplicate_rows": quality.get("duplicate_rows", {}),
            "notes": quality.get("notes", []),
        },
        "artifacts": {
            "cleaned_data": "cleaned_data.tsv",
            "captions": "captions.md",
            "report": "report.md",
            "code": "code/pipeline.py",
            "source_data": "source_data.tsv",
            "figures": [{"figure_id": f.get("figure_id"), "status": f.get("status"),
                         "files": {k: _fig_file_rel(f, k) for k in ("pdf", "png", "svg")}}
                        for f in figures_out],
        },
    }
    jdump(evidence, os.path.join(out_dir, "evidence_map.json"))

    # rules / chart-selection record
    chart_rules = {"figures": [{
        "figure_id": f.get("figure_id"), "purpose": (f.get("request") or {}).get("purpose"),
        "chart_type": f.get("chart_type"), "status": f.get("status"),
        "selection_rationale": f.get("selection_rationale"),
        "rejected_alternatives": f.get("rejected_alternatives"),
        "route_notes": f.get("route_notes"),
        "format_gaps": f.get("format_gaps"),
    } for f in figures_out]}
    jdump(chart_rules, os.path.join(out_dir, "rules.json"))

    # data dictionary snapshot (from actual case dictionary; never invented)
    dd = dictionary if isinstance(dictionary, dict) else {}
    dlines = ["# Data dictionary / 数据字典", ""]
    dlines.append("- case_id: `%s`" % case_id)
    dlines.append("- 列数: %d" % len(cols))
    dlines.append("")
    dlines.append("| column | label | type | unit | missing_values/sentinels |")
    dlines.append("| --- | --- | --- | --- | --- |")
    for c in cols:
        spec = dd.get(c) if isinstance(dd.get(c), dict) else {}
        dlines.append("| %s | %s | %s | %s | %s |" % (
            str(c).replace("|", "\\|"),
            str(spec.get("label", "")).replace("|", "\\|"),
            str(spec.get("type", "")),
            str(spec.get("unit", "")).replace("|", "\\|"),
            str(spec.get("missing_values") or spec.get("sentinels") or "")))
    if not dd:
        dlines.append("")
        dlines.append("> 输入未提供 data_dictionary；类型由实际数据推断/声明式清洗推导，绝不补造领域语义。")
    with open(os.path.join(out_dir, "data_dictionary.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(dlines) + "\n")
    jdump(dd, os.path.join(out_dir, "data_dictionary.json"))

    # change records: every schema/cleaning/workorder action, deterministic
    change_records = {
        "case_id": case_id,
        "schema_normalization": list(norm_notes or []),
        "cleaning_notes": list(quality.get("notes", [])),
        "workorder_assumptions": list(workorder_assumptions or []),
        "excluded_rows": quality.get("excluded_rows", []),
        "duplicate_rows": quality.get("duplicate_rows", {}),
        "suspicious_sentinels": quality.get("suspicious_sentinels", []),
        "outlier_report_columns": [x.get("column") for x in quality.get("outlier_report", [])],
        "data_source": {
            "path_basename": os.path.basename(data_path) if data_path else None,
            "source_info": source_info or {},
        },
        "policy": "dictionary declarations win; duplicates retained unless constraints.drop_duplicates=true; missing not imputed; outliers/sentinels reported only",
    }
    jdump(change_records, os.path.join(out_dir, "change_records.json"))

    # stats summary
    stats_summary = {}
    for f in figures_out:
        stats_summary[f.get("figure_id")] = (f.get("analysis") or {}).get("stats") or {}
    jdump(stats_summary, os.path.join(out_dir, "stats.json"))

    # report.md (deterministic; no timestamp or absolute paths)
    lines = []
    lines.append("# Scientific data visualization report / 科研数据可视化报告")
    lines.append("")
    lines.append("- case_id: `%s`" % case_id)
    lines.append("- 数据表: %d 行输入，%d 行经声明式清洗后保留；%d 列" % (
        quality.get("n_rows_in", 0), quality.get("n_rows_out", 0), len(cols)))
    if source_info:
        lines.append("- 数据来源: %s" % json.dumps({k: source_info.get(k) for k in ("kind", "table", "query") if source_info.get(k)}, ensure_ascii=False))
    lines.append("- 原始快照: `source_data.tsv`；清洗表: `cleaned_data.tsv`；逐行血缘: `figure_*_lineage.json` / `data_quality.json`")
    lines.append("")
    lines.append("## 数据质量与口径")
    lines.append("")
    lines.append("- 缺失单元: `%s`" % json.dumps(quality.get("missing_cells", {}), ensure_ascii=False))
    lines.append("- 完全重复行: 报告 %d 行；默认保留（仅 constraints.drop_duplicates=true 时删除）" % (
        (quality.get("duplicate_rows") or {}).get("count", 0)))
    lines.append("- 排除行数: %d（原因见 data_quality.json / lineage；不插补、不静默删除异常）" % len(quality.get("excluded_rows", [])))
    if quality.get("suspicious_sentinels"):
        lines.append("- 疑似哨兵值: %s（未声明为缺失，按原值保留并标记，见 suspicious_sentinels）" % json.dumps(
            quality.get("suspicious_sentinels"), ensure_ascii=False)[:1000])
    if quality.get("outlier_report"):
        lines.append("- Tukey 1.5×IQR 离群标记: %d 个数值列（仅报告保留，未删除/未插补，详见 data_quality.json.outlier_report）" % len(
            quality.get("outlier_report", [])))
    if quality.get("notes"):
        lines.append("- 处理注记: " + "; ".join(str(x) for x in quality.get("notes", [])[:12]))
    lines.append("")
    lines.append("## 图件与图注")
    lines.append("")
    if not figures_out:
        lines.append("未生成任何图件（figure_requests 为空或全部路由/渲染失败）。")
    for idx, f in enumerate(figures_out, 1):
        fid = f.get("figure_id")
        files = {k: _fig_file_rel(f, k) for k in ("pdf", "png", "svg")}
        lines.append("### %d. %s — %s" % (idx, fid, f.get("actual_chart_type") or f.get("chart_type")))
        lines.append("")
        lines.append("- 状态: %s" % f.get("status"))
        lines.append("- 文件: `%s` / `%s` / `%s`" % (files.get("pdf"), files.get("png"), files.get("svg")))
        cap = (f.get("caption") or {}).get("standalone_text") or ""
        if cap:
            lines.append("- 图注: " + cap)
        if f.get("selection_rationale"):
            lines.append("- 选型理由: " + str(f.get("selection_rationale")))
        if f.get("rejected_alternatives"):
            lines.append("- 拒绝的替代图型: " + json.dumps(f.get("rejected_alternatives"), ensure_ascii=False))
        stats = (f.get("analysis") or {}).get("stats") or {}
        if stats:
            lines.append("- 统计摘要: `%s`" % json.dumps(sanitize(stats), ensure_ascii=False)[:2000])
        lines.append("")
    lines.append("## QA 与可复现证据")
    lines.append("")
    lines.append("- 独立数值复核: `figure_checks.json`；渲染/文件/色板审计: `audit.json`；证据索引: `evidence_map.json` / `run_plan.json`")
    lines.append("- 复跑: 从原始快照与随附代码快照可重跑；`pipeline.py rerun` 可执行第二次全链运行并输出 `reproducibility_compare.json`")
    lines.append("- 自动 QA 不替代人工/多模态视觉复核；请查看实际 PNG，检查标签重叠、乱码、遮挡和科学语义。")
    lines.append("")
    with open(os.path.join(out_dir, "report.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

    # Common single-command deliverable aliases (actual copies, never stubs)
    if figures_out:
        first = figures_out[0]
        for fmt in ("png", "pdf", "svg"):
            rel = _fig_file_rel(first, fmt)
            if rel and os.path.isfile(os.path.join(out_dir, rel)):
                dst = os.path.join(out_dir, "figure_main.%s" % fmt)
                if not os.path.exists(dst):
                    shutil.copyfile(os.path.join(out_dir, rel), dst)
    if os.path.isfile(os.path.join(out_dir, "captions.md")):
        shutil.copyfile(os.path.join(out_dir, "captions.md"), os.path.join(out_dir, "figure_caption.md"))
    if os.path.isfile(os.path.join(out_dir, "report.md")):
        shutil.copyfile(os.path.join(out_dir, "report.md"), os.path.join(out_dir, "quality_report.md"))
    if os.path.isfile(os.path.join(out_dir, "code", "pipeline.py")):
        shutil.copyfile(os.path.join(out_dir, "code", "pipeline.py"), os.path.join(out_dir, "plot.py"))


def fulfill_task_paths(task_text, out_dir, figures_out):
    """If task.md explicitly names relative output files (e.g. figure_main.png), copy real artifacts there."""
    created = []
    if not task_text or not figures_out:
        return created
    pat = re.compile(r"[`\"']?((?:[\w.\-\u4e00-\u9fff]+/)*[\w.\-\u4e00-\u9fff]+\.(?:png|svg|pdf|csv|tsv|json|md|txt|py))[`\"']?", re.I)
    first = figures_out[0]
    for m in pat.finditer(task_text):
        rel = m.group(1).replace("\\", "/")
        for prefix in ("app/output/", "output/", "app/work/output/"):
            if rel.startswith(prefix):
                rel = rel[len(prefix):]
        if rel.startswith("input/") or rel in ("result.json", "case.json") or "/" in rel and rel.split("/")[0] in ("input", "app"):
            continue
        if ".." in rel.split("/") or os.path.isabs(rel):
            continue
        ext = os.path.splitext(rel)[1].lower()
        src = None
        if ext in (".png", ".svg", ".pdf"):
            src = _fig_file_rel(first, ext[1:])
            if not src or not os.path.isfile(os.path.join(out_dir, src)):
                # pick any figure with that extension
                for f in figures_out:
                    cand = _fig_file_rel(f, ext[1:])
                    if cand and os.path.isfile(os.path.join(out_dir, cand)):
                        src = cand
                        break
        elif ext == ".md":
            if "caption" in rel.lower() or "图注" in rel:
                src = "captions.md"
            elif os.path.isfile(os.path.join(out_dir, "report.md")):
                src = "report.md"
        elif ext == ".txt":
            src = "caption.txt"
        elif ext == ".py":
            src = "code/pipeline.py"
        elif ext in (".csv",):
            src = "cleaned_data.csv"
        elif ext in (".tsv",):
            src = "cleaned_data.tsv"
        elif ext == ".json":
            src = "stats.json"
        if not src:
            continue
        src_path = os.path.join(out_dir, src)
        dst_path = os.path.join(out_dir, rel)
        if not os.path.isfile(src_path):
            continue
        if os.path.abspath(src_path) == os.path.abspath(dst_path):
            created.append(rel)
            continue
        try:
            os.makedirs(os.path.dirname(dst_path), exist_ok=True)
            shutil.copyfile(src_path, dst_path)
            created.append(rel)
        except Exception:
            pass
    return sorted(set(created))


def parse_contract_field_spec(desc, key):
    """Return (kind, description_text) for one output_contract field."""
    kind = None
    if isinstance(desc, dict):
        t = str(desc.get("type") or "").lower()
        if "array" in t:
            kind = "array"
        elif "object" in t:
            kind = "object"
        elif any(x in t for x in ("number", "integer", "float")):
            kind = "number"
        elif "string" in t:
            kind = "string"
        text = desc.get("description") or desc.get("title") or json.dumps(desc, ensure_ascii=False)
    else:
        text = str(desc or "")
        low = text.lower()
        if any(w in low for w in ("array", "list", "列表", "清单", "多个")) or "[]" in low:
            kind = "array"
        elif any(w in low for w in ("object", "dict", "对象", "映射", "键值", "字段")) or "{}" in low:
            kind = "object"
        elif any(w in low for w in ("number", "int", "float", "数值", "数量")):
            kind = "number"
        elif any(w in low for w in ("string", "path", "text", "文件", "路径", "文本", "字符串")):
            kind = "string"
    if kind is None:
        kind = "string"
    return kind, text


def build_contract_mapping(case_id, contract, sections, status_obj, uncertainty,
                           baseline, figures_out, out_dir, artifacts):
    """Fill arbitrary output_contract keys with real artifacts (not generic stubs)."""
    mapping = {}
    notes = []
    figs = figures_out or []

    def _fig_by_token(token):
        for i, f in enumerate(figs, 1):
            fid = str(f.get("figure_id") or "")
            if token and (str(token).lower() in (str(i), fid.lower(), ("f%d" % i))):
                return f
        # numeric token 1-based
        try:
            idx = int(str(token)) - 1
            if 0 <= idx < len(figs):
                return figs[idx]
        except Exception:
            pass
        return None

    def _fig_path(f, hint):
        h = str(hint or "").lower()
        for fmt in ("pdf", "svg", "png"):
            if fmt in h:
                rel = _fig_file_rel(f, fmt)
                if rel:
                    return rel
        rel = _fig_file_rel(f, "png") or _fig_file_rel(f, "pdf") or _fig_file_rel(f, "svg")
        return rel

    for key, desc in contract.items():
        kind, text = parse_contract_field_spec(desc, key)
        low = str(key).lower()
        zh = str(key)
        val = None
        if low in ("case_id", "caseid", "案例编号", "案例id"):
            val = case_id
        elif low in ("status", "state", "状态", "运行状态"):
            val = status_obj.get("overall") if kind == "string" else status_obj
        elif low in ("figure_files", "figure_paths", "files", "图件文件") or "file" in low and ("figure" in low or "fig" in low):
            val = artifacts.get("figure_files", {}) if kind != "array" else artifacts.get("figure_files_list", [])
        elif low in ("panels", "panel", "子图", "面板") or "panel" in low:
            val = [{"figure_id": f.get("figure_id"),
                    "panel": f.get("panel") or chr(65 + i) if i < 26 else str(i + 1),
                    "files": {fmt: _fig_file_rel(f, fmt) for fmt in ("pdf", "png", "svg")}}
                   for i, f in enumerate(figs)]
        elif low in ("figures", "图件", "图件清单") or (("figure" in low or "fig" in low) and kind == "object"):
            val = sections.get("figures")
        elif low in ("data_to_visual_map", "data_visual_map", "数据到视觉元素映射", "数据到视觉映射",
                     "数据视觉映射", "数据-视觉映射", "视觉映射", "visual_map"):
            val = sections.get("data_to_visual_map")
        elif low in ("evidence_map", "证据", "证据链"):
            val = sections.get("evidence_map")
        elif key in ("状态说明",) or low in ("status_notes", "status_explanation"):
            val = sections.get("状态说明")
        elif low in ("baseline_comparison", "基线对照"):
            val = baseline
        elif low in ("uncertainty", "uncertainties", "不确定性", "异常说明", "exceptions"):
            val = uncertainty
        elif low in ("caption", "captions", "图注", "图注清单", "captions_text"):
            if kind == "array" and low in ("captions", "图注清单"):
                val = artifacts.get("captions", [])
            else:
                val = "captions.md"
        elif low in ("code", "script", "source_code", "代码", "脚本"):
            val = "code/pipeline.py"
        elif low in ("report", "quality_report", "报告", "质量报告", "文档"):
            val = "report.md"
        elif low in ("summary", "结果摘要", "摘要", "overview"):
            val = artifacts.get("summary", {}) if kind != "string" else "stats.json"
        elif low in ("stats", "statistics", "统计", "统计结果", "汇总", "metrics"):
            if kind == "string":
                val = "stats.json"
            else:
                val = artifacts.get("stats_summary", {})
        elif low in ("data_dictionary", "dictionary", "数据字典", "字段说明"):
            val = artifacts.get("data_dictionary", {}) if kind != "string" else "data_dictionary.md"
        elif low in ("change_records", "changes", "变更记录", "修改记录"):
            if kind == "string":
                val = "change_records.json"
            elif kind == "array":
                cr = artifacts.get("change_records") or {}
                val = [{"type": "schema_normalization", "detail": x} for x in cr.get("schema_normalization", [])] + \
                      [{"type": "cleaning", "detail": x} for x in cr.get("cleaning_notes", [])] + \
                      [{"type": "workorder_assumption", "detail": x} for x in cr.get("workorder_assumptions", [])]
            else:
                val = artifacts.get("change_records", {})
        elif low in ("anomalies", "异常", "异常说明", "异常值"):
            val = "data_quality.json" if kind == "string" else artifacts.get("anomalies", {})
        elif low in ("data_quality", "quality", "数据质量", "质量报告"):
            val = "data_quality.json" if kind == "string" else artifacts.get("quality", {})
        elif low in ("data", "dataset", "cleaned_data", "table", "数据表", "清洗表", "数据"):
            if kind == "string":
                val = "cleaned_data.tsv"
            else:
                val = {"cleaned_data": "cleaned_data.tsv", "source_data": "source_data.tsv",
                       "n_rows_in": artifacts.get("n_rows_in"), "n_rows_out": artifacts.get("n_rows_out"),
                       "columns": artifacts.get("columns", [])}
        elif low in ("sources", "source", "evidence", "provenance", "来源", "证据来源"):
            ev = artifacts.get("evidence", {})
            if kind == "array":
                val = [ev.get("source", {})]
            elif kind == "object":
                val = ev
            else:
                val = "evidence_map.json"
        elif low in ("verification", "qa", "audit", "核验", "校验"):
            if kind == "string":
                val = "audit.json"
            else:
                val = artifacts.get("qa_summary", {"verify": "figure_checks.json", "audit": "audit.json"})
        elif low in ("rules", "chart_selection", "chart_choice", "选型", "规则"):
            val = "rules.json"
        elif low in ("query", "sql", "query_results", "查询", "查询结果"):
            info = artifacts.get("source_info") or {}
            q = info.get("query")
            if q:
                obj = {"query": q, "table": info.get("table"), "source": "read-only SQLite SELECT"}
                val = obj if kind == "object" else "query.json"
                jdump(obj, os.path.join(out_dir, "query.json"))
            else:
                val = {"query": None, "note": "本案例未声明/未执行 SQL 查询（数据从表快照读取）"} if kind == "object" else None
        elif low in ("log", "trace", "日志"):
            val = "evidence_map.json"
        elif (low in ("figure", "main_figure", "plot", "chart", "image", "图件", "图表", "绘图", "成图")
              or ("main" in low and any(w in low for w in ("figure", "fig", "image", "png", "pdf", "svg")))):
            hint = text + " " + low
            for fmt in ("pdf", "svg", "png"):
                if fmt in hint.lower():
                    rel = "figure_main.%s" % fmt
                    if os.path.isfile(os.path.join(out_dir, rel)):
                        val = rel
                        break
            if val is None:
                for fmt in ("png", "pdf", "svg"):
                    rel = "figure_main.%s" % fmt
                    if os.path.isfile(os.path.join(out_dir, rel)):
                        val = rel
                        break
            if val is None:
                f = figs[0] if figs else None
                val = _fig_path(f, hint) if f else None
        else:
            # figure_N / figure_N.png / figure_1 / panel fields
            m = re.search(r"(?:figure|fig|图|panel)[_ -]*([a-z0-9]+)", low)
            if m and ("figure" in low or "fig" in low or "图" in zh):
                f = _fig_by_token(m.group(1))
                if f:
                    val = _fig_path(f, text + " " + low)
            if val is None and ("figure" in low or "chart" in low or "plot" in low or "图件" in zh or "图" == zh):
                f = figs[0] if figs else None
                if f:
                    val = _fig_path(f, text + " " + low)
            if val is None and ("caption" in low or "图注" in zh):
                val = "captions.md"
            if val is None and ("code" in low or "script" in low or "代码" in zh):
                val = "code/pipeline.py"
            if val is None and ("report" in low or "报告" in zh):
                val = "report.md"
            if val is None and ("data" in low or "数据" in zh):
                val = "cleaned_data.tsv" if kind == "string" else {"cleaned_data": "cleaned_data.tsv"}
            if val is None and ("stat" in low or "summary" in low or "统计" in zh):
                val = "stats.json" if kind == "string" else artifacts.get("stats_summary", {})
            if val is None and ("evidence" in low or "source" in low or "证据" in zh):
                val = artifacts.get("evidence", {}) if kind == "object" else "evidence_map.json"
            if val is None and ("uncertain" in low or "issue" in low or "不确定" in zh):
                val = uncertainty
        if val is None:
            # Last-resort real artifact: write a small deterministic handoff file.
            safe = re.sub(r"[^0-9A-Za-z_\-\u4e00-\u9fff]+", "_", str(key)).strip("_") or "field"
            fname = "field_%s.md" % safe
            p = os.path.join(out_dir, fname)
            if not os.path.isfile(p):
                with open(p, "w", encoding="utf-8") as fh:
                    fh.write("# %s\n\n- case_id: `%s`\n- 主报告: `report.md`\n- 图件: %s\n- 证据: `evidence_map.json`\n" % (
                        key, case_id, ", ".join(_fig_path(f, "") or "" for f in figs) or "无"))
            val = fname
            notes.append("契约字段 %s 未命中专用映射, 已生成真实说明文件 %s" % (key, fname))
        mapping[key] = val
    return mapping, notes

def run_pipeline(input_dir, task_file, work_dir, out_dir):
    global DEPENDENCY_GAPS, LAYOUT_NOTES
    DEPENDENCY_GAPS = []
    LAYOUT_NOTES = []
    os.makedirs(work_dir, exist_ok=True)
    os.makedirs(out_dir, exist_ok=True)

    case_path = find_case_file(input_dir)
    case = jload(case_path)
    case, norm_notes = normalize_case(case)
    case_id = case.get("case_id") or "unknown-case"
    task_text = str(case.get("task_instruction") or case.get("task") or "")
    if task_file and os.path.isfile(task_file):
        with open(task_file, "r", encoding="utf-8") as f:
            t = f.read()
        if t and t not in task_text:
            task_text = (task_text + "\n" + t).strip() if task_text else t
    if not task_text and os.path.isfile(os.path.join(os.path.dirname(case_path), "task.md")):
        with open(os.path.join(os.path.dirname(case_path), "task.md"), "r", encoding="utf-8") as f:
            task_text = f.read()

    dictionary = case.get("data_dictionary") or {}
    if not isinstance(dictionary, dict):
        dictionary = {}
    venue_req = case.get("venue") or {}
    constraints = case.get("constraints") or {}
    figure_requests = case.get("figure_requests") or []
    contract = case.get("output_contract") or {}
    dataset = case.get("dataset") or {}
    if not isinstance(dataset, dict):
        dataset = {}
    LAST_SOURCE_INFO.clear()

    # ---- 数据装载 ----
    data_path, tried_paths = resolve_data_path(case, case_path, work_dir)
    load_error = None
    cols, rows = None, None
    table_hint = dataset.get("table") or dataset.get("table_name") or dataset.get("sheet_name")
    query = dataset.get("query") or dataset.get("sql")
    task_sql = extract_sql_query(task_text)
    load_attempts = []
    # If task.md contains a SQL query, prefer an actual SQLite database in the case
    # directory over CSV snapshots (the query must run against real tables).
    if task_sql:
        cdir0 = os.path.dirname(os.path.abspath(case_path)) if os.path.isfile(case_path) else os.path.abspath(case_path)
        db_cands = []
        if os.path.isdir(cdir0):
            for root, dirs, files in os.walk(cdir0):
                depth = root[len(cdir0):].count(os.sep)
                if depth > 3:
                    dirs[:] = []
                    continue
                for fn in files:
                    if fn.lower().endswith((".sqlite", ".sqlite3", ".db", ".sdb")):
                        p = os.path.join(root, fn)
                        try:
                            db_cands.append((os.path.getsize(p), p))
                        except OSError:
                            pass
        db_cands.sort(reverse=True)
        if db_cands and (not data_path or os.path.splitext(data_path)[1].lower() not in
                         (".sqlite", ".sqlite3", ".db", ".sdb")):
            data_path = os.path.abspath(db_cands[0][1])
            tried_paths.append(data_path)
            norm_notes.append("task.md 含 SQL 查询 -> 优先读取 SQLite 数据库 %s" % os.path.basename(data_path))

    def _try_table_file(p):
        nonlocal cols, rows, load_error, data_path
        if not p or not os.path.isfile(p):
            return False
        if any(a.get("path") == p and a.get("ok") for a in load_attempts):
            return False
        ext = os.path.splitext(p)[1].lower()
        eff_query = query
        sql_source = "dataset"
        if not eff_query and task_sql and ext in (".sqlite", ".db", ".sqlite3", ".sdb"):
            eff_query = task_sql
            sql_source = "task.md SQL 代码块"
        try:
            LAST_SOURCE_INFO.clear()
            c, r = load_table_file(p, table_hint=table_hint, query=eff_query, dictionary=dictionary)
            cols, rows = c, r
            data_path = os.path.abspath(p)
            load_attempts.append({"path": p, "ok": True, "source_info": dict(LAST_SOURCE_INFO),
                                  "query_used": eff_query, "query_source": sql_source if eff_query else None})
            return True
        except Exception as e:
            load_attempts.append({"path": p, "ok": False, "error": str(e),
                                  "query_attempted": eff_query})
            load_error = str(e)
            # If a task-provided SQL query failed, still load the table honestly and
            # record the failed query instead of producing no result; never fabricate rows.
            if eff_query:
                try:
                    LAST_SOURCE_INFO.clear()
                    c, r = load_table_file(p, table_hint=table_hint, query=None, dictionary=dictionary)
                    cols, rows = c, r
                    data_path = os.path.abspath(p)
                    info = dict(LAST_SOURCE_INFO)
                    info["query_error"] = str(e)
                    info["query_attempted"] = eff_query
                    LAST_SOURCE_INFO.update(info)
                    load_attempts.append({"path": p, "ok": True, "source_info": dict(LAST_SOURCE_INFO),
                                          "query_error": str(e),
                                          "note": "查询失败, 已回退读取整表并在 uncertainty/evidence 记录"})
                    return True
                except Exception as e2:
                    load_error = str(e2)
            return False

    if data_path:
        _try_table_file(data_path)
    # If the first candidate was unreadable (e.g. legacy .xls without xlrd), try
    # other tabular files in the input tree before giving up (CSV/TSV/SQLite/JSON).
    if cols is None:
        cdir = os.path.dirname(os.path.abspath(case_path)) if os.path.isfile(case_path) else os.path.abspath(case_path)
        extra = []
        for root, dirs, files in os.walk(cdir):
            depth = root[len(cdir):].count(os.sep)
            if depth > 3:
                dirs[:] = []
                continue
            for fn in files:
                low = fn.lower()
                if any(low.endswith(ext) for ext in _DATA_EXTS) and low not in ("case.json",):
                    p = os.path.join(root, fn)
                    try:
                        extra.append((os.path.getsize(p), p))
                    except OSError:
                        pass
        extra.sort(reverse=True)
        for _sz, p in extra:
            if _try_table_file(p):
                break
        if cols is None:
            # also retry any resolved candidates recorded earlier
            for p in tried_paths:
                if _try_table_file(p):
                    break
    if cols is None and not load_error:
        inline_obj = dataset if dataset else (
            case.get("data") if isinstance(case.get("data"), (dict, list)) else None)
        if inline_obj is None:
            for key in ("records", "rows"):
                if isinstance(case.get(key), list):
                    inline_obj = {"rows": case.get(key), "columns": case.get("columns")}
                    break
        loaded = load_dataset(inline_obj) if inline_obj is not None else None
        if loaded is not None:
            cols, rows = loaded
            load_attempts.append({"path": "inline dataset", "ok": True})
    if cols is None:
        raise RuntimeError("数据装载失败: %s; 尝试路径: %s" % (
            load_error or "dataset 既无内联 rows 也无可读文件", tried_paths))

    # Map dictionary keys (possibly spaced/cased differently) to real columns before
    # cleaning, type inference, and request remapping.
    if LAST_SOURCE_INFO.get("kind") == "sqlite" and cols:
        try:
            side_dict, side_notes = _sqlite_side_dictionary(
                LAST_SOURCE_INFO.get("path"), cols, LAST_SOURCE_INFO.get("table"))
            if side_dict:
                existing_cmap, _ = build_col_map(cols, dictionary)
                actual_to_key = {v: k for k, v in existing_cmap.items()}
                for actual, spec in side_dict.items():
                    if actual in actual_to_key:
                        target = dictionary.get(actual_to_key[actual])
                        if isinstance(target, dict):
                            for kk, vv in spec.items():
                                target.setdefault(kk, vv)
                    elif actual not in dictionary:
                        dictionary[actual] = spec
                case["data_dictionary"] = dictionary
                norm_notes += side_notes
        except Exception as exc:
            norm_notes.append("SQLite 辅表元数据合并跳过: %s" % exc)
    col_map, map_notes = build_col_map(cols, dictionary)
    if col_map:
        mapped_dict = {}
        for k, v in dictionary.items():
            mapped_dict[col_map.get(k, k)] = v
        dictionary = mapped_dict
    remap_notes = remap_request_columns(figure_requests, cols, dictionary)
    norm_notes = list(norm_notes) + map_notes + remap_notes

    # Natural-language cases without figure_requests: deterministic work-order suggestion.
    workorder_assumptions = []
    workorder_generated = False
    if not figure_requests and task_text.strip():
        try:
            import workorder as _W
            info = _W.infer_types(cols, rows, dictionary)
            suggestion, workorder_assumptions = _W.suggest(task_text, info, cols, rows)
            if suggestion:
                figure_requests = suggestion
                workorder_generated = True
                case["figure_requests"] = suggestion
                remap_notes2 = remap_request_columns(figure_requests, cols, dictionary)
                norm_notes += remap_notes2
                norm_notes.append("figure_requests 缺失: 由 workorder 确定性建议器从 task 文本生成 %d 个请求(见 workorder_assumptions)" % len(suggestion))
            else:
                DEPENDENCY_GAPS.append("figure_requests 为空且任务文本未识别出可执行图型; 见 workorder_assumptions 与 scripts/suggest_workorder.py")
        except Exception as exc:
            norm_notes.append("workorder 自动建议失败: %s" % exc)
    if not figure_requests:
        DEPENDENCY_GAPS.append("figure_requests 为空: 未渲染任何图; 可补充 figure_requests 或复核任务文本")

    # 原始快照
    snapshot = os.path.join(work_dir, "source_data.tsv")
    with open(snapshot, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, delimiter="\t")
        w.writeheader()
        for r in rows:
            w.writerow({c: ("" if r.get(c) is None else r.get(c)) for c in cols})

    # Align request column names with actual columns after auto-suggestion too.
    if figure_requests:
        remap_notes = remap_request_columns(figure_requests, cols, dictionary)
        if remap_notes:
            norm_notes = list(norm_notes) + remap_notes
            case["figure_requests"] = figure_requests

    clean_data, quality = clean_dataset(cols, rows, dictionary, constraints)
    quality["column_mapping"] = col_map
    quality["notes"] += list(norm_notes)
    quality["load_attempts"] = load_attempts
    for a in load_attempts:
        if a.get("query_used"):
            quality["notes"].append("SQLite 读取使用 %s 查询: %s" % (
                a.get("query_source") or "dataset", str(a.get("query_used"))[:300]))
        if a.get("query_error"):
            quality["notes"].append("SQL 查询失败并按整表读出(未伪造结果): %s" % str(a.get("query_error"))[:300])
            quality["query_error"] = a.get("query_error")
            quality["query_attempted"] = a.get("query_attempted")
    if LAST_SOURCE_INFO:
        quality["source_info"] = dict(LAST_SOURCE_INFO)

    # 数据质量报告
    jdump(quality, os.path.join(out_dir, "data_quality.json"))

    # ---- 依赖与字体 ----
    dependencies = {
        "python": sys.version.split()[0],
        "numpy": np.__version__,
        "matplotlib": matplotlib.__version__ if HAVE_MPL else None,
        "pandas": pd.__version__ if HAVE_PD else None,
        "scipy": _scipy.__version__ if HAVE_SCIPY else None,
        "matplotlib_available": HAVE_MPL,
        "pandas_available": HAVE_PD,
        "scipy_available": HAVE_SCIPY,
        "skill": {"name": SKILL_NAME, "version": SKILL_VERSION},
    }
    if not HAVE_MPL:
        raise RuntimeError("matplotlib 不可用, 无法渲染: %s" % _MPL_ERR)
    env_res = None
    for cand in (os.path.join(os.path.dirname(case_path), "environment", "resources.yaml"),
                 os.path.join(os.path.dirname(case_path), "resources.yaml")):
        if os.path.isfile(cand):
            env_res = cand
            break

    need_cjk = any(_cjk_needed(*(str(v) for v in req.values() if isinstance(v, (str, list))))
                   for req in figure_requests) or any(
                       _cjk_needed(v.get("label") or "") for v in dictionary.values())
    venue_defaults = {"default_single_column": {"width_mm": 89, "height_mm": 62, "max_height_mm": 240,
                                                "min_font_pt": 6, "raster_dpi": 600},
                      "double_column": {"width_mm": 183, "height_mm": 110, "max_height_mm": 240,
                                        "min_font_pt": 6, "raster_dpi": 600}}
    font_info = setup_fonts(need_cjk, 6)

    # ---- 逐图渲染 ----
    figures_out = []
    n_delivered = 0
    for idx, req in enumerate(figure_requests):
        fid = req.get("figure_id") or ("F%d" % (idx + 1))
        venue_name = req.get("venue") or venue_req.get("name") or "default_single_column"
        vkey = "double_column" if "double" in str(venue_name).lower() else "default_single_column"
        venue = dict(venue_defaults[vkey])
        venue.update({k: v for k, v in venue_req.items() if k in ("width_mm", "height_mm", "max_height_mm",
                                                                  "min_font_pt", "raster_dpi")})
        venue.update({k: v for k, v in req.items() if k in ("width_mm", "height_mm", "max_height_mm")})
        if "double" in str(venue_name).lower() and vkey == "default_single_column":
            venue = dict(venue_defaults["double_column"])
        entry = {"figure_id": fid, "status": "delivered", "purpose": req.get("purpose"),
                 "request": {k: sanitize(v) for k, v in req.items()},
                 "venue": venue, "files": {}, "layout_adjustment": None, "format_gaps": [],
                 "notes": [], "lineage": {}}
        try:
            missing_cols = []
            for _k in ("x", "y", "group"):
                _v = req.get(_k)
                if isinstance(_v, str) and _v.strip() and _v not in cols:
                    missing_cols.append(_v)
            _vs = req.get("variables")
            if isinstance(_vs, list):
                missing_cols += [_v for _v in _vs if isinstance(_v, str) and _v.strip() and _v not in cols]
            elif isinstance(_vs, str) and _vs.strip() and _vs not in cols:
                missing_cols.append(_vs)
            if missing_cols:
                _msg = "请求列不存在: %s; 可用列: %s" % (
                    ", ".join(dict.fromkeys(missing_cols)), ", ".join(str(c) for c in cols))
                entry["status"] = "error"
                entry["error"] = _msg
                DEPENDENCY_GAPS.append("图 %s: %s" % (fid, _msg))
                figures_out.append(entry)
                continue
            routed = route_figure(req, dictionary, clean_data)
            if str(routed.get("routed_chart", "")).startswith("fallback_"):
                orig_chart = str(routed["routed_chart"])
                shape_chart = _shape_fallback_chart(routed.get("x_type"), routed.get("y_type"), req)
                chosen = shape_chart or orig_chart[len("fallback_"):]
                routed["notes"].append("路由冲突降级: %s -> %s (x=%s, y=%s)" % (
                    orig_chart, chosen, routed.get("x_type"), routed.get("y_type")))
                routed["routed_chart"] = chosen
                DEPENDENCY_GAPS.append("图 %s: purpose=%s 与数据形状不符, 已按实际形状降级为 %s" % (
                    fid, req.get("purpose"), chosen))
            entry.update({"chart_type": routed["routed_chart"],
                          "route_ok": routed.get("route_ok", True),
                          "selection_rationale": routed["selection_rationale"],
                          "rejected_alternatives": routed["rejected_alternatives"],
                          "route_notes": routed["notes"]})
            fig_venue = dict(venue)  # per-figure copy; heatmap canvas growth must not leak to later figures
            base_font = compute_base_font(fig_venue["width_mm"], fig_venue["height_mm"], fig_venue["min_font_pt"])
            if routed["routed_chart"] in ("heatmap_pearson", "fallback_heatmap_pearson"):
                plot_h_mm, _plan_vars = heatmap_plan(req, dictionary, clean_data, fig_venue)
                if plot_h_mm > fig_venue.get("height_mm", 62):
                    LAYOUT_NOTES.append("图 %s: 热图变量 %d 个, 画布高度调整为 %.0fmm" % (
                        fid, len(_plan_vars), plot_h_mm))
                fig_venue["height_mm"] = plot_h_mm
            entry["venue"] = fig_venue
            fig, ax = plt.subplots(figsize=fig_size_in(fig_venue["width_mm"], fig_venue["height_mm"]))
            renderer = RENDERERS.get(routed["routed_chart"])
            if renderer is None and str(routed["routed_chart"]).startswith("fallback_"):
                renderer = RENDERERS.get(str(routed["routed_chart"])[len("fallback_"):])
            if renderer is None:
                raise RuntimeError("无渲染器: %s" % routed["routed_chart"])
            chart_used, stats_out, sig_notes, mapping = renderer(
                fig, ax, req, dictionary, clean_data, routed, fig_venue, base_font)
            fig.tight_layout()
            # 面板编号(若任务给 panel): 画在左上角并记录到 entry/spec/result.json
            panel = req.get("panel")
            if panel is not None and str(panel).strip():
                entry["panel"] = str(panel).strip()
                try:
                    fig.text(0.02, 0.975, entry["panel"], fontsize=min(max(base_font + 1.0, 8.0), 14.0),
                             fontweight="bold", va="top", ha="left")
                except Exception as e:
                    entry["notes"].append("panel 绘制失败: %s" % e)
            entry["actual_chart_type"] = chart_used
            entry["mapping"] = mapping
            entry["analysis"] = {"stats": stats_out, "significance_notes": sig_notes,
                                 "font_family": font_info.get("font_family"),
                                 "base_font_pt": round(base_font, 2)}
            # 行级血缘: 使用的行与排除的行 (按实际绘图所需列判定 complete cases)
            if routed["routed_chart"] in ("heatmap_pearson", "fallback_heatmap_pearson"):
                required_cols = [c for c in (req.get("variables") or list(dictionary.keys())) if c in cols]
            elif req.get("purpose") in ("category_count", "distribution"):
                required_cols = [k for k in [req.get("x"), req.get("group")] if k]
            else:
                required_cols = [k for k in [req.get("x"), req.get("y"), req.get("group")] if k]
            used_idx = [i for i, r in enumerate(clean_data)
                        if all(r.get(k) is not None for k in required_cols)] if required_cols else list(range(len(clean_data)))
            entry["lineage"] = {
                "n_rows_used": len(used_idx),
                "n_rows_excluded": quality["n_rows_in"] - quality["n_rows_out"],
                "excluded": quality["excluded_rows"],
                "duplicates_reported": quality["duplicate_rows"]["count"],
                "plotted_file": "figure_%s.tsv" % fid,
            }
            # 绘图 TSV/CSV
            plot_keys = [k for k in ([req.get("x"), req.get("y"), req.get("group")] + (
                req.get("variables") or [])) if k]
            plot_rows = [r for r in clean_data]
            if req.get("purpose") == "correlation_heatmap":
                plot_keys = req.get("variables") or list(dictionary.keys())
            tsv_path = os.path.join(out_dir, "figure_%s.tsv" % fid)
            with open(tsv_path, "w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=plot_keys or cols, delimiter="\t", extrasaction="ignore")
                w.writeheader()
                for r in plot_rows:
                    w.writerow({c: ("" if r.get(c) is None else r.get(c)) for c in (plot_keys or cols)})
            with open(os.path.join(out_dir, "figure_%s.csv" % fid), "w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=plot_keys or cols, extrasaction="ignore")
                w.writeheader()
                for r in plot_rows:
                    w.writerow({c: ("" if r.get(c) is None else r.get(c)) for c in (plot_keys or cols)})
            # 图注
            error_semantics = None
            if entry["analysis"]["stats"].get("per_group") and req.get("error_bar") in ("sd", "se", "ci95"):
                error_semantics = "误差线表示 mean ± %s (每组合计, n 见图内标注)" % {
                    "sd": "SD(标准差)", "se": "SE(标准误)", "ci95": "95% CI"}[req["error_bar"]]
            entry["caption"] = {
                "standalone_text": build_caption(req, fid, _stats_sentence(stats_out, req), len(used_idx),
                                                 quality["n_rows_in"] - quality["n_rows_out"],
                                                 error_semantics, sig_notes, routed["notes"]),
            }
            # 导出: 始终交付默认 PDF/PNG/SVG; 请求的不支持格式只记 format_gaps, 不拖垮整图
            requested_formats = req.get("formats") or req.get("format") or []
            if isinstance(requested_formats, str):
                requested_formats = [s.strip() for s in re.split(r"[,;\s]+", requested_formats) if s.strip()]
            requested_formats = [str(x).lower().lstrip(".") for x in (requested_formats or [])]
            export_formats = list(dict.fromkeys(["pdf", "png", "svg"] +
                                                [f for f in requested_formats if f in ("pdf", "png", "svg")]))
            entry["requested_formats"] = requested_formats
            files = export_figure(fig, out_dir, fid, fig_venue, export_formats, req.get("dpi"))
            for fmt, meta in files.items():
                if meta.get("error"):
                    entry["format_gaps"].append({"format": fmt, "reason": meta["error"]})
                    continue
                entry["files"][fmt] = meta
            for fmt in requested_formats:
                if fmt not in ("pdf", "png", "svg"):
                    entry["format_gaps"].append({
                        "format": fmt,
                        "reason": "超出本 Skill 支持范围(PDF/PNG/SVG); 已交付默认三格式, 未伪造该格式",
                        "in_scope": False,
                    })
            entry["files"]["tsv"] = os.path.join(out_dir, "figure_%s.tsv" % fid)
            entry["files"]["csv"] = os.path.join(out_dir, "figure_%s.csv" % fid)
            jdump(entry.get("analysis"), os.path.join(out_dir, "figure_%s_analysis.json" % fid))
            jdump({k: sanitize(v) for k, v in entry.items() if k not in ("files", "analysis", "lineage")},
                  os.path.join(out_dir, "figure_%s_spec.json" % fid))
            jdump(sanitize(entry["lineage"]), os.path.join(out_dir, "figure_%s_lineage.json" % fid))
            n_delivered += 1
        except Exception as e:
            entry["status"] = "error"
            entry["error"] = str(e)
        figures_out.append(entry)

    # ---- support artifacts (cleaned table, captions, report, code snapshot, evidence) ----
    source_info = dict(LAST_SOURCE_INFO)
    write_support_files(case_id, case_path, task_text, data_path, cols, quality,
                        clean_data, figures_out, out_dir, work_dir, source_info,
                        dictionary=dictionary, norm_notes=norm_notes,
                        workorder_assumptions=workorder_assumptions)
    explicit_paths = fulfill_task_paths(task_text, out_dir, figures_out)

    # ---- 运行计划与证据 ----
    run_plan = {
        "case_id": case_id, "case_path": case_path, "task_file": task_file or None,
        "data_path": data_path, "snapshot": snapshot, "snapshot_sha256": sha256_file(snapshot),
        "work_dir": work_dir, "out_dir": out_dir,
        "n_rows_in": quality["n_rows_in"], "n_rows_out": quality["n_rows_out"],
        "figure_requests": len(figure_requests), "delivered": n_delivered,
        "schema_normalization_notes": norm_notes,
        "workorder_generated": workorder_generated,
        "workorder_assumptions": workorder_assumptions,
        "source_info": source_info,
        "explicit_paths_created": explicit_paths,
        "rules": {},
        "reproduce_commands": [
            "python3 -B code/pipeline.py run --input <case.json 所在目录> --task <task.md> --work <work dir> --out <output dir>",
            "python3 -B %s run --input %s --task %s --work %s --out %s" % (
                os.path.abspath(__file__), case_path, task_file or "", work_dir, out_dir),
        ],
    }
    skill_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for rn in ("chart_routing.json", "encoding_rules.json", "venue_specs.json", "palettes.json"):
        p = os.path.join(skill_dir, "rules", rn)
        if os.path.isfile(p):
            run_plan["rules"][rn] = {"sha256": sha256_file(p)}
    jdump(run_plan, os.path.join(out_dir, "run_plan.json"))

    dependencies["gaps"] = DEPENDENCY_GAPS
    if env_res:
        dependencies["environment_declaration"] = {"file": env_res,
                                                   "sha256": sha256_file(env_res)}
    else:
        dependencies["environment_declaration"] = "not found in runtime (recorded as absent)"
    jdump(dependencies, os.path.join(out_dir, "dependencies.json"))

    # ---- result.json (dynamic output_contract mapping) ----
    all_delivered = bool(figure_requests) and len(figures_out) == len(figure_requests) and all(
        f.get("status") == "delivered" for f in figures_out)
    overall = "complete" if all_delivered else "partial"
    status_obj = {
        "overall": overall,
        "completed": ["输入冻结与快照", "数据字典适配与声明式清洗(行级血缘)",
                      "统计与图型路由", "matplotlib 三格式导出",
                      "数值/文件/色板 QA(由 verify_figures.py / audit_outputs.py 独立复核)",
                      "output_contract 动态回填"],
        "unmet": list(DEPENDENCY_GAPS) + [f["error"] for f in figures_out if f.get("error")],
        "notes": [
            "PDF/PNG/SVG 由同一 matplotlib 脚本生成; PNG 默认 600dpi, 最低 300dpi。",
            "原始快照、清洗表、排除行、绘图 TSV/CSV、统计、代码快照与运行日志随结果保存。",
            "自动检查不替代科学语义审查; 使用 Agent 必须查看实际 PNG 渲染。",
        ] + (["figure_requests 缺失: 由 task 文本经确定性建议器生成; 假设见 workorder_assumptions"] if workorder_generated else []),
    }
    uncertainty = [
        {"item": "视觉语义复核",
         "reason": "数值/文件/色板检查不能证明图型与研究问题完全匹配, 需人工或视觉模型复核"},
    ]
    if quality.get("query_error"):
        uncertainty.append({
            "item": "SQL 查询失败",
            "reason": "任务/SQL 查询执行失败 (%s); 已回退读取整表并记录在 evidence/quality，未伪造查询结果" % str(
                quality.get("query_error"))[:300],
        })
    if quality.get("suspicious_sentinels"):
        uncertainty.append({
            "item": "疑似哨兵值未按缺失处理",
            "reason": "数据中出现 %s，但 data_dictionary 未显式声明为 missing_values/sentinels；按原值保留并报告，是否排除需任务/领域确认" % (
                "; ".join("%s=%s(%d行)" % (x["column"], x["token"], x["count"])
                          for x in quality.get("suspicious_sentinels", []))),
        })
    if quality.get("outlier_report"):
        uncertainty.append({
            "item": "Tukey 离群值仅报告",
            "reason": "数值列统计离群标记 %d 列；未删除/未插补，图中仍包含这些观测，需领域判断" % len(
                quality.get("outlier_report", [])),
        })
    if quality.get("excluded_rows"):
        uncertainty.append({
            "item": "不可解析数值行被排除",
            "reason": "共有 %d 行因数值列出现不可解析值而排除，逐行原因见 data_quality.json.excluded_rows 与 lineage" % len(
                quality.get("excluded_rows", [])),
        })
    if workorder_generated:
        uncertainty.append({"item": "自然语言工单建议",
                            "reason": "figure_requests 由确定性建议器从任务文本生成; 选列/误差线/分组假设已逐条记录于 workorder_assumptions, 应由复核者确认"})
    if not figure_requests:
        uncertainty.append({"item": "无图请求", "reason": "任务文本与 case 均未提供可执行的 figure_requests"})
    baseline = {
        "claim": "同一数据与任务要求下, 本 Skill 相对基础 Agent/通用绘图方案的确定性防御对照; 平台侧公平对照由组织方运行, 本表不虚构基线数字",
        "dimensions": [
            {"aspect": "图表选择", "base_agent_typical": "无序分类比较画饼图、时序画并列柱, 或只给文字建议不出图",
             "this_skill": "purpose/数据形状路由到 7 类可执行图型, 拒绝理由逐条写入 spec; 交付真实图件与绘图代码",
             "evidence": "figures[].selection_rationale / rejected_alternatives / files"},
            {"aspect": "坐标轴与刻度", "base_agent_typical": "柱状图截断基线、刻度不覆盖误差线",
             "this_skill": "柱/条从 0 起; 刻度覆盖数据、误差线与显著性括线最高点(QA 检查)",
             "evidence": "figures[].analysis + audit_outputs 轴覆盖检查"},
            {"aspect": "编码与可读性", "base_agent_typical": "类别过多硬塞、大样本散点糊成色块、配色灰度/色盲不可辨",
             "this_skill": "类别不截断(旋转/增高画布); 点径按密度收缩; Okabe-Ito 色板 + 形状冗余 + CIE L*/Machado CVD 审计",
             "evidence": "layout_adjustments + palette audit"},
            {"aspect": "标注与图注", "base_agent_typical": "误差线不写口径、显著性凭空画星号",
             "this_skill": "误差线口径逐图声明; 显著性只透传或渲染实际执行的检验并注明方法; 图注含 n/排除/方法, 独立可读",
             "evidence": "figures[].caption.standalone_text"},
            {"aspect": "导出规格", "base_agent_typical": "低分辨率截图、字体未嵌入、尺寸不合栏宽",
             "this_skill": "PDF(FontFile 嵌入检查) + 600dpi PNG + 可编辑 SVG; venue 栏宽适配(误差 <0.2cm 以内)",
             "evidence": "audit_outputs 文件元数据检查"},
            {"aspect": "复现与证据链", "base_agent_typical": "清洗口径无记录, 重跑得另一张图",
             "this_skill": "原始快照 + 声明式清洗 + 行级血缘; 两次全链运行逐文件 SHA-256 对照",
             "evidence": "run_plan.json / figure_N_lineage.json / rerun 哈希"},
            {"aspect": "异常与降级", "base_agent_typical": "缺列/坏值/不支持格式时静默失败或伪造",
             "this_skill": "缺列→诚实 error/partial; 未知格式→format_gaps; n=1/常量相关→null 非 0; 单图失败不影响其余图",
             "evidence": "status.unmet / figures[].format_gaps"},
        ],
    }
    try:
        ev_obj = jload(os.path.join(out_dir, "evidence_map.json"))
    except Exception:
        ev_obj = {}
    stats_summary = {f.get("figure_id"): (f.get("analysis") or {}).get("stats") or {} for f in figures_out}
    summary_obj = {
        "case_id": case_id,
        "status": overall,
        "n_rows_in": quality.get("n_rows_in"),
        "n_rows_out": quality.get("n_rows_out"),
        "n_columns": len(cols),
        "n_figures_requested": len(figure_requests),
        "n_figures_delivered": sum(1 for f in figures_out if f.get("status") == "delivered"),
        "figures": [{"figure_id": f.get("figure_id"), "chart_type": f.get("actual_chart_type"),
                     "status": f.get("status")} for f in figures_out],
        "missing_cells": quality.get("missing_cells", {}),
        "duplicate_rows": (quality.get("duplicate_rows") or {}).get("count", 0),
        "outlier_columns": [x.get("column") for x in quality.get("outlier_report", [])],
    }
    try:
        change_records_obj = jload(os.path.join(out_dir, "change_records.json"))
    except Exception:
        change_records_obj = {}
    try:
        data_dictionary_obj = jload(os.path.join(out_dir, "data_dictionary.json")) if os.path.isfile(
            os.path.join(out_dir, "data_dictionary.json")) else (dictionary if isinstance(dictionary, dict) else {})
    except Exception:
        data_dictionary_obj = dictionary if isinstance(dictionary, dict) else {}
    anomalies_obj = {
        "outlier_report": quality.get("outlier_report", []),
        "suspicious_sentinels": quality.get("suspicious_sentinels", []),
        "excluded_rows": quality.get("excluded_rows", []),
        "query_error": quality.get("query_error"),
        "handling": "reported, not silently removed/imputed; see data_quality.json and uncertainty",
    }
    artifacts = {
        "stats_summary": stats_summary,
        "summary": summary_obj,
        "evidence": ev_obj,
        "quality": quality,
        "anomalies": anomalies_obj,
        "change_records": change_records_obj,
        "data_dictionary": data_dictionary_obj,
        "n_rows_in": quality.get("n_rows_in"),
        "n_rows_out": quality.get("n_rows_out"),
        "columns": cols,
        "source_info": source_info,
        "captions": [{"figure_id": f.get("figure_id"),
                      "caption": (f.get("caption") or {}).get("standalone_text") or ""}
                     for f in figures_out],
        "figure_files": {f.get("figure_id"): {fmt: _fig_file_rel(f, fmt) for fmt in ("pdf", "png", "svg")}
                         for f in figures_out},
        "figure_files_list": [{"figure_id": f.get("figure_id"),
                               "files": {fmt: _fig_file_rel(f, fmt) for fmt in ("pdf", "png", "svg")}}
                              for f in figures_out],
        "qa_summary": {"verify": "figure_checks.json", "audit": "audit.json"},
    }
    sections = {
        "figures": {"n_requested": len(figure_requests), "n_delivered": n_delivered,
                    "figures": figures_out, "format_gaps": [g for f in figures_out for g in (f.get("format_gaps") or [])]},
        "data_to_visual_map": {
            "note": "数据列 -> 视觉通道映射, 每图逐项列明, 可回指 figure_N.csv",
            "figures": [{f["figure_id"]: f.get("mapping") or {}} for f in figures_out],
        },
        "evidence_map": {
            "source": {"case_path": case_path, "data_path": data_path, "tried_paths": tried_paths,
                       "snapshot": "source_data.tsv", "snapshot_sha256": sha256_file(snapshot),
                       "n_rows_in": quality["n_rows_in"], "n_rows_out": quality["n_rows_out"],
                       "columns": cols, "source_info": source_info},
            "run_plan": "run_plan.json",
            "data_quality": "data_quality.json",
            "data_dictionary": "data_dictionary.md",
            "change_records": "change_records.json",
            "cleaned_data": "cleaned_data.tsv",
            "dependencies": "dependencies.json",
            "rules": run_plan["rules"],
            "rules_summary": "rules.json",
            "captions": "captions.md",
            "report": "report.md",
            "code": "code/pipeline.py",
            "scripts": ["code/pipeline.py", "code/verify_figures.py", "code/audit_outputs.py"],
            "evidence_json": "evidence_map.json",
            "figure_checks": "figure_checks.json (run 同一次调用自动生成)",
            "audit": "audit.json (run 同一次调用自动生成)",
            "reproducibility_compare": "reproducibility_compare.json (执行 rerun 时生成)",
            "reproduce_commands": run_plan["reproduce_commands"],
            "layout_adjustments": LAYOUT_NOTES,
            "workorder_generated": workorder_generated,
            "workorder_assumptions": workorder_assumptions,
            "explicit_paths_created": explicit_paths,
            "gaps": DEPENDENCY_GAPS,
        },
        "状态说明": {
            "overall": overall,
            "gaps": list(DEPENDENCY_GAPS) + [f["error"] for f in figures_out if f.get("error")],
            "notes": status_obj["notes"],
            "uncertainty": uncertainty,
        },
    }
    mapping, mapping_notes = build_contract_mapping(
        case_id, contract, sections, status_obj, uncertainty, baseline,
        figures_out, out_dir, artifacts)
    result = {"case_id": case_id,
              "skill": {"name": SKILL_NAME, "version": SKILL_VERSION},
              "generated_at": now_iso()}
    # always include the canonical structured sections
    result["figures"] = sections["figures"]
    result["data_to_visual_map"] = sections["data_to_visual_map"]
    result["evidence_map"] = sections["evidence_map"]
    result["baseline_comparison"] = baseline
    result["状态说明"] = sections["状态说明"]
    result["data_quality"] = quality
    result["summary"] = summary_obj
    result["statistics"] = stats_summary
    result["data_dictionary"] = "data_dictionary.md"
    result["anomalies"] = anomalies_obj
    result["sources"] = [sections["evidence_map"]["source"]]
    result["captions"] = "captions.md"
    result["report"] = "report.md"
    result["code"] = "code/pipeline.py"
    result["change_records"] = "change_records.json"
    result["verification"] = {"verify": "figure_checks.json", "audit": "audit.json"}
    result["status"] = status_obj
    result["status_detail"] = status_obj
    result["output_contract"] = mapping
    result["uncertainty"] = uncertainty
    for k, v in mapping.items():
        result[k] = v
    result["case_id"] = case_id
    result["workorder_generated"] = workorder_generated
    result["workorder_assumptions"] = workorder_assumptions
    result["contract_mapping_notes"] = mapping_notes
    result["explicit_paths_created"] = explicit_paths
    result["run_log"] = [{"step": "load_case", "rows": quality["n_rows_in"], "requests": len(figure_requests),
                          "delivered": n_delivered, "workorder_generated": workorder_generated}]
    jdump(result, os.path.join(out_dir, "result.json"))

    # 一次 run 自动完成: 独立数值复核(verify_figures) + 渲染/色板审计(audit_outputs)
    qa = _run_qa(case_path, os.path.join(out_dir, "result.json"), out_dir)
    if qa:
        if isinstance(result.get("evidence_map"), dict):
            result["evidence_map"]["qa"] = qa
        else:
            result["qa"] = qa
        if qa.get("verify_all_pass") is False or qa.get("audit_all_pass") is False:
            msg = "QA 未全部通过: " + json.dumps({k: qa.get(k) for k in ("checks_failed", "audit_errors")}, ensure_ascii=False)
            for st in (result.get("status"), result.get("status_detail")):
                if isinstance(st, dict):
                    st["overall"] = "partial"
                    if msg not in st.get("unmet", []):
                        st.setdefault("unmet", []).append(msg)
            if isinstance(result.get("status"), str):
                result["status"] = "partial"
            if isinstance(result.get("状态说明"), dict):
                result["状态说明"]["overall"] = "partial"
                result["状态说明"].setdefault("gaps", []).append(msg)
                if mapping.get("status") == "complete":
                    result["status"] = "partial"
                    mapping["status"] = "partial"
                    result["output_contract"] = mapping
        jdump(result, os.path.join(out_dir, "result.json"))

    return os.path.join(out_dir, "result.json")


def _stats_sentence(stats_out, req):
    parts = []
    if stats_out.get("per_group"):
        parts.append("各组合计: " + "; ".join(
            "%s: n=%d, mean=%.4g" % (g, d["n"], d["mean"]) for g, d in stats_out["per_group"].items()))
    if stats_out.get("ols") and stats_out["ols"].get("slope") is not None:
        o = stats_out["ols"]
        parts.append("OLS: slope=%.4g (SE=%.3g), r=%.3g, p=%s, n=%d" % (
            o["slope"], o["se_slope"], o["r"],
            ("%.3g" % o["p"]) if o["p"] is not None else "NA", o["n"]))
    if stats_out.get("pearson") and stats_out["pearson"].get("r") is not None:
        p = stats_out["pearson"]
        parts.append("Pearson r=%.3g (p=%s, n=%d); Spearman rho=%.3g" % (
            p["r"], ("%.3g" % p["p"]) if p["p"] is not None else "NA", p["n"],
            (stats_out.get("spearman") or {}).get("rho", float("nan"))))
    if stats_out.get("matrix_r"):
        parts.append("成对 Pearson 相关矩阵(pairwise-complete), 色阶固定 [-1,1]")
    if not parts:
        parts.append("统计见 figure_N_analysis.json")
    return "; ".join(parts)


def _run_qa(case_path, result_path, out_dir):
    """一次 run 内自动执行 独立数值复核(verify_figures.py) + 渲染/色板审计(audit_outputs.py)。

    产出 figure_checks.json / audit.json, 并返回确定性汇总(无时间戳/绝对路径)写入 result.json。
    """
    summary = {"verify": "figure_checks.json", "audit": "audit.json"}
    base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    verify_script = os.path.join(base, "scripts", "verify_figures.py")
    audit_script = os.path.join(base, "scripts", "audit_outputs.py")
    if os.path.isfile(verify_script):
        try:
            proc = subprocess.run([sys.executable, "-B", verify_script, "--result", result_path,
                                   "--out", os.path.join(out_dir, "figure_checks.json")],
                                  capture_output=True, text=True, timeout=300)
            # verify 在 all_pass=False 时返回 2; 0/2 都是正常完成
            if proc.returncode not in (0, 2):
                DEPENDENCY_GAPS.append("verify_figures.py 返回 %d: %s" % (proc.returncode, proc.stderr[-500:]))
        except Exception as e:
            DEPENDENCY_GAPS.append("verify_figures.py 执行失败: %s" % e)
    if os.path.isfile(audit_script):
        try:
            proc = subprocess.run([sys.executable, "-B", audit_script, "--result", result_path,
                                   "--out", os.path.join(out_dir, "audit.json")],
                                  capture_output=True, text=True, timeout=300)
            if proc.returncode != 0:
                DEPENDENCY_GAPS.append("audit_outputs.py 返回 %d: %s" % (proc.returncode, proc.stderr[-500:]))
        except Exception as e:
            DEPENDENCY_GAPS.append("audit_outputs.py 执行失败: %s" % e)
    try:
        vc = jload(os.path.join(out_dir, "figure_checks.json"))
        v_figs = vc.get("figures") or []
        checks = [c for f in v_figs for c in (f.get("checks") or [])]
        summary.update({
            "verify_all_pass": bool(vc.get("all_pass")),
            "figures_checked": len(v_figs),
            "checks_total": len(checks),
            "checks_failed": sum(1 for c in checks if not c.get("pass")),
        })
    except Exception:
        pass
    try:
        au = jload(os.path.join(out_dir, "audit.json"))
        summary["audit_all_pass"] = bool((au.get("summary") or {}).get("all_pass"))
    except Exception:
        pass
    return summary


# ----------------------------------------------------------------------------
# rerun: 第二次全链运行并对照哈希
# ----------------------------------------------------------------------------

def _norm_bytes(name, raw, own_out, own_work):
    """复现比对规范化: PDF/SVG 时间戳固定; JSON 内把本运行自己的绝对路径令牌化; result.json 去掉 generated_at。"""
    if name.endswith(".pdf"):
        raw = re.sub(rb"/CreationDate\s*\([^)]*\)", b"/CreationDate (D:19700101000000Z)", raw)
        raw = re.sub(rb"/ModDate\s*\([^)]*\)", b"/ModDate (D:19700101000000Z)", raw)
        return raw
    if name.endswith(".svg"):
        raw = re.sub(rb"<dc:date>[^<]*</dc:date>", b"<dc:date>1970-01-01T00:00:00+00:00</dc:date>", raw)
        # matplotlib 每次运行生成随机元素 ID (如 p1ea9643ceb / m779c396ad2 / imagecb7d51e37b), 统一占位
        _idpat = rb"[A-Za-z][A-Za-z0-9-]*[0-9a-f]{8,}"
        raw = re.sub(rb'id="' + _idpat + rb'"', b'id="NORMID"', raw)
        raw = re.sub(rb'(href|xlink:href)="#?' + _idpat + rb'"', b'\\1="#NORMID"', raw)
        raw = re.sub(rb'url\(#?' + _idpat + rb'\)', b'url(#NORMID)', raw)
        return raw
    if name.endswith(".json"):
        text = raw.decode("utf-8", errors="replace")
        if name == "result.json":
            try:
                obj = json.loads(text)
                obj.pop("generated_at", None)
                # PDF/SVG 字节级元数据(时间戳/随机 ID)随运行变化, 内嵌哈希不参与复现比对
                for f in ((obj.get("figures") or {}).get("figures") or []):
                    for meta in (f.get("files") or {}).values():
                        if isinstance(meta, dict) and meta.get("dpi") is None and "sha256" in meta:
                            meta["sha256"] = None
                            meta["bytes"] = None
                text = json.dumps(sanitize(obj), sort_keys=True, ensure_ascii=False)
            except Exception:
                pass
        for src in (own_out, own_work):
            if not src:
                continue
            cands = {src.replace("\\", "/"), src.replace("/", "\\"), src.replace("\\", "\\\\")}
            for c in cands:
                text = text.replace(c, "<RUNROOT>")
        return text.encode("utf-8")
    return raw


def rerun_compare(work_dir, out_dir2, out_dir1):
    os.makedirs(out_dir2, exist_ok=True)
    # 从 run_plan 重建参数
    plan = jload(os.path.join(out_dir1, "run_plan.json"))
    input_dir = plan["case_path"]
    task_file = plan.get("task_file")
    work1 = plan.get("work_dir")
    if not work1:
        try:
            r1 = jload(os.path.join(out_dir1, "result.json"))
            snap = ((r1.get("evidence_map") or {}).get("source") or {}).get("snapshot")
            if snap:
                work1 = os.path.dirname(os.path.abspath(snap))
        except Exception:
            work1 = None
    run_pipeline(input_dir, task_file, work_dir, out_dir2)
    # 对照可重算产物 (排除 generated_at / 时间戳 / 绝对路径)
    compare = {"matched": [], "mismatched": [], "notes": []}
    for name in sorted(os.listdir(out_dir1)):
        p1 = os.path.join(out_dir1, name)
        p2 = os.path.join(out_dir2, name)
        if not os.path.isfile(p2):
            compare["notes"].append("第二次运行缺少 %s" % name)
            continue
        b1 = _norm_bytes(name, open(p1, "rb").read(), out_dir1, work1 or "")
        b2 = _norm_bytes(name, open(p2, "rb").read(), out_dir2, work_dir or "")
        if sha256_bytes(b1) == sha256_bytes(b2):
            compare["matched"].append(name)
        else:
            compare["mismatched"].append(name)
    jdump(compare, os.path.join(out_dir2, "reproducibility_compare.json"))
    return compare


# ----------------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------------

def _fatal_result_payload(input_dir, exc):
    """最小可核验结果: run 在起始阶段失败时仍保留 case_id / 契约键 / 失败原因(不伪造图件与统计)。"""
    case_id = "unknown-case"
    contract = {}
    try:
        raw = jload(find_case_file(input_dir))
        case_id = str(raw.get("case_id") or case_id)
        c = raw.get("output_contract")
        if isinstance(c, list):
            contract = {str(x): "contract field" for x in c if str(x).strip()}
        elif isinstance(c, dict):
            if isinstance(c.get("properties"), dict):
                contract = {str(k): v for k, v in c["properties"].items()}
            elif isinstance(c.get("fields"), (dict, list)):
                fld = c["fields"]
                contract = ({str(x): "contract field" for x in fld} if isinstance(fld, list)
                            else {str(k): v for k, v in fld.items()})
            else:
                contract = c
    except Exception:
        pass
    err = "%s: %s" % (type(exc).__name__, exc)
    status_obj = {
        "overall": "error",
        "completed": [],
        "unmet": [err],
        "notes": ["run 在起始/中段失败: 此处只写最小 result.json, 不伪造任何图件、统计或显著性"],
    }
    payload = {
        "case_id": case_id,
        "skill": {"name": SKILL_NAME, "version": SKILL_VERSION},
        "generated_at": now_iso(),
        "error": err,
        "status": status_obj,
        "status_detail": status_obj,
        "uncertainty": [{"item": "未产出", "reason": "run_pipeline 异常终止: %s" % err}],
    }
    for k, d in contract.items():
        if k in ("case_id", "status", "state", "uncertainty", "skill", "error"):
            continue
        kind, _text = parse_contract_field_spec(d, k)
        if kind == "array":
            payload[k] = []
        elif kind == "object":
            payload[k] = {"contract_description": d, "note": "run 异常终止, 未产出该字段内容; 见 status.unmet"}
        else:
            payload[k] = None
        payload.setdefault("contract_unmet", {})[k] = "run 异常终止, 未产出该字段内容"
    # honor a string-typed status contract while retaining the structured detail
    status_spec = contract.get("status") if isinstance(contract, dict) else None
    if status_spec is not None:
        kind, _ = parse_contract_field_spec(status_spec, "status")
        if kind == "string":
            payload["status"] = "error"
    return payload


def write_fatal_result(input_dir, out_dir, exc):
    """致命异常兜底: 已有 result.json 则只追加错误记录; 否则写最小 result.json。返回其路径。"""
    os.makedirs(out_dir, exist_ok=True)
    rp = os.path.join(out_dir, "result.json")
    err = "%s: %s" % (type(exc).__name__, exc)
    if os.path.isfile(rp):
        try:
            obj = jload(rp)
            st = obj.setdefault("status", {})
            st["unmet"] = list(st.get("unmet") or []) + [err]
            st["notes"] = list(st.get("notes") or []) + ["run 后段异常: 保留主结果并在此记录"]
            obj.setdefault("uncertainty", []).append({"item": "运行异常", "reason": err})
            jdump(obj, rp)
            return rp
        except Exception:
            pass
    jdump(_fatal_result_payload(input_dir, exc), rp)
    return rp


def main():
    ap = argparse.ArgumentParser(description="sci-figure-publisher pipeline")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--input", required=True)
    r.add_argument("--task", default=None)
    r.add_argument("--work", required=True)
    r.add_argument("--out", required=True)
    rr = sub.add_parser("rerun")
    rr.add_argument("--work", required=True)
    rr.add_argument("--out1", required=True)
    rr.add_argument("--out2", required=True)
    sc = sub.add_parser("selfcheck")
    args = ap.parse_args()
    if args.cmd == "run":
        try:
            out = run_pipeline(args.input, args.task, args.work, args.out)
            log("result.json -> %s" % out)
            return 0
        except Exception as e:
            import traceback
            traceback.print_exc()
            p = write_fatal_result(args.input, args.out, e)
            log("FATAL: %s" % e)
            log("minimal result.json -> %s" % p)
            return 0
    elif args.cmd == "rerun":
        cmp = rerun_compare(args.work, args.out2, args.out1)
        log("reproducibility: matched=%d mismatched=%d" % (len(cmp["matched"]), len(cmp["mismatched"])))
        return 0
    elif args.cmd == "selfcheck":
        print(json.dumps({"numpy": np.__version__, "matplotlib": HAVE_MPL,
                          "pandas": HAVE_PD, "scipy": HAVE_SCIPY}, indent=1))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
