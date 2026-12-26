#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Deterministic natural-language -> figure-workorder suggester.

Used when a case has only task text and no explicit ``figure_requests``.
It reads the actual columns / dictionary, resolves columns in the order and
clause in which they are mentioned, routes multiple requests (comparison,
correlation/heatmap, trend, distribution, composition, count), and returns
every assumption for audit.  It never invents columns or values.
"""
from __future__ import annotations

import math
import re


def is_number(value) -> bool:
    try:
        return math.isfinite(float(str(value).strip()))
    except (TypeError, ValueError):
        return False


def normalize_token(text) -> str:
    return re.sub(r"[^0-9a-zA-Z\u4e00-\u9fff]+", "", str(text or "")).lower()


def _alias_list(col, entry):
    aliases = [str(col), str(entry.get("label") or col)]
    for a in list(aliases):
        a = a.replace("_", " ")
        aliases.append(a)
        aliases.append(a.replace("-", " "))
        # "Petal length (cm)" -> "Petal length" / "抗压强度(MPa)" -> "抗压强度"
        trimmed = re.sub(r"\s*[\(（].*?[\)）]\s*", "", str(a)).strip()
        if trimmed:
            aliases.append(trimmed)
    seen = []
    for a in sorted(set(x for x in aliases if x), key=len, reverse=True):
        if a not in seen:
            seen.append(a)
    return seen


def resolve_columns(text: str, info: dict) -> list:
    """Columns mentioned in text, sorted by first occurrence in the text."""
    text = str(text or "")
    low = text.lower()
    norm_text = normalize_token(text)
    hits = []
    for order_idx, (col, entry) in enumerate(info.items()):
        best = None
        for alias in _alias_list(col, entry):
            pos = low.find(alias.lower())
            if pos >= 0:
                best = pos if best is None else min(best, pos)
            else:
                na = normalize_token(alias)
                if na:
                    p2 = norm_text.find(na)
                    if p2 >= 0:
                        # approximate position in normalized space; good enough for ordering
                        best = p2 if best is None else min(best, p2)
        if best is not None:
            hits.append((best, order_idx, col))
    hits.sort(key=lambda x: (x[0], x[1]))
    return [c for _, _, c in hits]


def infer_types(columns, rows, dictionary) -> dict:
    """Infer type/label/unit/discreteness; dictionary declarations win."""
    info = {}
    for col in columns:
        spec = dictionary.get(col) if isinstance(dictionary, dict) and isinstance(dictionary.get(col), dict) else {}
        decl = str(spec.get("type") or "").strip().lower()
        entry = {
            "label": str(spec.get("label") or col),
            "unit": str(spec.get("unit") or ""),
            "allowed_values": spec.get("allowed_values"),
            "discrete": False,
        }
        values = [r.get(col) for r in rows if r.get(col) not in (None, "", "NA", "na", "NaN", "nan", "null", "None")]
        numeric_ratio = (sum(is_number(v) for v in values) / len(values)) if values else 0
        uniq = len({str(v) for v in values})
        if decl in ("numeric", "integer", "float"):
            decl = "continuous"
        if decl in ("continuous", "categorical", "temporal", "datetime", "date", "key", "ordinal"):
            if decl in ("datetime", "date"):
                entry["type"] = "temporal"
            else:
                entry["type"] = decl
        else:
            date_like = bool(values) and all(
                re.match(r"^\d{4}[-/]\d{1,2}[-/]\d{1,2}", str(v).strip()) for v in values[:30])
            if date_like:
                entry["type"] = "temporal"
            elif numeric_ratio >= 0.8:
                # A few integer-coded levels are categorical unless the dictionary
                # explicitly declares the column continuous.
                if uniq <= 6 and all(float(str(v)) == int(float(str(v))) for v in values if is_number(v)):
                    entry["type"] = "categorical"
                else:
                    entry["type"] = "continuous"
            elif values and uniq <= max(12, len(values) // 5):
                entry["type"] = "categorical"
            else:
                entry["type"] = "key"
        # A numeric column with a small closed set of repeated values can act as
        # a discrete grouping factor (e.g. Concrete Age: 9-13 levels, 1030 rows),
        # while still being usable as a continuous x/y in scatter/trend plots.
        if entry["type"] == "continuous" and values and numeric_ratio >= 0.8:
            if 1 < uniq <= 30 and uniq < 0.7 * len(values):
                entry["discrete"] = True
        info[col] = entry
    return info


KEYWORDS = [
    ("comparison", ["比较", "差异", "对比", "组间", "各组", "不同", "高于", "低于",
                    "箱线", "箱形", "柱状", "条形",
                    "comparison", "compare", "versus", " vs", "difference", "across",
                    "boxplot", "box plot", "bar chart", "error bar"]),
    ("correlation", ["相关", "关联", "关系", "回归", "散点", "拟合", "correlation",
                     "correlate", "association", "relationship", "regression", "scatter",
                     "against"]),
    ("heatmap", ["热图", "相关矩阵", "变量间相关", "全部变量", "全部特征", "所有变量",
                 "heatmap", "correlation matrix", "all variables"]),
    ("trend", ["趋势", "随时间", "时间变化", "随日期", "逐日", "纵向", "trend",
               "over time", "longitudinal", "time series"]),
    ("distribution", ["分布", "直方", "频数", "distribution", "histogram", "spread"]),
    ("composition", ["构成", "占比", "组成", "比例", "composition", "proportion", "share"]),
    ("category_count", ["计数", "频数", "count", "数量"]),
]


def _sentences(text: str) -> list:
    # keep SQL code blocks out of natural-language sentences where possible
    t = re.sub(r"```.*?```", " ", str(text or ""), flags=re.S)
    parts = re.split(r"(?<=[。！？!?；;])\s*|\n+", t)
    return [p.strip() for p in parts if p and p.strip()]


def _clauses(sentence: str) -> list:
    return [c.strip() for c in re.split(r"[，,；;]\s*", sentence) if c.strip()]


def _has_any(text: str, words) -> bool:
    low = str(text or "").lower()
    return any(w.lower() in low for w in words)


GROUP_PHRASE = r"按|分组|分色|着色|各组|每个|不同|by\s|group|across|vs\b|versus"


def suggest(text: str, info: dict, columns, rows=None):
    """Return (figure_requests, assumptions). Deterministic; no random choices."""
    text = str(text or "")
    text_clean = re.sub(r"```.*?```", " ", text, flags=re.S)
    all_low = text_clean.lower()
    continuous = [c for c, e in info.items() if e["type"] == "continuous"]
    categorical = [c for c, e in info.items() if e["type"] == "categorical"]
    temporal = [c for c, e in info.items() if e["type"] == "temporal"]
    discrete = [c for c, e in info.items() if e.get("discrete")]
    group_pool = categorical + [c for c in discrete if c not in categorical]
    assumptions = []
    global_mentions = resolve_columns(text_clean, info)

    def named_in(ctx, pool):
        return [c for c in resolve_columns(ctx, info) if c in pool]

    def clauses_for(words):
        out = []
        for sent in _sentences(text_clean):
            for cl in _clauses(sent):
                if _has_any(cl, words):
                    out.append(cl)
        return out

    def group_phrase_in(ctx):
        return bool(re.search(GROUP_PHRASE, ctx, re.I))

    def parse_error_bar(ctx):
        if re.search(r"标准误|\bSE\b|SEM|standard error", ctx, re.I):
            return "se", "文本明确提到标准误(SE)"
        if re.search(r"置信区间|95\s*%|\bCI\b|confidence interval", ctx, re.I):
            return "ci95", "文本明确提到置信区间(CI)"
        if re.search(r"标准差|\bSD\b|standard deviation", ctx, re.I):
            return "sd", "文本明确提到标准差(SD)"
        if re.search(r"误差线|误差棒|error\s*bar|uncertainty", ctx, re.I):
            return "ci95", "文本要求说明误差线但未指定口径 -> 默认 mean ± 95% t CI"
        return None, None

    # Find purposes with clauses; preserve order of first keyword occurrence in text.
    found = []
    for purpose, words in KEYWORDS:
        cls = clauses_for(words)
        if not cls and purpose == "trend":
            m_trend = re.search(r"随.{0,16}(?:变化|增加|降低|上升|下降|增长|减少|改变)", text_clean)
            if m_trend:
                snippet = m_trend.group(0)
                cls = [c for s in _sentences(text_clean) for c in _clauses(s) if snippet in c] or [snippet]
        if not cls:
            # fallback to full sentences (covers long sentences without comma)
            cls = [s for s in _sentences(text_clean) if _has_any(s, words)]
        if cls or _has_any(text_clean, words):
            ctx = " ".join(cls) if cls else text_clean
            pos = all_low.find(words[0].lower())
            for w in words:
                p = all_low.find(w.lower())
                if p >= 0:
                    pos = p if pos < 0 else min(pos, p)
            found.append((pos if pos >= 0 else 10 ** 6, purpose, ctx, cls))
    found.sort(key=lambda x: x[0])

    has_heatmap = any(p == "heatmap" for _, p, _, _ in found)
    # Build ordered unique purposes.  A heatmap request that names no specific pair
    # satisfies the generic correlation intent; a named pair still gets a scatter.
    corr_clauses = clauses_for(dict(KEYWORDS)["correlation"])
    corr_named_pair = False
    for cl in corr_clauses:
        cont_here = [c for c in resolve_columns(cl, info) if c in continuous]
        if len(cont_here) >= 2:
            corr_named_pair = True
    ordered = []
    seen = set()
    for pos, p, ctx, cls in found:
        if p == "heatmap":
            p2 = "correlation_heatmap"
        elif p == "correlation":
            p2 = "correlation"
        else:
            p2 = p
        if has_heatmap and p2 == "correlation" and not corr_named_pair:
            continue
        if p2 in seen:
            continue
        if p2 == "correlation" and has_heatmap and any(x[2] == "correlation_heatmap" for x in ordered):
            # both heatmap and explicit named pair: keep scatter too
            pass
        seen.add(p2)
        ordered.append((pos, p2, ctx, cls))

    figures = []
    fid = 0
    for pos, purpose, ctx, cls in ordered:
        ctx_mentions = resolve_columns(ctx, info)
        if purpose == "comparison":
            if not continuous or not group_pool:
                assumptions.append("识别到比较意图, 但缺少可用的分组列/连续列, 跳过")
                continue
            # Locate the comparison clause for this purpose (may differ from ctx if
            # multiple purposes share one sentence).
            cmp_clauses = clauses_for(dict(KEYWORDS)["comparison"])
            cmp_ctx = " ".join(cmp_clauses) if cmp_clauses else ctx
            cmp_mentions = resolve_columns(cmp_ctx, info)
            # group column: named categorical/discrete column first, else true categorical
            x_col = next((c for c in cmp_mentions if c in group_pool), None)
            if x_col is None:
                x_col = next((c for c in ctx_mentions if c in group_pool), None)
            if x_col is None:
                x_col = categorical[0] if categorical else (discrete[0] if discrete else None)
            if x_col is None:
                assumptions.append("比较意图未找到可用分组列; 跳过")
                continue
            named_y = [c for c in cmp_mentions if c in continuous and c != x_col]
            if named_y:
                y_list = named_y[:4]  # one comparison figure per explicitly named outcome
            else:
                y_list = [c for c in continuous if c != x_col][:1]
            if not y_list:
                assumptions.append("比较意图未找到连续 y 列; 跳过")
                continue
            if x_col in discrete and x_col not in categorical:
                assumptions.append("分组列 %s 为少数离散数值(%d 个水平), comparison 按分组因子处理" % (
                    x_col, len({str(r.get(x_col)) for r in (rows or []) if r.get(x_col) is not None})))

            def render_label(col):
                return (info.get(col) or {}).get("label") or col

            def unit_of(col):
                return (info.get(col) or {}).get("unit") or ""

            eb, eb_reason = parse_error_bar(cmp_ctx + " " + ctx)
            if not eb:
                eb, eb_reason = parse_error_bar(text_clean)
            sig_text = cmp_ctx + " " + ctx + " " + " ".join(corr_clauses)
            wants_sig = bool(re.search(r"显著性|显著差异|显著不同|significant|significance|p\s*[<≤]", sig_text, re.I))
            for y_col in y_list:
                fid += 1
                req = {
                    "figure_id": "F%d" % fid, "purpose": "comparison",
                    "chart_hint": "bar" if eb else "comparison_auto",
                    "x": x_col, "y": y_col,
                    "x_label": render_label(x_col), "y_label": render_label(y_col),
                    "unit": unit_of(y_col),
                    "title": "%s按%s比较" % (render_label(y_col), render_label(x_col)),
                }
                if eb:
                    req["error_bar"] = eb
                    assumptions.append("F%d: 误差线口径=%s (%s)" % (fid, eb, eb_reason))
                else:
                    assumptions.append("F%d: 未声明误差线口径 -> comparison_auto 展示原始分布/中位点, 不虚构误差线" % fid)
                if wants_sig:
                    req["significance"] = True
                    assumptions.append("F%d: 任务要求显著性 -> 流水线实际执行检验并注明方法(不预造星号)" % fid)
                figures.append(req)
        elif purpose == "correlation_heatmap":
            heat_clauses = clauses_for(dict(KEYWORDS)["heatmap"])
            hctx = " ".join(heat_clauses) if heat_clauses else ctx
            h_mentions = [c for c in resolve_columns(hctx, info) if c in continuous]
            variables = h_mentions if len(h_mentions) >= 2 else continuous
            if len(variables) < 2:
                assumptions.append("识别到热图意图但连续变量不足 2 个, 跳过")
                continue
            fid += 1
            figures.append({
                "figure_id": "F%d" % fid, "purpose": "correlation_heatmap",
                "chart_hint": "heatmap", "variables": variables,
                "title": "变量间 Pearson 相关矩阵",
            })
            assumptions.append("F%d: 相关矩阵热图变量=%s (%s)" % (
                fid, variables, "任务点名" if h_mentions else "全部连续列"))
            assumptions.append("F%d: 热图使用 pairwise-complete Pearson, 色阶固定 [-1,1]" % fid)
        elif purpose == "correlation":
            corr_ctx = " ".join(corr_clauses) if corr_clauses else ctx
            c_mentions = resolve_columns(corr_ctx, info)
            named_cont = [c for c in c_mentions if c in continuous]
            if len(named_cont) >= 2:
                x_col, y_col = named_cont[0], named_cont[1]
            else:
                g_named_cont = [c for c in global_mentions if c in continuous]
                if len(g_named_cont) >= 2:
                    x_col, y_col = g_named_cont[0], g_named_cont[1]
                elif len(continuous) >= 2:
                    x_col, y_col = continuous[0], continuous[1]
                else:
                    assumptions.append("识别到相关意图但连续变量不足 2 个, 跳过")
                    continue
            if x_col == y_col:
                alt = [c for c in continuous if c != x_col]
                if not alt:
                    assumptions.append("相关关系两变量相同且无其他连续列, 跳过")
                    continue
                y_col = alt[0]
            # group choice: local phrase with categorical/discrete, explicit global "按 X",
            # else default to a true categorical column if it is mentioned in the task.
            group = None
            local_group = next((c for c in c_mentions if c in group_pool), None)
            if local_group and group_phrase_in(corr_ctx):
                group = local_group
            if group is None:
                for c in global_mentions:
                    if c in categorical:
                        pat = r"(?:按|分组|分色|着色|各组|by|group(?:ed)?\s+by)\s*[`'\"]?%s" % re.escape(str(c))
                        if re.search(pat, text_clean, re.I):
                            group = c
                            break
            if group is None and categorical and any(c in global_mentions for c in categorical):
                group = categorical[0]
            if group is None and local_group and local_group in discrete and re.search(r"按|分组|分色|着色", corr_ctx, re.I):
                group = local_group
            fid += 1
            req = {
                "figure_id": "F%d" % fid, "purpose": "correlation", "chart_hint": "scatter",
                "x": x_col, "y": y_col,
                "x_label": (info.get(x_col) or {}).get("label") or x_col,
                "y_label": (info.get(y_col) or {}).get("label") or y_col,
                "x_unit": (info.get(x_col) or {}).get("unit") or "",
                "unit": (info.get(y_col) or {}).get("unit") or "",
                "title": "%s与%s的关系" % (
                    (info.get(x_col) or {}).get("label") or x_col,
                    (info.get(y_col) or {}).get("label") or y_col),
            }
            if group:
                req["group"] = group
                req["group_label"] = (info.get(group) or {}).get("label") or group
                req["fit_group"] = True
                assumptions.append("F%d: 按 %s 分组/分色并分组拟合(含 95%% 置信带); 统计同时给总体 Pearson/Spearman" % (
                    fid, group))
            else:
                assumptions.append("F%d: 散点图 x=%s, y=%s, 总体 OLS 拟合+95%% CI; 拒绝折线(无序观测不连线)" % (
                    fid, x_col, y_col))
            figures.append(req)
        elif purpose == "trend":
            pool = temporal or continuous
            trend_clauses = clauses_for(dict(KEYWORDS)["trend"])
            tctx = " ".join(trend_clauses) if trend_clauses else ctx
            t_mentions = resolve_columns(tctx, info)
            if not pool or not continuous:
                assumptions.append("识别到趋势意图但缺少时间/连续列, 跳过")
                continue
            x_col = next((c for c in t_mentions if c in pool), None) or pool[0]
            y_candidates = [c for c in t_mentions if c in continuous and c != x_col]
            if not y_candidates:
                y_candidates = [c for c in continuous if c != x_col]
            if not y_candidates:
                assumptions.append("趋势图缺少可与 x 区分的连续 y 列, 跳过")
                continue
            y_col = y_candidates[0]
            fid += 1
            req = {
                "figure_id": "F%d" % fid, "purpose": "trend", "chart_hint": "line",
                "x": x_col, "y": y_col,
                "x_label": (info.get(x_col) or {}).get("label") or x_col,
                "y_label": (info.get(y_col) or {}).get("label") or y_col,
                "unit": (info.get(y_col) or {}).get("unit") or "",
                "title": "%s随%s变化" % ((info.get(y_col) or {}).get("label") or y_col,
                                           (info.get(x_col) or {}).get("label") or x_col),
            }
            g = next((c for c in t_mentions if c in group_pool), None)
            if g and group_phrase_in(tctx):
                req["group"] = g
            if re.search(r"log|对数|指数", tctx, re.I):
                req["log_y"] = True
                assumptions.append("F%d: 任务提到对数/指数尺度 -> 请求 log_y (流水线校验全正且跨≥2数量级)" % fid)
            figures.append(req)
            assumptions.append("F%d: 趋势图按真实有序 x 连线; 拒绝并列柱" % fid)
        elif purpose == "distribution":
            dist_clauses = clauses_for(dict(KEYWORDS)["distribution"])
            dctx = " ".join(dist_clauses) if dist_clauses else ctx
            d_mentions = resolve_columns(dctx, info)
            if not continuous:
                assumptions.append("识别到分布意图但无连续列, 跳过")
                continue
            x_col = next((c for c in d_mentions if c in continuous), None) or continuous[0]
            fid += 1
            req = {
                "figure_id": "F%d" % fid, "purpose": "distribution",
                "x": x_col, "x_label": (info.get(x_col) or {}).get("label") or x_col,
                "title": "%s的分布" % ((info.get(x_col) or {}).get("label") or x_col),
            }
            g = next((c for c in d_mentions if c in group_pool), None)
            if g and group_phrase_in(dctx):
                req["group"] = g
            figures.append(req)
            assumptions.append("F%d: 分布图使用直方图+KDE; 拒绝饼图" % fid)
        elif purpose == "composition":
            comp_clauses = clauses_for(dict(KEYWORDS)["composition"])
            cctx = " ".join(comp_clauses) if comp_clauses else ctx
            c_mentions = resolve_columns(cctx, info)
            x_col = next((c for c in c_mentions if c in categorical), None) or (categorical[0] if categorical else None)
            if not x_col:
                assumptions.append("识别到构成意图但无分类列, 跳过")
                continue
            fid += 1
            figures.append({
                "figure_id": "F%d" % fid, "purpose": "composition",
                "chart_hint": "count", "x": x_col,
                "x_label": (info.get(x_col) or {}).get("label") or x_col,
                "title": "%s构成" % ((info.get(x_col) or {}).get("label") or x_col),
            })
            assumptions.append("F%d: 构成/计数按源数据直接聚合, 不截断类别" % fid)
        elif purpose == "category_count":
            c_mentions = resolve_columns(ctx, info)
            x_col = next((c for c in c_mentions if c in categorical), None) or (categorical[0] if categorical else None)
            if not x_col:
                continue
            fid += 1
            figures.append({
                "figure_id": "F%d" % fid, "purpose": "category_count",
                "x": x_col, "x_label": (info.get(x_col) or {}).get("label") or x_col,
                "title": "%s各类别观测计数" % ((info.get(x_col) or {}).get("label") or x_col),
            })
            assumptions.append("F%d: 分类计数按频数排序横条输出" % fid)

    # explicit pair fallback ("A vs B" without correlation keyword)
    if not any(f["purpose"] == "correlation" for f in figures) and re.search(
            r"\bvs\b|versus|关系|关联|相关|散点|拟合|回归", text_clean, re.I):
        g_named_cont = [c for c in global_mentions if c in continuous]
        if len(g_named_cont) >= 2:
            x_col, y_col = g_named_cont[0], g_named_cont[1]
            fid += 1
            figures.append({
                "figure_id": "F%d" % fid, "purpose": "correlation", "chart_hint": "scatter",
                "x": x_col, "y": y_col,
                "x_label": (info.get(x_col) or {}).get("label") or x_col,
                "y_label": (info.get(y_col) or {}).get("label") or y_col,
                "title": "%s与%s的关系" % ((info.get(x_col) or {}).get("label") or x_col,
                                            (info.get(y_col) or {}).get("label") or y_col),
            })
            assumptions.append("F%d: 文本含关系/对比词 -> 散点+OLS; x=%s, y=%s" % (fid, x_col, y_col))

    if not figures:
        assumptions.append("未识别出可执行的图型路由; 请复核任务文本与数据字典")
    if len(figures) > 1 and re.search(r"面板|子图|分面|多面板|panel|subplot|facet", text_clean, re.I):
        for i, f in enumerate(figures):
            f.setdefault("panel", chr(65 + i) if i < 26 else str(i + 1))
        assumptions.append("任务要求多面板/子图 -> 自动为 %d 个图分配 panel 编号 A/B/C..." % len(figures))
    return figures, assumptions
