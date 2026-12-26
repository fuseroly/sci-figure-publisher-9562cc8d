# SUBMISSION: sci-figure-publisher — 科研数据可视化发表级流水线 Skill（v4.1.0）

## 好任务

科研数据可视化不是"画张图", 而是一条从原始数据表到可投稿图件的链条: 确认数据口径(缺失/哨兵/异常/重复)、判断统计假设、按数据结构与分析目的选图、决定视觉编码、补标注与图注、按期刊规格导出。任何一环出错, 图看起来仍然"漂亮", 但结论可能被改变。真实痛点(本题目列举且基础 Agent 高频失败):

- 图表类型与数据结构不匹配(无序分类画饼图、时序画并列柱、只给文字建议不出图);
- 坐标轴处理不当(截断基线、刻度不覆盖误差线);
- 编码不可读(灰度/色觉障碍下无法区分、类别过多硬塞一张图);
- 标注缺失(误差线不写 SD/SE/CI95 口径、显著性凭空画星号);
- 导出不可用(低分辨率、字体未嵌入、尺寸不符栏宽、中文乱码);
- 过程不可复核(清洗与统计口径无记录, 换机器重跑得到另一张图)。

该任务高频、真实、可检查, 做成可复跑 Skill 有明确价值。

## 好作品

`sci-figure-publisher` 是一个可被 Agent 直接调用的 Skill(纯 Python + matplotlib, 不依赖 R): **一条命令**完成"冻结输入 → 数据装载(CSV/TSV/TXT/JSON/JSONL/SQLite, 自动发现与候选回退, 只读 SQL 查询) → 数据字典适配与声明式清洗(行级血缘) → 统计 → 图型路由 → 绘图(含面板编号 panel) → PDF/PNG/SVG 三格式导出 → 自动独立数值复核(figure_checks.json) → 自动渲染/色板审计(audit.json) → `result.json` 动态回填 `output_contract` → 复现证据"。

- **调用方式**: 读 `/input/case.json` 与 `/input/task.md` 后执行
  `python3 -B /skills/weekly-skill/scripts/pipeline.py run --input /input --task /input/task.md --work /app/work --out /app/output`。
  若 `figure_requests` 缺失, `run` 自动调用确定性建议器 `scripts/workorder.py`, 从 `task.md` 的子句与真实列名/字典标签解析多意图(比较/相关/热图/趋势/分布/构成/计数), 并把离散数值分组、误差线口径、分组拟合等假设逐条写入 `workorder_assumptions`;也可用 `scripts/suggest_workorder.py` 先生成可审阅的工作 case。
- **输入**: case.json 的 `figure_requests`(x/y/group/variables/purpose/chart_hint/error_bar/fit_group/significance/panel/venue/formats)、`data_dictionary`(label/type/unit/missing_values/sentinels, 支持 dict/list/紧凑字符串)、`dataset`(内联 rows, 或 CSV/TSV/JSON/JSONL/SQLite 路径, 支持多别名与 `input_files`; 多表 SQLite 自动选最大用户表并跳过元数据辅表)。`task.md` 中 ```sql``` 只读 SELECT/WITH 会在 SQLite 数据源上自动执行并写入 `source_info.query`。字段别名/大小写/类型形态会被容错归一, 每次改写记入 `run_plan.schema_normalization_notes`; 旧式 `.xls` 无 xlrd 或候选不可读时自动尝试同目录可读 CSV/TSV/SQLite/JSON, 全部失败则诚实报错。
- **输出**: 每图 PDF(字体嵌入)+600dpi PNG+可编辑 SVG+绘图 TSV/CSV+spec/analysis/lineage; 首图别名 `figure_main.{pdf,png,svg}`; 汇总 `captions.md`/`caption.txt`/`figure_caption.md`/`figure_N_caption.txt`、`report.md`/`quality_report.md`、`cleaned_data.tsv|csv`、`source_data.tsv`、`data_dictionary.md`、`stats.json`、`rules.json`、`change_records.json`、`evidence_map.json`、`code/` 实际脚本快照与 `plot.py`; `result.json` 保留 `case_id` 并逐键回填 `output_contract`(支持字段说明 dict、JSON-schema `properties`/`required`、list/fields; `status` 为 string 契约时写字符串并保留 `status_detail`; 未知键生成真实说明文件), 同一次 `run` 自动产出 `figure_checks.json`/`audit.json` 并把 `qa` 汇总写入 `result.json.evidence_map.qa`; `task.md` 反引号点名的输出文件名会被兑现为真实文件副本。
- **适用条件**: 科研数据的比较/相关/相关热图/趋势/分布/构成/计数任务; 期刊单栏(89mm)/双栏(183mm)导出。不用于实验设计、统计方法创新、图像后期美化。
- **关键方法**: 图型路由规则表(chart_routing.json, 含拒绝理由)、编码与可读性防御(encoding_rules.json: 基线从 0、刻度覆盖、对数轴条件、类别不截断、密度自适应点径)、发表规格(venue_specs.json)、Okabe-Ito 色板 + CIE L*/Machado 色觉模拟审计; 统计检验(Levene→ANOVA+Tukey / Kruskal+Dunn-Bonferroni, 仅渲染请求的显著性); 比较图每组标 `n` 并在显式误差线图内标注 `mean ± SD/SE/95% CI`; 离散数值Age等少量水平按分组因子处理, 不强制转成连续回归。
- **异常处理**: 缺失/哨兵逐行记录(未声明哨兵只报告不改写, Tukey 离群单独报告, 不插补)、重复默认保留并报告精确重复计数、n=1 组 SD/SE/CI=null、零方差/常量相关拟合=null、类别过多不截断、未知导出格式记 format_gaps 并交付默认三格式、CJK 无字体记 font_gap、SQL 查询失败回退整表并记录、单图失败不影响其余图、路由冲突按实际形状降级并记 status.unmet、请求列不存在→该图 error + status.unmet、run 致命异常写最小 result.json(case_id + 契约键 + error + status.unmet)——任何缺口都不静默、不伪造。
- **文档**: `docs/OUTPUT_SCHEMA.md`(输出字段字典)、`docs/MAINTENANCE.md`(版本/依赖/字体/维护)、`docs/RUBRIC.md`(评分表→证据位置)、`docs/LOCAL_COMPARISON.md`(本地代理对照)。

## 好效果

本地验证(合成/公开数据自测, 不是平台正式案例结果; 正式 3 案例由组织方用 DeepSeek Harness 运行):

- **真实 UCI Iris bezdek 150 行**与**真实 UCI Wine 178 行 SQLite(含 `wines`+`meta` 双表与 task.md SQL SELECT)**: 自然语言任务(无 figure_requests)自动生成比较+相关图; 全部图 `delivered`, `verify_figures.py`(纯 Python 独立重算 mean/SD/SE/Pearson/OLS, 不 import numpy)全 PASS, `audit_outputs.py` 渲染/色板/字体审计全 PASS, `overall=complete`; Iris 结果含 one-way ANOVA 显著性括线、分组拟合与 95% 置信带, Wine 结果正确保留 `Class` 标签并执行 SQL 查询。
- **UCI 风格 Concrete 1030 行**(含 `NA` 缺失、Age 多水平分组、`CompressiveStrength_MPa (MPa)` 紧凑字典与自然语言双意图): 自动生成 Age 分组误差线柱图(默认 mean ± 95% t CI, 假设写入 workorder) + Cement–强度 OLS 散点; 缺失行按口径保留/记录; 验证/审计全 PASS, 输出 `figure_main.png` 别名。
- **旧式 `.xls` 回退**: 实际下载的 UCI `Concrete_Data.xls` 在本地无 xlrd 时读取失败, 流水线按 `load_attempts` 回退读取同目录可读 SQLite, 成功交付 1030 行结果并如实记录 `.xls` 失败原因; 仅给不可读 `.xls` 时诚实失败并保留契约键。
- **复现与回归**: 同一输入两次全链运行, 最新本地版本在参考 Iris 案例上 **42/42 文件哈希一致**(仅规范化 generated_at/PDF-SVG 时间戳与随机元素 ID/绝对运行路径); schema 别名单测 PASS; 最小示例与覆盖用例(trend/composition/路由冲突/中文表头/空输入)可运行。此前基础版本曾在自建 3 个 UCI 数据集(Concrete/Iris/Wine CSV+SQLite)、3 个合成压力案例与 42 组形状×purpose 矩阵上自测; 本次未对平台固定案例或白板做任何假设, 不虚构官方分数。
- **相对基础 Agent 的七维度防御对照**(图表选择/坐标轴/编码可读性/标注图注/导出规格/复现证据/异常降级)以确定性行为与证据位置写入 `result.json.baseline_comparison`, 仅描述本 Skill 行为与证据位置, 不虚构基线数字; 公平的平台侧对照由组织方运行。
- **最小调用示例**: `examples/min_example/`(合成 24 行输入与调用方式)与其 `expected_output/` 示意输出(明确标注为示例, 非正式案例结果); `examples/coverage/` 提供趋势/构成/路由冲突合成用例。
