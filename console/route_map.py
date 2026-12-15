"""Product information architecture and canonical routing layer.

Single source of truth for:
1. The 6 top-level navigation entrances and 19 canonical business pages.
2. Legacy route -> (canonical route, tab) mapping. Old bookmarks keep working.
3. Which static HTML file backs each legacy page.

The browser payload at ``/static/nav-data.js`` is generated from
``navigation_payload()`` so navigation never carries a second hard-coded copy.
"""

from __future__ import annotations

import json
from urllib.parse import parse_qsl, urlencode

GROUPS = [
    {
        "key": "workspace",
        "label": "工作台",
        "icon": "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
        "pages": [
            {"key": "overview", "label": "运营总览", "path": "/", "kind": "legacy"},
        ],
    },
    {
        "key": "resources",
        "label": "算力资源",
        "icon": "M4 3h16v7H4zM4 14h16v7H4zM7 6.5h1M7 17.5h1",
        "pages": [
            {
                "key": "cluster-devices",
                "label": "集群与设备",
                "path": "/resources/cluster-devices",
                "kind": "hub",
                "tabs": [
                    {"key": "access", "label": "集群接入", "source": "/cluster-access"},
                    {"key": "overview", "label": "资源总览", "source": "/cluster-resources"},
                    {"key": "nodes", "label": "节点与设备", "source": "/devices-nodes"},
                    {"key": "gpu", "label": "GPU 监控", "source": "/gpu-monitor"},
                    {"key": "topology", "label": "GPU 拓扑", "source": "/gpu-topology"},
                ],
            },
            {
                "key": "pools",
                "label": "资源池管理",
                "path": "/resources/pools",
                "kind": "hub",
                "tabs": [
                    {"key": "pods", "label": "Pod 资源", "source": "/pod-resources"},
                ],
            },
            {
                "key": "compatibility",
                "label": "异构兼容性",
                "path": "/resources/compatibility",
                "kind": "hub",
                "tabs": [
                    {"key": "matrix", "label": "兼容性矩阵", "source": "/device-compatibility"},
                ],
            },
        ],
    },
    {
        "key": "workloads",
        "label": "工作负载",
        "icon": "M12 2 3 7v10l9 5 9-5V7zM3 7l9 5 9-5M12 12v10",
        "pages": [
            {
                "key": "inference",
                "label": "推理服务",
                "path": "/workloads/inference",
                "kind": "hub",
                "tabs": [
                    {"key": "online", "label": "在线推理", "source": "/model-inference"},
                    {"key": "dispatch", "label": "推理调度台", "source": "/inference"},
                    {"key": "nodepool", "label": "推理节点池", "source": "/nodes"},
                    {"key": "monitor", "label": "服务监控", "source": "/model-monitor"},
                    {"key": "chain", "label": "模型链路", "source": "/model-chain"},
                    {"key": "trace", "label": "流向追踪", "source": "/trace"},
                ],
            },
            {
                "key": "training",
                "label": "训练作业",
                "path": "/workloads/training",
                "kind": "hub",
                "tabs": [
                    {"key": "list", "label": "任务列表", "source": "/training-jobs"},
                    {"key": "monitor", "label": "训练监控", "source": "/training-monitor"},
                    {"key": "logs", "label": "日志与检查点", "source": "/training-log"},
                    {"key": "artifacts", "label": "训练产物", "source": "/training-models"},
                    {"key": "submit", "label": "提交 GRPO", "source": "/cluster"},
                    {"key": "evaluation", "label": "训练评估", "source": "/training-evaluation"},
                ],
            },
            {
                "key": "video",
                "label": "视频与批处理",
                "path": "/workloads/video",
                "kind": "page",
                "html": "video-jobs.html",
            },
            {
                "key": "models",
                "label": "模型与版本",
                "path": "/workloads/models",
                "kind": "hub",
                "tabs": [
                    {"key": "list", "label": "模型清单", "source": "/model-list"},
                    {"key": "deploy", "label": "集群部署", "source": "/models"},
                    {"key": "rollout", "label": "部署管理", "source": "/model-deploy"},
                    {"key": "versions", "label": "版本管理", "source": "/model-versions"},
                    {"key": "evaluation", "label": "模型评估", "source": "/evaluation"},
                ],
            },
        ],
    },
    {
        "key": "scheduling",
        "label": "智能调度",
        "icon": "M2 8q5-6 10 0t10 0M2 16q5-6 10 0t10 0",
        "pages": [
            {
                "key": "cockpit",
                "label": "调度驾驶舱",
                "path": "/scheduling/cockpit",
                "kind": "page",
                "html": "scheduling-cockpit.html",
            },
            {
                "key": "policies",
                "label": "调度策略",
                "path": "/scheduling/policies",
                "kind": "hub",
                "tabs": [
                    {"key": "handoff", "label": "交接策略", "source": "/tidal-policies"},
                ],
            },
            {
                "key": "handoff",
                "label": "资源交接",
                "path": "/scheduling/handoff",
                "kind": "hub",
                "tabs": [
                    {"key": "timeline", "label": "调度时间轴", "source": "/tidal-scheduler"},
                    {"key": "records", "label": "交接记录", "source": "/tidal-handoff"},
                    {"key": "monitor", "label": "交接监控", "source": "/tidal-monitoring"},
                    {"key": "rollback", "label": "回滚管理", "source": "/tidal-rollback"},
                    {"key": "events", "label": "潮汐事件", "source": "/tidal-events"},
                    {"key": "orchestration", "label": "潮汐编排", "source": "/tidal"},
                ],
            },
            {
                "key": "simulation",
                "label": "仿真与回放",
                "path": "/scheduling/simulation",
                "kind": "page",
                "html": "scheduling-simulation.html",
            },
        ],
    },
    {
        "key": "lab",
        "label": "性能实验室",
        "icon": "M9 3h6M10 3v7L4 20q0 1 2 1h12q2 0 2-1l-6-10V3M8 14h8",
        "pages": [
            {
                "key": "experiments",
                "label": "性能实验",
                "path": "/lab/experiments",
                "kind": "hub",
                "tabs": [
                    {"key": "benchmark", "label": "推理压测", "source": "/benchmark"},
                    {"key": "config", "label": "压测配置", "source": "/benchmark-config"},
                    {"key": "jobs", "label": "压测任务", "source": "/benchmark-jobs"},
                    {"key": "results", "label": "压测结果", "source": "/benchmark-results"},
                    {"key": "comparison", "label": "跨设备对比", "source": "/benchmark-comparison"},
                    {"key": "engine", "label": "引擎对比", "source": "/benchmark-engine-comparison"},
                    {"key": "report", "label": "压测报告", "source": "/benchmark-report"},
                ],
            },
            {
                "key": "selection",
                "label": "异构算力选型",
                "path": "/lab/selection",
                "kind": "hub",
                "tabs": [
                    {"key": "selection", "label": "算力选型", "source": "/perf-profile"},
                    {"key": "profiles", "label": "性能画像库", "source": "/performance-profiles"},
                ],
            },
            {
                "key": "memory",
                "label": "显存复用实验",
                "path": "/lab/memory",
                "kind": "hub",
                "tabs": [
                    {"key": "experiments", "label": "显存实验", "source": "/lab/memory"},
                ],
            },
            {
                "key": "grpo",
                "label": "GRPO 训推实验",
                "path": "/lab/grpo",
                "kind": "hub",
                "tabs": [
                    {"key": "modes", "label": "三模式对照", "source": "/lab/grpo"},
                    {"key": "cards", "label": "同卡与分卡", "source": "/benchmark-card-comparison"},
                ],
            },
        ],
    },
    {
        "key": "operations",
        "label": "运营与收益",
        "icon": "M3 4v16h18M6 15l5-5 4 3 6-8",
        "pages": [
            {
                "key": "cost",
                "label": "成本与效率",
                "path": "/operations/cost",
                "kind": "hub",
                "tabs": [
                    {"key": "today", "label": "今日收益", "source": "/revenue"},
                    {"key": "overview", "label": "收益概览", "source": "/revenue-overview"},
                    {"key": "trend", "label": "收益趋势", "source": "/revenue-trend"},
                    {"key": "cost", "label": "成本构成", "source": "/revenue-cost"},
                    {"key": "report", "label": "成本报告", "source": "/revenue-report"},
                ],
            },
            {
                "key": "sla",
                "label": "SLA 与质量",
                "path": "/operations/sla",
                "kind": "hub",
                "tabs": [
                    {"key": "monitor", "label": "全链路监控", "source": "/monitoring"},
                    {"key": "alerts", "label": "告警管理", "source": "/alerts"},
                ],
            },
            {
                "key": "audit",
                "label": "审计与故障",
                "path": "/operations/audit",
                "kind": "hub",
                "tabs": [
                    {"key": "audit", "label": "审计日志", "source": "/audit-log"},
                    {"key": "rules", "label": "告警规则", "source": "/alert-rules"},
                    {"key": "system", "label": "系统监控", "source": "/system-monitor"},
                    {"key": "settings", "label": "系统设置", "source": "/system-settings"},
                    {"key": "intents", "label": "意图收件箱", "source": "/intents"},
                    {"key": "console", "label": "接口控制台", "source": "/v21"},
                ],
            },
        ],
    },
]

LEGACY_FILES = {
    "/": "index.html",
    "/cluster-access": "cluster-access.html",
    "/cluster-resources": "cluster-resources.html",
    "/devices-nodes": "devices-nodes.html",
    "/gpu-monitor": "gpu-monitor.html",
    "/gpu-topology": "gpu-topology.html",
    "/pod-resources": "pod-resources.html",
    "/device-compatibility": "device-compatibility.html",
    "/model-list": "model-list.html",
    "/models": "models.html",
    "/model-deploy": "model-deploy.html",
    "/model-versions": "model-versions.html",
    "/model-inference": "model-inference.html",
    "/inference": "static/inference.html",
    "/nodes": "static/nodes.html",
    "/model-monitor": "model-monitor.html",
    "/trace": "static/trace.html",
    "/model-chain": "static/model-chain.html",
    "/evaluation": "evaluation.html",
    "/cluster": "cluster.html",
    "/training-jobs": "training-jobs.html",
    "/training-monitor": "training-monitor.html",
    "/training-log": "training-log.html",
    "/training-models": "training-models.html",
    "/training-evaluation": "training-evaluation.html",
    "/tidal-scheduler": "tidal-scheduler.html",
    "/tidal-policies": "tidal-policies.html",
    "/tidal": "tidal.html",
    "/tidal-handoff": "tidal-handoff.html",
    "/tidal-monitoring": "tidal-monitoring.html",
    "/tidal-rollback": "tidal-rollback.html",
    "/tidal-events": "tidal-events.html",
    "/benchmark": "benchmark.html",
    "/benchmark-config": "benchmark-config.html",
    "/benchmark-jobs": "benchmark-jobs.html",
    "/benchmark-results": "benchmark-results.html",
    "/benchmark-comparison": "benchmark-comparison.html",
    "/benchmark-engine-comparison": "benchmark-engine-comparison.html",
    "/benchmark-card-comparison": "benchmark-card-comparison.html",
    "/benchmark-report": "benchmark-report.html",
    "/perf-profile": "perf-profile.html",
    "/performance-profiles": "performance-profiles.html",
    "/revenue": "revenue.html",
    "/revenue-overview": "revenue-overview.html",
    "/revenue-trend": "revenue-trend.html",
    "/revenue-cost": "revenue-cost.html",
    "/revenue-report": "revenue-report.html",
    "/monitoring": "monitoring.html",
    "/alerts": "alerts.html",
    "/audit-log": "audit-log.html",
    "/intents": "intents.html",
    "/v21": "v21.html",
    "/alert-rules": "alert-rules.html",
    "/system-monitor": "system-monitor.html",
    "/system-settings": "system-settings.html",
    "/workloads/video": "video-jobs.html",
    "/scheduling/cockpit": "scheduling-cockpit.html",
    "/scheduling/simulation": "scheduling-simulation.html",
    "/lab/memory": "memory-experiments.html",
    "/lab/grpo": "grpo-experiments.html",
}

# The 47 routes exposed by the previous navigation.
LEGACY_ROUTES = [
    "/",
    "/cluster-access", "/cluster-resources", "/devices-nodes", "/gpu-monitor",
    "/gpu-topology", "/pod-resources", "/device-compatibility",
    "/model-list", "/models", "/model-deploy", "/model-versions", "/model-inference",
    "/inference", "/nodes", "/model-monitor", "/trace", "/model-chain", "/evaluation",
    "/cluster", "/training-jobs", "/training-monitor", "/training-log", "/training-models",
    "/tidal-scheduler", "/tidal-policies", "/tidal", "/tidal-handoff",
    "/benchmark", "/benchmark-config", "/benchmark-jobs", "/benchmark-results",
    "/benchmark-comparison", "/benchmark-engine-comparison", "/benchmark-card-comparison",
    "/benchmark-report", "/perf-profile", "/performance-profiles",
    "/revenue", "/revenue-overview", "/revenue-trend", "/revenue-cost",
    "/monitoring", "/alerts", "/audit-log", "/intents", "/v21",
]

EXTRA_LEGACY = [
    "/training-evaluation", "/tidal-monitoring", "/tidal-rollback", "/tidal-events",
    "/revenue-report", "/alert-rules", "/system-monitor", "/system-settings",
]

# Hub tabs that render a dedicated new page (not a legacy page).
NEW_PAGE_TABS = {
    "/lab/memory": "memory-experiments.html",
    "/lab/grpo": "grpo-experiments.html",
}


def _expand_page(page):
    tabs = page.get("tabs")
    if tabs:
        return tabs
    if page["kind"] == "legacy":
        return [{"key": "overview", "label": page["label"], "source": page["path"]}]
    return [{"key": "main", "label": page["label"], "page": page["path"]}]


def _iter_pages():
    for group in GROUPS:
        for page in group["pages"]:
            yield group, page


def _build_mapping():
    mapping = {}
    for group, page in _iter_pages():
        for tab in _expand_page(page):
            source = tab.get("source")
            if source is None:
                continue
            if source in mapping:
                raise ValueError(f"duplicate legacy route mapping: {source}")
            mapping[source] = {
                "route": page["path"],
                "page": page["key"],
                "tab": tab["key"],
                "group": group["key"],
                "label": page["label"],
            }
    for route in LEGACY_ROUTES + EXTRA_LEGACY:
        if route == "/":
            continue
        if route not in mapping:
            raise ValueError(f"legacy route has no mapping: {route}")
    return mapping


LEGACY_TO_PAGE = _build_mapping()
LEGACY_TO_PAGE["/"] = {
    "route": "/", "page": "overview", "tab": "overview",
    "group": "workspace", "label": "运营总览",
}

PAGE_BY_PATH = {page["path"]: page for _, page in _iter_pages()}
GROUP_BY_PAGE = {page["path"]: group for group, page in _iter_pages()}
TAB_BY_ROUTE = {}
for _group, _page in _iter_pages():
    for _tab in _expand_page(_page):
        TAB_BY_ROUTE.setdefault(_page["path"], {})[_tab["key"]] = _tab


def redirect_location(legacy_path, raw_query=""):
    """Return the canonical URL for a legacy path, preserving its query args."""
    entry = LEGACY_TO_PAGE.get(legacy_path)
    if not entry:
        return None
    route = entry["route"]
    if route == legacy_path:
        return None
    params = [
        (k, v) for k, v in parse_qsl(raw_query or "", keep_blank_values=True)
        if k not in ("embed", "tab")
    ]
    params.insert(0, ("tab", entry["tab"]))
    return route + "?" + urlencode(params)


def resolve_tab(path, tab_key):
    """Resolve canonical page + tab key to the HTML file to serve."""
    page = PAGE_BY_PATH.get(path)
    if not page:
        return None
    tabs = TAB_BY_ROUTE.get(path, {})
    if tab_key and tab_key in tabs:
        tab = tabs[tab_key]
    elif tabs:
        tab = next(iter(tabs.values()))
    else:
        tab = None
    if page["kind"] == "legacy":
        return {"file": LEGACY_FILES.get(page["path"]), "tab": tab, "page": page}
    if page["kind"] == "page":
        return {"file": page.get("html"), "tab": None, "page": page}
    if not tab:
        return None
    if "source" in tab:
        source = tab["source"]
        if source == path:
            return {"file": NEW_PAGE_TABS.get(path), "tab": tab, "page": page}
        return {"file": LEGACY_FILES.get(source), "tab": tab, "page": page}
    if "page" in tab:
        return {
            "file": NEW_PAGE_TABS.get(tab["page"]) or LEGACY_FILES.get(tab["page"]),
            "tab": tab, "page": page,
        }
    return None


def navigation_payload():
    groups = []
    for group in GROUPS:
        pages = []
        for page in group["pages"]:
            pages.append({
                "key": page["key"],
                "label": page["label"],
                "path": page["path"],
                "kind": page["kind"],
                "tabs": [
                    {"key": t["key"], "label": t["label"], "source": t.get("source")}
                    for t in _expand_page(page)
                ],
            })
        groups.append({
            "key": group["key"], "label": group["label"],
            "icon": group["icon"], "pages": pages,
        })
    return {
        "groups": groups,
        "redirects": {
            path: {"route": v["route"], "tab": v["tab"]}
            for path, v in LEGACY_TO_PAGE.items()
            if v["route"] != path
        },
    }


def nav_data_js():
    return "window.TRAININFER_IA = " + json.dumps(navigation_payload(), ensure_ascii=False) + ";"


def canonical_page_entries():
    entries = []
    for group, page in _iter_pages():
        entries.append({
            "group": group["label"], "group_key": group["key"],
            "label": page["label"], "path": page["path"], "kind": page["kind"],
        })
    return entries
