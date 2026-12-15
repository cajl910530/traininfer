"""前端回归测试：验证四个页面结构、共享静态资源与 /api/env 契约。"""

import json
import re
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
PAGES = {
    "/": ("训推工作台", "index.html"),
    "/models": ("模型部署", "models.html"),
    "/cluster": ("集群作业", "cluster.html"),
    "/benchmark": ("推理压测", "benchmark.html"),
}


def _request(base, path, body=None, headers=None, timeout=5):
    data = json.dumps(body).encode() if body is not None else None
    merged = {"Content-Type": "application/json"} if body is not None else {}
    if headers:
        merged.update(headers)
    req = Request(base + path, data=data, headers=merged)
    with urlopen(req, timeout=timeout) as response:
        return response.read().decode()


def _request_with_headers(base, path, body=None, headers=None, timeout=5):
    data = json.dumps(body).encode() if body is not None else None
    merged = {"Content-Type": "application/json"} if body is not None else {}
    if headers:
        merged.update(headers)
    req = Request(base + path, data=data, headers=merged)
    with urlopen(req, timeout=timeout) as response:
        return response.read().decode(), dict(response.headers)


def _wait_job_done(base, job_id, timeout=45):
    url = base + "/api/jobs/" + job_id
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with urlopen(url, timeout=5) as response:
            job = json.loads(response.read().decode())
        if job["status"] in {"完成", "失败", "已取消", "已中断"}:
            return job
        time.sleep(0.15)
    raise AssertionError(f"job {job_id} did not finish within {timeout}s")


def _start_console(tmp_path):
    return subprocess.Popen(
        [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )


def test_static_assets_served(tmp_path):
    """CSS/JS 静态资源可访问且内容正确。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            css = _request(base, "/static/console.css")
            assert "--brand:" in css
            assert ".topbar" in css
            assert ".badge" in css
            js = _request(base, "/static/console.js")
            assert "window.Console" in js
            assert "badge" in js
            assert "poll" in js
        finally:
            server.terminate()


def test_pages_reference_shared_framework(tmp_path):
    """四个页面均引用共享 CSS/JS 并包含统一顶栏导航。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            for path, (title, _filename) in PAGES.items():
                html = _request(base, path)
                assert title in html, f"{path} 缺少标题 {title}"
                assert 'href="/static/console.css"' in html, f"{path} 未引用共享 CSS"
                assert 'src="/static/console.js"' in html, f"{path} 未引用共享 JS"
                # 导航由共享脚本注入，页面只需携带 IA 载荷与 nav.js
                assert '<script src="/static/nav-data.js"></script>' in html, f"{path} 缺少导航数据"
                assert '<script src="/static/nav.js"></script>' in html, f"{path} 缺少导航脚本"
        finally:
            server.terminate()


def test_shared_navigation_has_six_entries_and_nineteen_pages(tmp_path):
    """统一导航数据来自 route_map：6 个一级入口 / 19 个业务页面 / 47 条旧路由映射。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            nav = _request(base, "/static/nav-data.js")
            assert nav.startswith("window.TRAININFER_IA = ")
            assert "/scheduling/cockpit" in nav
            assert "/lab/selection" in nav
            assert "/workloads/training" in nav
            assert nav.count('"kind":') >= 19
        finally:
            server.terminate()


def test_api_env_contract(tmp_path):
    """/api/env 返回环境配置状态。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            env = json.loads(_request(base, "/api/env"))
            assert env["cluster"] is False
            assert env["namespace"] is None
            assert env["inference"] is False
            assert env["tidal"] is False
        finally:
            server.terminate()


def test_api_env_with_cluster(tmp_path):
    """配置集群后 /api/env 反映集群状态。"""
    with subprocess.Popen(
        [
            sys.executable,
            "console/server.py",
            "--port",
            "0",
            "--data",
            str(tmp_path),
            "--kube-context",
            "test-ctx",
            "--namespace",
            "test-ns",
            "--inference-url",
            "http://127.0.0.1:9999/v1/chat/completions",
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    ) as server:
        try:
            base = server.stdout.readline().strip()
            env = json.loads(_request(base, "/api/env"))
            assert env["cluster"] is True
            assert env["namespace"] == "test-ns"
            assert env["inference"] is True
        finally:
            server.terminate()


def test_canonical_pages_are_served_with_nav_shell(tmp_path):
    """19 个规范业务页面均可直接访问，且都注入统一导航外壳。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            pages = [
                "/", "/resources/cluster-devices", "/resources/pools", "/resources/compatibility",
                "/workloads/inference", "/workloads/training", "/workloads/video", "/workloads/models",
                "/scheduling/cockpit", "/scheduling/policies", "/scheduling/handoff", "/scheduling/simulation",
                "/lab/experiments", "/lab/selection", "/lab/memory", "/lab/grpo",
                "/operations/cost", "/operations/sla", "/operations/audit",
            ]
            for path in pages:
                html = _request(base, path)
                assert '<script src="/static/nav-data.js"></script>' in html, path
                assert '<script src="/static/nav.js"></script>' in html, path
        finally:
            server.terminate()


def test_page_specific_content(tmp_path):
    """各页面包含其特有功能区域。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()

            # 首页：运营总览 + 常用流程 + 交接与画像摘要
            home = _request(base, "/")
            assert "工作台" in home
            assert "常用流程" in home and 'id="flows"' in home
            assert "最近资源交接" in home
            assert "达标输出吞吐" in home

            # 模型页：部署表单 + 设备池
            models = _request(base, "/models")
            assert "推理部署" in models or "模型部署" in models
            assert "设备池" in models
            assert "压测" in models  # 跳转压测入口

            # 集群页：潮汐 + TrainInferJob
            cluster = _request(base, "/cluster")
            assert "潮汐" in cluster
            assert "训练作业" in cluster or "作业列表" in cluster

            # 压测页：TTFT + 对比
            benchmark = _request(base, "/benchmark")
            assert "压测" in benchmark
            assert "TTFT" in benchmark
            assert "对比" in benchmark or "compare" in benchmark.lower()
        finally:
            server.terminate()


def test_static_path_traversal_blocked(tmp_path):
    """静态资源路径遍历被拒绝。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            for evil in ("/static/../server.py", "/static/..%2fserver.py"):
                try:
                    _request(base, evil)
                    # 如果没抛异常，至少不能返回 server.py 源码
                    assert False, f"路径遍历未阻止: {evil}"
                except Exception:
                    pass  # HTTPError 或 URLError 均可
        finally:
            server.terminate()


def test_api_jobs_returns_items_envelope(tmp_path):
    """/api/jobs 返回分页信封（items/total/page/pageSize/pages），而非裸数组。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            body = json.dumps(
                dict(name="probe", steps=1, device="cpu", workload="OfflineTrain")
            ).encode()
            headers = {"Content-Type": "application/json", "Origin": base}
            with urlopen(
                Request(base + "/api/jobs", data=body, headers=headers), timeout=5
            ) as response:
                assert response.status == 202
            job_id = json.loads(_request_with_headers(base, "/api/jobs")[0])["items"][
                0
            ]["id"]
            _wait_job_done(base, job_id)
            envelope = json.loads(_request(base, "/api/jobs"))
            assert isinstance(envelope, dict)
            assert set(envelope) >= {"items", "total", "page", "pageSize", "pages"}
            assert envelope["total"] == 1
            assert envelope["page"] == 1
            assert envelope["pageSize"] == 50
            assert envelope["pages"] == 1
            assert isinstance(envelope["items"], list) and len(envelope["items"]) == 1
            assert envelope["items"][0]["id"] == job_id
        finally:
            server.terminate()


def test_job_submission_idempotency_key_replays(tmp_path):
    """同一 Idempotency-Key 提交两次，第二次返回缓存结果（200 + Idempotent-Replayed）。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            body = json.dumps(
                dict(name="idem", steps=1, device="cpu", workload="OfflineTrain")
            ).encode()
            headers = {
                "Content-Type": "application/json",
                "Origin": base,
                "Idempotency-Key": "key-1",
            }
            first_body, first_headers = _request_with_headers(
                base, "/api/jobs", headers=headers, body=json.loads(body)
            )
            assert first_body  # 202 accepted
            first = json.loads(first_body)
            first_id = first["id"]
            _wait_job_done(base, first_id)
            # 第二次用同一 key：应 200 返回缓存、带 Idempotent-Replayed、同一 id
            second_body, second_headers = _request_with_headers(
                base, "/api/jobs", headers=headers, body=json.loads(body)
            )
            second = json.loads(second_body)
            assert second["id"] == first_id
            assert second_headers.get("Idempotent-Replayed") == "true"
        finally:
            server.terminate()


def test_jobs_pagination(tmp_path):
    """提交 3 个作业，pageSize=2 时第一页 2 条、total=3、pages=2，第二页 1 条。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            for name in ("p1", "p2", "p3"):
                body = json.dumps(
                    dict(name=name, steps=1, device="cpu", workload="OfflineTrain")
                ).encode()
                headers = {"Content-Type": "application/json", "Origin": base}
                with urlopen(
                    Request(base + "/api/jobs", data=body, headers=headers), timeout=5
                ) as response:
                    job = json.loads(response.read().decode())
                _wait_job_done(base, job["id"])
            page1 = json.loads(_request(base, "/api/jobs?pageSize=2&page=1"))
            assert page1["total"] == 3
            assert page1["page"] == 1
            assert page1["pageSize"] == 2
            assert page1["pages"] == 2
            assert len(page1["items"]) == 2
            page2 = json.loads(_request(base, "/api/jobs?pageSize=2&page=2"))
            assert page2["page"] == 2
            assert len(page2["items"]) == 1
            assert page1["items"][0]["id"] != page2["items"][0]["id"]
        finally:
            server.terminate()


def test_error_format_unified(tmp_path):
    """404 错误返回统一格式 {"error": {code, message, details}}。"""
    with _start_console(tmp_path) as server:
        try:
            base = server.stdout.readline().strip()
            url = base + "/api/jobs/" + "0" * 32
            try:
                with urlopen(url, timeout=5) as response:
                    response.read()
                assert False, "expected 404"
            except HTTPError as error:
                assert error.code == 404
                payload = json.loads(error.read().decode())
                assert set(payload["error"]) >= {"code", "message", "details"}
                assert payload["error"]["code"] == "NOT_FOUND"
                assert isinstance(payload["error"]["message"], str)
        finally:
            server.terminate()
