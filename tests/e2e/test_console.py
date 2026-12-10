import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]


def test_console_job_lifecycle(tmp_path):
    with subprocess.Popen(
        [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    ) as server:
        try:
            base = server.stdout.readline().strip()

            def request(path, body=None):
                data = json.dumps(body).encode() if body is not None else None
                headers = {"Content-Type": "application/json", "Origin": base}
                req = Request(base + path, data=data, headers=headers)
                with urlopen(req, timeout=5) as response:
                    return response.read().decode()

            def wait(path, expected):
                deadline = time.monotonic() + 45
                while time.monotonic() < deadline:
                    job = json.loads(request(path))
                    if job["status"] in {"完成", "失败", "已取消", "已中断"}:
                        assert job["status"] == expected, job
                        return job
                    time.sleep(0.15)
                raise AssertionError(f"Job did not reach {expected}")

            assert 'id="form"' in request("/")
            for workload in ("RL", "OfflineTrain"):
                config = dict(name=workload, steps=2, device="cpu", workload=workload)
                job = json.loads(request("/api/jobs", config))
                result = wait("/api/jobs/" + job["id"], "完成")
                summary = json.loads(result["log"].splitlines()[-1])["summary"]
                assert summary["final_checkpoint_step"] == 2
                assert summary["final_published_version"] == (
                    2 if workload == "RL" else 0
                )
            config.update(steps=200)
            job = json.loads(request("/api/jobs", config))
            path = "/api/jobs/" + job["id"]
            request(path + "/cancel", {})
            wait(path, "已取消")
            jobs = json.loads(request("/api/jobs"))
            assert jobs["total"] == 3 and len(jobs["items"]) == 3
        finally:
            server.terminate()


def test_console_resumes_interrupted_job_from_checkpoint(tmp_path):
    job_id = "a" * 32
    folder = tmp_path / job_id
    folder.mkdir()
    base_args = [
        sys.executable,
        "-m",
        "worker.run_loop",
        "--device",
        "cpu",
        "--steps",
        "1",
        "--job-id",
        job_id,
        "--store-dir",
        str(folder / "checkpoints"),
        "--checkpoint-every",
        "1",
    ]
    first = subprocess.run(
        base_args, cwd=ROOT, capture_output=True, check=True, timeout=30
    )
    (folder / "worker.log").write_bytes(first.stdout)
    job = dict(
        id=job_id,
        name="resume",
        steps=2,
        device="cpu",
        workload="RL",
        status="运行中",
        createdAt="2026-01-01T00:00:00Z",
    )
    (folder / "job.json").write_text(json.dumps(job), encoding="utf-8")
    with subprocess.Popen(
        [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    ) as server:
        try:
            base_url = server.stdout.readline().strip()
            url = base_url + "/api/jobs/" + job_id
            with urlopen(url, timeout=5) as response:
                assert json.load(response)["resumeStep"] == 1
            with urlopen(
                Request(url + "/resume", method="POST", headers={"Origin": base_url}),
                timeout=5,
            ) as response:
                assert response.status == 202
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                with urlopen(url, timeout=5) as response:
                    result = json.load(response)
                if result["status"] in {"完成", "失败"}:
                    break
                time.sleep(0.15)
            assert result["status"] == "完成", result
            summary = json.loads(result["log"].splitlines()[-1])["summary"]
            assert (
                summary["final_published_version"]
                == summary["final_checkpoint_step"]
                == 2
            )
            assert (
                len(
                    [line for line in result["log"].splitlines() if '"summary"' in line]
                )
                == 2
            )
        finally:
            server.terminate()


def test_console_delivers_shared_assets_for_every_page(tmp_path):
    from console import smoke

    with subprocess.Popen(
        [
            sys.executable,
            str(ROOT / "console/server.py"),
            "--port",
            "0",
            "--data",
            str(tmp_path),
        ],
        cwd=tmp_path,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    ) as server:
        try:
            base = server.stdout.readline().strip()
            assert base.startswith("http://127.0.0.1:"), (
                "Console did not report a listening address"
            )
            check = subprocess.run(
                [sys.executable, str(ROOT / "console/smoke.py"), base],
                cwd=tmp_path,
                capture_output=True,
                text=True,
                timeout=20,
            )
            assert check.returncode == 0, check.stderr
            for asset in smoke.ASSETS:
                with urlopen(base + asset, timeout=5) as response:
                    assert (
                        response.read()
                        == (ROOT / "console" / asset.removeprefix("/")).read_bytes()
                    )
        finally:
            server.terminate()


def test_console_smoke_reports_unavailable_listener(monkeypatch, capsys):
    from console import smoke

    def unavailable(*args, **kwargs):
        raise OSError("listener unavailable")

    monkeypatch.setattr(smoke, "urlopen", unavailable)
    assert smoke.main(["http://127.0.0.1:8765"]) == 1
    assert "listener unavailable" in capsys.readouterr().err
