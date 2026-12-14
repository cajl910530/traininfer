"""Run the independent acceptance gate from a clean pytest process."""

import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
SUITE = ROOT / "acceptance"


def main():
    required = set((SUITE / "required.txt").read_text(encoding="utf-8").splitlines())
    if not required:
        raise SystemExit("Empty acceptance manifest")
    with TemporaryDirectory() as work:
        report = Path(work) / "results.xml"
        env = dict(os.environ)
        env.update(
            PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",
            PYTEST_ADDOPTS="",
            TRAININFER_DATA_DIR=work,
            KUBECONFIG=str(Path(work) / "absent"),
            PYTHONUTF8="1",
        )
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "pytest",
                "acceptance",
                "-q",
                "--tb=short",
                "-o",
                "xfail_strict=true",
                "-p",
                "no:cacheprovider",
                "-W",
                "error::pytest.PytestReturnNotNoneWarning",
                "--junitxml",
                str(report),
            ],
            cwd=ROOT,
            env=env,
        )
        if not report.exists():
            return result.returncode or 1
        cases = ElementTree.parse(report).findall(".//testcase")
        seen = {case.get("name") for case in cases}
        missing = sorted(required - seen)
        skipped = [
            case.get("name") for case in cases if case.find("skipped") is not None
        ]
        failed = sum(
            case.find("failure") is not None or case.find("error") is not None
            for case in cases
        )
        summary = f"Acceptance: {len(cases)} collected, {failed} failed/errors, {len(skipped)} skipped, {len(missing)} missing"
        print(summary)
        if missing or skipped:
            print("Missing:", missing, "Skipped:", skipped)
        if env.get("GITHUB_STEP_SUMMARY"):
            with open(env["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
                print(summary, file=stream)
        return result.returncode or int(bool(missing or skipped or failed))


if __name__ == "__main__":
    sys.exit(main())
