"""Run installed-package and Docker recovery tests through one uv command."""

import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import tempfile
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]


def run(command, env, timeout):
    process = subprocess.Popen(
        command, cwd=ROOT, env=env, start_new_session=True,
    )
    try:
        code = process.wait(timeout=timeout)
    except BaseException:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=5)
        raise
    if code:
        raise subprocess.CalledProcessError(code, command)


def cleanup(env, registry, image, built):
    failed = False
    token = env["AP_MAESTRO_API_TOKEN"]
    projects = []
    if registry.exists():
        projects = [json.loads(line) for line in registry.read_text().splitlines()]
    for project in reversed(projects):
        command = [
            "docker", "compose", "-p", project["project"],
            "-f", str(ROOT / "docker-compose.yml"), "-f", project["overlay"],
            "down", "--volumes", "--remove-orphans",
        ]
        try:
            result = subprocess.run(
                command, cwd=ROOT, env=env, timeout=60, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            )
            if result.returncode:
                failed = True
                print(result.stdout.replace(token, "[REDACTED]"), file=sys.stderr)
        except (OSError, subprocess.TimeoutExpired) as exc:
            failed = True
            print(f"Project cleanup failed: {exc}", file=sys.stderr)
    try:
        result = subprocess.run(
            ["docker", "ps", "-aq", "--filter",
             "label=ap-maestro.test-run=" + env["AP_MAESTRO_TEST_RUN_ID"]],
            env=env, timeout=30, check=True, capture_output=True, text=True,
        )
        containers = result.stdout.split()
        if containers:
            subprocess.run(
                ["docker", "rm", "-f", *containers], env=env,
                timeout=30, check=True, capture_output=True, text=True,
            )
        if built:
            subprocess.run(
                ["docker", "image", "rm", image], env=env,
                timeout=30, check=True, capture_output=True, text=True,
            )
    except (OSError, subprocess.SubprocessError) as exc:
        failed = True
        print(f"Run-owned resource cleanup failed: {exc}", file=sys.stderr)
    return failed


def main():
    env = os.environ.copy()
    run_id = uuid4().hex
    image = "ap-maestro-tests:" + run_id
    env.update(
        AP_MAESTRO_TEST_RUN_ID=run_id,
        AP_MAESTRO_TEST_IMAGE=image,
        AP_MAESTRO_API_TOKEN=secrets.token_urlsafe(32),
        SCHEDULER_PORT="8000",
        PYTHONDONTWRITEBYTECODE="1",
    )
    code = 0
    built = False
    with tempfile.TemporaryDirectory(prefix="ap-maestro-tests-") as directory:
        registry = Path(directory) / "projects.jsonl"
        env["AP_MAESTRO_TEST_DIRECTORY"] = directory
        env["AP_MAESTRO_TEST_REGISTRY"] = str(registry)
        try:
            print("Checking Docker and Compose...", flush=True)
            run(["docker", "info", "--format", "{{.ServerVersion}}"], env, 30)
            run(["docker", "compose", "version", "--short"], env, 30)
            print("Building the installed-package test image...", flush=True)
            run([
                "docker", "build", "--label", "ap-maestro.test-run=" + run_id,
                "-t", image, ".",
            ], env, 300)
            built = True
            print("Running package tests...", flush=True)
            run([
                "docker", "run", "--rm", "--label", "ap-maestro.test-run=" + run_id,
                "--network", "none", "--read-only", "--tmpfs", "/tmp",
                "--mount", "type=bind,source=" + str(ROOT / "tests") + ",target=/tests,readonly",
                "--entrypoint", "python", image,
                "-B", "-m", "unittest", "discover", "-s", "/tests", "-v",
            ], env, 120)
            print("Running container integration tests...", flush=True)
            run([
                sys.executable, "-B", "-m", "unittest", "discover",
                "-s", str(ROOT / "tests/integration"), "-v",
            ], env, 600)
        except KeyboardInterrupt:
            print("Test run interrupted.", file=sys.stderr)
            code = 130
        except (OSError, subprocess.SubprocessError) as exc:
            print(f"Test run failed: {exc}", file=sys.stderr)
            code = 1
        finally:
            print("Cleaning up run-owned Docker resources...", flush=True)
            if cleanup(env, registry, image, built):
                code = code or 1
        print(f"Test run {run_id}: " + ("PASSED" if code == 0 else "FAILED"), flush=True)
    return code


if __name__ == "__main__":
    def interrupt(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
