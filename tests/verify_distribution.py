"""Build and verify release artifacts in temporary, isolated environments."""

from contextlib import contextmanager
import email.parser
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
from uuid import uuid4
import zipfile


ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def postgres_database(enabled):
    if not enabled:
        yield None
        return
    name = "ap-maestro-postgres-" + uuid4().hex
    env = os.environ.copy()
    password = secrets.token_urlsafe(32)
    env["POSTGRES_PASSWORD"] = password
    created = False
    try:
        subprocess.run([
            "docker", "run", "--detach", "--rm", "--name", name,
            "--label", "ap-maestro.postgres-test=" + name,
            "--env", "POSTGRES_PASSWORD", "--env", "POSTGRES_USER=maestro_test",
            "--env", "POSTGRES_DB=maestro_test", "--publish", "127.0.0.1::5432",
            "--tmpfs", "/var/lib/postgresql/data:rw", "postgres:17",
        ], env=env, check=True, capture_output=True, text=True, timeout=180)
        created = True
        end = time.monotonic() + 90
        while time.monotonic() < end:
            result = subprocess.run([
                "docker", "exec", name, "pg_isready", "-h", "127.0.0.1",
                "-U", "maestro_test", "-d", "maestro_test",
            ], capture_output=True, timeout=10)
            if result.returncode == 0:
                break
            time.sleep(.25)
        else:
            raise RuntimeError("PostgreSQL test server did not become ready")
        port = subprocess.run([
            "docker", "inspect", "--format",
            '{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}', name,
        ], check=True, capture_output=True, text=True, timeout=15).stdout.strip()
        print("Testing PostgreSQL 17 in " + name, flush=True)
        yield "postgresql+psycopg://maestro_test:" + password + "@127.0.0.1:" + port + "/maestro_test"
    finally:
        if created:
            subprocess.run(["docker", "rm", "--force", "--volumes", name], check=True, capture_output=True, timeout=30)
            print("Removed test PostgreSQL container and its disposable data.", flush=True)


def main():
    if sys.argv[1:] not in ([], ["--postgres"]):
        raise SystemExit("Usage: verify_distribution.py [--postgres]")
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    env.pop("VIRTUAL_ENV", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    with postgres_database("--postgres" in sys.argv) as postgres_url, tempfile.TemporaryDirectory(prefix="ap-maestro-release-") as directory:
        work = Path(directory)
        source = work / "source"
        source.mkdir()
        for name in ("pyproject.toml", "MANIFEST.in", "README.md", "TESTS.md", "uv.lock"):
            shutil.copy2(ROOT / name, source / name)
        shutil.copytree(ROOT / "src/ap_maestro", source / "src/ap_maestro", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        shutil.copytree(ROOT / "tests", source / "tests", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        dist = work / "dist"
        subprocess.run([
            "uv", "run", "--project", str(source), "--python", "3.12", "--locked",
            "--extra", "dev", "python", "-B", "-m", "build", str(source), "--installer", "uv", "--outdir", str(dist),
        ], cwd=work, env=env, check=True, timeout=300)
        wheel, = dist.glob("*.whl")
        sdist, = dist.glob("*.tar.gz")
        with zipfile.ZipFile(wheel) as archive:
            wheel_names = archive.namelist()
            metadata_name, = [name for name in wheel_names if name.endswith(".dist-info/METADATA")]
            metadata = email.parser.BytesParser().parsebytes(archive.read(metadata_name))
        with tarfile.open(sdist) as archive:
            sdist_names = archive.getnames()
        for name in wheel_names + sdist_names:
            parts = Path(name).parts
            assert "tests" not in parts and "TESTS.md" not in parts, name
        assert metadata["Name"] == "ap-maestro"
        assert "dev" in metadata.get_all("Provides-Extra", [])
        assert "postgres" in metadata.get_all("Provides-Extra", [])
        requirements = metadata.get_all("Requires-Dist", [])
        assert any(item.startswith("build") and 'extra == "dev"' in item for item in requirements)
        assert not any(item.startswith("build") and "extra" not in item for item in requirements)
        assert any(item.startswith("psycopg[binary]") and 'extra == "postgres"' in item for item in requirements)
        assert not any(item.startswith("psycopg") and "extra" not in item for item in requirements)
        for artifact in (wheel, sdist):
            label = "wheel" if artifact == wheel else "sdist"
            venv = work / (label + "-venv")
            subprocess.run(["uv", "venv", "--python", "3.12", str(venv)], cwd=work, env=env, check=True, timeout=60)
            python = venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
            subprocess.run(["uv", "pip", "install", "--python", str(python), str(artifact)], cwd=work, env=env, check=True, timeout=180)
            subprocess.run([str(python), "-B", "-c", """import asyncio
from importlib.util import find_spec
from pathlib import Path
import sys
import ap_maestro
from ap_maestro import Scheduler

assert Path(ap_maestro.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
assert find_spec('build') is None
assert find_spec('psycopg') is None
node = Scheduler(role='scheduler', datastore_url='sqlite:///:memory:', api_token='release-test-only-token')
assert node.record_retention_days == 7
async def smoke():
    async with node.start():
        receipt = await node.dispatch({'event': 'release.smoke'})
        record = await node.get_dispatch(receipt.message_id)
        assert record['payload'] == {'event': 'release.smoke'}
        assert record['executions'] == []
asyncio.run(smoke())
"""], cwd=work, env=env, check=True, timeout=30)
            checks = work / (label + "-checks")
            checks.mkdir()
            for name in ("main.py", "demo_worker.py", "demo_metroid.py"):
                shutil.copy2(ROOT / name, checks / name)
            shutil.copytree(ROOT / "tests", checks / "tests", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            subprocess.run([
                str(python), "-B", "-m", "unittest", "discover", "-s", "tests", "-v",
            ], cwd=checks, env=env, check=True, timeout=120)
            print(label + " installation, smoke check, and package suite passed.", flush=True)
            if postgres_url is not None:
                subprocess.run([
                    "uv", "pip", "install", "--python", str(python),
                    "ap-maestro[postgres] @ " + artifact.as_uri(),
                ], cwd=work, env=env, check=True, timeout=180)
                pg_env = env.copy()
                pg_env["AP_MAESTRO_TEST_POSTGRES_URL"] = postgres_url
                subprocess.run([
                    str(python), "-B", "-m", "unittest", "discover", "-s", "tests/postgres", "-v",
                ], cwd=checks, env=pg_env, check=True, timeout=120)
                print(label + " PostgreSQL storage suite passed.", flush=True)
        print("Release verification PASSED: wheel and sdist exclude tests and TESTS.md; dev dependencies remain optional.", flush=True)
    return 0


if __name__ == "__main__":
    def interrupt(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
