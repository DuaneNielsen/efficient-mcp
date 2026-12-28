"""Use the runner’s PostgreSQL sidecar or start a dedicated local container."""
import os
from pathlib import Path
import secrets
import select
import shutil
import subprocess
import sys
import tempfile
import time


def postgres_setup():
    # Heimdall owns the sidecar and exports the URL file to every test process.
    if "EMCP_TEST_PG_FILE" in os.environ:
        config = Path(os.environ["EMCP_TEST_PG_FILE"])
        if not config.read_text().endswith("/postgres"):
            raise RuntimeError("PostgreSQL fixture URL must end in /postgres")
        return

    # Hold a descriptor for this specific runner, including on interruption.
    pid = os.getppid()
    while pid > 1 and "nextest" not in Path(f"/proc/{pid}/comm").read_text():
        status = Path(f"/proc/{pid}/status").read_text().splitlines()
        pid = int(next(line.split()[1] for line in status if line.startswith("PPid:")))
    if pid <= 1:
        raise RuntimeError("PostgreSQL setup must run under nextest")
    owner = os.pidfd_open(pid)
    directory = Path(tempfile.mkdtemp(prefix="emcp-nextest-pg-"))
    password = secrets.token_hex(24)
    command = ["podman", "run", "--detach", "--rm", "--publish", "127.0.0.1::5432",
               "--env", "POSTGRES_PASSWORD", "docker.io/library/postgres:17"]
    container = subprocess.check_output(command, env={**os.environ, "POSTGRES_PASSWORD": password}, text=True).strip()
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            ready = subprocess.run(["podman", "exec", "-e", "PGPASSWORD", container, "psql", "-h", "127.0.0.1",
                                    "-U", "postgres", "-Atc", "SELECT 1"], capture_output=True,
                                   env={**os.environ, "PGPASSWORD": password})
            if ready.returncode == 0 and ready.stdout.strip() == b"1":
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("PostgreSQL readiness query timed out")
        addr = subprocess.check_output(["podman", "port", container, "5432/tcp"], text=True).strip()
        config = directory / "url"
        config.write_text(f"postgresql://postgres:{password}@{addr}/postgres")
        config.chmod(0o600)
        with open(os.environ["NEXTEST_ENV"], "a") as env:
            env.write(f"EMCP_TEST_PG_FILE={config}\n")
        subprocess.Popen([sys.executable, __file__, str(owner), container, str(directory)], pass_fds=(owner,),
                         start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except BaseException:
        cleanup(container, directory)
        raise
    finally:
        os.close(owner)


def cleanup(container, directory):
    shutil.rmtree(directory)
    subprocess.run(["podman", "rm", "--force", container], check=True)


if __name__ == "__main__":
    if len(sys.argv) == 1:
        postgres_setup()
    else:
        poll = select.poll()
        poll.register(int(sys.argv[1]), select.POLLIN)
        poll.poll()
        cleanup(sys.argv[2], sys.argv[3])
