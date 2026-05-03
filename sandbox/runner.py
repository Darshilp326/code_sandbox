#!/usr/bin/env python3
"""
Sandbox runner. Reads JOB_PAYLOAD env var, executes the code, streams output.
"""
import os, sys, json, subprocess, stat
from pathlib import Path

def main():
    raw = os.environ.get("JOB_PAYLOAD", "")
    if not raw:
        print("ERROR: JOB_PAYLOAD not set", file=sys.stderr)
        sys.exit(1)

    payload = json.loads(raw)
    job_type = payload["type"]
    code = payload["code"]

    if job_type == "shell":
        run_shell(code)
    elif job_type == "python":
        run_python(code)
    elif job_type == "script":
        run_script(code)
    else:
        print(f"ERROR: unknown job type: {job_type}", file=sys.stderr)
        sys.exit(1)


def run_shell(code: str):
    proc = subprocess.Popen(
        ["bash", "-c", code],
        stdout=sys.stdout,
        stderr=sys.stderr,
    )
    proc.wait()
    sys.exit(proc.returncode)


def run_python(code: str):
    job_path = "/workspace/job.py"
    Path(job_path).write_text(code)
    proc = subprocess.Popen(
        ["python3", job_path],
        stdout=sys.stdout,
        stderr=sys.stderr,
    )
    proc.wait()
    sys.exit(proc.returncode)


def run_script(code: str):
    job_path = "/workspace/job.sh"
    Path(job_path).write_text(code)
    # chmod +x
    current_mode = os.stat(job_path).st_mode
    os.chmod(job_path, current_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

    # Detect shebang; fall back to bash if none
    if code.startswith("#!"):
        cmd = [job_path]
    else:
        cmd = ["bash", job_path]

    proc = subprocess.Popen(
        cmd,
        stdout=sys.stdout,
        stderr=sys.stderr,
    )
    proc.wait()
    sys.exit(proc.returncode)


if __name__ == "__main__":
    main()
