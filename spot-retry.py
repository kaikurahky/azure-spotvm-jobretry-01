#!/usr/bin/env python3
import argparse
import configparser
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from email.message import EmailMessage
from pathlib import Path

IMDS = urllib.request.build_opener(urllib.request.ProxyHandler({}))
TERMINAL = {
    "BOOT_FAIL", "CANCELLED", "COMPLETED", "DEADLINE", "FAILED",
    "NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "REVOKED", "TIMEOUT",
}


def command(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, timeout=30, **kwargs)


def slurm_env():
    return {key: value for key, value in os.environ.items()
            if not key.startswith(("SBATCH_", "SACCT_", "SCANCEL_"))
            and key != "SLURM_CLUSTERS"}


def imds(path):
    request = urllib.request.Request(
        "http://169.254.169.254/metadata/" + path, headers={"Metadata": "true"}
    )
    with IMDS.open(request, timeout=2) as response:
        return json.load(response)


def own_preempt(events, vm_name):
    return next(
        (event for event in events
         if event["EventType"] == "Preempt"
         and event["EventStatus"] in {"Scheduled", "Started"}
         and event["ResourceType"] == "VirtualMachine"
         and vm_name in event["Resources"]),
        None,
    )


def gate(path, decision):
    # One atomic create decides whether the payload may start.
    try:
        path.symlink_to(decision)
    except FileExistsError:
        return os.readlink(path)
    return decision


def decision_at(path):
    try:
        return os.readlink(path)
    except FileNotFoundError:
        return None


def worker(attempt, workload):
    job = os.environ["SLURM_JOB_ID"]
    vm_name = imds("instance/compute?api-version=2021-02-01")["name"]
    if not isinstance(vm_name, str) or not vm_name:
        raise ValueError("IMDS returned no compute name")
    print(f"job={job} vm={vm_name}", flush=True)
    gpu = command("nvidia-smi", "--query-gpu=index", "--format=csv,noheader",
                  capture_output=True).stdout.strip()
    if not gpu:
        raise RuntimeError("nvidia-smi did not report a GPU")
    if gate(attempt / "gate", "ready") != "ready":
        print("GPU wait expired before workload could start", file=sys.stderr)
        return 124

    with subprocess.Popen(["bash", str(workload)]) as process:
        marker = attempt / "preempt.json"
        while process.poll() is None:
            if not marker.exists():
                try:
                    event = own_preempt(
                        imds("scheduledevents?api-version=2020-07-01")["Events"], vm_name
                    )
                except (OSError, ValueError, KeyError, TypeError) as error:
                    print(f"Scheduled Events read failed: {error}", file=sys.stderr)
                else:
                    if event is not None:
                        tmp = marker.with_suffix(".tmp")
                        with tmp.open("w", encoding="utf-8") as output:
                            json.dump({"job": job, "vm": vm_name, "event": event}, output)
                            output.flush()
                            os.fsync(output.fileno())
                        tmp.replace(marker)
                        print(f"Preempt recorded: {event['EventId']}", flush=True)
            time.sleep(2)
        return process.returncode if process.returncode >= 0 else 128 - process.returncode


def accounting(job):
    output = command(
        "sacct", "-n", "-P", "-X", "-j", job,
        "--format=JobIDRaw,State%32,ExitCode", env=slurm_env(), capture_output=True,
    ).stdout
    states = []
    for row in output.splitlines():
        job_id, state, exit_code = row.split("|")
        if job_id == job:
            states.append((state.split()[0], exit_code))
    if len(states) > 1:
        raise RuntimeError(f"job={job}: ambiguous accounting records")
    return states[0] if states else (None, None)


def notify(address, subject, body):
    message = EmailMessage()
    message["To"] = address
    message["Subject"] = subject
    message.set_content(body)
    command("/usr/sbin/sendmail", "-oi", "-t", input=message.as_string())
    print(f"Notification queued by local MTA: {subject}")


def monitor(job, attempt, wait_until):
    cancel_sent_at = None
    while True:
        state, exit_code = accounting(job)
        if state in TERMINAL:
            return state, exit_code
        if cancel_sent_at is not None and time.monotonic() - cancel_sent_at > 180:
            raise RuntimeError(f"job={job}: cancellation not confirmed; check squeue/sacct")
        if (wait_until is not None and cancel_sent_at is None
                and time.monotonic() >= wait_until
                and gate(attempt / "gate", "expired") == "expired"):
            result = subprocess.run(["scancel", job], env=slurm_env(), timeout=30, check=False)
            if result.returncode:
                print(f"scancel status={result.returncode} job={job}; "
                      "checking accounting for a state change", file=sys.stderr)
            cancel_sent_at = time.monotonic()
        time.sleep(5)


def outcome(state, exit_code, decision, event_seen):
    if state == "COMPLETED" and exit_code == "0:0":
        return "success"
    if decision == "expired" and (
        state == "CANCELLED" or (state, exit_code) == ("FAILED", "124:0")
    ):
        return "gpu-wait"
    if state == "NODE_FAIL" and decision == "ready" and event_seen:
        return "eviction"
    return "other-failure"


def supervise(args):
    config = configparser.ConfigParser(interpolation=None)
    with args.config.open(encoding="utf-8") as source:
        config.read_file(source)
    policy = config["spot"]
    retries = policy.getint("spot_retry")
    wait = policy.getint("spot_wait_seconds")
    cancel = policy["job_cancel_if_spotvm_not_acquired"].strip().lower()
    if retries < 0 or wait <= 0 or cancel not in {"yes", "no"}:
        raise ValueError("require spot_retry >= 0, spot_wait_seconds > 0 and yes/no")
    if not re.fullmatch(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", args.email):
        raise ValueError("use one plain email address")
    if os.environ.get("SLURM_JOB_ID"):
        raise ValueError("run the supervisor on a non-Spot login host, not inside a job")
    if not os.access("/usr/sbin/sendmail", os.X_OK):
        raise ValueError("configure a sendmail-compatible MTA on the login host first")
    if not args.workload.is_file():
        raise ValueError("workload must be a readable Bash script on the shared filesystem")
    workload = args.workload.resolve()
    script = Path(__file__).resolve()
    args.work_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="spot-", dir=args.work_root.resolve()))
    print(f"Run directory: {run}")
    for retry in range(retries + 1):
        attempt = run / f"attempt-{retry}"
        attempt.mkdir()
        payload = shlex.join(["exec", "python3", str(script), "_worker",
                              str(attempt), str(workload)])
        options = ["--hold"] if args.hold else []
        job = command(
            "sbatch", "--parsable", "--partition=gpuspot", "--nodes=1",
            "--ntasks=1", "--gres=gpu:1", "--no-requeue", "--time=00:20:00",
            f"--chdir={workload.parent}", f"--output={attempt}/slurm-%j.out",
            *options, f"--wrap={payload}", env=slurm_env(), capture_output=True,
        ).stdout.strip()
        if not job.isascii() or not job.isdecimal():
            raise RuntimeError(f"unexpected sbatch response: {job!r}; do not resubmit blindly")
        print(f"job={job} retry={retry}/{retries}")
        state, exit_code = monitor(job, attempt, time.monotonic() + wait if cancel == "yes" else None)
        marker = attempt / "preempt.json"
        event_seen = marker.is_file() and json.loads(marker.read_text(encoding="utf-8"))["job"] == job
        result = outcome(state, exit_code, decision_at(attempt / "gate"), event_seen)
        print(f"job={job} state={state} exit={exit_code} outcome={result}")
        if result == "success":
            return 0
        if result == "gpu-wait":
            notify(args.email, "[Slurm] GPU wait expired", f"Job {job}\nWait: {wait}s\nRun: {run}")
            return 1
        if result != "eviction":
            print(f"Not retrying job={job}; verify Slurm and CycleCloud logs", file=sys.stderr)
            return 1
        if retry == retries:
            notify(args.email, "[Slurm] Spot retries exhausted",
                   f"Job {job}\nRetries used: {retry}\nRun: {run}")
            return 1


def main():
    if len(sys.argv) == 4 and sys.argv[1] == "_worker":
        return worker(Path(sys.argv[2]), Path(sys.argv[3]))
    parser = argparse.ArgumentParser(description="Run one single-node GPU workload on gpuspot")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--work-root", type=Path, required=True)
    parser.add_argument("--email", required=True)
    parser.add_argument("--hold", action="store_true", help="submit held jobs for the wait test")
    parser.add_argument("workload", type=Path)
    return supervise(parser.parse_args())


if __name__ == "__main__":
    try:
        sys.exit(main())
    except subprocess.CalledProcessError as error:
        print(f"{error}\n{error.stderr or ''}", file=sys.stderr)
        sys.exit(2)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.TimeoutExpired,
            configparser.Error) as error:
        print(f"{error}\nCheck logged job IDs and squeue before resubmitting.", file=sys.stderr)
        sys.exit(2)
