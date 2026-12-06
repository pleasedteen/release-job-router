"""Operator CLI.  Talks to the running dispatcher's HTTP API.

Examples:
    python3 -m artifact_platform.cli status
    python3 -m artifact_platform.cli status --json
    python3 -m artifact_platform.cli watch --interval 1
    python3 -m artifact_platform.cli accept eu-orders --payload '{"case":"demo"}'
    python3 -m artifact_platform.cli accept leave --fixture fixtures/jobs/eu-orders.json
    python3 -m artifact_platform.cli release v2 --entrypoints eu-orders,us-orders --batch-size 2
    python3 -m artifact_platform.cli pause 1 / resume 1 / next 1 / rollback 1
    python3 -m artifact_platform.cli cancel <job-id> [--reason "..."]
    python3 -m artifact_platform.cli job <job-id>
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

DEFAULT_API = int(os.environ.get("PLATFORM_API_PORT", "9200"))


def call(port: int, method: str, path: str, body: dict | None = None,
         timeout: float = 30.0) -> dict:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data,
                                 method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        try:
            return {"error": json.loads(exc.read() or b"{}")}
        except ValueError:
            return {"error": f"HTTP {exc.code}"}
    except urllib.error.URLError as exc:
        raise SystemExit(f"cannot reach dispatcher on port {port}: {exc.reason}")


def render_status(s: dict) -> str:
    lines = []
    lines.append("EFFECTIVE VERSIONS")
    for ep in s["entrypoints"]:
        lines.append(f"  {ep['id']:<15} {ep['current_version']:<10} {ep['name']}")
    lines.append("")
    lines.append("RELEASE ROUNDS")
    if not s["rounds"]:
        lines.append("  (none)")
    for r in s["rounds"]:
        lines.append(f"  round {r['id']}  target={r['target_version']}  "
                     f"status={r['status']}  batch_size={r['batch_size']}")
        for b in r["batches"]:
            eps = [e["entrypoint_id"] for e in r["entrypoints"]
                   if e["batch_index"] == b["batch_index"]]
            lines.append(f"    batch {b['batch_index']}: {b['status']:<10} "
                         f"entrypoints={','.join(eps)}")
    lines.append("")
    lines.append("JOBS (generation / validation version actually used)")
    if not s["jobs"]:
        lines.append("  (none)")
    for j in s["jobs"]:
        g = j["generation"]
        v = j["validation"]
        lines.append(
            f"  {j['job_id'][:10]}  {j['entrypoint_id']:<15} {j['status']:<11} "
            f"accepted={j['accepted_version']:<6} gen={str(g['version_used']):<6} "
            f"val={str(v['version_used']):<6}"
        )
    lines.append("")
    lines.append("INSTANCES")
    for i in s.get("instances", []):
        lines.append(
            f"  {i['instance']:<13} {i['service']:<10} "
            f"loaded={str(i.get('loaded_version')):<6} loads={i.get('load_count')} "
            f"calls={i.get('calls')} busy={i.get('busy')}"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="platform")
    ap.add_argument("--port", type=int, default=DEFAULT_API)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_status = sub.add_parser("status")
    p_status.add_argument("--json", action="store_true")
    p_watch = sub.add_parser("watch")
    p_watch.add_argument("--interval", type=float, default=1.0)

    p_accept = sub.add_parser("accept")
    p_accept.add_argument("entrypoint")
    p_accept.add_argument("--payload", default="{}")
    p_accept.add_argument("--fixture", help="JSON fixture file (combined with --payload)")
    p_accept.add_argument("--gen-delay-ms", type=int, default=0)
    p_accept.add_argument("--val-delay-ms", type=int, default=0)
    p_accept.add_argument("--hold-ms", type=int, default=-1)
    p_accept.add_argument("--not-before", type=float, default=None,
                          help="seconds from now before validation may start")
    p_accept.add_argument("--no-wait", action="store_true")

    p_release = sub.add_parser("release")
    p_release.add_argument("target_version")
    p_release.add_argument("--entrypoints", required=True,
                           help="comma-separated entrypoint ids")
    p_release.add_argument("--batch-size", type=int, default=2)
    p_release.add_argument("--note")

    for action in ("pause", "resume", "next", "rollback"):
        sp = sub.add_parser(action)
        sp.add_argument("round_id", type=int)

    p_job = sub.add_parser("job")
    p_job.add_argument("job_id")

    p_cancel = sub.add_parser("cancel", help="cancel a queued/generating/validating job")
    p_cancel.add_argument("job_id")
    p_cancel.add_argument("--reason", default="operator cancel",
                          help="human-readable cancellation reason stored with the job")
    p_cancel.add_argument("--by", default="operator", help="operator identity (audit trail)")

    args = ap.parse_args(argv)
    port = args.port

    if args.cmd == "status":
        s = call(port, "GET", "/status")
        print(json.dumps(s, ensure_ascii=False, indent=2) if args.json else render_status(s))
        return 0
    if args.cmd == "watch":
        try:
            while True:
                os.system("clear")
                print(render_status(call(port, "GET", "/status")))
                print(f"\n(updated {time.strftime('%H:%M:%S')}, Ctrl-C to stop)")
                time.sleep(args.interval)
        except KeyboardInterrupt:
            return 0
    if args.cmd == "accept":
        payload = json.loads(args.payload)
        if args.fixture:
            with open(args.fixture, encoding="utf-8") as fh:
                payload = {**payload, **json.load(fh)}
        body = {"entrypoint_id": args.entrypoint, "payload": payload,
                "gen_delay_ms": args.gen_delay_ms, "val_delay_ms": args.val_delay_ms,
                "hold_ms": args.hold_ms}
        if args.not_before is not None:
            body["validation_not_before"] = time.time() + args.not_before
        out = call(port, "POST", "/jobs", body)
        if not args.no_wait and "job_id" in out:
            print(json.dumps(out, ensure_ascii=False))
            previous = None
            deadline = time.time() + 120
            while time.time() < deadline:
                j = call(port, "GET", f"/jobs/{out['job_id']}")["job"]
                state = (j["status"], j["gen_version_used"], j["val_version_used"])
                if state != previous:
                    print(f"  {j['status']:<11} gen={j['gen_version_used']} "
                          f"val={j['val_version_used']}")
                    previous = state
                if j["status"] in ("completed", "failed", "cancelled"):
                    if j["status"] == "completed":
                        return 0
                    if j["status"] == "cancelled":
                        print(f"  job cancelled ({j.get('cancel_stage')}): "
                              f"{j.get('cancel_reason') or ''}")
                        return 3
                    return 2
                time.sleep(0.2)
            return 1
        print(json.dumps(out, ensure_ascii=False))
        return 0
    if args.cmd == "release":
        out = call(port, "POST", "/release", {
            "target_version": args.target_version,
            "entrypoints": [e.strip() for e in args.entrypoints.split(",") if e.strip()],
            "batch_size": args.batch_size,
            "note": args.note,
        })
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    if args.cmd in ("pause", "resume", "next", "rollback"):
        out = call(port, "POST", f"/release/{args.round_id}", {"action": args.cmd})
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    if args.cmd == "job":
        print(json.dumps(call(port, "GET", f"/jobs/{args.job_id}")["job"],
                         ensure_ascii=False, indent=2))
        return 0
    if args.cmd == "cancel":
        out = call(port, "POST", f"/jobs/{args.job_id}/cancel",
                   {"reason": args.reason, "by": args.by}, timeout=15.0)
        if "error" in out:
            print(f"cancel failed for {args.job_id}: {out['error']}", file=sys.stderr)
            return 1
        job = out.get("job") or {}
        if job.get("status") == "cancelled":
            print(
                f"CANCELLED {job.get('job_id', args.job_id)} "
                f"stage={job.get('cancel_stage')} "
                f"at={time.strftime('%H:%M:%S', time.localtime(job.get('cancelled_at') or time.time()))} "
                f"reason={job.get('cancel_reason') or ''}"
            )
            print(f"  query: python3 -m artifact_platform.cli job {job.get('job_id', args.job_id)}")
            return 0
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
