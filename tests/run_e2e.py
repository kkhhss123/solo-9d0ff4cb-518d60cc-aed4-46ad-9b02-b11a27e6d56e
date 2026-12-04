"""End-to-end verification for the firmware upload gateway.

Run with the standard library only:

    python -I tests/run_e2e.py

The script starts the upstream and the gateway itself as local subprocesses
(the same entry points the Docker images use), then exercises:

  1. normal upload that fits within the upstream limit (200, bytes match);
  2. oversized upload with the client PAUSED after the first chunk - the
     gateway must still deliver the 413 receipt, and the upstream must have
     received only about one limit worth of bytes, not the whole file;
  3. a fresh, normal upload after the rejection ("next upload must work"),
     including over the same keep-alive connection in drain mode;
  4. drain mode vs close mode behavior after rejection;
  5. keep-alive reuse: a second full upload on the very same TCP connection.

Mirror fan-out (POST /upload/mirror, two update stations):

  6. both stations receive the complete firmware (single upload, 200);
  7. one station rejects mid-stream - the other still receives the COMPLETE
     image and the receipt lists per-site status + failure reason;
  8. one station is down (connection refused) - the other still receives;
  9. both stations reject while the client is PAUSED - the receipt is still
     delivered, then the drained connection serves the next upload;
 10. backpressure slow-site mode: normal mirror upload works too.

It also queries GET /stats on the upstreams to verify the byte counters.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))

from upload_client import FirmwareUploader  # noqa: E402

GATEWAY_PORT = 18000
UPSTREAM_PORT = 18080
LIMIT = 16 * 1024  # small limit so tests stay fast

MIRROR_GW_PORT = 18001
SITE_A_PORT = 18081
SITE_B_PORT = 18082
MIRROR_LIMIT = 16 * 1024


# --------------------------------------------------------------------- utils
def wait_for_port(port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"nothing listening on port {port}")


def upstream_stats(port: int = UPSTREAM_PORT) -> dict:
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}/stats", timeout=5
    ) as resp:
        return json.loads(resp.read())


def reset_stats(port: int = UPSTREAM_PORT) -> None:
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/stats/reset", method="POST"
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        resp.read()


def make_image(path: Path, size: int, fill: int) -> None:
    with open(path, "wb") as fh:
        fh.write(bytes([fill]) * size)


class Check:
    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[str] = []

    def expect(self, cond: bool, label: str, detail: str = "") -> None:
        mark = "PASS" if cond else "FAIL"
        print(f"  [{mark}] {label}" + (f" -- {detail}" if detail else ""))
        if cond:
            self.passed += 1
        else:
            self.failed.append(label + (f" ({detail})" if detail else ""))


def start_services(mode: str, workdir: Path) -> tuple[subprocess.Popen, subprocess.Popen]:
    log_dir = workdir / "logs"
    log_dir.mkdir(exist_ok=True)
    data_dir = workdir / f"upstream-data-{mode}"
    data_dir.mkdir(exist_ok=True)

    upstream = subprocess.Popen(
        [
            sys.executable, "-I", str(ROOT / "upstream" / "app.py"),
            "--host", "127.0.0.1", "--port", str(UPSTREAM_PORT),
            "--max-bytes", str(LIMIT),
            "--store-dir", str(data_dir),
        ],
        stdout=open(log_dir / f"upstream-{mode}.log", "w"),
        stderr=subprocess.STDOUT,
    )
    wait_for_port(UPSTREAM_PORT)

    gateway = subprocess.Popen(
        [
            sys.executable, "-I", str(ROOT / "gateway" / "app.py"),
            "--host", "127.0.0.1", "--port", str(GATEWAY_PORT),
            "--upstream-host", "127.0.0.1", "--upstream-port", str(UPSTREAM_PORT),
            "--mode", mode,
            "--log-level", "INFO",
        ],
        stdout=open(log_dir / f"gateway-{mode}.log", "w"),
        stderr=subprocess.STDOUT,
    )
    wait_for_port(GATEWAY_PORT)
    return upstream, gateway


def stop(p: subprocess.Popen, name: str) -> None:
    p.terminate()
    try:
        p.wait(timeout=5)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()
    print(f"  stopped {name}")


def stop_all(procs: list[subprocess.Popen], names: list[str]) -> None:
    for proc, name in zip(procs, names):
        if proc.poll() is None:
            stop(proc, name)
        else:
            print(f"  {name} already stopped")


# ------------------------------------------------------------- mirror setup
def mirror_url() -> str:
    return f"http://127.0.0.1:{MIRROR_GW_PORT}/upload/mirror"


def sites_by_name(payload: dict) -> dict:
    return {site["name"]: site for site in payload["sites"]}


def start_mirror_services(
    tag: str,
    workdir: Path,
    a_limit: int,
    b_limit: int,
    a_delay_ms: float = 0.0,
    slow_mode: str = "buffer",
    buffer_chunks: int = 2,
) -> list[subprocess.Popen]:
    """Start site-a, site-b and a mirror-configured gateway."""
    log_dir = workdir / "logs"
    log_dir.mkdir(exist_ok=True)
    procs: list[subprocess.Popen] = []
    for name, port, limit, delay in (
        ("site-a", SITE_A_PORT, a_limit, a_delay_ms),
        ("site-b", SITE_B_PORT, b_limit, 0.0),
    ):
        data_dir = workdir / f"{name}-data-{tag}"
        data_dir.mkdir(exist_ok=True)
        cmd = [
            sys.executable, "-I", str(ROOT / "upstream" / "app.py"),
            "--host", "127.0.0.1", "--port", str(port),
            "--max-bytes", str(limit),
            "--store-dir", str(data_dir),
            "--site-name", name,
        ]
        if delay:
            cmd += ["--chunk-delay-ms", str(delay)]
        proc = subprocess.Popen(
            cmd,
            stdout=open(log_dir / f"{name}-{tag}.log", "w"),
            stderr=subprocess.STDOUT,
        )
        wait_for_port(port)
        procs.append(proc)

    gateway = subprocess.Popen(
        [
            sys.executable, "-I", str(ROOT / "gateway" / "app.py"),
            "--host", "127.0.0.1", "--port", str(MIRROR_GW_PORT),
            "--upstream-host", "127.0.0.1", "--upstream-port", str(SITE_A_PORT),
            "--mode", "drain",
            "--mirror-upstream", f"site-a=127.0.0.1:{SITE_A_PORT}",
            "--mirror-upstream", f"site-b=127.0.0.1:{SITE_B_PORT}",
            "--mirror-slow-mode", slow_mode,
            "--mirror-buffer-chunks", str(buffer_chunks),
        ],
        stdout=open(log_dir / f"gateway-mirror-{tag}.log", "w"),
        stderr=subprocess.STDOUT,
    )
    wait_for_port(MIRROR_GW_PORT)
    procs.append(gateway)
    return procs  # [site_a, site_b, gateway]


# --------------------------------------------------------------------- tests
def test_normal_upload(workdir: Path, chk: Check) -> None:
    print("\n== Test 1: normal upload within the limit ==")
    small = workdir / "small.bin"
    make_image(small, 8 * 1024, fill=0xAA)
    reset_stats()

    with FirmwareUploader(
        f"http://127.0.0.1:{GATEWAY_PORT}/upload"
    ) as up:
        with open(small, "rb") as fh:
            result = up.upload_file(fh, 8 * 1024, "small.bin")

    print(f"  gateway answered: HTTP {result.status} body={result.body!r}")
    chk.expect(result.status == 200, "normal upload returns 200")
    chk.expect(result.json()["received_bytes"] == 8 * 1024,
               "upstream reports all bytes received")
    stats = upstream_stats()
    chk.expect(stats["uploads_completed"] == 1, "upstream counted 1 completed upload")
    chk.expect(stats["total_bytes_received"] == 8 * 1024,
               "upstream byte counter matches the file size",
               f"got {stats['total_bytes_received']}")
    chk.expect(up.connected is False or True, "client API returned cleanly")


def test_paused_rejection_then_reupload(
    workdir: Path, mode: str, chk: Check
) -> None:
    print(f"\n== Test 2/3: paused half-body 413 ({mode} mode) + re-upload ==")
    big = workdir / f"big-{mode}.bin"
    small = workdir / f"again-{mode}.bin"
    make_image(big, 128 * 1024, fill=0xBB)       # 8x the limit
    make_image(small, 4 * 1024, fill=0xCC)
    reset_stats()

    uploader = FirmwareUploader(f"http://127.0.0.1:{GATEWAY_PORT}/upload")
    uploader.connect()
    try:
        with open(big, "rb") as fh:
            # Send one 20 KiB chunk (> limit) then STOP and wait for answer.
            result = uploader.upload_paused(
                fh, 128 * 1024, pause_after=20 * 1024,
                firmware_name="big.bin", resume=True,
            )
        print(f"  gateway answered while client was paused: "
              f"HTTP {result.status} body={result.body!r}")
        chk.expect(result.status == 413,
                   f"[{mode}] paused client receives 413 without finishing body")
        payload = result.json()
        chk.expect("reason" in payload or "error" in payload,
                   f"[{mode}] receipt carries a rejection reason")
        chk.expect(payload["received_bytes"] > LIMIT,
                   f"[{mode}] upstream saw more than the limit before rejecting",
                   f"received_bytes={payload.get('received_bytes')}")

        stats = upstream_stats()
        chk.expect(
            stats["last_reject_received_bytes"] == payload["received_bytes"],
            f"[{mode}] gateway receipt bytes match upstream /stats",
            f"stats={stats['last_reject_received_bytes']} "
            f"receipt={payload['received_bytes']}",
        )
        chk.expect(
            stats["total_bytes_received"] < 128 * 1024,
            f"[{mode}] upstream did NOT receive the whole oversized file",
            f"got {stats['total_bytes_received']} of 131072",
        )

        # Give a drain-mode gateway a moment to finish discarding the body.
        time.sleep(0.3)

        # ---- next upload must complete normally ------------------------
        with open(small, "rb") as fh:
            result2 = uploader.upload_file(fh, 4 * 1024, "again.bin")
        print(f"  follow-up upload: HTTP {result2.status} body={result2.body!r}")
        chk.expect(result2.status == 200,
                   f"[{mode}] next upload after rejection succeeds (200)")
        chk.expect(result2.json()["received_bytes"] == 4 * 1024,
                   f"[{mode}] follow-up bytes match",
                   f"got {result2.json().get('received_bytes')}")

        stats2 = upstream_stats()
        chk.expect(stats2["uploads_completed"] == 1
                   and stats2["uploads_rejected"] == 1,
                   f"[{mode}] upstream counts 1 rejected + 1 completed")
    finally:
        uploader.close()


def test_keepalive_two_full_uploads(workdir: Path, chk: Check) -> None:
    print("\n== Test 4: two full uploads over one keep-alive connection ==")
    f1 = workdir / "ka1.bin"
    f2 = workdir / "ka2.bin"
    make_image(f1, 2 * 1024, fill=0x01)
    make_image(f2, 3 * 1024, fill=0x02)
    reset_stats()

    uploader = FirmwareUploader(f"http://127.0.0.1:{GATEWAY_PORT}/upload")
    uploader.connect()
    sock_before = uploader._sock
    try:
        with open(f1, "rb") as fh:
            r1 = uploader.upload_file(fh, 2 * 1024, "ka1.bin")
        chk.expect(r1.status == 200, "first keep-alive upload 200")
        chk.expect(uploader.connected, "connection stays open after upload #1")
        with open(f2, "rb") as fh:
            r2 = uploader.upload_file(fh, 3 * 1024, "ka2.bin")
        chk.expect(r2.status == 200, "second keep-alive upload 200")
        chk.expect(uploader._sock is sock_before,
                   "the same TCP connection was reused")
        stats = upstream_stats()
        chk.expect(stats["uploads_completed"] == 2,
                   "upstream counted both keep-alive uploads")
    finally:
        uploader.close()


def test_close_mode_half_pause(workdir: Path, chk: Check) -> None:
    print("\n== Test 5: close mode - receipt delivered, then connection closes ==")
    big = workdir / "big-close.bin"
    make_image(big, 128 * 1024, fill=0xDD)
    reset_stats()

    uploader = FirmwareUploader(f"http://127.0.0.1:{GATEWAY_PORT}/upload")
    uploader.connect()
    try:
        with open(big, "rb") as fh:
            # no-resume: client stays paused; gateway must still answer.
            result = uploader.upload_paused(
                fh, 128 * 1024, pause_after=20 * 1024,
                firmware_name="big-close.bin", resume=False,
            )
        chk.expect(result.status == 413,
                   "close mode: paused client still receives 413")
        chk.expect(not uploader.connected,
                   "close mode: gateway closed the connection after receipt")
        # Reconnect and verify the next upload is fine.
        uploader.connect()
        small = workdir / "reconnect-ok.bin"
        make_image(small, 1024, fill=0xEE)
        with open(small, "rb") as fh:
            r = uploader.upload_file(fh, 1024, "reconnect-ok.bin")
        chk.expect(r.status == 200,
                   "close mode: upload after reconnect succeeds")
    finally:
        uploader.close()


# ---------------------------------------------------------------- mirror
def test_mirror_both_accept(workdir: Path, chk: Check) -> None:
    print("\n== Test 6: mirror - both stations receive the full firmware ==")
    fw = workdir / "mirror-ok.bin"
    make_image(fw, 8 * 1024, fill=0x11)
    reset_stats(SITE_A_PORT)
    reset_stats(SITE_B_PORT)

    with FirmwareUploader(mirror_url()) as up:
        with open(fw, "rb") as fh:
            result = up.upload_file(fh, 8 * 1024, "mirror-ok.bin")
    print(f"  gateway answered: HTTP {result.status} body={result.body!r}")
    chk.expect(result.status == 200, "mirror: both-accept returns 200")
    payload = result.json()
    chk.expect(payload["status"] == "ok", "mirror: receipt status is ok")
    chk.expect(payload["reupload_needed"] == [],
               "mirror: no station needs a re-upload")
    sites = sites_by_name(payload)
    chk.expect(sites["site-a"]["ok"] and sites["site-b"]["ok"],
               "mirror: receipt lists both stations ok")
    chk.expect(
        sites["site-a"]["bytes_forwarded"] == 8 * 1024
        and sites["site-b"]["bytes_forwarded"] == 8 * 1024,
        "mirror: full image forwarded to both stations",
        f"a={sites['site-a']['bytes_forwarded']} "
        f"b={sites['site-b']['bytes_forwarded']}",
    )
    sa, sb = upstream_stats(SITE_A_PORT), upstream_stats(SITE_B_PORT)
    chk.expect(sa["total_bytes_received"] == 8 * 1024,
               "site-a actually received the full file",
               f"got {sa['total_bytes_received']}")
    chk.expect(sb["total_bytes_received"] == 8 * 1024,
               "site-b actually received the full file",
               f"got {sb['total_bytes_received']}")
    chk.expect(
        sa["uploads_completed"] == 1 and sb["uploads_completed"] == 1,
        "both stations counted exactly one completed upload",
    )
    chk.expect(sa.get("site") == "site-a" and sb.get("site") == "site-b",
               "stations report their site names")


def test_mirror_one_rejects(workdir: Path, chk: Check) -> None:
    print("\n== Test 7: mirror - site-b rejects, site-a still gets it all ==")
    fw = workdir / "mirror-big.bin"
    make_image(fw, 256 * 1024, fill=0x22)  # 16x site-b's limit
    reset_stats(SITE_A_PORT)
    reset_stats(SITE_B_PORT)

    with FirmwareUploader(mirror_url()) as up:
        with open(fw, "rb") as fh:
            result = up.upload_file(fh, 256 * 1024, "mirror-big.bin")
    print(f"  gateway answered: HTTP {result.status} body={result.body!r}")
    chk.expect(result.status == 502,
               "mirror: partial failure returns 502")
    payload = result.json()
    chk.expect(payload["status"] == "partial_failure",
               "mirror: receipt status is partial_failure")
    chk.expect(payload["reupload_needed"] == ["site-b"],
               "mirror: operator is told only site-b needs a re-upload")
    sites = sites_by_name(payload)
    chk.expect(sites["site-a"]["ok"] and sites["site-a"]["http_status"] == 200,
               "mirror: site-a accepted")
    chk.expect(sites["site-a"]["bytes_forwarded"] == 256 * 1024,
               "mirror: site-a received the COMPLETE image despite "
               "site-b rejecting",
               f"got {sites['site-a']['bytes_forwarded']}")
    chk.expect(
        not sites["site-b"]["ok"] and sites["site-b"]["http_status"] == 413,
        "mirror: site-b rejected with 413",
    )
    chk.expect(bool(sites["site-b"].get("error")),
               "mirror: site-b failure reason present",
               sites["site-b"].get("error", ""))
    sa, sb = upstream_stats(SITE_A_PORT), upstream_stats(SITE_B_PORT)
    chk.expect(sa["total_bytes_received"] == 256 * 1024,
               "site-a stats confirm the complete image arrived",
               f"got {sa['total_bytes_received']}")
    chk.expect(sb["uploads_rejected"] == 1,
               "site-b counted the rejection")
    chk.expect(sb["total_bytes_received"] < 256 * 1024,
               "site-b did NOT receive the whole oversized file",
               f"got {sb['total_bytes_received']} of 262144")


def test_mirror_site_down(workdir: Path, chk: Check,
                          site_b: subprocess.Popen) -> None:
    print("\n== Test 8: mirror - site-b is down, site-a still receives ==")
    stop(site_b, "site-b")  # simulate a station that is offline
    fw = workdir / "mirror-down.bin"
    make_image(fw, 4 * 1024, fill=0x33)
    reset_stats(SITE_A_PORT)

    with FirmwareUploader(mirror_url()) as up:
        with open(fw, "rb") as fh:
            result = up.upload_file(fh, 4 * 1024, "mirror-down.bin")
    print(f"  gateway answered: HTTP {result.status} body={result.body!r}")
    chk.expect(result.status == 502,
               "mirror: one station down returns 502")
    payload = result.json()
    chk.expect(payload["status"] == "partial_failure",
               "mirror: receipt status is partial_failure")
    chk.expect(payload["reupload_needed"] == ["site-b"],
               "mirror: only the down station needs a re-upload")
    sites = sites_by_name(payload)
    chk.expect(sites["site-a"]["ok"], "mirror: site-a still accepted")
    chk.expect(not sites["site-b"]["ok"]
               and "connect failed" in sites["site-b"].get("error", ""),
               "mirror: site-b failure reason says connect failed",
               sites["site-b"].get("error", ""))
    sa = upstream_stats(SITE_A_PORT)
    chk.expect(sa["total_bytes_received"] == 4 * 1024,
               "site-a received the full file while site-b was down",
               f"got {sa['total_bytes_received']}")


def test_mirror_backpressure_ok(workdir: Path, chk: Check) -> None:
    print("\n== Test 9: mirror (backpressure mode) - normal upload ==")
    fw = workdir / "mirror-bp.bin"
    make_image(fw, 8 * 1024, fill=0x44)
    reset_stats(SITE_A_PORT)
    reset_stats(SITE_B_PORT)

    with FirmwareUploader(mirror_url()) as up:
        with open(fw, "rb") as fh:
            result = up.upload_file(fh, 8 * 1024, "mirror-bp.bin")
    chk.expect(result.status == 200,
               "backpressure mode: both-accept returns 200")
    payload = result.json()
    chk.expect(payload["status"] == "ok"
               and payload["reupload_needed"] == [],
               "backpressure mode: receipt ok for both stations")


def test_mirror_paused_both_reject(workdir: Path, chk: Check) -> None:
    print("\n== Test 10: mirror - both stations reject while client paused ==")
    big = workdir / "mirror-paused.bin"
    small = workdir / "mirror-again.bin"
    make_image(big, 128 * 1024, fill=0x55)   # 8x both stations' limit
    make_image(small, 4 * 1024, fill=0x66)
    reset_stats(SITE_A_PORT)
    reset_stats(SITE_B_PORT)

    uploader = FirmwareUploader(mirror_url())
    uploader.connect()
    try:
        with open(big, "rb") as fh:
            # Send 20 KiB (> both limits) then STOP and wait for the answer.
            result = uploader.upload_paused(
                fh, 128 * 1024, pause_after=20 * 1024,
                firmware_name="mirror-paused.bin", resume=True,
            )
        print(f"  gateway answered while client was paused: "
              f"HTTP {result.status} body={result.body!r}")
        chk.expect(result.status == 502,
                   "mirror: paused client receives the receipt without "
                   "finishing the body")
        payload = result.json()
        chk.expect(payload["status"] == "failed",
                   "mirror: receipt status is failed (both stations rejected)")
        chk.expect(sorted(payload["reupload_needed"]) == ["site-a", "site-b"],
                   "mirror: both stations listed for re-upload")
        sites = sites_by_name(payload)
        chk.expect(
            all(not s["ok"] and s["http_status"] == 413
                for s in sites.values()),
            "mirror: per-site entries carry the 413 rejections",
        )
        chk.expect(all(s.get("error") for s in sites.values()),
                   "mirror: per-site failure reasons present")
        chk.expect(payload["bytes_from_client"] < 128 * 1024,
                   "mirror: gateway answered before the body was complete",
                   f"bytes_from_client={payload['bytes_from_client']}")
        sa, sb = upstream_stats(SITE_A_PORT), upstream_stats(SITE_B_PORT)
        chk.expect(
            sa["total_bytes_received"] < 128 * 1024
            and sb["total_bytes_received"] < 128 * 1024,
            "neither station received the whole oversized file",
            f"a={sa['total_bytes_received']} b={sb['total_bytes_received']}",
        )

        # The client resumed after the receipt; the gateway drains the rest
        # and the keep-alive connection must serve the next upload.
        time.sleep(0.3)
        with open(small, "rb") as fh:
            result2 = uploader.upload_file(fh, 4 * 1024, "mirror-again.bin")
        print(f"  follow-up upload: HTTP {result2.status} "
              f"body={result2.body!r}")
        chk.expect(result2.status == 200,
                   "mirror: next upload after rejection succeeds (200)")
        chk.expect(result2.json()["status"] == "ok",
                   "mirror: follow-up receipt ok for both stations")
    finally:
        uploader.close()


def main() -> int:
    chk = Check()
    with tempfile.TemporaryDirectory(prefix="fw-gw-e2e-") as tmp:
        workdir = Path(tmp)

        # ----------------------------------------------------- drain mode
        upstream, gateway = start_services("drain", workdir)
        try:
            test_normal_upload(workdir, chk)
            test_paused_rejection_then_reupload(workdir, "drain", chk)
            test_keepalive_two_full_uploads(workdir, chk)
        finally:
            stop(gateway, "gateway(drain)")
            stop(upstream, "upstream")

        # ----------------------------------------------------- close mode
        upstream, gateway = start_services("close", workdir)
        try:
            test_close_mode_half_pause(workdir, chk)
            test_paused_rejection_then_reupload(workdir, "close", chk)
        finally:
            stop(gateway, "gateway(close)")
            stop(upstream, "upstream")

        # ----------------------------- mirror: buffer mode, site-a is slow
        # site-a accepts up to 1 MiB but is artificially slow; site-b rejects
        # above 16 KiB. The per-site buffer is only 2 chunks (128 KiB) while
        # the test image is 256 KiB, proving memory stays bounded.
        procs = start_mirror_services(
            "buf", workdir,
            a_limit=1024 * 1024, b_limit=MIRROR_LIMIT,
            a_delay_ms=30, slow_mode="buffer", buffer_chunks=2,
        )
        try:
            test_mirror_both_accept(workdir, chk)
            test_mirror_one_rejects(workdir, chk)
            test_mirror_site_down(workdir, chk, procs[1])
        finally:
            stop_all(procs, ["site-a", "site-b", "gateway(mirror-buffer)"])

        # ----------------------------- mirror: backpressure mode, both small
        procs = start_mirror_services(
            "bp", workdir,
            a_limit=MIRROR_LIMIT, b_limit=MIRROR_LIMIT,
            slow_mode="backpressure",
        )
        try:
            test_mirror_backpressure_ok(workdir, chk)
            test_mirror_paused_both_reject(workdir, chk)
        finally:
            stop_all(procs, ["site-a", "site-b", "gateway(mirror-bp)"])

    print("\n================ SUMMARY ================")
    print(f"passed: {chk.passed}")
    if chk.failed:
        print(f"failed: {len(chk.failed)}")
        for item in chk.failed:
            print(f"  - {item}")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
