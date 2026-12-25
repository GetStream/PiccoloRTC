#!/usr/bin/env python3
"""Fair, reproducible Piccolo vs WebRTC media quality benchmark orchestrator."""

import argparse
import http.server
import json
import os
import shlex
import shutil
import socketserver
import ssl
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

IMAGE = "piccolo-webrtc-bench"
NETWORK = "piccolo-bench-net"
SENDER = "piccolo-bench-sender"
RECEIVER = "piccolo-bench-receiver"
CALL_CID = "default:bench-compare"
TURN_USER = "bench"
TURN_PASS = "benchpass"
RECORD_DURATION_MS = 21_500  # 19 s ref + 2.5 s tail/latency headroom
BASE_SEED = 20261224


@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    netem_args: str
    udp_blocked: bool = False
    blackout_at_s: float = 0.0
    blackout_dur_s: float = 0.0
    network_change_at_s: float = 0.0
    network_change_netem: str = ""


SCENARIOS: dict[str, Scenario] = {
    "clean": Scenario(
        name="clean",
        description="10 ms one-way delay (20 ms RTT), 2 ms jitter, 0% loss",
        netem_args="delay 10ms 2ms distribution normal",
    ),
    "burst_5pct": Scenario(
        name="burst_5pct",
        description="20 ms one-way (40 ms RTT), 8 ms jitter, Gilbert-Elliott ~5% burst loss",
        netem_args="delay 20ms 8ms distribution normal loss gemodel 1.5% 28% 70% 0.2%",
    ),
    "burst_15pct_reorder": Scenario(
        name="burst_15pct_reorder",
        description="30 ms one-way (60 ms RTT), 15 ms jitter, 5% reorder, GE ~15% burst loss",
        netem_args="delay 30ms 15ms distribution normal reorder 5% 50% loss gemodel 4.5% 25% 75% 1.0%",
    ),
    "blackout_2s": Scenario(
        name="blackout_2s",
        description="20 ms one-way (40 ms RTT), 5 ms jitter, 2 s mid-speech media blackout",
        netem_args="delay 20ms 5ms distribution normal",
        blackout_at_s=6.0,
        blackout_dur_s=2.0,
    ),
    "network_change": Scenario(
        name="network_change",
        description="Wi-Fi (20 ms RTT) to Cellular (70 ms RTT, 12 ms jitter, ~2% burst loss) + receiver IP change",
        netem_args="delay 10ms 2ms distribution normal",
        network_change_at_s=6.0,
        network_change_netem="delay 35ms 12ms distribution normal loss gemodel 0.8% 35% 70% 0.1%",
    ),
    "udp_blocked": Scenario(
        name="udp_blocked",
        description="All UDP blocked (WebRTC TURN-TCP vs Piccolo TLS/TCP), 20 ms one-way, 5 ms jitter",
        netem_args="delay 20ms 5ms distribution normal",
        udp_blocked=True,
    ),
}


def run(cmd: list[str], check: bool = True, capture: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=check, text=True, capture_output=capture)


def dexec(container: str, shell_cmd: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    res = run(["docker", "exec", container, "sh", "-c", shell_cmd], check=False)
    if check and res.returncode != 0:
        raise RuntimeError(
            f"docker exec {container} failed (rc={res.returncode}): {shell_cmd}\n"
            f"STDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
    return res


def dexec_bg(container: str, shell_cmd: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        ["docker", "exec", container, "sh", "-c", shell_cmd],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def clear_impairments(container: str) -> None:
    dexec(
        container,
        "tc qdisc del dev eth0 root 2>/dev/null || true; "
        "iptables -F INPUT 2>/dev/null || true; "
        "iptables -F OUTPUT 2>/dev/null || true",
        check=False,
    )


def apply_impairments(scenario: Scenario, rep: int) -> dict[str, str]:
    verified: dict[str, str] = {}
    for c in (SENDER, RECEIVER):
        clear_impairments(c)
        if scenario.netem_args:
            dexec(c, f"tc qdisc add dev eth0 root netem {scenario.netem_args}")
        if scenario.udp_blocked:
            # Block UDP strictly on eth0 so zero UDP crosses the network between
            # containers (coturn on sender can still relay locally to sender's Chrome).
            dexec(c, "iptables -A OUTPUT -o eth0 -p udp -j DROP && iptables -A INPUT -i eth0 -p udp -j DROP")
        q = dexec(c, "tc qdisc show dev eth0").stdout.strip()
        if scenario.netem_args and "netem" not in q:
            raise RuntimeError(f"tc netem verification failed on {c}: {q}")
        verified[c] = q
    return verified


def read_eth0_bytes(container: str) -> tuple[int, int]:
    res = dexec(
        container,
        "cat /sys/class/net/eth0/statistics/rx_bytes /sys/class/net/eth0/statistics/tx_bytes",
    )
    rx, tx = [int(x.strip()) for x in res.stdout.strip().splitlines()[:2]]
    return rx, tx


def wait_for_path(path: Path, timeout_s: float = 35.0, procs: list[subprocess.Popen[str]] = ()) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.exists():
            return
        for p in procs:
            if p.poll() is not None and p.returncode != 0:
                out, err = p.communicate()
                raise RuntimeError(f"peer exited early (rc={p.returncode}):\nSTDOUT:\n{out}\nSTDERR:\n{err}")
        time.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for {path}")


class SignalState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.offer: dict[str, Any] | None = None
        self.answer: dict[str, Any] | None = None


def start_signal_server(bind_host: str = "0.0.0.0") -> tuple[socketserver.TCPServer, int, SignalState]:
    state = SignalState()

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            with state.lock:
                if self.path == "/offer":
                    state.offer = body
                elif self.path == "/answer":
                    state.answer = body
                else:
                    self.send_response(404)
                    self.end_headers()
                    return
            self.send_response(200)
            self.end_headers()

        def do_GET(self) -> None:
            with state.lock:
                val = state.offer if self.path == "/offer" else state.answer if self.path == "/answer" else None
            if val is None:
                self.send_response(204)
                self.end_headers()
                return
            payload = json.dumps(val).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    socketserver.TCPServer.allow_reuse_address = True
    srv = socketserver.TCPServer((bind_host, 0), Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, port, state


def wait_for_procs(procs: list[tuple[str, subprocess.Popen[str]]], timeout_s: float = 60.0) -> None:
    deadline = time.monotonic() + timeout_s
    for name, p in procs:
        rem = max(1.0, deadline - time.monotonic())
        try:
            out, err = p.communicate(timeout=rem)
        except subprocess.TimeoutExpired as exc:
            p.kill()
            raise TimeoutError(f"{name} timed out") from exc
        if p.returncode != 0:
            raise RuntimeError(f"{name} failed (rc={p.returncode}):\nSTDOUT:\n{out}\nSTDERR:\n{err}")


def parse_iptables_drop_packets(raw: str) -> int:
    total = 0
    for line in raw.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[0].isdigit() and "DROP" in parts:
            total += int(parts[0])
    return total


def maybe_blackout(scenario: Scenario, stop_evt: threading.Event, state_box: dict[str, Any]) -> None:
    if scenario.blackout_dur_s <= 0:
        return
    if stop_evt.wait(scenario.blackout_at_s):
        return
    t0 = time.monotonic()
    state_box["blackout_start_unix_ms"] = round(time.time() * 1000.0, 2)
    dexec(
        RECEIVER,
        "iptables -I OUTPUT 1 -p udp -j DROP && iptables -I INPUT 1 -p udp -j DROP && "
        "iptables -I OUTPUT 1 -p tcp --dport 14543 -j DROP && iptables -I INPUT 1 -p tcp --sport 14543 -j DROP",
        check=False,
    )
    time.sleep(scenario.blackout_dur_s)
    counters = dexec(RECEIVER, "iptables -L INPUT -v -n; iptables -L OUTPUT -v -n", check=False).stdout
    dropped_pkts = parse_iptables_drop_packets(counters)
    dexec(
        RECEIVER,
        "iptables -D OUTPUT -p udp -j DROP 2>/dev/null || true; "
        "iptables -D INPUT -p udp -j DROP 2>/dev/null || true; "
        "iptables -D OUTPUT -p tcp --dport 14543 -j DROP 2>/dev/null || true; "
        "iptables -D INPUT -p tcp --sport 14543 -j DROP 2>/dev/null || true",
        check=False,
    )
    state_box["blackout_end_unix_ms"] = round(time.time() * 1000.0, 2)
    state_box["blackout_actual_ms"] = round((time.monotonic() - t0) * 1000.0, 1)
    state_box["blackout_dropped_packets"] = dropped_pkts


def get_eth0_ipv4_cidr(container: str) -> tuple[str, str, str]:
    """Return (ip, prefixlen, subnet_cidr) for container's primary eth0 IPv4."""
    raw = dexec(container, "ip -4 -o addr show dev eth0 scope global | head -n 1").stdout.strip()
    # e.g. "2: eth0    inet 172.18.0.3/16 brd 172.18.255.255 scope global eth0"
    parts = raw.split()
    cidr = next(p for p in parts if "/" in p)
    ip, plen = cidr.split("/", 1)
    octets = ip.split(".")
    if plen == "16":
        subnet = f"{octets[0]}.{octets[1]}.0.0/16"
    elif plen == "24":
        subnet = f"{octets[0]}.{octets[1]}.{octets[2]}.0/24"
    else:
        subnet = dexec(container, "ip -4 route show dev eth0 proto kernel | awk '{print $1}' | head -n 1").stdout.strip()
    return ip, plen, subnet


def restore_receiver_ip(old_ip: str, new_ip: str, plen: str, subnet: str) -> None:
    dexec(
        RECEIVER,
        f"iptables -F INPUT 2>/dev/null || true; "
        f"iptables -F OUTPUT 2>/dev/null || true; "
        f"ip route replace {subnet} dev eth0 proto kernel scope link src {old_ip} 2>/dev/null || true; "
        f"ip addr del {new_ip}/{plen} dev eth0 2>/dev/null || true",
        check=False,
    )


def maybe_network_change(
    scenario: Scenario,
    stop_evt: threading.Event,
    netchange_file: Path,
    state_box: dict[str, Any],
) -> None:
    if scenario.network_change_at_s <= 0:
        return
    if stop_evt.wait(scenario.network_change_at_s):
        return
    old_ip, plen, subnet = get_eth0_ipv4_cidr(RECEIVER)
    octets = old_ip.split(".")
    last = int(octets[3])
    new_last = 200 + (last % 40)
    if new_last == last:
        new_last = 241
    new_ip = f"{octets[0]}.{octets[1]}.{octets[2]}.{new_last}"
    state_box["old_ip"] = old_ip
    state_box["new_ip"] = new_ip
    state_box["plen"] = plen
    state_box["subnet"] = subnet
    state_box["event_start_unix_ms"] = round(time.time() * 1000.0, 2)

    # Add new IP, switch source route to new IP, drop all traffic on old IP (real OS IP change).
    dexec(
        RECEIVER,
        f"ip addr add {new_ip}/{plen} dev eth0 && "
        f"ip route replace {subnet} dev eth0 proto kernel scope link src {new_ip} && "
        f"iptables -I OUTPUT 1 -s {old_ip} -j DROP && "
        f"iptables -I INPUT 1 -d {old_ip} -j DROP",
        check=False,
    )
    if scenario.network_change_netem:
        for c in (SENDER, RECEIVER):
            dexec(c, f"tc qdisc change dev eth0 root netem {scenario.network_change_netem}", check=False)

    netchange_file.write_text("netchange\n", encoding="utf-8")
    state_box["event_end_unix_ms"] = round(time.time() * 1000.0, 2)
    # Wait briefly to observe dropped packets on old IP for verification.
    if not stop_evt.wait(1.5):
        counters = dexec(RECEIVER, "iptables -L INPUT -v -n; iptables -L OUTPUT -v -n", check=False).stdout
        state_box["old_ip_dropped_packets"] = parse_iptables_drop_packets(counters)


def fetch_sfu_session(recv_sid: str) -> dict[str, Any] | None:
    res = dexec(
        SENDER,
        "python3 -c 'import urllib.request; print(urllib.request.urlopen(\"http://127.0.0.1:14545/status\").read().decode())'",
        check=False,
    )
    if res.returncode != 0 or not res.stdout.strip():
        return None
    try:
        status = json.loads(res.stdout)
    except json.JSONDecodeError:
        return None
    for sess in status.get("sessions", []):
        if sess.get("session_id") == recv_sid:
            return sess
    return None


def track_stats(qst1: dict[str, Any] | None) -> dict[str, int] | None:
    if not qst1 or not qst1.get("tracks"):
        return None
    t0 = qst1["tracks"][0]
    return {
        "played_ms": int(t0.get("played_ms", 0) or 0),
        "concealed_ms": int(t0.get("concealed_ms", 0) or 0),
        "underruns": int(t0.get("underruns", 0) or 0),
        "buffer_ms": int(t0.get("buffer_ms", 0) or 0),
        "packets_lost": int(t0.get("packets_lost", 0) or 0),
        "packets_recovered": int(t0.get("packets_recovered", 0) or 0),
    }


def run_piccolo_once(
    scenario: Scenario,
    rep: int,
    work_dir: Path,
    sender_ip: str,
    run_id: str,
) -> dict[str, Any]:
    prefix = f"/work/{run_id}_piccolo"
    ready_s = work_dir / f"{run_id}_piccolo_s.ready"
    ready_r = work_dir / f"{run_id}_piccolo_r.ready"
    go = work_dir / f"{run_id}_piccolo.go"
    nc_file = work_dir / f"{run_id}_piccolo.netchange"
    nc_flag = f"--netchange-file {prefix}.netchange" if scenario.network_change_at_s > 0 else ""
    out_wav = work_dir / f"{run_id}_piccolo.wav"
    meta_s_path = work_dir / f"{run_id}_piccolo_s.json"
    meta_r_path = work_dir / f"{run_id}_piccolo_r.json"
    cid = f"{CALL_CID}-{scenario.name}-r{rep}"

    p_send = dexec_bg(
        SENDER,
        f"piccolo-peer --role sender --url 127.0.0.1:14543 --call-cid {cid} "
        f"--ca-pem /work/ca.pem --input-wav /work/ref.wav "
        f"--meta-out {prefix}_s.json --ready-file {prefix}_s.ready --go-file {prefix}.go",
    )
    p_recv = dexec_bg(
        RECEIVER,
        f"piccolo-peer --role receiver --url {sender_ip}:14543 --call-cid {cid} "
        f"--ca-pem /work/ca.pem --output-wav {prefix}.wav --duration-ms {RECORD_DURATION_MS} "
        f"{nc_flag} --meta-out {prefix}_r.json --ready-file {prefix}_r.ready --go-file {prefix}.go",
    )

    wait_for_path(ready_s, procs=[p_send, p_recv])
    wait_for_path(ready_r, procs=[p_send, p_recv])

    # Read exact receiver session_id written by piccolo-peer to bind qst1_before/after deterministically.
    recv_sid = ready_r.read_text(encoding="utf-8").strip()
    pre_sess = fetch_sfu_session(recv_sid) if recv_sid else None
    qst1_before: dict[str, Any] | None = pre_sess.get("last_qst1") if pre_sess else None

    rx0, tx0 = read_eth0_bytes(RECEIVER)
    t_go = time.monotonic()
    go.write_text("go\n", encoding="utf-8")

    stop_evt = threading.Event()
    blackout_info: dict[str, Any] = {}
    netchange_info: dict[str, Any] = {}
    bt = threading.Thread(target=maybe_blackout, args=(scenario, stop_evt, blackout_info), daemon=True)
    bt.start()
    nt = threading.Thread(target=maybe_network_change, args=(scenario, stop_evt, nc_file, netchange_info), daemon=True)
    nt.start()

    # Poll SFU /status every 1.0 s during the active speech window (t=2..18s)
    # to compute active-call mean buffer_ms symmetrically with WebRTC.
    status_box: dict[str, Any] = {"buffer_samples": [], "sfu_session": None, "qst1_after": None}

    def poll_status() -> None:
        last_sess: dict[str, Any] | None = None
        last_qst1: dict[str, Any] | None = None
        while not stop_evt.wait(1.0):
            elapsed = time.monotonic() - t_go
            if elapsed > (RECORD_DURATION_MS - 300) / 1000.0:
                break
            if not recv_sid:
                continue
            sess = fetch_sfu_session(recv_sid)
            if sess is None:
                continue
            last_sess = sess
            q = sess.get("last_qst1")
            if q:
                last_qst1 = q
                ts = track_stats(q)
                if ts and 2.0 <= elapsed <= 18.0:
                    status_box["buffer_samples"].append(ts["buffer_ms"])
        status_box["sfu_session"] = last_sess
        status_box["qst1_after"] = last_qst1

    st = threading.Thread(target=poll_status, daemon=True)
    st.start()

    wait_for_procs([("piccolo-sender", p_send), ("piccolo-receiver", p_recv)])
    elapsed_s = max(0.001, time.monotonic() - t_go)
    stop_evt.set()
    bt.join(timeout=5)
    nt.join(timeout=5)
    st.join(timeout=5)
    if netchange_info.get("new_ip"):
        restore_receiver_ip(netchange_info["old_ip"], netchange_info["new_ip"], netchange_info["plen"], netchange_info["subnet"])
    rx1, tx1 = read_eth0_bytes(RECEIVER)

    meta_s = json.loads(meta_s_path.read_text(encoding="utf-8"))
    meta_r = json.loads(meta_r_path.read_text(encoding="utf-8"))
    if not meta_r.get("media_capable") or not meta_s.get("media_capable"):
        raise RuntimeError(f"Piccolo media_capable=false (sender={meta_s.get('media_capable')}, recv={meta_r.get('media_capable')})")

    sfu_session = status_box["sfu_session"]
    qst1_after = status_box["qst1_after"]
    # Fallback lookup using exact session_id from receiver metadata if pre-GO match missed.
    if qst1_after is None:
        final_sess = fetch_sfu_session(meta_r.get("session_id", ""))
        if final_sess:
            sfu_session = final_sess
            qst1_after = final_sess.get("last_qst1")

    t_b = track_stats(qst1_before)
    t_a = track_stats(qst1_after)
    conceal_pct = None
    underruns = None
    packets_lost = None
    packets_recovered = None
    if t_a is not None:
        b = t_b if (t_b and t_a["played_ms"] >= t_b["played_ms"]) else {"played_ms": 0, "concealed_ms": 0, "underruns": 0, "packets_lost": 0, "packets_recovered": 0}
        d_played = t_a["played_ms"] - b["played_ms"]
        d_conc = max(0, t_a["concealed_ms"] - b["concealed_ms"])
        if d_played > 0:
            conceal_pct = round(100.0 * d_conc / d_played, 2)
        underruns = max(0, t_a["underruns"] - b["underruns"])
        packets_lost = max(0, t_a["packets_lost"] - b["packets_lost"])
        packets_recovered = max(0, t_a["packets_recovered"] - b["packets_recovered"])

    buf_samples = status_box["buffer_samples"]
    buffer_ms = (
        round(sum(buf_samples) / len(buf_samples), 1)
        if buf_samples
        else (t_a["buffer_ms"] if t_a is not None else None)
    )

    ev_end = blackout_info.get("blackout_end_unix_ms") or netchange_info.get("event_end_unix_ms")
    ev_flag = f"--event-end-unix-ms {ev_end}" if ev_end is not None else ""
    conc_flag = f"--conceal-pct {conceal_pct}" if conceal_pct is not None else ""

    score_res = dexec(
        SENDER,
        f"python3 /opt/bench/score.py --ref-wav /work/ref.wav --ref-meta /work/ref_meta.json "
        f"--out-wav {prefix}.wav --send-meta {prefix}_s.json --recv-meta {prefix}_r.json "
        f"{ev_flag} {conc_flag} --json-out {prefix}_score.json",
    )
    score = json.loads(score_res.stdout)

    return {
        "status": "ok",
        "stack": "piccolo",
        "scenario": scenario.name,
        "rep": rep,
        "transport": meta_r.get("transport") or meta_s.get("transport"),
        "codec": meta_s.get("codec"),
        "join_ms": round(float(meta_r.get("join_ms", 0.0)), 1),
        "score": score,
        "conceal_pct": conceal_pct,
        "buffer_ms": buffer_ms,
        "buffer_samples_ms": buf_samples,
        "underruns": underruns,
        "packets_lost": packets_lost,
        "packets_recovered": packets_recovered,
        "disconnect_count": int(meta_r.get("disconnect_count", 0) or 0),
        "reconnect_count": int(meta_r.get("reconnect_count", 0) or 0),
        "handover_count": int(meta_r.get("handover_count", 0) or 0),
        "wire_rx_kbps": round((rx1 - rx0) * 8.0 / elapsed_s / 1000.0, 1),
        "wire_tx_kbps": round((tx1 - tx0) * 8.0 / elapsed_s / 1000.0, 1),
        "elapsed_s": round(elapsed_s, 2),
        "qst1_before": qst1_before,
        "qst1_after": qst1_after,
        "sfu_session": sfu_session,
        "blackout": blackout_info,
        "network_change": netchange_info,
        "sender_meta": meta_s,
        "receiver_meta": meta_r,
        "out_wav": str(out_wav),
    }


_SIG_PORT_SEQ = 0


def next_sig_port() -> int:
    global _SIG_PORT_SEQ
    _SIG_PORT_SEQ += 1
    return 18900 + _SIG_PORT_SEQ


def run_webrtc_once(
    scenario: Scenario,
    rep: int,
    work_dir: Path,
    sender_ip: str,
    run_id: str,
) -> dict[str, Any]:
    prefix = f"/work/{run_id}_webrtc"
    ready_s = work_dir / f"{run_id}_webrtc_s.ready"
    ready_r = work_dir / f"{run_id}_webrtc_r.ready"
    go = work_dir / f"{run_id}_webrtc.go"
    nc_file = work_dir / f"{run_id}_webrtc.netchange"
    nc_flag = f"--netchange-file {prefix}.netchange" if scenario.network_change_at_s > 0 else ""
    out_wav = work_dir / f"{run_id}_webrtc.wav"
    meta_s_path = work_dir / f"{run_id}_webrtc_s.json"
    meta_r_path = work_dir / f"{run_id}_webrtc_r.json"

    # Run a tiny SDP/ICE relay inside the sender container (zero media touches it).
    sig_port = next_sig_port()
    sig_script = (
        "import http.server, json, threading\n"
        "st = {'offer': None, 'answer': None}\n"
        "lk = threading.Lock()\n"
        "class H(http.server.BaseHTTPRequestHandler):\n"
        "    def log_message(self, *a): pass\n"
        "    def do_POST(self):\n"
        "        n = int(self.headers.get('Content-Length','0'))\n"
        "        b = json.loads(self.rfile.read(n).decode())\n"
        "        with lk:\n"
        "            st[self.path.lstrip('/')] = b\n"
        "        self.send_response(200); self.end_headers()\n"
        "    def do_GET(self):\n"
        "        with lk:\n"
        "            v = st.get(self.path.lstrip('/'))\n"
        "        if v is None:\n"
        "            self.send_response(204); self.end_headers(); return\n"
        "        d = json.dumps(v).encode()\n"
        "        self.send_response(200)\n"
        "        self.send_header('Content-Type','application/json')\n"
        "        self.send_header('Content-Length', str(len(d)))\n"
        "        self.end_headers(); self.wfile.write(d)\n"
        f"http.server.ThreadingHTTPServer(('0.0.0.0', {sig_port}), H).serve_forever()\n"
    )
    sig_proc = dexec_bg(SENDER, f"python3 -c {shlex.quote(sig_script)}")
    time.sleep(0.25)

    try:
        turn_flags = ""
        if scenario.udp_blocked:
            turn_flags = f"--turn-url turn:{sender_ip}:3478?transport=tcp --turn-user {TURN_USER} --turn-pass {TURN_PASS}"

        sig_url_s = f"http://127.0.0.1:{sig_port}"
        sig_url_r = f"http://{sender_ip}:{sig_port}"

        p_send = dexec_bg(
            SENDER,
            f"node /opt/bench/webrtc-peer/peer.mjs --role sender --signal-url {sig_url_s} "
            f"--input-wav /work/ref.wav {turn_flags} "
            f"--meta-out {prefix}_s.json --ready-file {prefix}_s.ready --go-file {prefix}.go",
        )
        p_recv = dexec_bg(
            RECEIVER,
            f"node /opt/bench/webrtc-peer/peer.mjs --role receiver --signal-url {sig_url_r} "
            f"--output-wav {prefix}.wav --duration-ms {RECORD_DURATION_MS} {turn_flags} {nc_flag} "
            f"--meta-out {prefix}_r.json --ready-file {prefix}_r.ready --go-file {prefix}.go",
        )

        wait_for_path(ready_s, timeout_s=40.0, procs=[p_send, p_recv])
        wait_for_path(ready_r, timeout_s=40.0, procs=[p_send, p_recv])

        rx0, tx0 = read_eth0_bytes(RECEIVER)
        t_go = time.monotonic()
        go.write_text("go\n", encoding="utf-8")

        stop_evt = threading.Event()
        blackout_info: dict[str, Any] = {}
        netchange_info: dict[str, Any] = {}
        bt = threading.Thread(target=maybe_blackout, args=(scenario, stop_evt, blackout_info), daemon=True)
        bt.start()
        nt = threading.Thread(target=maybe_network_change, args=(scenario, stop_evt, nc_file, netchange_info), daemon=True)
        nt.start()

        wait_for_procs([("webrtc-sender", p_send), ("webrtc-receiver", p_recv)], timeout_s=75.0)
        elapsed_s = max(0.001, time.monotonic() - t_go)
        stop_evt.set()
        bt.join(timeout=5)
        nt.join(timeout=5)
        if netchange_info.get("new_ip"):
            restore_receiver_ip(netchange_info["old_ip"], netchange_info["new_ip"], netchange_info["plen"], netchange_info["subnet"])
        rx1, tx1 = read_eth0_bytes(RECEIVER)
    finally:
        sig_proc.terminate()
        try:
            sig_proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            sig_proc.kill()
        dexec(SENDER, f"pkill -f 'ThreadingHTTPServer.*{sig_port}' 2>/dev/null || true", check=False)

    meta_s = json.loads(meta_s_path.read_text(encoding="utf-8"))
    meta_r = json.loads(meta_r_path.read_text(encoding="utf-8"))
    neg = meta_r.get("negotiated") or {}
    if not neg.get("red"):
        raise RuntimeError(f"WebRTC failed to negotiate audio/red: {neg}")
    if "maxaveragebitrate=32000" not in str(neg.get("opusFmtp") or ""):
        raise RuntimeError(f"WebRTC Opus fmtp missing maxaveragebitrate=32000: {neg}")

    # Compute delta stats over the exact recording window.
    ib_b = (meta_r.get("stats_before", {}).get("inbound") or [{}])[0]
    ib_a = (meta_r.get("stats_after", {}).get("inbound") or [{}])[0]
    d_total = (ib_a.get("totalSamplesReceived") or 0) - (ib_b.get("totalSamplesReceived") or 0)
    d_conceal = (ib_a.get("concealedSamples") or 0) - (ib_b.get("concealedSamples") or 0)
    d_silent_conceal = (ib_a.get("silentConcealedSamples") or 0) - (ib_b.get("silentConcealedSamples") or 0)
    d_audible_conceal = max(0, d_conceal - d_silent_conceal)
    d_jbd = (ib_a.get("jitterBufferDelay") or 0.0) - (ib_b.get("jitterBufferDelay") or 0.0)
    d_jbe = (ib_a.get("jitterBufferEmittedCount") or 0) - (ib_b.get("jitterBufferEmittedCount") or 0)
    d_events = (ib_a.get("concealmentEvents") or 0) - (ib_b.get("concealmentEvents") or 0)
    conceal_pct = round(100.0 * d_audible_conceal / d_total, 2) if d_total > 0 else None
    buffer_ms = round(1000.0 * d_jbd / d_jbe, 1) if d_jbe > 0 else None

    pair = meta_r.get("stats_after", {}).get("selectedPair") or {}
    proto = pair.get("relayProtocol") or pair.get("localProtocol", "?")
    transport = f"{pair.get('localCandidateType', '?')}/{proto}"

    ev_end = blackout_info.get("blackout_end_unix_ms") or netchange_info.get("event_end_unix_ms")
    ev_flag = f"--event-end-unix-ms {ev_end}" if ev_end is not None else ""
    conc_flag = f"--conceal-pct {conceal_pct}" if conceal_pct is not None else ""

    score_res = dexec(
        SENDER,
        f"python3 /opt/bench/score.py --ref-wav /work/ref.wav --ref-meta /work/ref_meta.json "
        f"--out-wav {prefix}.wav --send-meta {prefix}_s.json --recv-meta {prefix}_r.json "
        f"{ev_flag} {conc_flag} --json-out {prefix}_score.json",
    )
    score = json.loads(score_res.stdout)

    return {
        "status": "ok",
        "stack": "webrtc",
        "scenario": scenario.name,
        "rep": rep,
        "transport": transport,
        "codec": meta_r.get("codec"),
        "join_ms": round(float(meta_r.get("join_ms", 0.0)), 1),
        "score": score,
        "conceal_pct": conceal_pct,
        "conceal_total_pct": round(100.0 * d_conceal / d_total, 2) if d_total > 0 else None,
        "buffer_ms": buffer_ms,
        "underruns": d_events,
        "disconnect_count": int(meta_r.get("disconnect_count", 0) or 0),
        "reconnect_count": int(meta_r.get("reconnect_count", 0) or 0),
        "ice_restart_count": int(meta_r.get("ice_restart_count", 0) or 0),
        "wire_rx_kbps": round((rx1 - rx0) * 8.0 / elapsed_s / 1000.0, 1),
        "wire_tx_kbps": round((tx1 - tx0) * 8.0 / elapsed_s / 1000.0, 1),
        "elapsed_s": round(elapsed_s, 2),
        "selected_pair": pair,
        "blackout": blackout_info,
        "network_change": netchange_info,
        "sender_meta": meta_s,
        "receiver_meta": meta_r,
        "out_wav": str(out_wav),
    }


def fmt_med_range(vals: list[float], digits: int = 2) -> str:
    clean = [v for v in vals if v is not None]
    if not clean:
        return "n/a"
    med = statistics.median(clean)
    if len(clean) == 1:
        return f"{med:.{digits}f}"
    return f"{med:.{digits}f} ({min(clean):.{digits}f}..{max(clean):.{digits}f})"


def collect_manifest(repo_root: Path, ref_meta: dict[str, Any], cli_flags: list[str], netem_verified: dict[str, dict[str, str]]) -> dict[str, Any]:
    git_sha = run(["git", "-C", str(repo_root), "rev-parse", "HEAD"], check=False).stdout.strip()
    git_dirty = bool(run(["git", "-C", str(repo_root), "status", "--porcelain"], check=False).stdout.strip())
    img_id = run(["docker", "image", "inspect", "-f", "{{.Id}}", IMAGE], check=False).stdout.strip()
    kernel = dexec(SENDER, "uname -r", check=False).stdout.strip()
    tc_ver = dexec(SENDER, "tc -V", check=False).stdout.strip()
    chrome_ver = dexec(
        SENDER,
        "cd /opt/bench/webrtc-peer && node -e 'import(\"playwright\").then(async ({chromium}) => { const b = await chromium.launch({headless:true,args:[\"--no-sandbox\"]}); console.log(b.version()); await b.close(); })'",
        check=False,
    ).stdout.strip()
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "docker_image_id": img_id,
        "kernel": kernel,
        "chromium_version": chrome_ver,
        "tc_version": tc_ver,
        "ref_wav_sha256": ref_meta.get("ref_wav_sha256"),
        "ref_source": ref_meta.get("source"),
        "netem_commands": {k: v.netem_args for k, v in SCENARIOS.items()},
        "netem_verified": netem_verified,
        "cli_flags": cli_flags,
    }


def fmt_med(vals: list[float], digits: int = 2) -> str:
    clean = [v for v in vals if v is not None]
    if not clean:
        return "n/a"
    return f"{statistics.median(clean):.{digits}f}"


def render_markdown(
    results: list[dict[str, Any]],
    scenarios: list[str],
    reps: int,
    manifest: dict[str, Any] | None = None,
) -> str:
    lines = [
        "# PiccoloRTC vs WebRTC Media Quality Report",
        "",
        f"Reps per scenario: {reps}. Alternating execution order per rep (odd: WebRTC then Piccolo; even: Piccolo then WebRTC).",
        "",
        "## Executive Summary",
        "",
        "Median values per scenario. Higher is better for MOS; lower is better for latency, concealment, gap, wire kbps, and disconnects.",
        "",
        "| Scenario | Stack | MOS (WB-PESQ) | Latency ms | Conceal % | Max Gap ms | Wire kbps | Disconnects |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for sname in scenarios:
        for stack in ("piccolo", "webrtc"):
            rows = [r for r in results if r["scenario"] == sname and r["stack"] == stack and r.get("status", "ok") == "ok"]
            if not rows:
                lines.append(f"| `{sname}` | `{stack}` | n/a | n/a | n/a | n/a | n/a | n/a |")
                continue
            lines.append(
                f"| `{sname}` | `{stack}` | "
                f"{fmt_med([r['score'].get('wb_pesq') for r in rows], 2)} | "
                f"{fmt_med([r['score'].get('latency_ms', r['score'].get('latency_start_ms')) for r in rows], 0)} | "
                f"{fmt_med([r.get('conceal_pct') for r in rows], 2)} | "
                f"{fmt_med([r['score'].get('max_gap_ms') for r in rows], 0)} | "
                f"{fmt_med([r.get('wire_rx_kbps') for r in rows], 1)} | "
                f"{fmt_med([r.get('disconnect_count', 0) for r in rows], 0)} |"
            )

    lines.extend([
        "",
        "## Audio Quality & Intelligibility (`median (min..max)`)",
        "",
        "| Scenario | Stack | Ok | MOS (WB-PESQ) | MOS (E-Model) | ESTOI | PSNR dB | SegSNR dB | LSD dB |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for sname in scenarios:
        for stack in ("piccolo", "webrtc"):
            all_rows = [r for r in results if r["scenario"] == sname and r["stack"] == stack]
            rows = [r for r in all_rows if r.get("status", "ok") == "ok"]
            if not all_rows:
                continue
            ok_str = f"{len(rows)}/{len(all_rows)}"
            if not rows:
                lines.append(f"| `{sname}` | `{stack}` | {ok_str} | n/a | n/a | n/a | n/a | n/a | n/a |")
                continue
            lines.append(
                f"| `{sname}` | `{stack}` | {ok_str} | "
                f"{fmt_med_range([r['score'].get('wb_pesq') for r in rows], 3)} | "
                f"{fmt_med_range([r['score'].get('mos_emodel') for r in rows], 3)} | "
                f"{fmt_med_range([r['score'].get('estoi') for r in rows], 3)} | "
                f"{fmt_med_range([r['score'].get('psnr_db') for r in rows], 2)} | "
                f"{fmt_med_range([r['score'].get('seg_snr_db') for r in rows], 2)} | "
                f"{fmt_med_range([r['score'].get('lsd_db') for r in rows], 2)} |"
            )

    lines.extend([
        "",
        "## Timing, Recovery & Network (`median (min..max)`)",
        "",
        "| Scenario | Stack | Transport | Join ms | Latency ms | Jitter Step ms | Buffer ms | Conceal % | Max Gap ms | Recovery ms | Disc / Reconn | Wire RX kbps |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for sname in scenarios:
        for stack in ("piccolo", "webrtc"):
            rows = [r for r in results if r["scenario"] == sname and r["stack"] == stack and r.get("status", "ok") == "ok"]
            if not rows:
                continue
            transports = sorted({str(r.get("transport") or "?") for r in rows})
            disc_tot = int(statistics.median([r.get("disconnect_count", 0) for r in rows]))
            rec_tot = int(statistics.median([r.get("reconnect_count", 0) for r in rows]))
            lines.append(
                f"| `{sname}` | `{stack}` | `{','.join(transports)}` | "
                f"{fmt_med_range([r.get('join_ms') for r in rows], 1)} | "
                f"{fmt_med_range([r['score'].get('latency_ms', r['score'].get('latency_start_ms')) for r in rows], 1)} | "
                f"{fmt_med_range([r['score'].get('max_jitter_step_ms') for r in rows], 1)} | "
                f"{fmt_med_range([r.get('buffer_ms') for r in rows], 1)} | "
                f"{fmt_med_range([r.get('conceal_pct') for r in rows], 2)} | "
                f"{fmt_med_range([r['score'].get('max_gap_ms') for r in rows], 0)} | "
                f"{fmt_med_range([r['score'].get('recovery_ms', r['score'].get('blackout_recovery_ms')) for r in rows], 0)} | "
                f"{disc_tot} / {rec_tot} | "
                f"{fmt_med_range([r.get('wire_rx_kbps') for r in rows], 1)} |"
            )

    lines.extend([
        "",
        "## Methodology & Environment",
        "",
        "- **Stacks:** Real native Piccolo (`crates/media-android::host::Host`, `media-signal`, `media-base` NetEQ, `libopus 1.6.1`, adaptive RFC 2198 RED `0..2`, separate-SSRC RFC 4588 RTX, NACK, `QST1`) through `examples/showcase/sfu -no-aria` vs real headless Chromium (`libwebrtc` NetEQ, Opus, native `audio/red`, NACK/RTX, ICE/DTLS-SRTP, stock `coturn` TURN-TCP on `udp_blocked`).",
        "- **Matched codec settings:** 48 kHz mono Opus, 32 kbps target bitrate, `minptime=10`, in-band FEC enabled, DTX enabled, RED and RTX enabled.",
        "- **Network emulation:** Linux `tc netem` on `eth0` of both containers (normal jitter, kernel Gilbert-Elliott `loss gemodel`, packet reorder), `iptables` scoped to `eth0` for `udp_blocked` and `blackout_2s`, and live receiver IP switch + Wi-Fi to Cellular transition + simultaneous `network_changed()` / `restartIce()` for `network_change`.",
        "- **Metrics:** WB-PESQ (ITU-T P.862.2 MOS-LQO on utterance-aligned speech), E-Model MOS (ITU-T G.107 simplified conversational MOS from latency and concealment), utterance-aligned ESTOI, full-scale waveform PSNR (`20*log10(1/RMSE)`), SegSNR, LSD, active-call concealment delta (`QST1` vs `getStats()`), recovery ms to `-35 dBFS`, lifecycle disconnect/reconnect counters, and kernel `/sys/class/net/eth0/statistics/rx_bytes` wire kbps.",
    ])
    if manifest:
        lines.extend([
            f"- **Commit:** `{manifest.get('git_sha', '?')[:12]}` (dirty={manifest.get('git_dirty')})",
            f"- **Docker image:** `{manifest.get('docker_image_id', '?')[:19]}`",
            f"- **Host kernel / Chromium / tc:** `{manifest.get('kernel', '?')}` / `{manifest.get('chromium_version', '?')}` / `{manifest.get('tc_version', '?')}`",
            f"- **Ref WAV SHA-256:** `{manifest.get('ref_wav_sha256', '?')}`",
            f"- **CLI flags:** `{manifest.get('cli_flags', [])}`",
            f"- **Timestamp UTC:** `{manifest.get('timestamp_utc', '?')}`",
        ])
    return "\n".join(lines) + "\n"


def cleanup_docker() -> None:
    run(["docker", "rm", "-f", SENDER, RECEIVER], check=False)
    run(["docker", "network", "rm", NETWORK], check=False)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--quick", action="store_true", help="Run 1 rep per scenario")
    ap.add_argument("--scenarios", default=",".join(SCENARIOS.keys()))
    ap.add_argument("--input", default="", help="Optional custom speech WAV/audio file")
    ap.add_argument("--no-build", action="store_true")
    ap.add_argument("--out-dir", default="")
    args = ap.parse_args()

    reps = 1 if args.quick else max(1, args.reps)
    scenario_names = [s.strip() for s in args.scenarios.split(",") if s.strip()]
    for s in scenario_names:
        if s not in SCENARIOS:
            sys.exit(f"Unknown scenario: {s} (valid: {', '.join(SCENARIOS)})")

    repo_root = Path(__file__).resolve().parents[2]
    bench_dir = Path(__file__).resolve().parent
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(args.out_dir) if args.out_dir else bench_dir / "out" / ts
    out_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(out_dir, 0o777)

    if not args.no_build:
        print(f"[build] Building Docker image {IMAGE}...")
        run(
            ["docker", "build", "-t", IMAGE, "-f", str(bench_dir / "Dockerfile"), str(repo_root)],
            check=True,
            capture=False,
        )

    cleanup_docker()
    results: list[dict[str, Any]] = []
    try:
        print(f"[setup] Starting isolated Docker network {NETWORK} and containers...")
        run(["docker", "network", "create", NETWORK])
        for name in (SENDER, RECEIVER):
            run([
                "docker", "run", "-d", "--name", name, "--network", NETWORK,
                "--cap-add=NET_ADMIN", "-v", f"{out_dir}:/work",
                IMAGE, "sleep", "infinity",
            ])

        sender_ip = run([
            "docker", "inspect", "-f",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", SENDER,
        ]).stdout.strip()
        print(f"[setup] sender_ip={sender_ip}")

        # Generate ref.wav inside container.
        if args.input:
            custom_dest = out_dir / "custom_input"
            shutil.copy2(args.input, custom_dest)
            in_flag = "--input /work/custom_input"
        else:
            in_flag = ""
        dexec(
            SENDER,
            f"python3 /opt/bench/generate_ref.py --output-wav /work/ref.wav "
            f"--meta-out /work/ref_meta.json {in_flag}",
        )

        # Start Showcase SFU (no aria) + stock coturn on sender container.
        dexec(
            SENDER,
            f"nohup showcase-sfu -no-aria -sfu-a 0.0.0.0:14543 -sfu-b 0.0.0.0:14544 "
            f"-sfu-c '' -control 0.0.0.0:14545 -tls-hosts {sender_ip},{SENDER} "
            f">/tmp/sfu.log 2>&1 &",
        )
        dexec(
            SENDER,
            f"nohup turnserver -n --listening-port=3478 --listening-ip={sender_ip} "
            f"--relay-ip={sender_ip} --external-ip={sender_ip} --realm=bench.local "
            f"--user={TURN_USER}:{TURN_PASS} --lt-cred-mech --fingerprint "
            f"--no-tls --no-dtls --no-cli --no-rfc5780 --allow-loopback-peers "
            f"--log-file=/tmp/turn.log >/dev/null 2>&1 &",
        )

        # Wait for SFU control HTTP and export CA PEM.
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            r = dexec(
                SENDER,
                "python3 -c \"import urllib.request, ssl; "
                "der=urllib.request.urlopen('http://127.0.0.1:14545/ca.der').read(); "
                "open('/work/ca.pem','w').write(ssl.DER_cert_to_PEM_cert(der))\"",
                check=False,
            )
            if r.returncode == 0 and (out_dir / "ca.pem").exists():
                break
            time.sleep(0.2)
        else:
            sfu_log = dexec(SENDER, "cat /tmp/sfu.log", check=False).stdout
            raise RuntimeError(f"showcase-sfu failed to start:\n{sfu_log}")

        # Run scorer unit tests once against the container's Python environment.
        print("[check] Running scorer unit tests inside container...")
        t_res = dexec(SENDER, "cd /opt/bench && python3 -m unittest -v test_score")
        print(t_res.stderr.strip() or t_res.stdout.strip())

        ref_meta = json.loads((out_dir / "ref_meta.json").read_text(encoding="utf-8"))
        netem_verified: dict[str, dict[str, str]] = {}

        for sname in scenario_names:
            sc = SCENARIOS[sname]
            for rep in range(1, reps + 1):
                print(f"[run] scenario={sname} rep={rep}/{reps} ({sc.description})")
                order = ("webrtc", "piccolo") if rep % 2 == 1 else ("piccolo", "webrtc")
                for stack in order:
                    # Re-apply impairments per stack so mid-run mutations (e.g. network_change) never leak.
                    netem_verified[sname] = apply_impairments(sc, rep)
                    run_id = f"{sname}_r{rep}"
                    # Ensure clean pause between runs so queues drain.
                    time.sleep(0.4)
                    try:
                        if stack == "piccolo":
                            res = run_piccolo_once(sc, rep, out_dir, sender_ip, run_id)
                        else:
                            res = run_webrtc_once(sc, rep, out_dir, sender_ip, run_id)
                        results.append(res)
                        sc_out = res["score"]
                        ev_s = f" rec={sc_out.get('recovery_ms')}ms" if (sc.blackout_dur_s > 0 or sc.network_change_at_s > 0) else ""
                        print(
                            f"  -> {stack:7s} tr={res['transport']:12s} "
                            f"PESQ={sc_out['wb_pesq']} EMOS={sc_out.get('mos_emodel')} "
                            f"PSNR={sc_out.get('psnr_db')}dB ESTOI={sc_out['estoi']} "
                            f"lat={sc_out.get('latency_ms')}ms conceal={res['conceal_pct']}% "
                            f"gap={sc_out['max_gap_ms']}ms{ev_s} "
                            f"disc={res.get('disconnect_count', 0)}/{res.get('reconnect_count', 0)} "
                            f"buf={res['buffer_ms']}ms rx={res['wire_rx_kbps']}kbps"
                        )
                    except Exception as exc:
                        print(f"  -> {stack:7s} FAILED: {exc}")
                        results.append({
                            "status": "failed",
                            "stack": stack,
                            "scenario": sc.name,
                            "rep": rep,
                            "error": str(exc),
                        })
                    finally:
                        clear_impairments(SENDER)
                        clear_impairments(RECEIVER)

        manifest = collect_manifest(repo_root, ref_meta, sys.argv[1:], netem_verified)
        payload = {"manifest": manifest, "results": results}
        (out_dir / "results.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        report = render_markdown(results, scenario_names, reps, manifest=manifest)
        (out_dir / "report.md").write_text(report, encoding="utf-8")
        print("\n" + report)
        print(f"Saved raw WAVs, JSON, and report to {out_dir}")
    finally:
        cleanup_docker()


if __name__ == "__main__":
    main()
