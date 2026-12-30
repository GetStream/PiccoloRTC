#!/usr/bin/env python3
"""Fair, reproducible Piccolo vs WebRTC media quality benchmark orchestrator."""

import argparse
import json
import os
import re
import shlex
import shutil
import statistics
import subprocess
import sys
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
# Trigger mid-call impairments solidly inside Sentence 1 active speech.
ACTIVE_EVENT_AT_S = 7.5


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


# Gilbert-Elliott stationary loss L = p/(p+r)*(1-h) + r/(p+r)*(1-k):
# - burst_5pct:        2.1/30.1*0.70 + 28/30.1*0.002 = 5.07%
# - burst_15pct:       5.8/30.8*0.75 + 25/30.8*0.010 = 14.93%
# - cellular change:   1.0/36.0*0.70 + 35/36.0*0.001 = 2.04%
SCENARIOS: dict[str, Scenario] = {
    "clean": Scenario(
        name="clean",
        description="10 ms one-way delay (20 ms RTT), 2 ms jitter, 0% loss",
        netem_args="delay 10ms 2ms distribution normal",
    ),
    "rare_loss": Scenario(
        name="rare_loss",
        description="40 ms one-way (80 ms RTT), 5 ms jitter, 0.5% random loss",
        netem_args="delay 40ms 5ms distribution normal loss random 0.5%",
    ),
    "burst_5pct": Scenario(
        name="burst_5pct",
        description="20 ms one-way (40 ms RTT), 8 ms jitter, Gilbert-Elliott ~5.1% burst loss",
        netem_args="delay 20ms 8ms distribution normal loss gemodel 2.1% 28% 70% 0.2%",
    ),
    "burst_15pct_reorder": Scenario(
        name="burst_15pct_reorder",
        description="30 ms one-way (60 ms RTT), 15 ms jitter, 5% reorder, GE ~14.9% burst loss",
        netem_args="delay 30ms 15ms distribution normal reorder 5% 50% loss gemodel 5.8% 25% 75% 1.0%",
    ),
    "long_haul": Scenario(
        name="long_haul",
        description="125 ms one-way (250 ms RTT), 8 ms jitter, Gilbert-Elliott ~5.1% burst loss",
        netem_args="delay 125ms 8ms distribution normal loss gemodel 2.1% 28% 70% 0.2%",
    ),
    "blackout_2s": Scenario(
        name="blackout_2s",
        description="20 ms one-way (40 ms RTT), 5 ms jitter, 2 s full eth0 outage at 7.5 s",
        netem_args="delay 20ms 5ms distribution normal",
        blackout_at_s=ACTIVE_EVENT_AT_S,
        blackout_dur_s=2.0,
    ),
    "network_change": Scenario(
        name="network_change",
        description="Wi-Fi (20 ms RTT) to Cellular (70 ms RTT, 12 ms jitter, ~2.0% burst loss) + IP replacement at 7.5 s",
        netem_args="delay 10ms 2ms distribution normal",
        network_change_at_s=ACTIVE_EVENT_AT_S,
        network_change_netem="delay 35ms 12ms distribution normal loss gemodel 1.0% 35% 70% 0.1%",
    ),
    "udp_blocked": Scenario(
        name="udp_blocked",
        description="All UDP blocked on eth0 (WebRTC TURN-TCP vs Piccolo TLS/TCP), 20 ms one-way, 5 ms jitter",
        netem_args="delay 20ms 5ms distribution normal",
        udp_blocked=True,
    ),
    "congested_64k": Scenario(
        name="congested_64k",
        description="20 ms one-way (40 ms RTT), 5 ms jitter, 64 kbps egress bottleneck (limit 30)",
        netem_args="delay 20ms 5ms distribution normal rate 64kbit limit 30",
    ),
    "udp_blocked_loss": Scenario(
        name="udp_blocked_loss",
        description="All UDP blocked on eth0, 20 ms one-way, 5 ms jitter, Gilbert-Elliott ~5.1% burst loss",
        netem_args="delay 20ms 5ms distribution normal loss gemodel 2.1% 28% 70% 0.2%",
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


def kill_container_peers() -> None:
    for c in (SENDER, RECEIVER):
        dexec(
            c,
            "pkill -9 -x piccolo-peer 2>/dev/null || true; "
            "pkill -9 -f '/opt/bench/webrtc-peer/[p]eer.mjs' 2>/dev/null || true; "
            "pkill -9 -f '[c]hromium' 2>/dev/null || true",
            check=False,
        )


def clear_impairments(container: str) -> None:
    dexec(
        container,
        "tc qdisc del dev eth0 root 2>/dev/null || true; "
        "iptables -F INPUT 2>/dev/null || true; "
        "iptables -F OUTPUT 2>/dev/null || true",
        check=False,
    )


def apply_impairments(scenario: Scenario) -> dict[str, str]:
    verified: dict[str, str] = {}
    for c in (SENDER, RECEIVER):
        clear_impairments(c)
        if scenario.netem_args:
            dexec(c, f"tc qdisc add dev eth0 root netem {scenario.netem_args}")
        if scenario.udp_blocked:
            dexec(c, "iptables -A OUTPUT -o eth0 -p udp -j DROP && iptables -A INPUT -i eth0 -p udp -j DROP")
        q = dexec(c, "tc -s -d qdisc show dev eth0").stdout.strip()
        if scenario.netem_args and "netem" not in q:
            raise RuntimeError(f"tc netem verification failed on {c}: {q}")
        verified[c] = q
    return verified


def read_eth0_bytes(container: str) -> tuple[int, int, float]:
    res = dexec(
        container,
        "python3 -c 'import time; "
        "rx=int(open(\"/sys/class/net/eth0/statistics/rx_bytes\").read().strip()); "
        "tx=int(open(\"/sys/class/net/eth0/statistics/tx_bytes\").read().strip()); "
        "print(rx, tx, time.time()*1000.0)'",
    )
    rx_s, tx_s, ts_s = res.stdout.strip().split()[:3]
    return int(rx_s), int(tx_s), float(ts_s)


def wait_for_path(path: Path, timeout_s: float = 35.0, procs: list[subprocess.Popen[str]] = ()) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if path.exists() and path.stat().st_size > 0:
                return
        except FileNotFoundError:
            pass
        for p in procs:
            if p.poll() is not None and p.returncode != 0:
                out, err = p.communicate()
                raise RuntimeError(f"peer exited early (rc={p.returncode}):\nSTDOUT:\n{out}\nSTDERR:\n{err}")
        time.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for {path}")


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


def maybe_blackout(scenario: Scenario, stop_evt: threading.Event, state_box: dict[str, Any]) -> None:
    if scenario.blackout_dur_s <= 0:
        return
    if stop_evt.wait(scenario.blackout_at_s):
        return
    # Install, wait, count, and remove eth0 DROP rules inside ONE container exec
    # so Docker exec latency never inflates blackout duration or recovery_ms.
    script = (
        "import json, subprocess, time\n"
        f"dur = {scenario.blackout_dur_s!r}\n"
        "def sh(cmd, check=True):\n"
        "    return subprocess.run(['sh', '-c', cmd], check=check, text=True, capture_output=True)\n"
        "def count_drops(raw):\n"
        "    tot = 0\n"
        "    for line in raw.splitlines():\n"
        "        parts = line.split()\n"
        "        if len(parts) >= 3 and parts[0].isdigit() and 'DROP' in parts:\n"
        "            tot += int(parts[0])\n"
        "    return tot\n"
        "sh('iptables -I OUTPUT 1 -o eth0 -j DROP && iptables -I INPUT 1 -i eth0 -j DROP')\n"
        "t0 = time.monotonic(); s_ms = round(time.time()*1000.0, 2)\n"
        "try:\n"
        "    time.sleep(dur)\n"
        "    cnt = sh('iptables -L INPUT -v -n; iptables -L OUTPUT -v -n').stdout\n"
        "    dropped = count_drops(cnt)\n"
        "finally:\n"
        "    sh('iptables -D OUTPUT -o eth0 -j DROP; iptables -D INPUT -i eth0 -j DROP', check=True)\n"
        "e_ms = round(time.time()*1000.0, 2); act_ms = round((time.monotonic()-t0)*1000.0, 1)\n"
        "print(json.dumps({'blackout_start_unix_ms': s_ms, 'blackout_end_unix_ms': e_ms, 'blackout_actual_ms': act_ms, 'blackout_dropped_packets': dropped}))\n"
    )
    try:
        res = dexec(RECEIVER, f"python3 -c {shlex.quote(script)}", check=True)
        info = json.loads(res.stdout.strip().splitlines()[-1])
        state_box.update(info)
        if info.get("blackout_dropped_packets", 0) <= 0:
            state_box["error"] = f"blackout dropped 0 packets: {info}"
    except Exception as exc:
        state_box["error"] = str(exc)


def get_eth0_ipv4_cidr(container: str) -> tuple[str, str, str, str]:
    raw = dexec(container, "ip -4 -o addr show dev eth0 scope global | head -n 1").stdout.strip()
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
    gw = dexec(container, "ip -4 route show default dev eth0 | awk '{print $3}' | head -n 1").stdout.strip()
    return ip, plen, subnet, gw


def restore_receiver_ip(old_ip: str, new_ip: str, plen: str, subnet: str, gw: str = "") -> None:
    gw_cmd = f" && ip route replace default via {gw} dev eth0" if gw else ""
    dexec(
        RECEIVER,
        f"iptables -F INPUT 2>/dev/null || true; "
        f"iptables -F OUTPUT 2>/dev/null || true; "
        f"ip addr del {new_ip}/{plen} dev eth0 2>/dev/null || true; "
        f"ip addr add {old_ip}/{plen} dev eth0 2>/dev/null || true; "
        f"ip route replace {subnet} dev eth0 proto kernel scope link src {old_ip} 2>/dev/null || true"
        f"{gw_cmd}",
        check=False,
    )


def maybe_network_change(
    scenario: Scenario,
    stop_evt: threading.Event,
    netchange_file: Path,
    sender_ip: str,
    state_box: dict[str, Any],
) -> None:
    if scenario.network_change_at_s <= 0:
        return
    if stop_evt.wait(scenario.network_change_at_s):
        return
    try:
        old_ip, plen, subnet, gw = get_eth0_ipv4_cidr(RECEIVER)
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
        state_box["gw"] = gw
        state_box["event_start_unix_ms"] = round(time.time() * 1000.0, 2)

        if scenario.network_change_netem:
            dexec(SENDER, f"tc qdisc change dev eth0 root netem {scenario.network_change_netem}", check=True)
            q_sender = dexec(SENDER, "tc -s -d qdisc show dev eth0").stdout.strip()
            if "netem" not in q_sender:
                raise RuntimeError(f"cellular qdisc verification failed on {SENDER}: {q_sender}")
            state_box[f"netem_after_{SENDER}"] = q_sender

        # Run receiver IP replacement, old-IP DROP rules, cellular qdisc switch, and
        # verification in ONE exec so netchange_file fires right away with no exec lag.
        # Delete old_ip before adding new_ip so promote_secondaries=0 never removes both.
        script = (
            "import json, subprocess\n"
            f"old_ip, new_ip, plen, gw, sender_ip = {old_ip!r}, {new_ip!r}, {plen!r}, {gw!r}, {sender_ip!r}\n"
            f"netem_args = {scenario.network_change_netem!r}\n"
            "def sh(cmd, check=True):\n"
            "    return subprocess.run(['sh', '-c', cmd], check=check, text=True, capture_output=True)\n"
            "gw_cmd = f' && ip route replace default via {gw} dev eth0' if gw else ''\n"
            "sh(f'ip addr del {old_ip}/{plen} dev eth0 && ip addr add {new_ip}/{plen} dev eth0{gw_cmd} && "
            "iptables -I OUTPUT 1 -o eth0 -s {old_ip} -j DROP && iptables -I INPUT 1 -i eth0 -d {old_ip} -j DROP')\n"
            "q_after = ''\n"
            "if netem_args:\n"
            "    sh(f'tc qdisc change dev eth0 root netem {netem_args}')\n"
            "    q_after = sh('tc -s -d qdisc show dev eth0').stdout.strip()\n"
            "addr_after = sh('ip -4 -o addr show dev eth0 scope global').stdout.strip()\n"
            "route_after = sh(f'ip -4 route get {sender_ip}').stdout.strip()\n"
            "print(json.dumps({'eth0_after': addr_after, 'route_after': route_after, 'q_after': q_after}))\n"
        )
        res = dexec(RECEIVER, f"python3 -c {shlex.quote(script)}", check=True)
        info = json.loads(res.stdout.strip().splitlines()[-1])

        tmp_nc = netchange_file.with_suffix(netchange_file.suffix + ".tmp")
        tmp_nc.write_text("netchange\n", encoding="utf-8")
        os.replace(tmp_nc, netchange_file)
        state_box["event_end_unix_ms"] = round(time.time() * 1000.0, 2)

        addr_after = info.get("eth0_after", "")
        route_after = info.get("route_after", "")
        if f" {new_ip}/" not in f" {addr_after}" or f" {old_ip}/" in f" {addr_after}":
            raise RuntimeError(f"IP replacement verification failed: {addr_after!r}")
        if f"src {new_ip}" not in route_after:
            raise RuntimeError(f"source route verification failed: {route_after!r}")
        state_box["eth0_after"] = addr_after
        state_box["route_after"] = route_after
        if scenario.network_change_netem:
            q_after = info.get("q_after", "")
            if "netem" not in q_after:
                raise RuntimeError(f"cellular qdisc verification failed on {RECEIVER}: {q_after}")
            state_box[f"netem_after_{RECEIVER}"] = q_after
    except Exception as exc:
        state_box["error"] = str(exc)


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
    playout_ms: str = "",
) -> dict[str, Any]:
    prefix = f"/work/{run_id}_piccolo"
    playout_flag = f"--playout-ms {playout_ms}" if playout_ms else ""
    ready_s = work_dir / f"{run_id}_piccolo_s.ready"
    ready_r = work_dir / f"{run_id}_piccolo_r.ready"
    go = work_dir / f"{run_id}_piccolo.go"
    nc_file = work_dir / f"{run_id}_piccolo.netchange"
    for p in (ready_s, ready_r, go, nc_file):
        p.unlink(missing_ok=True)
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
        f"{nc_flag} {playout_flag} --meta-out {prefix}_r.json --ready-file {prefix}_r.ready --go-file {prefix}.go",
    )

    stop_evt = threading.Event()
    blackout_info: dict[str, Any] = {}
    netchange_info: dict[str, Any] = {}
    bt: threading.Thread | None = None
    nt: threading.Thread | None = None
    st: threading.Thread | None = None
    try:
        wait_for_path(ready_s, procs=[p_send, p_recv])
        wait_for_path(ready_r, procs=[p_send, p_recv])

        recv_sid = ready_r.read_text(encoding="utf-8").strip()
        if not recv_sid:
            raise RuntimeError("empty piccolo ready_r session_id")
        pre_sess = fetch_sfu_session(recv_sid)
        qst1_before: dict[str, Any] | None = pre_sess.get("last_qst1") if pre_sess else None

        rx0, tx0, ts0 = read_eth0_bytes(RECEIVER)
        t_go = time.monotonic()
        go.write_text("go\n", encoding="utf-8")

        bt = threading.Thread(target=maybe_blackout, args=(scenario, stop_evt, blackout_info), daemon=True)
        bt.start()
        nt = threading.Thread(target=maybe_network_change, args=(scenario, stop_evt, nc_file, sender_ip, netchange_info), daemon=True)
        nt.start()

        status_box: dict[str, Any] = {"buffer_samples": [], "sfu_session": None, "qst1_after": None}

        def poll_status() -> None:
            last_sess: dict[str, Any] | None = None
            last_qst1: dict[str, Any] | None = None
            while not stop_evt.wait(0.75):
                elapsed = time.monotonic() - t_go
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
                if elapsed > (RECORD_DURATION_MS - 150) / 1000.0:
                    break
            status_box["sfu_session"] = last_sess
            status_box["qst1_after"] = last_qst1

        st = threading.Thread(target=poll_status, daemon=True)
        st.start()

        wait_for_procs([("piccolo-sender", p_send), ("piccolo-receiver", p_recv)])
        stop_evt.set()
        bt.join(timeout=5)
        nt.join(timeout=5)
        st.join(timeout=5)
        rx1, tx1, ts1 = read_eth0_bytes(RECEIVER)
    finally:
        stop_evt.set()
        if bt is not None:
            bt.join(timeout=5)
        if nt is not None:
            nt.join(timeout=5)
        if st is not None:
            st.join(timeout=5)
        if netchange_info.get("new_ip"):
            restore_receiver_ip(
                netchange_info["old_ip"],
                netchange_info["new_ip"],
                netchange_info["plen"],
                netchange_info["subnet"],
                netchange_info.get("gw", ""),
            )
        kill_container_peers()

    if blackout_info.get("error"):
        raise RuntimeError(f"blackout failed: {blackout_info['error']}")
    if netchange_info.get("error"):
        raise RuntimeError(f"network_change failed: {netchange_info['error']}")

    elapsed_s = max(0.001, (ts1 - ts0) / 1000.0)
    meta_s = json.loads(meta_s_path.read_text(encoding="utf-8"))
    meta_r = json.loads(meta_r_path.read_text(encoding="utf-8"))
    if not meta_r.get("media_capable") or not meta_s.get("media_capable"):
        raise RuntimeError(f"Piccolo media_capable=false (sender={meta_s.get('media_capable')}, recv={meta_r.get('media_capable')})")

    recv_transport = meta_r.get("transport")
    send_transport = meta_s.get("transport")
    if scenario.udp_blocked:
        if send_transport != "quic":
            raise RuntimeError(f"Expected quic on loopback for Piccolo sender, got {send_transport}")
        if recv_transport not in ("tcp", "ws"):
            raise RuntimeError(f"Expected tcp/ws on udp_blocked for Piccolo receiver, got {recv_transport}")
    else:
        for role, tr in (("sender", send_transport), ("receiver", recv_transport)):
            if tr != "quic":
                raise RuntimeError(f"Expected quic on {scenario.name} for Piccolo {role}, got {tr}")
    if scenario.network_change_at_s > 0:
        if int(meta_r.get("handover_count", 0) or 0) == 0:
            raise RuntimeError("Piccolo reported zero handovers during network_change scenario")

    sfu_session = status_box["sfu_session"]
    qst1_after = status_box["qst1_after"]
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
        same_epoch = (
            qst1_before is not None
            and t_b is not None
            and qst1_after.get("tracks", [{}])[0].get("source_epoch") == qst1_before.get("tracks", [{}])[0].get("source_epoch")
            and t_a["played_ms"] >= t_b["played_ms"]
        )
        b = t_b if same_epoch else {"played_ms": 0, "concealed_ms": 0, "underruns": 0, "packets_lost": 0, "packets_recovered": 0}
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
        "transport": meta_r.get("transport"),
        "sender_transport": meta_s.get("transport"),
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
        "render_short_reads": int(meta_r.get("render_short_reads", 0) or 0),
        "render_short_samples": int(meta_r.get("render_short_samples", 0) or 0),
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
    for p in (ready_s, ready_r, go, nc_file):
        p.unlink(missing_ok=True)
    nc_flag = f"--netchange-file {prefix}.netchange" if scenario.network_change_at_s > 0 else ""
    out_wav = work_dir / f"{run_id}_webrtc.wav"
    meta_s_path = work_dir / f"{run_id}_webrtc_s.json"
    meta_r_path = work_dir / f"{run_id}_webrtc_r.json"

    # Signaling HTTP server with long-poll and trickle ICE candidate queues.
    sig_port = next_sig_port()
    sig_script = (
        "import http.server, json, threading, urllib.parse\n"
        "st = {'offer': None, 'answer': None, 'reoffer': None, 'reanswer': None, 'cand_s': [], 'cand_r': []}\n"
        "cond = threading.Condition()\n"
        "class H(http.server.BaseHTTPRequestHandler):\n"
        "    def log_message(self, *a): pass\n"
        "    def do_POST(self):\n"
        "        path = urllib.parse.urlparse(self.path).path.lstrip('/')\n"
        "        n = int(self.headers.get('Content-Length','0'))\n"
        "        b = json.loads(self.rfile.read(n).decode())\n"
        "        with cond:\n"
        "            if path in ('cand_s', 'cand_r'):\n"
        "                if b not in st[path]:\n"
        "                    st[path].append(b)\n"
        "            else:\n"
        "                st[path] = b\n"
        "            cond.notify_all()\n"
        "        self.send_response(200); self.send_header('Connection', 'close'); self.end_headers()\n"
        "    def do_GET(self):\n"
        "        u = urllib.parse.urlparse(self.path)\n"
        "        path = u.path.lstrip('/')\n"
        "        qs = urllib.parse.parse_qs(u.query)\n"
        "        if path in ('cand_s', 'cand_r'):\n"
        "            since = int(qs.get('since', ['0'])[0])\n"
        "            with cond:\n"
        "                if since >= len(st[path]):\n"
        "                    cond.wait(timeout=0.2)\n"
        "                items = st[path][since:]\n"
        "                nxt = len(st[path])\n"
        "            d = json.dumps({'candidates': items, 'next': nxt}).encode()\n"
        "            self.send_response(200)\n"
        "            self.send_header('Connection', 'close')\n"
        "            self.send_header('Content-Type','application/json')\n"
        "            self.send_header('Content-Length', str(len(d)))\n"
        "            self.end_headers(); self.wfile.write(d); return\n"
        "        with cond:\n"
        "            if st.get(path) is None:\n"
        "                cond.wait(timeout=0.2)\n"
        "            v = st.get(path)\n"
        "        if v is None:\n"
        "            self.send_response(204); self.send_header('Connection', 'close'); self.end_headers(); return\n"
        "        d = json.dumps(v).encode()\n"
        "        self.send_response(200)\n"
        "        self.send_header('Connection', 'close')\n"
        "        self.send_header('Content-Type','application/json')\n"
        "        self.send_header('Content-Length', str(len(d)))\n"
        "        self.end_headers(); self.wfile.write(d)\n"
        f"http.server.ThreadingHTTPServer(('0.0.0.0', {sig_port}), H).serve_forever()\n"
    )
    sig_proc = dexec_bg(SENDER, f"python3 -c {shlex.quote(sig_script)}")
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        chk = dexec(SENDER, f"python3 -c 'import socket; s=socket.create_connection((\"127.0.0.1\", {sig_port}), 0.2); s.close()'", check=False)
        if chk.returncode == 0:
            break
        time.sleep(0.05)

    stop_evt = threading.Event()
    blackout_info: dict[str, Any] = {}
    netchange_info: dict[str, Any] = {}
    bt: threading.Thread | None = None
    nt: threading.Thread | None = None
    try:
        # Provide identical TURN-TCP iceServers config on EVERY scenario so
        # WebRTC transport selection is never scenario-branched.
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

        rx0, tx0, ts0 = read_eth0_bytes(RECEIVER)
        go.write_text("go\n", encoding="utf-8")

        bt = threading.Thread(target=maybe_blackout, args=(scenario, stop_evt, blackout_info), daemon=True)
        bt.start()
        nt = threading.Thread(target=maybe_network_change, args=(scenario, stop_evt, nc_file, sender_ip, netchange_info), daemon=True)
        nt.start()

        wait_for_procs([("webrtc-sender", p_send), ("webrtc-receiver", p_recv)], timeout_s=75.0)
        stop_evt.set()
        bt.join(timeout=5)
        nt.join(timeout=5)
        rx1, tx1, ts1 = read_eth0_bytes(RECEIVER)
    finally:
        stop_evt.set()
        if bt is not None:
            bt.join(timeout=5)
        if nt is not None:
            nt.join(timeout=5)
        if netchange_info.get("new_ip"):
            restore_receiver_ip(
                netchange_info["old_ip"],
                netchange_info["new_ip"],
                netchange_info["plen"],
                netchange_info["subnet"],
                netchange_info.get("gw", ""),
            )
        sig_proc.terminate()
        try:
            sig_proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            sig_proc.kill()
        dexec(SENDER, f"pkill -f 'ThreadingHTTPServer.*{sig_port}' 2>/dev/null || true", check=False)
        kill_container_peers()

    if blackout_info.get("error"):
        raise RuntimeError(f"blackout failed: {blackout_info['error']}")
    if netchange_info.get("error"):
        raise RuntimeError(f"network_change failed: {netchange_info['error']}")

    elapsed_s = max(0.001, (ts1 - ts0) / 1000.0)
    meta_s = json.loads(meta_s_path.read_text(encoding="utf-8"))
    meta_r = json.loads(meta_r_path.read_text(encoding="utf-8"))
    neg = meta_r.get("negotiated") or {}
    if not neg.get("red"):
        raise RuntimeError(f"WebRTC failed to negotiate audio/red: {neg}")
    if "maxaveragebitrate=32000" not in str(neg.get("opusFmtp") or ""):
        raise RuntimeError(f"WebRTC Opus fmtp missing maxaveragebitrate=32000: {neg}")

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
    conceal_total_pct = round(100.0 * d_conceal / d_total, 2) if d_total > 0 else None
    buffer_ms = round(1000.0 * d_jbd / d_jbe, 1) if d_jbe > 0 else None

    pair = meta_r.get("stats_after", {}).get("selectedPair") or {}
    proto = pair.get("relayProtocol") or pair.get("localProtocol", "?")
    transport = f"{pair.get('localCandidateType', '?')}/{proto}"
    if scenario.udp_blocked and transport != "relay/tcp":
        raise RuntimeError(f"Expected relay/tcp on udp_blocked, got {transport}")
    if not scenario.udp_blocked and proto != "udp":
        raise RuntimeError(f"Expected udp transport on {scenario.name}, got {transport}")
    if scenario.network_change_at_s > 0:
        if meta_r.get("ice_restart_error"):
            raise RuntimeError(f"WebRTC ICE restart failed: {meta_r['ice_restart_error']}")
        if int(meta_r.get("ice_restart_count", 0) or 0) == 0:
            raise RuntimeError("WebRTC reported zero ICE restarts during network_change scenario")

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
        "negotiated_red_first": neg.get("redFirst"),
        "has_audio_rtx": neg.get("hasAudioRtx"),
        "has_audio_nack_fb": neg.get("hasAudioNackFb"),
        "join_ms": round(float(meta_r.get("join_ms", 0.0)), 1),
        "score": score,
        "conceal_pct": conceal_pct,
        "conceal_total_pct": conceal_total_pct,
        "buffer_ms": buffer_ms,
        "underruns": d_events,
        "disconnect_count": int(meta_r.get("disconnect_count", 0) or 0),
        "reconnect_count": int(meta_r.get("reconnect_count", 0) or 0),
        "ice_restart_count": int(meta_r.get("ice_restart_count", 0) or 0),
        "ice_restart_error": meta_r.get("ice_restart_error"),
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


RECOVERY_TIMEOUT_MS = 5000.0


def recovery_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    raw = [r["score"].get("recovery_ms", r["score"].get("blackout_recovery_ms")) for r in rows]
    total = len(raw)
    recovered = [float(v) for v in raw if v is not None]
    censored = [float(v) if v is not None else RECOVERY_TIMEOUT_MS for v in raw]
    return {
        "recovered": len(recovered),
        "total": total,
        "recovery_rate": round(len(recovered) / total, 3) if total else None,
        "censored_median_ms": round(float(statistics.median(censored)), 0) if censored else None,
        "censored_min_ms": round(min(censored), 0) if censored else None,
        "censored_max_ms": round(max(censored), 0) if censored else None,
    }


def fmt_recovery(rows: list[dict[str, Any]], is_event: bool) -> str:
    if not is_event or not rows:
        return "n/a"
    s = recovery_summary(rows)
    med = s["censored_median_ms"]
    lo = s["censored_min_ms"]
    hi = s["censored_max_ms"]
    med_prefix = ">=" if s["recovered"] <= s["total"] // 2 else ""
    hi_prefix = ">=" if s["recovered"] < s["total"] else ""
    if s["total"] == 1:
        return f"{s['recovered']}/{s['total']} ({med_prefix}{med:.0f})"
    return f"{s['recovered']}/{s['total']} ({med_prefix}{med:.0f} {lo:.0f}..{hi_prefix}{hi:.0f})"


def fmt_med(vals: list[float], digits: int = 2) -> str:
    clean = [v for v in vals if v is not None]
    if not clean:
        return "n/a"
    return f"{statistics.median(clean):.{digits}f}"


def collect_manifest(
    repo_root: Path,
    git_sha: str,
    git_dirty: bool,
    ref_meta: dict[str, Any],
    cli_flags: list[str],
    netem_verified: dict[str, dict[str, str]],
) -> dict[str, Any]:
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
        "active_event_at_s": ACTIVE_EVENT_AT_S,
        "netem_commands": {k: v.netem_args for k, v in SCENARIOS.items()},
        "netem_verified": netem_verified,
        "cli_flags": cli_flags,
    }


def render_markdown(
    results: list[dict[str, Any]],
    scenarios: list[str],
    reps: int,
    manifest: dict[str, Any] | None = None,
    stacks: list[str] | None = None,
) -> str:
    selected_stacks = stacks if stacks is not None else ["piccolo", "webrtc"]
    order_desc = (
        f"Stacks: {', '.join(selected_stacks)} (alternating order per rep)."
        if len(selected_stacks) > 1
        else f"Stack: {selected_stacks[0]}."
    )
    lines = [
        "# PiccoloRTC vs WebRTC Media Quality Report",
        "",
        f"Reps per scenario: {reps}. {order_desc}",
        "",
        "## Executive Summary",
        "",
        "Median values per scenario. Higher is better for WB-PESQ and ESTOI; lower is better for latency, dropout %, max gap, wire RX kbps, and disconnects.",
        "",
        "| Scenario | Stack | Ok | WB-PESQ (cont) | ESTOI (glob / aln) | Latency ms | Dropout % | Max Gap ms | Wire RX kbps | Disc |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for sname in scenarios:
        for stack in selected_stacks:
            all_rows = [r for r in results if r["scenario"] == sname and r["stack"] == stack]
            rows = [r for r in all_rows if r.get("status", "ok") == "ok"]
            ok_str = f"{len(rows)}/{len(all_rows)}"
            if not rows:
                lines.append(f"| `{sname}` | `{stack}` | {ok_str} | n/a | n/a | n/a | n/a | n/a | n/a | n/a |")
                continue
            eg = fmt_med([r["score"].get("estoi_global") for r in rows], 3)
            ea = fmt_med([r["score"].get("estoi") for r in rows], 3)
            lines.append(
                f"| `{sname}` | `{stack}` | {ok_str} | "
                f"{fmt_med([r['score'].get('wb_pesq') for r in rows], 2)} | "
                f"{eg} / {ea} | "
                f"{fmt_med([r['score'].get('latency_ms', r['score'].get('latency_start_ms')) for r in rows], 0)} | "
                f"{fmt_med([r['score'].get('dropout_pct') for r in rows], 2)} | "
                f"{fmt_med([r['score'].get('max_gap_ms') for r in rows], 0)} | "
                f"{fmt_med([r.get('wire_rx_kbps') for r in rows], 1)} | "
                f"{fmt_med([r.get('disconnect_count', 0) for r in rows], 0)} |"
            )

    lines.extend([
        "",
        "## Audio Quality & Intelligibility (`median (min..max)`)",
        "",
        "| Scenario | Stack | Ok | WB-PESQ (cont) | WB-PESQ (aln) | ESTOI (glob) | ESTOI (aln) | PSNR dB | SegSNR dB | LSD dB |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for sname in scenarios:
        for stack in selected_stacks:
            all_rows = [r for r in results if r["scenario"] == sname and r["stack"] == stack]
            rows = [r for r in all_rows if r.get("status", "ok") == "ok"]
            if not all_rows:
                continue
            ok_str = f"{len(rows)}/{len(all_rows)}"
            if not rows:
                lines.append(f"| `{sname}` | `{stack}` | {ok_str} | n/a | n/a | n/a | n/a | n/a | n/a | n/a |")
                continue
            lines.append(
                f"| `{sname}` | `{stack}` | {ok_str} | "
                f"{fmt_med_range([r['score'].get('wb_pesq') for r in rows], 3)} | "
                f"{fmt_med_range([r['score'].get('wb_pesq_aligned') for r in rows], 3)} | "
                f"{fmt_med_range([r['score'].get('estoi_global') for r in rows], 3)} | "
                f"{fmt_med_range([r['score'].get('estoi') for r in rows], 3)} | "
                f"{fmt_med_range([r['score'].get('psnr_db') for r in rows], 2)} | "
                f"{fmt_med_range([r['score'].get('seg_snr_db') for r in rows], 2)} | "
                f"{fmt_med_range([r['score'].get('lsd_db') for r in rows], 2)} |"
            )

    lines.extend([
        "",
        "## Timing, Recovery & Stack Diagnostics (`median (min..max)`)",
        "",
        "| Scenario | Stack | Transport | Join ms | Latency ms | Delay Step ms | Buffer ms (native) | PLC/Conc % (native) | Max Gap ms | Recovery ms | Disc / Reconn / HO | Wire RX kbps |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for sname in scenarios:
        for stack in selected_stacks:
            rows = [r for r in results if r["scenario"] == sname and r["stack"] == stack and r.get("status", "ok") == "ok"]
            if not rows:
                continue
            transports = sorted({str(r.get("transport") or "?") for r in rows})
            disc_med = int(statistics.median([r.get("disconnect_count", 0) for r in rows]))
            rec_med = int(statistics.median([r.get("reconnect_count", 0) for r in rows]))
            ho_med = int(statistics.median([r.get("handover_count", r.get("ice_restart_count", 0)) for r in rows]))
            sc = SCENARIOS.get(sname)
            is_event = bool(sc and (sc.blackout_dur_s > 0 or sc.network_change_at_s > 0))
            lines.append(
                f"| `{sname}` | `{stack}` | `{','.join(transports)}` | "
                f"{fmt_med_range([r.get('join_ms') for r in rows], 1)} | "
                f"{fmt_med_range([r['score'].get('latency_ms', r['score'].get('latency_start_ms')) for r in rows], 1)} | "
                f"{fmt_med_range([r['score'].get('max_jitter_step_ms') for r in rows], 1)} | "
                f"{fmt_med_range([r.get('buffer_ms') for r in rows], 1)} | "
                f"{fmt_med_range([r.get('conceal_pct') for r in rows], 2)} | "
                f"{fmt_med_range([r['score'].get('max_gap_ms') for r in rows], 0)} | "
                f"{fmt_recovery(rows, is_event)} | "
                f"{disc_med} / {rec_med} / {ho_med} | "
                f"{fmt_med_range([r.get('wire_rx_kbps') for r in rows], 1)} |"
            )

    lines.extend([
        "",
        "## Audio Integrity & Artifacts (`median (min..max)`)",
        "",
        "| Scenario | Stack | Max \\|diff\\| | Clicks (lpc/d2) | Zero Runs ms | Max Zero ms | Active Cov % | Clipped | Noise Floor dBFS | HF Tilt dB | Short Reads |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for sname in scenarios:
        for stack in selected_stacks:
            rows = [r for r in results if r["scenario"] == sname and r["stack"] == stack and r.get("status", "ok") == "ok"]
            if not rows:
                continue
            lpc_med = fmt_med_range([r["score"].get("lpc_clicks") for r in rows], 0)
            d2_med = fmt_med_range([r["score"].get("d2_clicks") for r in rows], 0)
            short_reads = (
                fmt_med_range([r.get("render_short_reads") for r in rows], 0)
                if stack == "piccolo"
                else "n/a"
            )
            lines.append(
                f"| `{sname}` | `{stack}` | "
                f"{fmt_med_range([r['score'].get('max_abs_diff') for r in rows], 4)} | "
                f"{lpc_med} / {d2_med} | "
                f"{fmt_med_range([r['score'].get('zero_run_total_ms') for r in rows], 1)} | "
                f"{fmt_med_range([r['score'].get('max_zero_run_ms') for r in rows], 1)} | "
                f"{fmt_med_range([r['score'].get('active_coverage_pct') for r in rows], 1)} | "
                f"{fmt_med_range([r['score'].get('clipped_samples') for r in rows], 0)} | "
                f"{fmt_med_range([r['score'].get('noise_floor_dbfs') for r in rows], 1)} | "
                f"{fmt_med_range([r['score'].get('hf_tilt_db') for r in rows], 2)} | "
                f"{short_reads} |"
            )

    pic_codecs = sorted({str(r.get("codec") or "") for r in results if r.get("stack") == "piccolo" and r.get("codec")})
    rtc_codecs = sorted({str(r.get("codec") or "") for r in results if r.get("stack") == "webrtc" and r.get("codec")})
    lines.extend([
        "",
        "## Methodology & Environment",
        "",
        "- **Stacks:** Real native Piccolo (`crates/media-android::host::Host`, `media-signal`, `media-base` NetEQ, `libopus 1.6.1`, periodic RTCP RR, `QST1`) through `examples/showcase/sfu -no-aria` vs real headless Chromium (`libwebrtc` NetEQ, Opus, `setCodecPreferences` favoring native `audio/red` before `audio/opus`, trickle ICE, DTLS-SRTP, stock `coturn` TURN-TCP provisioned on all scenarios).",
        f"- **Observed codec config:** Piccolo `{', '.join(pic_codecs) or 'n/a'}`; WebRTC `{', '.join(rtc_codecs) or 'n/a'}`.",
        "- **Topology & impairments:** Sender-colocated SFU and `coturn` keep both stacks on one impaired egress `tc netem` queue per direction on `eth0`. Both `blackout_2s` (full `eth0` DROP inside one container exec) and `network_change` (OS IP replacement plus cellular qdisc plus simultaneous `network_changed()` / trickle `restartIce()`) trigger at `7.5 s` inside active speech.",
        "- **Metrics:** Continuous-time WB-PESQ (legacy ITU-T P.862.2), global and utterance-aligned ESTOI, continuous-time waveform Dropout % and Max Gap ms (20 ms window, 10 ms hop, never bridging reference silence), sustained recovery ms to `-35 dBFS` (two consecutive 20 ms windows with combined speech NCC >= 0.25 within 1000 ms of global alignment), and receiver `eth0` RX wire kbps. Audio Integrity & Artifacts evaluates each aligned sentence span independently (no splice artifacts) with `max_abs_diff`, amplitude-invariant AR(6) LPC residual click detection (`lpc_clicks`), second-difference impulse clicks (`d2_clicks`), active-speech exact-zero runs (`>= 20` samples where reference is non-zero), chirp-excluded alignment-immune active coverage % (`> -45 dBFS`), clipped samples (`|x| >= 0.99`), 5th-percentile silence noise floor dBFS, median 4-16 kHz relative spectral tilt dB (skipping dropped silent frames), and Piccolo `render_short_reads`. Native `Buffer ms` (Piccolo instantaneous occupancy vs WebRTC cumulative residence) and native `PLC/Conc %` (Piccolo decoder-active PLC vs WebRTC audible concealment) are diagnostics only.",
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
    ap.add_argument("--piccolo-playout-ms", default="", help="Piccolo receiver playout delay range, MIN:MAX")
    ap.add_argument("--stacks", default="webrtc,piccolo", help="Stacks to run (odd reps in this order)")
    ap.add_argument("--out-dir", default="")
    args = ap.parse_args()

    reps = 1 if args.quick else max(1, args.reps)
    scenario_names = [s.strip() for s in args.scenarios.split(",") if s.strip()]
    for s in scenario_names:
        if s not in SCENARIOS:
            sys.exit(f"Unknown scenario: {s} (valid: {', '.join(SCENARIOS)})")

    stacks = [s.strip() for s in args.stacks.split(",") if s.strip()]
    if not stacks or set(stacks) - {"webrtc", "piccolo"}:
        sys.exit(f"Unknown stacks: {args.stacks} (valid: webrtc, piccolo)")
    if len(stacks) != len(set(stacks)):
        sys.exit(f"Duplicate --stacks value: {args.stacks}")

    playout_ms = ""
    if args.piccolo_playout_ms:
        m = re.fullmatch(r"(\d{1,4}):(\d{1,4})", args.piccolo_playout_ms.strip())
        if not m:
            sys.exit(f"Invalid --piccolo-playout-ms: {args.piccolo_playout_ms!r} (expected MIN:MAX)")
        min_ms, max_ms = int(m.group(1)), int(m.group(2))
        if min_ms < 20 or min_ms > max_ms or min_ms > 300 or max_ms > 400:
            sys.exit(f"Out-of-range --piccolo-playout-ms: {min_ms}:{max_ms} (expected 20<=MIN<=300, MIN<=MAX<=400)")
        playout_ms = f"{min_ms}:{max_ms}"

    repo_root = Path(__file__).resolve().parents[2]
    bench_dir = Path(__file__).resolve().parent
    git_sha = run(["git", "-C", str(repo_root), "rev-parse", "HEAD"]).stdout.strip()
    git_dirty = bool(run(["git", "-C", str(repo_root), "status", "--porcelain"]).stdout.strip())

    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(args.out_dir) if args.out_dir else bench_dir / "out" / ts
    out_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(out_dir, 0o755)

    if not args.no_build:
        print(f"[build] Building Docker image {IMAGE}...")
        run(
            ["docker", "build", "-t", IMAGE, "-f", str(bench_dir / "Dockerfile"), str(repo_root)],
            check=True,
            capture=False,
        )

    cleanup_docker()
    results: list[dict[str, Any]] = []
    any_failed = False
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

        # Verify coturn listening port before running trials.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            r = dexec(
                SENDER,
                f"python3 -c 'import socket; s=socket.create_connection((\"{sender_ip}\", 3478), 0.2); s.close()'",
                check=False,
            )
            if r.returncode == 0:
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("coturn failed to listen on port 3478")

        print("[check] Running scorer unit tests inside container...")
        t_res = dexec(SENDER, "cd /opt/bench && python3 -m unittest -v test_score")
        print(t_res.stderr.strip() or t_res.stdout.strip())

        ref_meta = json.loads((out_dir / "ref_meta.json").read_text(encoding="utf-8"))
        netem_verified: dict[str, dict[str, str]] = {}

        for sname in scenario_names:
            sc = SCENARIOS[sname]
            for rep in range(1, reps + 1):
                print(f"[run] scenario={sname} rep={rep}/{reps} ({sc.description})")
                order = stacks if rep % 2 == 1 else stacks[::-1]
                for stack in order:
                    run_key = f"{sname}_r{rep}_{stack}"
                    run_id = f"{sname}_r{rep}"
                    try:
                        netem_verified[run_key] = apply_impairments(sc)
                        time.sleep(0.4)
                        if stack == "piccolo":
                            res = run_piccolo_once(sc, rep, out_dir, sender_ip, run_id, playout_ms)
                        else:
                            res = run_webrtc_once(sc, rep, out_dir, sender_ip, run_id)
                        results.append(res)
                        sc_out = res["score"]
                        ev_s = f" rec={sc_out.get('recovery_ms')}ms" if (sc.blackout_dur_s > 0 or sc.network_change_at_s > 0) else ""
                        print(
                            f"  -> {stack:7s} tr={res['transport']:12s} "
                            f"PESQ={sc_out['wb_pesq']} ESTOI={sc_out['estoi_global']}/{sc_out['estoi']} "
                            f"lat={sc_out.get('latency_ms')}ms drop={sc_out.get('dropout_pct')}% "
                            f"gap={sc_out['max_gap_ms']}ms{ev_s} "
                            f"disc={res.get('disconnect_count', 0)}/{res.get('reconnect_count', 0)} "
                            f"rx={res['wire_rx_kbps']}kbps"
                        )
                    except Exception as exc:
                        any_failed = True
                        print(f"  -> {stack:7s} FAILED: {exc}")
                        results.append({
                            "status": "failed",
                            "stack": stack,
                            "scenario": sc.name,
                            "rep": rep,
                            "error": str(exc),
                        })
                    finally:
                        kill_container_peers()
                        clear_impairments(SENDER)
                        clear_impairments(RECEIVER)
                        (out_dir / "results.partial.json").write_text(
                            json.dumps({"results": results}, indent=2) + "\n", encoding="utf-8"
                        )

        manifest = collect_manifest(repo_root, git_sha, git_dirty, ref_meta, sys.argv[1:], netem_verified)
        payload = {"manifest": manifest, "results": results}
        (out_dir / "results.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        partial = out_dir / "results.partial.json"
        if partial.exists():
            partial.unlink()
        report = render_markdown(results, scenario_names, reps, manifest=manifest, stacks=stacks)
        (out_dir / "report.md").write_text(report, encoding="utf-8")
        print("\n" + report)
        print(f"Saved raw WAVs, JSON, and report to {out_dir}")
        if any_failed:
            sys.exit(1)
    finally:
        cleanup_docker()


if __name__ == "__main__":
    main()
