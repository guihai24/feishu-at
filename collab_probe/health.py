"""Gateway liveness heartbeat, `feishu-at status`, and `feishu-at up` service installer."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from typing import Any, Callable

from .config import load_config
from .init_scaffold import render_launchd_plist, render_systemd_unit

HEALTH_FILENAME = "health.json"


def health_file_path(state_dir: str | Path) -> Path:
    return Path(state_dir).expanduser().resolve() / HEALTH_FILENAME


def write_health_snapshot(
    state_dir: str | Path,
    *,
    agent: str,
    engine: str,
    app_id: str,
    status: str,
    ws_connected: bool,
    started_at: float,
    last_event_at: float | None = None,
    last_message_id: str | None = None,
    last_verdict: str | None = None,
    pid: int | None = None,
) -> Path:
    """Atomically write 0600 health snapshot inside the gateway state directory."""
    state = Path(state_dir).expanduser().resolve()
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    target = state / HEALTH_FILENAME
    now = time.time()
    payload = {
        "agent": agent,
        "engine": engine,
        "app_id": app_id,
        "pid": pid if pid is not None else os.getpid(),
        "status": status,
        "ws_connected": bool(ws_connected),
        "started_at": round(float(started_at), 3),
        "heartbeat_at": round(now, 3),
        "last_event_at": round(float(last_event_at), 3) if last_event_at is not None else None,
        "last_message_id": last_message_id,
        "last_verdict": last_verdict,
    }
    tmp = state / f".{HEALTH_FILENAME}.{os.getpid()}.tmp"
    fd = os.open(tmp, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        tmp.unlink(missing_ok=True)
        raise
    os.replace(tmp, target)
    os.chmod(target, 0o600)
    return target


def is_owner_lock_held(state_dir: str | Path) -> bool:
    """Kernel-level check whether a live gateway currently holds `state/owner.lock`."""
    lock_path = Path(state_dir).expanduser().resolve() / "owner.lock"
    if not lock_path.exists():
        return False
    fh = lock_path.open("a+")
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    else:
        fcntl.flock(fh, fcntl.LOCK_UN)
        return False
    finally:
        fh.close()


def _read_ledger_counts(state_dir: Path) -> dict[str, int]:
    db_path = state_dir / "ledger.sqlite3"
    counts = {"active_jobs": 0, "waiting_jobs": 0, "pending_approvals": 0}
    if not db_path.is_file():
        return counts
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=1.0)
        try:
            tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "jobs" in tables:
                counts["active_jobs"] = int(
                    conn.execute("SELECT COUNT(*) FROM jobs WHERE state IN ('pending','running')").fetchone()[0]
                )
                counts["waiting_jobs"] = int(
                    conn.execute("SELECT COUNT(*) FROM jobs WHERE state='waiting'").fetchone()[0]
                )
            if "approval_requests" in tables:
                counts["pending_approvals"] = int(
                    conn.execute("SELECT COUNT(*) FROM approval_requests WHERE state='pending'").fetchone()[0]
                )
        finally:
            conn.close()
    except sqlite3.Error:
        pass
    return counts


def inspect_gateway_status(
    config_path: str | Path,
    agent: str,
    *,
    now: float | None = None,
) -> dict[str, Any]:
    """Read-only inspection of a local L2 gateway's live lock, heartbeat, and ledger state."""
    cfg = load_config(config_path, agent)
    state = cfg.state.resolve()
    lock_held = is_owner_lock_held(state)
    current = time.time() if now is None else float(now)

    health: dict[str, Any] = {}
    hpath = state / HEALTH_FILENAME
    if hpath.is_file():
        try:
            parsed = json.loads(hpath.read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                health = parsed
        except Exception:
            health = {}

    heartbeat_at = health.get("heartbeat_at")
    last_event_at = health.get("last_event_at")
    heartbeat_age = round(max(0.0, current - float(heartbeat_at)), 1) if isinstance(heartbeat_at, (int, float)) else None
    last_event_age = round(max(0.0, current - float(last_event_at)), 1) if isinstance(last_event_at, (int, float)) else None
    ws_connected = bool(lock_held and health.get("ws_connected", False))
    counts = _read_ledger_counts(state)

    if lock_held and ws_connected:
        overall = "running"
    elif lock_held:
        overall = "starting"
    else:
        overall = "stopped"

    return {
        "agent": agent,
        "engine": cfg.engine,
        "display_name": cfg.display_name or agent,
        "app_id": cfg.endpoint.app_id,
        "state_dir": str(state),
        "status": overall,
        "alive": lock_held,
        "ws_connected": ws_connected,
        "pid": health.get("pid") if lock_held else None,
        "heartbeat_age_seconds": heartbeat_age,
        "last_event_age_seconds": last_event_age,
        "last_message_id": health.get("last_message_id"),
        "last_verdict": health.get("last_verdict"),
        **counts,
    }


def format_status_text(info: dict[str, Any]) -> str:
    state_label = {
        "running": "运行中（已连接飞书 WebSocket）✅",
        "starting": "启动中（已持有进程锁，等待 WebSocket 就绪）⏳",
        "stopped": "未运行 ❌",
    }.get(info["status"], info["status"])
    hb_age = info["heartbeat_age_seconds"]
    ev_age = info["last_event_age_seconds"]
    hb_str = f"{hb_age}s 前" if hb_age is not None else "无记录"
    ev_str = f"{ev_age}s 前 ({info['last_verdict']})" if ev_age is not None else "暂无"
    lines = [
        f"feishu-at status — {info['display_name']} ({info['agent']} / {info['engine']})",
        f"  状态: {state_label}",
        f"  App ID: {info['app_id']}",
        f"  PID: {info['pid'] or '-'} | 状态目录: {info['state_dir']}",
        f"  最近心跳: {hb_str}",
        f"  最近入站消息: {ev_str}",
        f"  任务队列: 运行中 {info['active_jobs']} | 等待同伴 {info['waiting_jobs']} | 待审批 {info['pending_approvals']}",
    ]
    return "\n".join(lines)


def install_and_start_service(
    config_path: str | Path,
    agent: str,
    *,
    dry_run: bool = False,
    platform: str | None = None,
    home_dir: Path | None = None,
    repo_root: Path | None = None,
    python_exe: Path | None = None,
    runner: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Install launchd (macOS) or systemd --user (Linux) daemon and start the gateway."""
    cfg_resolved = Path(config_path).expanduser().resolve()
    cfg = load_config(cfg_resolved, agent)
    if cfg.mode != "gateway":
        raise ValueError("`feishu-at up` only manages gateway-mode nodes")
    # Verify credentials exist and are readable before installing daemon.
    cfg.credentials()

    state = cfg.state.resolve()
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(state, 0o700)

    plat = platform or sys.platform
    home = (home_dir or Path.home()).expanduser().resolve()
    repo = (repo_root or Path(__file__).resolve().parents[1]).resolve()
    py = Path(os.path.abspath(str(python_exe or sys.executable)))
    exec_fn = runner or subprocess.run

    commands: list[list[str]] = []
    if plat == "darwin":
        svc_kind = "launchd"
        label = f"com.fac.{agent}"
        target_dir = home / "Library" / "LaunchAgents"
        target_path = target_dir / f"{label}.plist"
        content = render_launchd_plist(
            agent=agent,
            python_exe=py,
            repo_root=repo,
            config_path=cfg_resolved,
            state_dir=state,
        )
        uid = os.getuid() if hasattr(os, "getuid") else 501
        commands = [
            ["launchctl", "bootout", f"gui/{uid}/{label}"],
            ["launchctl", "bootstrap", f"gui/{uid}", str(target_path)],
            ["launchctl", "kickstart", "-k", f"gui/{uid}/{label}"],
        ]
    else:
        svc_kind = "systemd"
        unit_name = f"fac-{agent}.service"
        target_dir = home / ".config" / "systemd" / "user"
        target_path = target_dir / unit_name
        content = render_systemd_unit(
            agent=agent,
            python_exe=py,
            repo_root=repo,
            config_path=cfg_resolved,
            state_dir=state,
        ).encode("utf-8")
        commands = [
            ["systemctl", "--user", "daemon-reload"],
            ["systemctl", "--user", "enable", "--now", unit_name],
        ]

    if not dry_run:
        target_dir.mkdir(parents=True, exist_ok=True)
        tmp = target_path.with_name(f".{target_path.name}.{os.getpid()}.tmp")
        tmp.write_bytes(content)
        os.chmod(tmp, 0o644)
        os.replace(tmp, target_path)
        for idx, cmd in enumerate(commands):
            # launchctl bootout returns non-zero when service was not previously loaded
            allow_fail = svc_kind == "launchd" and idx == 0
            res = exec_fn(cmd, capture_output=True, text=True, check=False)
            if res.returncode != 0 and not allow_fail:
                stderr = (res.stderr or res.stdout or "").strip()
                if svc_kind == "systemd" and "failed to connect to bus" in stderr.lower():
                    raise RuntimeError(
                        "systemd --user D-Bus is unavailable on this host (common in Linux containers/VMs without user bus). "
                        f"Install the rendered unit ({target_path}) under /etc/systemd/system/ with system manager "
                        "(systemctl daemon-reload && systemctl enable --now ...), or use `feishu-at bridge render-systemd` "
                        f"for L1 bridge hosts. Original error: {stderr}"
                    )
                raise RuntimeError(f"service command failed ({' '.join(cmd)}): {stderr}")

    return {
        "agent": agent,
        "service_kind": svc_kind,
        "service_path": str(target_path),
        "commands": [" ".join(c) for c in commands],
        "dry_run": dry_run,
        "started": not dry_run,
    }
