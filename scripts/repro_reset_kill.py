#!/usr/bin/env python3
"""重置样盘强停复现与回归实测（R1–R5，仅标准库）。

针对的缺陷：迁移暂停/完成后点「重置样盘」，重置已改动数据卷、尚未返回时强停
服务，重启后页面把刚生成的样盘报成已迁移（陈旧 WAL 被当成新样盘的状态）。

本脚本用随仓 64 MiB 样盘、右移 1 MiB，实跑：

  R1  搬完 300 块暂停后重置，强停于窗口①（样盘已删、WAL 仍在）→ 重启必须
      回到与首次生成逐字节一致、可重新迁移的样盘（旧代 WAL 作废），而不是
      在新样盘上“续搬”；
  R1b 重置已受理、尚未改动数据卷（窗口⓪）时强停 → 重启按旧盘面实际进度
      续搬（300 块 → done）；
  R2  迁移完成后重置，强停于窗口① → 重启不得报 done，必须回到全新样盘
      （本缺陷的原始复现），并重新迁移成功；
  R2b 重置重建完成、尚未返回（窗口③）时强停 → 重启为全新样盘；
  R3  重置成功返回后强停重启 → 必须能用复原的样盘开始并完成新迁移；
  R4  迁移中直接强停 → 凭原 WAL 续搬到 done；完成后再强停 → 重启如实显示
      完成结果（完成校验复核通过）；
  R5  兜底内容校验：手工布置“代次吻合/缺代次但盘面撒谎”的现场（含旧版本
      无代次 WAL），重启必须作废 WAL 回到全新样盘。

每个场景都断言：重启后状态如实（ready⇒盘面与首次生成逐字节一致；
done⇒新址 32 MiB 哈希==副本；续搬⇒WAL 已提交块与盘面一致），且重置/恢复
期间镜像外持久盘占用峰值 ≤ 36 MiB（临时分区副本计入）。

运行：
    python3 scripts/repro_reset_kill.py                 # 原生进程模式（默认）
    python3 scripts/repro_reset_kill.py --mode docker   # Docker Compose 模式
    PMD_PYTHONPATH=/path/to/pylibs PMD_SERVER_PYTHON=/usr/bin/python3 \
        python3 scripts/repro_reset_kill.py             # Flask 装在独立目录时

原生模式由脚本自行拉起/SIGKILL/重启 ``python app.py``（与 compose 同一入口、
同一 DATA_DIR=./data）；docker 模式改用 ``docker compose up -d`` /
``docker compose kill``。结果写入 docs/evidence/reset-kill-summary.json 与
若干 R* 状态快照；任一断言失败退出码为 1。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import drill  # noqa: E402  （纯标准库核心模块）

MiB = drill.MiB
BLOCK = drill.BLOCK_SIZE
PART_BLOCKS = drill.PART_BLOCKS

ARGS = None  # 在 main 中解析
DATA_DIR = ROOT / "data"
DISK_PATH = DATA_DIR / drill.DISK_NAME
SNAP_PATH = DATA_DIR / drill.SNAPSHOT_NAME
WAL_PATH = DATA_DIR / drill.WAL_NAME
META_PATH = DATA_DIR / drill.META_NAME
EVID = ROOT / "docs" / "evidence"

checks: list[dict] = []
evidence: dict = {}


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def check(name: str, cond: bool, detail: str = "") -> bool:
    checks.append({"name": name, "ok": bool(cond), "detail": str(detail)[:600]})
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail and not cond else ""), flush=True)
    return bool(cond)


def save_evidence(name: str, obj) -> None:
    EVID.mkdir(parents=True, exist_ok=True)
    path = EVID / f"{name}.json"
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str))
    evidence[name] = str(path.relative_to(ROOT))


# ---------------------------------------------------------------- HTTP
def http(method: str, path: str, body=None, timeout: int = 60):
    url = BASE + path
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            try:
                return r.status, json.loads(raw.decode())
            except json.JSONDecodeError:
                return r.status, {"_raw": raw.decode(errors="replace")}
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw.decode())
        except json.JSONDecodeError:
            return e.code, {"_raw": raw.decode(errors="replace")}


def wait_health(timeout: float = 90.0) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st, j = http("GET", "/api/health", timeout=3)
            if st == 200 and j.get("ok"):
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def wait_status(pred, timeout: float = 240.0, interval: float = 0.25):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            st, j = http("GET", "/api/status", timeout=10)
            if st == 200:
                last = j
                if pred(j):
                    return j
        except Exception:
            pass
        time.sleep(interval)
    return last


def port_open() -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(0.5)
    try:
        return s.connect_ex(("127.0.0.1", PORT)) == 0
    finally:
        s.close()


def wait_port_down(timeout: float = 20.0) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout:
        if not port_open():
            return True
        time.sleep(0.2)
    return not port_open()


# ---------------------------------------------------------------- 宿主机核对
def sha256_file_host(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(1 << 20)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def region_hash(path: Path, start: int, length: int) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        f.seek(start)
        remaining = length
        while remaining > 0:
            chunk = f.read(min(1 << 20, remaining))
            if not chunk:
                raise AssertionError(f"{path} 读取短少")
            h.update(chunk)
            remaining -= len(chunk)
    return h.hexdigest()


def snap_sha() -> str:
    return sha256_file_host(SNAP_PATH)


def old_region_pristine() -> bool:
    return region_hash(DISK_PATH, drill.PART_START, drill.PART_LEN) == snap_sha()


def full_disk_matches_generator() -> tuple[bool, str]:
    """整盘 64 MiB 与确定性生成器逐字节比对（“与首次生成逐字节一致”的最强证据）。"""
    try:
        with open(DISK_PATH, "rb") as f:
            for seed_base, tag, count in (
                (0x100000000, "FRONT", drill.FRONT_BLOCKS),
                (0x200000000, "PART", drill.PART_BLOCKS),
                (0x300000000, "TAIL", drill.TAIL_BLOCKS),
            ):
                for i in range(count):
                    data = f.read(BLOCK)
                    if data != drill.gen_block(seed_base + i, tag, i):
                        return False, f"{tag}#{i}"
        return True, ""
    except OSError as e:
        return False, repr(e)


def host_write_fresh_disk() -> None:
    """在宿主机直接写入一块与首次生成逐字节一致的样盘（布置“盘面撒谎”现场）。"""
    tmp = DISK_PATH.with_suffix(".img.hosttmp")
    with open(tmp, "wb") as f:
        for seed_base, tag, count in (
            (0x100000000, "FRONT", drill.FRONT_BLOCKS),
            (0x200000000, "PART", drill.PART_BLOCKS),
            (0x300000000, "TAIL", drill.TAIL_BLOCKS),
        ):
            for i in range(count):
                f.write(drill.gen_block(seed_base + i, tag, i))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, DISK_PATH)


def host_committed_mismatch(init: dict, committed: set[int]):
    S = int(init["shift_mib"])
    new_start = drill.PART_START + S * MiB
    with open(DISK_PATH, "rb") as df, open(SNAP_PATH, "rb") as sf:
        for b in sorted(committed):
            df.seek(new_start + b * BLOCK)
            disk_blk = df.read(BLOCK)
            sf.seek(b * BLOCK)
            if disk_blk != sf.read(BLOCK):
                return b
    return None


def make_legacy_wal(src: Path, dst: Path) -> None:
    """把 wal.log 转成“旧版本格式”（INIT 不含 generation 字段），模拟修复前遗留。"""
    rep = drill.replay_wal(src)
    assert rep.init and not rep.corrupt, "源 WAL 必须完好"
    init = dict(rep.init)
    init.pop("generation", None)
    S = int(init["shift_mib"])
    wal = drill.WalLog(dst)
    wal.create(init)
    for b, crc in rep.begins.items():
        wal.append(drill.T_BLOCK_BEGIN, {
            "b": b, "crc": crc,
            "old_off": drill.PART_START + b * BLOCK,
            "new_off": drill.PART_START + S * MiB + b * BLOCK,
        })
    for c in rep.commits:
        wal.append(drill.T_BLOCK_COMMIT, c)
    if rep.complete:
        wal.append(drill.T_COMPLETE, rep.complete)


def dir_listing() -> list[str]:
    out = []
    for p in sorted(DATA_DIR.glob("*")):
        if p.is_file():
            out.append(f"{p.name}:{p.stat().st_size}")
    return out


# ---------------------------------------------------------------- 状态断言
def assert_honest_state(tag: str):
    """重启后状态必须如实：ready⇒整盘/旧分区与首次生成一致；done⇒新址哈希==副本；
    续搬⇒WAL 已提交块在盘面上属实。返回状态快照。"""
    st = wait_status(lambda s: not s["bootstrapping"], timeout=180)
    check(f"{tag} 引导完成", st is not None and not st.get("bootstrapping"))
    if st is None:
        return None
    state = st["state"]
    if state == "ready":
        check(f"{tag} ready 如实：盘面旧分区与副本逐字节一致（可重新迁移）", old_region_pristine())
    elif state == "done":
        res = st.get("result") or {}
        S = int(res.get("shift_mib") or 0)
        ok = res.get("match") is True and 1 <= S <= 8 and \
            region_hash(DISK_PATH, drill.PART_START + S * MiB, drill.PART_LEN) == snap_sha()
        check(f"{tag} done 如实：新址 32MiB 哈希 == 原分区副本", ok,
              f"shift={S} match={res.get('match')}")
    elif state in ("running", "paused", "recovering"):
        rep = drill.replay_wal(WAL_PATH)
        committed = rep.committed_blocks
        bad = host_committed_mismatch(rep.init, committed) if committed else None
        check(f"{tag} 续搬如实：WAL 已提交 {len(committed)} 块与盘面一致", bad is None,
              f"首个不符块={bad}")
    else:
        check(f"{tag} 状态合法（不得为 error）", False, f"state={state} err={st.get('error')}")
    return st


def check_footprint(tag: str, st: dict | None = None) -> None:
    # 采样器每 0.25 s 一轮，引导刚完成时 current 可能尚未填充；等首轮采样后再判定
    fresh = wait_status(
        lambda s: s["footprint"]["files"] or s["footprint"]["current_apparent"] > 0,
        timeout=15, interval=0.2,
    )
    fp = (fresh or st or {})["footprint"]
    peak = max(fp["peak_apparent"], fp["peak_allocated"])
    check(f"{tag} 镜像外占用峰值 ≤ 36 MiB", peak <= drill.EXTERNAL_LIMIT_BYTES,
          f"peak_apparent={fp['peak_apparent']} peak_allocated={fp['peak_allocated']} "
          f"limit={drill.EXTERNAL_LIMIT_BYTES}")


def reset_sync(tag: str, timeout: int = 120):
    st, j = http("POST", "/api/reset", timeout=timeout)
    check(f"{tag} 重置返回成功", st == 200 and j.get("ok"), str(j)[:200])
    ready = wait_status(lambda s: not s["bootstrapping"] and s["state"] == "ready", timeout=90)
    check(f"{tag} 重置后状态 ready", ready is not None and ready["state"] == "ready")
    return ready


def start_pause_300(tag: str):
    st, j = http("POST", "/api/migrate/start",
                 {"shift_mib": 1, "interval_ms": 0, "auto_pause_after": 300})
    check(f"{tag} 启动 shift=1 自动暂停点=300", st == 200 and j.get("ok"), str(j)[:200])
    paused = wait_status(
        lambda s: s["state"] == "paused" and s.get("run") and s["run"]["committed_blocks"] >= 300,
        timeout=120,
    )
    check(f"{tag} 已在 300 块后暂停", paused is not None and paused["state"] == "paused"
          and paused["run"]["committed_blocks"] == 300,
          f"committed={paused and paused['run']['committed_blocks']}")
    return paused


def run_migration_to_done(tag: str, shift: int = 1, timeout: int = 300):
    st, j = http("POST", "/api/migrate/start", {"shift_mib": shift, "interval_ms": 0})
    check(f"{tag} 启动迁移 shift={shift}", st == 200 and j.get("ok"), str(j)[:200])
    final = wait_status(lambda s: s["state"] in ("done", "error"), timeout=timeout)
    check(f"{tag} 迁移到达 done", final is not None and final["state"] == "done",
          f"state={final and final['state']} err={final and final.get('error')}")
    res = (final or {}).get("result") or {}
    check(f"{tag} 结果 match 且新起址 {8 + shift} MiB、腾出 {shift} MiB",
          res.get("match") is True and res.get("new_start_mib") == 8 + shift
          and res.get("freed_mib") == shift, str(res)[:300])
    check(f"{tag} 宿主机复核：新址 32MiB 哈希 == 副本",
          region_hash(DISK_PATH, drill.PART_START + shift * MiB, drill.PART_LEN) == snap_sha())
    return final


# ---------------------------------------------------------------- 服务进程/容器
class Server:
    def __init__(self, mode: str, delay_ms: int):
        self.mode = mode
        self.delay_ms = delay_ms
        self.proc = None
        self.logf = None
        self._built = False

    def start(self, log_name: str) -> None:
        if self.mode == "native":
            env = os.environ.copy()
            env["DATA_DIR"] = str(DATA_DIR)
            env["PORT"] = str(PORT)
            env["AUTO_RESUME"] = "true"
            env["RESUME_INTERVAL_MS"] = "0"
            env["RESET_STEP_DELAY_MS"] = str(self.delay_ms)
            if EXTRA_PYTHONPATH:
                env["PYTHONPATH"] = EXTRA_PYTHONPATH + (
                    os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
            self.logf = open(ROOT / "docs" / log_name, "wb")
            self.proc = subprocess.Popen(
                [SERVER_PY, str(ROOT / "app.py")],
                cwd=str(ROOT), env=env, stdout=self.logf, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        else:
            env = os.environ.copy()
            env["RESET_STEP_DELAY_MS"] = str(self.delay_ms)
            args = ["docker", "compose", "up", "-d"] + ([] if self._built else ["--build"])
            subprocess.run(args, cwd=str(ROOT), env=env, check=True)
            self._built = True

    def kill(self) -> None:
        if self.mode == "native":
            if self.proc is not None and self.proc.poll() is None:
                self.proc.kill()  # SIGKILL，等价 docker compose kill
                try:
                    rc = self.proc.wait(timeout=10)
                    check("服务进程被 SIGKILL（returncode=-9）", rc == -9, f"returncode={rc}")
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
            if self.logf is not None:
                try:
                    self.logf.close()
                except Exception:
                    pass
        else:
            subprocess.run(["docker", "compose", "kill"], cwd=str(ROOT), check=True)

    def cleanup(self) -> None:
        if self.mode == "native":
            try:
                if self.proc is not None and self.proc.poll() is None:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
            except Exception:
                pass
            if self.logf is not None:
                try:
                    self.logf.close()
                except Exception:
                    pass
        else:
            subprocess.run(["docker", "compose", "down"], cwd=str(ROOT),
                           check=False, capture_output=True)


class ResetCall:
    """在后台线程发起同步 /api/reset，便于在“尚未返回”时强停。"""

    def __init__(self) -> None:
        self.done = False
        self.result = None
        self.error = None
        self.thread = threading.Thread(target=self._run, name="reset-call", daemon=True)

    def _run(self) -> None:
        try:
            self.result = http("POST", "/api/reset", timeout=180)
        except Exception as exc:  # 强停导致连接中断是预期路径
            self.error = repr(exc)
        finally:
            self.done = True

    def start(self) -> None:
        self.thread.start()

    def join(self, timeout: float = 10.0) -> None:
        self.thread.join(timeout=timeout)


def wait_reset_window(window: int, timeout: float = 60.0) -> bool:
    """等到重置进入指定强停窗口（由 RESET_STEP_DELAY_MS 撑宽）。"""
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st, j = http("GET", "/api/status", timeout=5)
        except Exception:
            time.sleep(0.05)
            continue
        if st != 200:
            time.sleep(0.05)
            continue
        boot = j.get("bootstrapping")
        disk = DISK_PATH.exists()
        wal = WAL_PATH.exists()
        snap = SNAP_PATH.exists()
        if window == 0 and boot and disk and wal:
            return True
        if window == 1 and boot and not disk and wal:
            return True
        if window == 2 and boot and not disk and not wal and not snap:
            return True
        if window == 3 and not boot and j.get("state") == "ready":
            return True
        time.sleep(0.05)
    return False


def reset_and_kill(server: Server, tag: str, window: int) -> dict:
    """发起重置，在指定窗口强停服务；返回 kill 现场证据。"""
    call = ResetCall()
    call.start()
    hit = wait_reset_window(window)
    check(f"{tag} 重置进入强停窗口{['⓪','①','②','③'][window]}", hit)
    scene = {
        "window": window,
        "reset_returned_before_kill": call.done,
        "data_dir_at_kill": dir_listing(),
    }
    check(f"{tag} 强停时重置尚未返回", not call.done)
    log(f"{tag} 在窗口{['⓪','①','②','③'][window]}强停服务；此刻数据卷：{scene['data_dir_at_kill']}")
    server.kill()
    down = wait_port_down(20)
    check(f"{tag} 强停后端口关闭", down)
    call.join(10)
    scene["reset_call_error"] = call.error
    return scene


def restart_and_boot(server: Server, tag: str, log_name: str):
    server.start(log_name)
    up = wait_health(120)
    check(f"{tag} 重启后 /api/health 恢复", up)
    st = wait_status(lambda s: not s["bootstrapping"], timeout=180)
    check(f"{tag} 重启引导完成", st is not None and not st.get("bootstrapping"),
          f"state={st and st.get('state')} err={st and st.get('error')}")
    return st


# ---------------------------------------------------------------- 场景
def scenario_r1(server: Server) -> None:
    log("=" * 72)
    log("场景 R1：搬完 300 块暂停后重置，强停于窗口①（样盘已删、WAL 仍在）")
    paused = start_pause_300("R1")
    gen0 = paused["sample"]["generation"]
    wal0 = WAL_PATH.stat().st_size
    save_evidence("R1-paused-300", paused)
    check("R1 暂停时 WAL 已提交 300 块",
          len(drill.replay_wal(WAL_PATH).commits) == 300, f"wal_bytes={wal0}")

    scene = reset_and_kill(server, "R1", window=1)
    save_evidence("R1-kill-scene", scene)
    check("R1 强停现场：样盘已删且 WAL 仍在（窗口①）",
          not DISK_PATH.exists() and WAL_PATH.exists())

    st = restart_and_boot(server, "R1", "repro-r1-restart.log")
    save_evidence("R1-after-restart", st)
    check("R1 重启后为 ready（不得在新样盘上“续搬”旧 WAL）", st["state"] == "ready",
          f"state={st['state']}")
    check("R1 样盘代次已轮换", st["sample"]["generation"] != gen0,
          f"gen0={str(gen0)[:12]} gen1={str(st['sample']['generation'])[:12]}")
    check("R1 旧 WAL 已作废删除", not WAL_PATH.exists())
    st = assert_honest_state("R1")
    check_footprint("R1 重置+恢复期间", st)

    final = run_migration_to_done("R1 重新迁移", shift=1)
    save_evidence("R1-remigrated", final)
    check_footprint("R1 重新迁移后", final)


def scenario_r1b(server: Server) -> None:
    log("=" * 72)
    log("场景 R1b：重置已受理、尚未改动数据卷（窗口⓪）时强停 → 按旧盘面续搬")
    reset_sync("R1b 准备")
    paused = start_pause_300("R1b")
    save_evidence("R1b-paused-300", paused)

    scene = reset_and_kill(server, "R1b", window=0)
    save_evidence("R1b-kill-scene", scene)
    check("R1b 强停现场：样盘与 WAL 均未被动过（窗口⓪）",
          DISK_PATH.exists() and WAL_PATH.exists())

    st = restart_and_boot(server, "R1b", "repro-r1b-restart.log")
    save_evidence("R1b-after-restart", st)
    rec = st.get("recovery") or {}
    check("R1b 重启发现未完成迁移并回放 300 块",
          st["state"] in ("recovering", "running", "paused")
          and int(rec.get("replayed_committed_blocks", -1)) == 300,
          f"state={st['state']} replayed={rec.get('replayed_committed_blocks')}")
    final = wait_status(lambda s: s["state"] in ("done", "error"), timeout=300)
    check("R1b 按旧盘面实际进度续搬至 done", final is not None and final["state"] == "done",
          f"state={final and final['state']} err={final and final.get('error')}")
    save_evidence("R1b-resumed-done", final)
    res = final.get("result") or {}
    check("R1b 续搬结果 shift=1、新起址 9 MiB、match",
          res.get("shift_mib") == 1 and res.get("new_start_mib") == 9 and res.get("match") is True)
    check("R1b 宿主机复核：新址 32MiB 哈希 == 副本",
          region_hash(DISK_PATH, drill.PART_START + 1 * MiB, drill.PART_LEN) == snap_sha())
    check_footprint("R1b 续搬全程", final)


def scenario_r2(server: Server) -> None:
    log("=" * 72)
    log("场景 R2：迁移完成后重置，强停于窗口①（原始缺陷复现场景）")
    reset_sync("R2 准备")
    done = run_migration_to_done("R2 首次迁移", shift=1)
    gen0 = done["sample"]["generation"]
    save_evidence("R2-done-before-reset", done)

    scene = reset_and_kill(server, "R2", window=1)
    save_evidence("R2-kill-scene", scene)
    check("R2 强停现场：样盘已删且含 COMPLETE 的 WAL 仍在（窗口①）",
          not DISK_PATH.exists() and WAL_PATH.exists()
          and drill.replay_wal(WAL_PATH).complete is not None)

    st = restart_and_boot(server, "R2", "repro-r2-restart.log")
    save_evidence("R2-after-restart", st)
    check("R2 重启后为 ready —— 修复前此处把刚生成的样盘报成“已迁移”",
          st["state"] == "ready", f"state={st['state']}")
    check("R2 样盘代次已轮换", st["sample"]["generation"] != gen0)
    check("R2 陈旧 COMPLETE WAL 已作废删除", not WAL_PATH.exists())
    ok, where = full_disk_matches_generator()
    check("R2 新样盘与首次生成逐字节一致（整盘 64 MiB 逐块比对）", ok, f"首个差异={where}")
    st = assert_honest_state("R2")
    check_footprint("R2 重置+恢复期间", st)

    final = run_migration_to_done("R2 重新迁移", shift=1)
    save_evidence("R2-remigrated", final)
    check_footprint("R2 重新迁移后", final)


def scenario_r2b(server: Server) -> None:
    log("=" * 72)
    log("场景 R2b：重置重建完成、尚未返回（窗口③）时强停")
    reset_sync("R2b 准备")
    done = run_migration_to_done("R2b 首次迁移", shift=1)
    gen0 = done["sample"]["generation"]

    scene = reset_and_kill(server, "R2b", window=3)
    save_evidence("R2b-kill-scene", scene)

    st = restart_and_boot(server, "R2b", "repro-r2b-restart.log")
    save_evidence("R2b-after-restart", st)
    check("R2b 重启后为 ready（全新样盘）", st["state"] == "ready", f"state={st['state']}")
    check("R2b 样盘代次已轮换", st["sample"]["generation"] != gen0)
    st = assert_honest_state("R2b")
    check_footprint("R2b 重置+恢复期间", st)


def scenario_r3(server: Server) -> None:
    log("=" * 72)
    log("场景 R3：重置成功返回后强停重启，必须能用复原样盘开始新迁移")
    ready = reset_sync("R3")
    gen = ready["sample"]["generation"]

    server.kill()
    check("R3 重置返回后强停端口关闭", wait_port_down(20))
    st = restart_and_boot(server, "R3", "repro-r3-restart.log")
    save_evidence("R3-after-restart", st)
    check("R3 重启后为 ready", st["state"] == "ready", f"state={st['state']}")
    check("R3 样盘代次保持不变（重置成果跨重启留存）",
          st["sample"]["generation"] == gen,
          f"gen={str(gen)[:12]} now={str(st['sample']['generation'])[:12]}")
    st = assert_honest_state("R3")

    final = run_migration_to_done("R3 复原样盘新迁移", shift=1)
    save_evidence("R3-remigrated", final)
    check_footprint("R3 全程", final)


def scenario_r4(server: Server) -> None:
    log("=" * 72)
    log("场景 R4：迁移中直接强停 → 凭原 WAL 续搬；完成后再强停 → 如实显示完成")
    reset_sync("R4 准备")
    st, j = http("POST", "/api/migrate/start", {"shift_mib": 1, "interval_ms": 15})
    check("R4 启动慢速迁移 shift=1", st == 200 and j.get("ok"), str(j)[:200])
    pre = wait_status(
        lambda s: s.get("run") and s["run"]["committed_blocks"] >= 250, timeout=120)
    pre_committed = pre["run"]["committed_blocks"]
    wal_before = WAL_PATH.stat().st_size
    save_evidence("R4-before-kill", {"status": pre, "pre_committed": pre_committed})
    log(f"R4 强停前 committed={pre_committed} wal={wal_before}B")

    server.kill()
    check("R4 迁移中强停后端口关闭", wait_port_down(20))
    check("R4 原 WAL 仍在磁盘上", WAL_PATH.exists() and WAL_PATH.stat().st_size >= wal_before)

    st = restart_and_boot(server, "R4", "repro-r4-restart.log")
    rec = st.get("recovery") or {}
    check("R4 重启凭原 WAL 恢复（已提交块经盘面逐块核对）",
          int(rec.get("replayed_committed_blocks", -1)) >= pre_committed
          and rec.get("committed_validated") is True,
          f"replayed={rec.get('replayed_committed_blocks')} pre={pre_committed}")
    save_evidence("R4-recovery", st)
    final = wait_status(lambda s: s["state"] in ("done", "error"), timeout=300)
    check("R4 续搬到达 done", final is not None and final["state"] == "done",
          f"state={final and final['state']} err={final and final.get('error')}")
    check("R4 跨重启累计写入记账=32MiB",
          final["run"]["write_bytes_total"] == drill.PART_LEN,
          str(final["run"]["write_bytes_total"]))
    check("R4 宿主机复核：新址 32MiB 哈希 == 副本",
          region_hash(DISK_PATH, drill.PART_START + 1 * MiB, drill.PART_LEN) == snap_sha())
    save_evidence("R4-resumed-done", final)
    check_footprint("R4 续搬全程", final)

    log("R4 第二阶段：完成后再强停，重启必须如实显示完成结果")
    server.kill()
    check("R4 完成后强停端口关闭", wait_port_down(20))
    st2 = restart_and_boot(server, "R4(二)", "repro-r4-restart2.log")
    save_evidence("R4-after-second-restart", st2)
    check("R4 重启后如实显示 done（完成结果经重启复核）", st2["state"] == "done",
          f"state={st2['state']}")
    st2 = assert_honest_state("R4(二)")
    check_footprint("R4 全程", st2)

    ready = reset_sync("R4 收尾")
    check("R4 完成后可正常重置回 ready", ready is not None and ready["state"] == "ready")


def scenario_r5(server: Server) -> None:
    log("=" * 72)
    log("场景 R5：兜底内容校验 —— 代次缺失/吻合但盘面撒谎，WAL 必须作废")

    # R5a：旧版本现场 —— 无 sample.meta、WAL 无代次字段、全新样盘 + 陈旧 COMPLETE WAL
    log("R5a：布置旧版本缺陷现场（无代次 WAL + 刚生成的样盘）")
    reset_sync("R5a 准备")
    run_migration_to_done("R5a 首次迁移", shift=1)
    server.kill()
    check("R5a 强停端口关闭", wait_port_down(20))
    make_legacy_wal(WAL_PATH, DATA_DIR / "wal.legacy.tmp")
    os.replace(DATA_DIR / "wal.legacy.tmp", WAL_PATH)
    for p in (META_PATH,):
        try:
            p.unlink()
        except FileNotFoundError:
            pass
    host_write_fresh_disk()
    check("R5a 现场就绪：无代次文件、旧版 WAL 含 COMPLETE、样盘为全新",
          not META_PATH.exists()
          and drill.replay_wal(WAL_PATH).complete is not None
          and drill.replay_wal(WAL_PATH).init.get("generation") is None
          and old_region_pristine())

    st = restart_and_boot(server, "R5a", "repro-r5a-restart.log")
    save_evidence("R5a-after-restart", st)
    check("R5a 重启后为 ready（旧版本在此把新样盘报成已迁移）", st["state"] == "ready",
          f"state={st['state']}")
    check("R5a 撒谎 WAL 已作废删除", not WAL_PATH.exists())
    st = assert_honest_state("R5a")

    # R5b：代次吻合但盘面撒谎（COMPLETE 变体）
    log("R5b：布置代次吻合但盘面撒谎现场（COMPLETE 变体）")
    reset_sync("R5b 准备")  # R5a 删除了 sample.meta，先重置出带代次文件的新样盘
    run_migration_to_done("R5b 首次迁移", shift=1)
    server.kill()
    check("R5b 强停端口关闭", wait_port_down(20))
    gen_before = json.loads(META_PATH.read_text())["generation"]
    wal_gen = drill.replay_wal(WAL_PATH).init.get("generation")
    host_write_fresh_disk()  # 保留 meta 与 WAL（代次吻合），仅把盘面换成全新样盘
    check("R5b 现场就绪：meta/WAL 代次吻合且盘面已被掉包为全新样盘",
          gen_before == wal_gen and old_region_pristine())

    st = restart_and_boot(server, "R5b", "repro-r5b-restart.log")
    save_evidence("R5b-after-restart", st)
    check("R5b 重启后为 ready（完成校验复核戳穿撒谎 WAL）", st["state"] == "ready",
          f"state={st['state']}")
    check("R5b 撒谎 WAL 已作废删除", not WAL_PATH.exists())
    st = assert_honest_state("R5b")

    # R5c：代次吻合但盘面撒谎（部分提交变体）
    log("R5c：布置代次吻合但盘面撒谎现场（300 块部分提交变体）")
    reset_sync("R5c 准备")
    start_pause_300("R5c")
    server.kill()
    check("R5c 强停端口关闭", wait_port_down(20))
    host_write_fresh_disk()
    check("R5c 现场就绪：WAL 已提交 300 块、代次吻合、盘面已掉包为全新样盘",
          len(drill.replay_wal(WAL_PATH).commits) == 300 and old_region_pristine())

    st = restart_and_boot(server, "R5c", "repro-r5c-restart.log")
    save_evidence("R5c-after-restart", st)
    check("R5c 重启后为 ready（续搬前逐块核对戳穿撒谎 WAL）", st["state"] == "ready",
          f"state={st['state']}")
    check("R5c 撒谎 WAL 已作废删除", not WAL_PATH.exists())
    st = assert_honest_state("R5c")
    check_footprint("R5 全程", st)


# ---------------------------------------------------------------- main
def clean_data_dir() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    for name in (drill.DISK_NAME, drill.SNAPSHOT_NAME, drill.WAL_NAME,
                 drill.FOOTPRINT_NAME, drill.META_NAME):
        try:
            (DATA_DIR / name).unlink()
        except FileNotFoundError:
            pass
    for tmp in DATA_DIR.glob("*.tmp"):
        try:
            tmp.unlink()
        except OSError:
            pass


def main() -> int:
    global BASE, PORT, SERVER_PY, EXTRA_PYTHONPATH, ARGS
    ap = argparse.ArgumentParser(description="重置样盘强停复现与回归实测（R1–R5）")
    ap.add_argument("--mode", choices=("native", "docker"), default="native",
                    help="native=脚本直接拉起/强杀 python app.py；docker=用 docker compose up/kill")
    ap.add_argument("--port", type=int, default=int(os.environ.get("PMD_PORT", "5000")))
    ap.add_argument("--reset-delay-ms", type=int, default=int(os.environ.get("RESET_STEP_DELAY_MS", "2000")),
                    help="服务端重置相位停留（撑大强停窗口），默认 2000ms")
    ap.add_argument("--scenarios", default="R1,R1b,R2,R2b,R3,R4,R5",
                    help="逗号分隔的场景清单")
    ARGS = ap.parse_args()
    PORT = ARGS.port
    BASE = f"http://127.0.0.1:{PORT}"
    SERVER_PY = os.environ.get("PMD_SERVER_PYTHON", sys.executable)
    EXTRA_PYTHONPATH = os.environ.get("PMD_PYTHONPATH", "")

    if port_open():
        print(f"端口 {PORT} 已被占用，请先停止已在运行的 app.py / compose 服务", flush=True)
        return 2
    log(f"mode={ARGS.mode} DATA_DIR={DATA_DIR} PORT={PORT} RESET_STEP_DELAY_MS={ARGS.reset_delay_ms}")
    if ARGS.mode == "docker":
        if shutil.which("docker") is None:
            print("未找到 docker CLI；请改用 --mode native 或先安装 Docker", flush=True)
            return 2
        os.environ["RESET_STEP_DELAY_MS"] = str(ARGS.reset_delay_ms)

    clean_data_dir()
    server = Server(ARGS.mode, ARGS.reset_delay_ms)
    failed = []
    try:
        log("启动服务（首启自建样盘）…")
        server.start("repro-reset-kill-server.log")
        if not wait_health(120):
            log("服务启动失败")
            return 2
        booted = wait_status(lambda s: not s["bootstrapping"], timeout=180)
        if booted is None:
            log("引导超时")
            return 2
        log(f"引导完成，初始状态={booted['state']}")
        check("首启状态 ready", booted["state"] == "ready", str(booted["state"]))
        check("首启已生成样盘代次 sample.meta",
              bool(booted["sample"].get("generation")) and META_PATH.exists())

        table = {
            "R1": scenario_r1, "R1b": scenario_r1b, "R2": scenario_r2,
            "R2b": scenario_r2b, "R3": scenario_r3, "R4": scenario_r4, "R5": scenario_r5,
        }
        for name in [s.strip() for s in ARGS.scenarios.split(",") if s.strip()]:
            fn = table.get(name)
            if fn is None:
                log(f"未知场景 {name}，跳过")
                continue
            try:
                fn(server)
            except Exception as exc:  # noqa: BLE001
                failed.append(name)
                import traceback
                traceback.print_exc()
                check(f"场景 {name} 无异常", False, repr(exc))
    finally:
        server.cleanup()

    passed = sum(1 for c in checks if c["ok"])
    failed_checks = len(checks) - passed
    summary = {
        "total_checks": len(checks),
        "passed": passed,
        "failed": failed_checks,
        "failed_scenarios": failed,
        "mode": ARGS.mode,
        "reset_step_delay_ms": ARGS.reset_delay_ms,
        "checks": checks,
        "evidence": evidence,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    save_evidence("reset-kill-summary", summary)
    (EVID / "reset-kill-summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    log("=" * 72)
    log(f"实测断言：{passed} 通过 / {failed_checks} 失败；证据目录 docs/evidence/")
    if failed_checks:
        log("失败项：")
        for c in checks:
            if not c["ok"]:
                log(f"  - {c['name']} :: {c['detail']}")
    return 1 if failed_checks or failed else 0


if __name__ == "__main__":
    sys.exit(main())
