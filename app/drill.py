"""迁移撤回演练引擎：三条 PostgreSQL 会话演示 DDL 锁等待与撤回。

角色：
  S1 旧读   ：BEGIN ISOLATION LEVEL REPEATABLE READ 后查询样例订单表，
              事务保持打开，持有 orders 的 AccessShareLock；
  S2 迁移   ：显式事务里执行 ALTER TABLE orders ADD COLUMN ...，
              需要 AccessExclusiveLock，被 S1 挡住后进入锁等待队列；
  S3 新查询 ：显式事务里执行 SELECT * FROM orders，按队列排在 S2 之后。

值班员两类操作：
  end_old_read     结束 S1（ROLLBACK）。S2 随即拿到锁、完成 ALTER（事务仍未提交），
                   S3 继续被 S2 的 AccessExclusiveLock 挡住；
  cancel_migration 撤回本轮迁移：取消 S2 在飞语句（若还在排队）并 ROLLBACK 其事务。
                   无论 S2 还在排队还是已经持锁，回滚后表结构保持原样，
                   S3 解除阻塞并返回结果；若 S1 未被结束，它仍能在原事务里继续查询。

每次演练有超时（watchdog 线程）：超时强制取消在飞语句、回滚并关闭本轮全部连接，
随后可以重新开始一轮。
"""
from __future__ import annotations

import threading
import time
import uuid

import psycopg2
from psycopg2 import extensions

POLL_INTERVAL = 0.05      # 锁状态轮询间隔（秒）
SETTLE_TIMEOUT = 10.0     # 等待阻塞形成 / 解除的最长时间（秒）
RESET_LOCK_TIMEOUT = "10s"  # 重建样例表时的锁等待上限，拿不到锁就快速失败
MAX_ROWS = 50

# 演练状态
QUEUED = "queued"                    # 迁移排队中（S1 持锁，S2/S3 等待）
LOCK_HELD = "lock_held"              # 旧读已结束，迁移已拿到锁（事务未提交）
CANCELED = "migration_canceled"      # 迁移已撤回并完成核对
RELEASED = "released"                # 值班员手动释放，本轮连接已关闭
TIMED_OUT = "timed_out"              # 超时强制清理，本轮连接已关闭

ACTIVE_STATES = (QUEUED, LOCK_HELD)
TERMINAL_STATES = (CANCELED, RELEASED, TIMED_OUT)

STATE_TEXT = {
    QUEUED: "迁移排队中：S1 持旧读锁，S2 等待加列，S3 排在 S2 之后",
    LOCK_HELD: "旧读已结束：S2 已拿到锁并完成加列（事务未提交），S3 仍在排队",
    CANCELED: "迁移已撤回：表结构保持原样，新查询已返回",
    RELEASED: "本轮连接已释放，可以重新开始演练",
    TIMED_OUT: "超时：本轮连接已被强制释放，可以重新开始演练",
}

ROLE_TEXT = {
    "S1": "旧读（持有 AccessShareLock）",
    "S2": "迁移（ALTER TABLE 加列，需要 AccessExclusiveLock）",
    "S3": "新查询（排队等待表锁）",
}

RESET_SQL = """DROP TABLE IF EXISTS orders;
CREATE TABLE orders (
    id       integer PRIMARY KEY,
    order_no text NOT NULL,
    total    numeric(12,2) NOT NULL DEFAULT 0,
    status   text NOT NULL DEFAULT 'new'
);
INSERT INTO orders (id, order_no, total, status) VALUES
    (1, 'SO-1001', 199.00, 'paid'),
    (2, 'SO-1002', 42.50, 'new'),
    (3, 'SO-1003', 1280.00, 'shipped');"""

EXPECTED_COLUMNS = ["id", "order_no", "total", "status"]
MIGRATION_SQL = "ALTER TABLE orders ADD COLUMN note text"
S1_SELECT_SQL = "SELECT id, order_no, total FROM orders ORDER BY id"
S3_SELECT_SQL = "SELECT * FROM orders ORDER BY id"
PROBE_SQL = "SELECT count(*) AS rows_seen FROM orders"


class DrillError(Exception):
    """演练流程错误（状态不对、等待超时等）。"""


def _normalize(value):
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    return str(value)


def _err_info(exc):
    pgcode = getattr(exc, "pgcode", None)
    diag = getattr(exc, "diag", None)
    msg = getattr(diag, "message_primary", None) if diag else None
    return pgcode, (msg or str(exc).strip())


def _spawn(conn, sql):
    """在工作线程里执行一条语句，返回带事件的 box。"""
    box = {
        "event": threading.Event(),
        "error": None,
        "status": None,
        "columns": None,
        "rows": None,
        "sql": sql,
    }

    def work():
        try:
            cur = conn.cursor()
            cur.execute(sql)
            box["status"] = cur.statusmessage
            if cur.description:
                box["columns"] = [d.name for d in cur.description]
                box["rows"] = [[_normalize(v) for v in row]
                               for row in cur.fetchmany(MAX_ROWS)]
            cur.close()
        except Exception as exc:  # 带回调用方记录
            box["error"] = exc
        finally:
            box["event"].set()

    thread = threading.Thread(target=work, daemon=True)
    thread.start()
    box["thread"] = thread
    return box


def _blocking_pids(ctl, pid):
    try:
        cur = ctl.cursor()
        cur.execute("SELECT pg_blocking_pids(%s)", (pid,))
        row = cur.fetchone()
        cur.close()
        return list(row[0]) if row and row[0] else []
    except Exception:
        return []


class _Session:
    """演练中的一条数据库会话。"""

    def __init__(self, name, conn):
        self.name = name
        self.conn = conn
        self.pid = conn.get_backend_pid()
        self.box = None       # 当前/最近一条在工作线程执行的语句
        self.closed = False

    @property
    def txn_open(self):
        if self.closed:
            return False
        try:
            return (self.conn.get_transaction_status()
                    != extensions.TRANSACTION_STATUS_IDLE)
        except Exception:
            return False

    def rollback(self):
        if not self.txn_open:
            return False
        cur = self.conn.cursor()
        cur.execute("ROLLBACK")
        cur.close()
        return True

    def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            self.conn.close()
        except Exception:
            pass


class MigrationDrill:
    """一轮迁移撤回演练，全程持有自己的连接与状态锁。"""

    def __init__(self, conninfo, timeout_s, on_terminal=None):
        self.conninfo = conninfo
        self.timeout_s = timeout_s
        self.on_terminal = on_terminal
        self.id = uuid.uuid4().hex[:12]
        self.state = QUEUED
        self.reason = ""
        self.error = None
        self.events = []
        self.verification = None
        self.deadline = time.monotonic() + timeout_s
        self.t0 = time.monotonic()

        self.lock = threading.RLock()
        self._terminal_event = threading.Event()
        self._watchdog = None
        self.ctl = None
        self.s1 = None
        self.s2 = None
        self.s3 = None
        self._fired = False

    # ---- 基础工具 ----

    def _log(self, session, kind, detail="", **kw):
        entry = {"t": round(time.monotonic() - self.t0, 3),
                 "session": session, "kind": kind, "detail": detail}
        entry.update(kw)
        self.events.append(entry)

    def _connect(self, autocommit=True):
        conn = psycopg2.connect(**self.conninfo)
        conn.autocommit = autocommit
        return conn

    def _collect(self, sess, title):
        """把工作线程语句的结局记入时间线，返回结构化结果。"""
        box = sess.box
        if box is None:
            return None
        if box["error"] is not None:
            pgcode, msg = _err_info(box["error"])
            self._log(sess.name, "stmt_error", f"{title}：{pgcode or ''} {msg}",
                      pgcode=pgcode, error=msg, sql=box["sql"])
            return {"ok": False, "status": None, "pgcode": pgcode, "error": msg,
                    "columns": None, "rows": None}
        self._log(sess.name, "stmt_ok", f"{title}：{box['status']}",
                  status=box["status"], columns=box["columns"], rows=box["rows"],
                  sql=box["sql"])
        return {"ok": True, "status": box["status"], "pgcode": None, "error": None,
                "columns": box["columns"], "rows": box["rows"]}

    def _wait_blocked(self, sess, blocker, what):
        """等 sess 被 blocker 阻塞（pg_blocking_pids 实况）。"""
        deadline = min(time.monotonic() + SETTLE_TIMEOUT, self.deadline)
        while time.monotonic() < deadline:
            if sess.box is not None and sess.box["event"].is_set():
                # 还没等到阻塞，语句自己结束了：出错或意外完成
                self._collect(sess, what)
                raise DrillError(f"{sess.name} 的语句没有进入等待就结束了，演练无法建立")
            blockers = _blocking_pids(self.ctl, sess.pid)
            if blocker.pid in blockers:
                self._log(sess.name, "waiting",
                          f"{what}：pg_blocking_pids → "
                          + ",".join(str(p) for p in blockers),
                          blockers=blockers)
                return blockers
            time.sleep(POLL_INTERVAL)
        raise DrillError(f"等待 {sess.name} 被 {blocker.name} 阻塞超时")

    # ---- 启动 ----

    def start(self):
        try:
            self._start_locked()
        except Exception as exc:
            self.error = str(exc)
            self._log("SYS", "drill_error", str(exc))
            self._cleanup_locked()
            raise

    def _start_locked(self):
        self.ctl = self._connect()
        self._log("SYS", "reset", "重建样例订单表 orders（4 列，3 行订单）")
        cur = self.ctl.cursor()
        # 安全网：若上一轮残留连接仍持锁，DROP 不会无限挂住，而是快速报错
        cur.execute(f"SET lock_timeout = '{RESET_LOCK_TIMEOUT}'")
        cur.execute(RESET_SQL)
        cur.close()

        # S1：旧读事务，RR 快照，事务保持打开
        s1 = _Session("S1", self._connect())
        cur = s1.conn.cursor()
        cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        cur.close()
        self._log("S1", "begin", "BEGIN ISOLATION LEVEL REPEATABLE READ（旧读事务保持打开）")
        s1.box = _spawn(s1.conn, S1_SELECT_SQL)
        if not s1.box["event"].wait(SETTLE_TIMEOUT):
            raise DrillError("S1 旧读查询未能完成")
        self._collect(s1, "旧读查询")
        self.s1 = s1

        # S2：显式事务 + 后台 ALTER，预期被 S1 挡住
        s2 = _Session("S2", self._connect())
        cur = s2.conn.cursor()
        cur.execute("BEGIN")
        cur.close()
        self._log("S2", "begin", "迁移会话开启事务")
        s2.box = _spawn(s2.conn, MIGRATION_SQL)
        self._log("S2", "migrate_issue", f"发起迁移：{MIGRATION_SQL}", sql=MIGRATION_SQL)
        self.s2 = s2
        self._wait_blocked(s2, s1, "迁移加列等待表锁")

        # S3：显式事务 + 后台新查询，预期排在 S2 之后
        s3 = _Session("S3", self._connect())
        cur = s3.conn.cursor()
        cur.execute("BEGIN")
        cur.close()
        self._log("S3", "begin", "新查询会话开启事务")
        s3.box = _spawn(s3.conn, S3_SELECT_SQL)
        self._log("S3", "query_issue", f"迁移排队后发起新查询：{S3_SELECT_SQL}",
                  sql=S3_SELECT_SQL)
        self.s3 = s3
        self._wait_blocked(s3, s2, "新查询排队等待")

        self.state = QUEUED
        self._watchdog = threading.Thread(target=self._watch, daemon=True)
        self._watchdog.start()
        self._log("SYS", "ready",
                  "等待链已形成：S1 持锁 ← S2 迁移排队 ← S3 新查询排队，等待值班员操作")

    # ---- 值班员操作 ----

    def end_old_read(self):
        with self.lock:
            if self.state == LOCK_HELD:
                raise DrillError("旧读已经结束，迁移已持有锁，可直接撤回迁移")
            if self.state != QUEUED:
                raise DrillError(f"当前状态（{self.state}）不允许结束旧读")
            if self.s1 is None or self.s1.closed or not self.s1.txn_open:
                self._log("S1", "already_ended", "旧读事务已经结束")
            else:
                self.s1.rollback()
                self._log("S1", "old_read_end",
                          "值班员结束旧读：ROLLBACK S1，释放 AccessShareLock")
            self.s1.close()

            # S2 应拿到锁并完成 ALTER（事务仍未提交）
            if not self.s2.box["event"].wait(SETTLE_TIMEOUT):
                raise DrillError("结束旧读后排他锁仍未被 S2 获取")
            self._collect(self.s2, "迁移拿到锁后完成加列")
            if self.s2.box["error"] is not None:
                raise DrillError("S2 加列语句失败，演练无法继续")
            blockers = _blocking_pids(self.ctl, self.s3.pid)
            self._log("S2", "lock_acquired",
                      "S2 已持有 AccessExclusiveLock（事务未提交，仍可撤回）；"
                      f"S3 仍被阻塞：{blockers or '（实况无阻塞记录）'}",
                      blockers=blockers)
            self.state = LOCK_HELD

    def cancel_migration(self):
        with self.lock:
            if self.state not in ACTIVE_STATES:
                raise DrillError(f"当前状态（{self.state}）不允许撤回迁移")
            queued = self.state == QUEUED
            self._log("S2", "cancel_start",
                      "值班员撤回本轮迁移（"
                      + ("迁移还在排队" if queued else "迁移刚拿到锁") + "）")

            # 1) 语句还在飞就先 cancel；已经完成则 cancel 是空操作
            if not self.s2.box["event"].is_set():
                try:
                    self.s2.conn.cancel()
                    self._log("S2", "cancel_sent", "已向 S2 发送 pg_cancel")
                except Exception as exc:
                    self._log("S2", "cancel_failed", f"cancel 发送失败：{exc}")
                self.s2.box["event"].wait(SETTLE_TIMEOUT)
            s2_result = self._collect(self.s2, "迁移语句结局")

            # 2) 回滚迁移事务（排队中被取消时事务处于 aborted，持锁完成时仍是 open）
            if self.s2.rollback():
                self._log("S2", "migration_rollback", "ROLLBACK S2：加列随事务回滚")
            else:
                self._log("S2", "migration_rollback", "S2 事务已不在进行中，无需回滚")

            # 3) S3 应解除阻塞并返回；万一仍未解除，取消并如实记为出错
            if not self.s3.box["event"].wait(SETTLE_TIMEOUT):
                self._log("S3", "resume_timeout", "撤回后 S3 仍未解除阻塞，取消其查询")
                try:
                    self.s3.conn.cancel()
                except Exception:
                    pass
                self.s3.box["event"].wait(1.0)
            s3_result = self._collect(self.s3, "新查询解除阻塞后返回")

            # 4) 控制连接实况核对：表结构 + 数据行数
            structure = self._structure_check_locked()

            # 5) 旧读若还在，在原事务里再查一次
            s1_probe = None
            if self.s1 is not None and not self.s1.closed and self.s1.txn_open:
                s1_probe = self._probe_old_read_locked()
            else:
                self._log("S1", "probe_skipped", "旧读已被值班员结束，跳过原事务再查询")

            self.verification = {
                "timing": "queued" if queued else "lock_held",
                "structure": structure,
                "s3": s3_result,
                "s2": s2_result,
                "s1_probe": s1_probe,
            }
            self.state = CANCELED
            self._log("SYS", "verified",
                      "撤回核对完成：表结构 "
                      + ("保持原样" if structure["structure_ok"] else "发生变化！")
                      + f"，新查询返回 {len(s3_result['rows'] or []) if s3_result and s3_result['ok'] else '?'} 行")
        self._fire_terminal()

    def probe_old_read(self):
        with self.lock:
            if self.state not in ACTIVE_STATES:
                raise DrillError(f"当前状态（{self.state}）无法在旧读事务里查询")
            if self.s1 is None or self.s1.closed or not self.s1.txn_open:
                raise DrillError("旧读事务已结束，无法在原事务里继续查询")
            return self._probe_old_read_locked()

    def _probe_old_read_locked(self):
        box = _spawn(self.s1.conn, PROBE_SQL)
        if not box["event"].wait(SETTLE_TIMEOUT):
            try:
                self.s1.conn.cancel()
            except Exception:
                pass
            raise DrillError("旧读事务内查询超时")
        self.s1.box = box
        result = self._collect(self.s1, "旧读事务内继续查询")
        self._log("S1", "probe", "旧读仍在原事务中，快照与打开时一致")
        return result

    def release(self, reason="manual"):
        with self.lock:
            if self.state in (RELEASED, TIMED_OUT):
                return
            self._cleanup_locked()
            self.state = RELEASED
            self.reason = reason
            detail = ("值班员释放本轮连接，可重新开始演练" if reason == "manual"
                      else f"释放本轮连接：{reason}")
            self._log("SYS", "release", detail)
        self._fire_terminal()

    # ---- 核对与实况 ----

    def _structure_check_locked(self):
        cur = self.ctl.cursor()
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = 'orders' ORDER BY ordinal_position")
        columns = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT count(*) FROM orders")
        row_count = cur.fetchone()[0]
        cur.close()
        ok = columns == EXPECTED_COLUMNS
        self._log("SYS", "structure_check",
                  f"orders 列：{columns}（期望 {EXPECTED_COLUMNS}），数据 {row_count} 行",
                  columns=columns, row_count=row_count, structure_ok=ok)
        return {"columns": columns, "expected_columns": EXPECTED_COLUMNS,
                "row_count": row_count, "structure_ok": ok}

    def _live_chain_locked(self):
        """按数据库实况拼出等待链：谁持锁、谁在排队、阻塞者是谁。"""
        pids = []
        role_by_pid = {}
        for sess in (self.s1, self.s2, self.s3):
            if sess is not None and not sess.closed:
                pids.append(sess.pid)
                role_by_pid[sess.pid] = sess.name
        nodes = {name: {"session": name, "role": ROLE_TEXT[name], "pid": None,
                        "state": None, "wait_event": None, "lock_mode": None,
                        "granted": None, "blockers": [], "blocker_roles": [],
                        "holding": False, "queued": False}
                 for name in ("S1", "S2", "S3")}
        edges = []
        if self.ctl is not None and pids:
            try:
                cur = self.ctl.cursor()
                cur.execute(
                    """
                    SELECT a.pid, a.state,
                           coalesce(a.wait_event_type, '') ||
                               CASE WHEN a.wait_event IS NULL THEN ''
                                    ELSE '/' || a.wait_event END AS wait_event,
                           l.mode, l.granted, pg_blocking_pids(a.pid) AS blockers
                    FROM pg_stat_activity a
                    LEFT JOIN pg_locks l
                           ON l.pid = a.pid
                          AND l.relation = 'orders'::regclass
                    WHERE a.pid = ANY(%s)
                    """, (pids,))
                for pid, state, wait_event, mode, granted, blockers in cur.fetchall():
                    name = role_by_pid.get(pid)
                    if name is None:
                        continue
                    node = nodes[name]
                    node["pid"] = pid
                    node["state"] = state
                    node["wait_event"] = wait_event or None
                    node["lock_mode"] = mode
                    node["granted"] = granted
                    node["holding"] = bool(mode and granted)
                    node["queued"] = bool(mode and not granted)
                    node["blockers"] = list(blockers or [])
                    node["blocker_roles"] = [role_by_pid.get(p, str(p))
                                             for p in (blockers or [])]
                    for bp in blockers or []:
                        edges.append({"from": role_by_pid.get(bp, str(bp)),
                                      "to": name})
                cur.close()
            except Exception as exc:
                self._log("SYS", "chain_query_failed", f"等待链查询失败：{exc}")
        # 兜底：已关闭的会话标注一下
        for sess in (self.s1, self.s2, self.s3):
            if sess is not None and sess.closed:
                nodes[sess.name]["pid"] = sess.pid
                nodes[sess.name]["state"] = "closed"
        chain_text = self._chain_text_locked(nodes)
        return {"nodes": [nodes[n] for n in ("S1", "S2", "S3")],
                "edges": edges, "text": chain_text}

    @staticmethod
    def _chain_text_locked(nodes):
        holders = [n["session"] for n in nodes.values() if n["holding"]]
        waiters = [(n["session"], n["blocker_roles"]) for n in nodes.values()
                   if n["blocker_roles"]]
        parts = []
        if holders:
            parts.append("持锁：" + "、".join(holders))
        for sess, blockers in waiters:
            parts.append(f"{'、'.join(blockers)} ← {sess}（排队）")
        if not parts:
            return "当前无锁等待（本轮连接可能已释放）"
        return "；".join(parts)

    def _session_info_locked(self):
        out = {}
        for sess in (self.s1, self.s2, self.s3):
            if sess is None:
                continue
            box = sess.box
            out[sess.name] = {
                "role": ROLE_TEXT[sess.name],
                "pid": sess.pid,
                "closed": sess.closed,
                "txn_open": sess.txn_open,
                "in_flight": bool(box and not box["event"].is_set()),
                "last_sql": box["sql"] if box else None,
            }
        return out

    def snapshot(self):
        with self.lock:
            chain = self._live_chain_locked()
            return {
                "id": self.id,
                "state": self.state,
                "state_text": STATE_TEXT[self.state],
                "active": self.state in ACTIVE_STATES,
                "timeout_s": self.timeout_s,
                "elapsed": round(time.monotonic() - self.t0, 3),
                "reason": self.reason,
                "error": self.error,
                "sessions": self._session_info_locked(),
                "wait_chain": chain,
                "events": list(self.events),
                "verification": self.verification,
                "migration_sql": MIGRATION_SQL,
                "expected_columns": EXPECTED_COLUMNS,
            }

    # ---- 收尾 ----

    def _watch(self):
        while not self._terminal_event.wait(POLL_INTERVAL):
            if time.monotonic() >= self.deadline:
                with self.lock:
                    if self.state in TERMINAL_STATES:
                        return
                    self._log("SYS", "timeout",
                              f"超过 {self.timeout_s:g} 秒无值班员操作，"
                              "取消在飞语句并释放本轮连接")
                    # 先回滚三条业务会话释放表锁，再用控制连接核对结构，最后关控制连接
                    self._close_sessions_locked()
                    structure = None
                    try:
                        structure = self._structure_check_locked()
                    except Exception as exc:
                        self._log("SYS", "structure_check_failed",
                                  f"超时后结构核对失败：{exc}")
                    self._close_ctl_locked()
                    self.state = TIMED_OUT
                    self.reason = "watchdog_timeout"
                    self.verification = self.verification or {
                        "timing": "timeout", "structure": structure,
                        "s3": None, "s2": None, "s1_probe": None}
                self._fire_terminal()
                return

    def _close_sessions_locked(self):
        """取消在飞语句 → 回滚未提交事务 → 关闭三条业务会话（不动控制连接）。"""
        for sess in (self.s1, self.s2, self.s3):
            if sess is None or sess.closed:
                continue
            if sess.box is not None and not sess.box["event"].is_set():
                try:
                    sess.conn.cancel()
                except Exception:
                    pass
                sess.box["event"].wait(1.0)
            try:
                sess.rollback()
            except Exception:
                pass
            sess.close()

    def _close_ctl_locked(self):
        if self.ctl is not None:
            try:
                self.ctl.close()
            except Exception:
                pass
            self.ctl = None
        self._terminal_event.set()

    def _cleanup_locked(self):
        """取消在飞语句 → 回滚未提交事务 → 关闭全部连接（含控制连接）。"""
        self._close_sessions_locked()
        self._close_ctl_locked()

    def _fire_terminal(self):
        self._terminal_event.set()
        if self._fired or self.on_terminal is None:
            return
        self._fired = True
        try:
            self.on_terminal(self)
        except Exception:
            pass


class DrillManager:
    """全局只允许一轮演练在跑；同时供 main 层在演练结束时释放全局运行锁。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._drill = None

    def start(self, conninfo, timeout_s, on_terminal):
        with self._lock:
            if self._drill is not None and self._drill.state in ACTIVE_STATES:
                raise DrillError("已有一轮演练正在进行，请先释放或等它超时")
            # 上一轮若已终态但连接还在（如撤回后未手动释放），先强制清理，
            # 避免其持有的表锁把新一轮的 DROP TABLE 永久挡住
            if self._drill is not None:
                with self._drill.lock:
                    self._drill._cleanup_locked()
            drill = MigrationDrill(conninfo, timeout_s, on_terminal=on_terminal)
            drill.start()  # 失败时内部已清理并抛出
            self._drill = drill
            return drill.snapshot()

    def current(self):
        with self._lock:
            return self._drill

    def require_active(self):
        drill = self._drill
        if drill is None or drill.state not in ACTIVE_STATES:
            raise DrillError("当前没有进行中的演练")
        return drill

    def snapshot(self):
        drill = self._drill
        if drill is None:
            return None
        return drill.snapshot()

    def action(self, name):
        with self._lock:
            if name == "release":
                # 撤回（CANCELED）之后仍允许释放本轮连接；已释放/超时则无需操作
                if self._drill is None or self._drill.state in (RELEASED, TIMED_OUT):
                    raise DrillError("当前没有可释放的演练连接")
                drill = self._drill
            else:
                drill = self.require_active()
            if name == "end_old_read":
                drill.end_old_read()
            elif name == "cancel_migration":
                drill.cancel_migration()
            elif name == "probe_old_read":
                drill.probe_old_read()
            elif name == "release":
                drill.release()
            else:
                raise DrillError(f"未知操作：{name}")
            return drill.snapshot()
