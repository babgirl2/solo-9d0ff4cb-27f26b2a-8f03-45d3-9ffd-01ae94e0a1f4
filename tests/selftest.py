"""端到端自测：写偏斜（撤班样例）、锁等待、超时回滚与重跑、blocked 未阻塞分支，
以及迁移撤回演练（排队撤回 / 持锁撤回 / 超时释放 / 全局互斥）。

用法：
  docker compose up -d --build 之后：
      docker compose exec web python tests/selftest.py
  或对着任意可达的 PostgreSQL：
      PGHOST=... PGPORT=... PGDATABASE=... PGUSER=... PGPASSWORD=... python tests/selftest.py
"""
import os
import sys
import time

import psycopg2

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app"))

from drill import (  # noqa: E402
    CANCELED, LOCK_HELD, QUEUED, RELEASED, TIMED_OUT,
    DrillError, DrillManager, MigrationDrill,
)
from engine import run_experiment  # noqa: E402
from presets import PRESETS  # noqa: E402
from script_parser import ScriptError, parse_script  # noqa: E402

FAILURES = []


def conninfo():
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "dbname": os.environ.get("PGDATABASE", "postgres"),
        "user": os.environ.get("PGUSER", "postgres"),
        "password": os.environ.get("PGPASSWORD", ""),
        "connect_timeout": 10,
    }


def preset(pid):
    return next(p for p in PRESETS if p["id"] == pid)


def run_preset(pid, timeout=6.0):
    p = preset(pid)
    steps = parse_script(p["script"])
    return run_experiment(conninfo(), p["init_sql"], steps, p["check_sql"], timeout)


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"  [{status}] {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


def check_value(rows, col_name, columns):
    idx = columns.index(col_name)
    return rows[0][idx]


def test_parser():
    print("== 脚本解析器 ==")
    steps = parse_script(preset("lock-wait")["script"])
    check("解析行锁等待样例得到 4 步", len(steps) == 4, f"got {len(steps)}")
    check("第 2 步是 B/blocked", steps[1].session == "B" and steps[1].mode == "blocked")
    check("其余步骤是 complete 模式", all(s.mode == "complete" for s in steps if s.index != 1))
    try:
        parse_script("SELECT 1;")
        check("头部之外的 SQL 报错", False)
    except ScriptError:
        check("头部之外的 SQL 报错", True)
    try:
        parse_script("@A complete\n")
        check("空步骤报错", False)
    except ScriptError:
        check("空步骤报错", True)
    try:
        parse_script("@A turbo\nSELECT 1;")
        check("未知模式报错", False)
    except ScriptError:
        check("未知模式报错", True)


def test_write_skew():
    print("== 两人同时撤班（写偏斜） ==")
    rc, ser = run_preset("shift-withdraw")
    check("RC 轮正常完成", not rc["timed_out"] and not rc["error"], rc.get("error"))
    check("RC 两事务都提交",
          rc["outcomes"]["A"]["outcome"] == "committed"
          and rc["outcomes"]["B"]["outcome"] == "committed",
          str(rc["outcomes"]))
    rc_count = check_value(rc["check"]["rows"], "on_duty_count", rc["check"]["columns"])
    check("RC 撤班后无人值守（on_duty_count = 0）", rc_count == 0, f"got {rc_count}")

    check("SER 轮正常完成", not ser["timed_out"] and not ser["error"], ser.get("error"))
    outcomes = sorted(o["outcome"] for o in ser["outcomes"].values())
    check("SER 恰一个提交、一个中止", outcomes == ["aborted", "committed"], str(ser["outcomes"]))
    has_40001 = any(e["kind"] == "step_error" and e.get("pgcode") == "40001"
                    for e in ser["events"])
    check("SER 时间线出现 40001 序列化失败", has_40001)
    ser_count = check_value(ser["check"]["rows"], "on_duty_count", ser["check"]["columns"])
    check("SER 仍有一人在岗（on_duty_count = 1）", ser_count == 1, f"got {ser_count}")


def test_lock_wait():
    print("== 行锁等待（blocked 模式） ==")
    rc, ser = run_preset("lock-wait")
    check("RC 轮正常完成", not rc["timed_out"] and not rc["error"], rc.get("error"))
    blocked_ev = [e for e in rc["events"] if e["kind"] == "blocked" and e["session"] == "B"]
    check("B 被数据库确认阻塞", len(blocked_ev) == 1)
    check("阻塞者正是会话 A", bool(blocked_ev and blocked_ev[0]["by_other"]))
    resumed = [e for e in rc["events"]
               if e["kind"] == "step_ok" and e["session"] == "B" and e.get("after_blocked")]
    check("A 提交后 B 的 UPDATE 解除阻塞并完成", bool(resumed))
    check("RC 两事务都提交",
          rc["outcomes"]["A"]["outcome"] == "committed"
          and rc["outcomes"]["B"]["outcome"] == "committed",
          str(rc["outcomes"]))
    rc_bal = check_value(rc["check"]["rows"], "balance", rc["check"]["columns"])
    check("RC 余额 = 700（B 在 A 的结果上继续）", rc_bal == 700, f"got {rc_bal}")

    check("SER 轮正常完成", not ser["timed_out"] and not ser["error"], ser.get("error"))
    check("SER 下 A 提交、B 中止",
          ser["outcomes"]["A"]["outcome"] == "committed"
          and ser["outcomes"]["B"]["outcome"] == "aborted",
          str(ser["outcomes"]))
    ser_bal = check_value(ser["check"]["rows"], "balance", ser["check"]["columns"])
    check("SER 余额 = 900（只有 A 生效）", ser_bal == 900, f"got {ser_bal}")


def test_timeout_and_rerun():
    print("== 超时回滚与重跑 ==")
    rc, ser = run_preset("timeout-demo", timeout=3.0)
    for rnd, name in ((rc, "RC"), (ser, "SER")):
        check(f"{name} 轮判定为超时", rnd["timed_out"], str(rnd.get("error")))
        check(f"{name} 两事务都被回滚",
              rnd["outcomes"]["A"]["outcome"] == "rolled_back"
              and rnd["outcomes"]["B"]["outcome"] == "rolled_back",
              str(rnd["outcomes"]))
        bal = check_value(rnd["check"]["rows"], "balance", rnd["check"]["columns"])
        check(f"{name} 余额保持 1000（未提交的全部回滚）", bal == 1000, f"got {bal}")
    cancelled = any(e["kind"] == "step_error" and e.get("pgcode") == "57014"
                    for e in rc["events"])
    check("RC 时间线出现语句被取消（57014）", cancelled)

    # 超时之后立刻重跑另一组实验：仍应从初始数据开始并正常完成
    rc2, _ = run_preset("lock-wait")
    bal2 = check_value(rc2["check"]["rows"], "balance", rc2["check"]["columns"])
    check("超时后重跑仍从初始数据开始（锁等待样例 RC 余额 = 700）",
          not rc2["timed_out"] and bal2 == 700, f"got {bal2}")


def test_no_block_branch():
    print("== blocked 模式但语句未阻塞 ==")
    init = preset("lock-wait")["init_sql"]
    script = """@B blocked
UPDATE accounts SET balance = 0 WHERE id = 999;

@B complete
COMMIT;"""
    steps = parse_script(script)
    rc, _ = run_experiment(conninfo(), init, steps,
                           "SELECT balance FROM accounts WHERE id = 1;", 5.0)
    check("语句直接完成、本轮未超时", not rc["timed_out"] and not rc["error"])
    check("时间线记录“未阻塞”事件",
          any(e["kind"] == "no_block" for e in rc["events"]))
    bal = check_value(rc["check"]["rows"], "balance", rc["check"]["columns"])
    check("未命中任何行，余额不变（1000）", bal == 1000, f"got {bal}")


def _columns_of_orders():
    """用独立连接核对 orders 的实际列（不经过演练引擎自己的连接）。"""
    conn = psycopg2.connect(**conninfo())
    conn.autocommit = True
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = 'orders' ORDER BY ordinal_position")
        cols = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT count(*) FROM orders")
        n = cur.fetchone()[0]
        cur.close()
        return cols, n
    finally:
        conn.close()


def _start_drill(timeout=15.0):
    drill = MigrationDrill(conninfo(), timeout)
    drill.start()
    return drill


def test_drill_queued_cancel():
    print("== 迁移撤回演练 · 时机①：迁移排队时撤回 ==")
    drill = _start_drill()
    snap = drill.snapshot()
    check("演练进入排队状态", snap["state"] == QUEUED, snap["state"])

    chain = snap["wait_chain"]
    nodes = {n["session"]: n for n in chain["nodes"]}
    check("S1 持有已授予的 AccessShareLock",
          nodes["S1"]["lock_mode"] == "AccessShareLock" and nodes["S1"]["granted"] is True)
    check("S2 的 AccessExclusiveLock 未授予、在排队",
          nodes["S2"]["lock_mode"] == "AccessExclusiveLock" and nodes["S2"]["granted"] is False)
    check("S2 实况被 S1 阻塞", nodes["S2"]["blocker_roles"] == ["S1"],
          str(nodes["S2"]["blocker_roles"]))
    check("S3 实况被 S2 阻塞（等待链 S1←S2←S3）",
          nodes["S3"]["blocker_roles"] == ["S2"], str(nodes["S3"]["blocker_roles"]))
    check("等待链文字标明持锁与排队", "持锁：S1" in chain["text"] and "S3（排队）" in chain["text"],
          chain["text"])

    # 撤回前先在旧读原事务里查询一次，确认旧读一直可用
    probe = drill.probe_old_read()
    check("撤回前旧读可在原事务继续查询", probe["ok"] and probe["rows"][0][0] == 3,
          str(probe.get("rows")))

    drill.cancel_migration()
    snap = drill.snapshot()
    check("撤回后状态为 migration_canceled", snap["state"] == CANCELED, snap["state"])
    v = snap["verification"]
    check("撤回时机标记为 queued", v["timing"] == "queued")
    check("表结构保持原样（无 note 列）", v["structure"]["structure_ok"],
          str(v["structure"]["columns"]))
    check("S3 新查询成功返回 3 行",
          v["s3"]["ok"] and len(v["s3"]["rows"]) == 3, str(v["s3"].get("error")))
    check("S3 结果里没有 note 列",
          v["s3"]["ok"] and "note" not in v["s3"]["columns"], str(v["s3"]["columns"]))
    check("旧读未结束：撤回后仍在原事务查询成功",
          v["s1_probe"] and v["s1_probe"]["ok"], str(v["s1_probe"]))

    cols, n = _columns_of_orders()
    check("独立连接复核：orders 仍是 4 列 3 行",
          cols == ["id", "order_no", "total", "status"] and n == 3, f"{cols} / {n} 行")
    check("旧读事务此刻仍打开", drill.s1.txn_open)
    drill.release()
    check("释放后进入 released 终态", drill.snapshot()["state"] == RELEASED)


def test_drill_lock_held_cancel():
    print("== 迁移撤回演练 · 时机②：旧读结束、迁移持锁后撤回 ==")
    drill = _start_drill()
    drill.end_old_read()
    snap = drill.snapshot()
    check("结束旧读后进入 lock_held 状态", snap["state"] == LOCK_HELD, snap["state"])
    nodes = {n["session"]: n for n in snap["wait_chain"]["nodes"]}
    check("S2 已持有已授予的 AccessExclusiveLock",
          nodes["S2"]["lock_mode"] == "AccessExclusiveLock"
          and nodes["S2"]["granted"] is True, str(nodes["S2"]))
    check("S3 仍被 S2 阻塞", "S2" in nodes["S3"]["blocker_roles"],
          str(nodes["S3"]["blocker_roles"]))
    check("S1 连接已关闭", snap["sessions"]["S1"]["closed"])

    drill.cancel_migration()
    snap = drill.snapshot()
    v = snap["verification"]
    check("撤回时机标记为 lock_held", v["timing"] == "lock_held")
    check("持锁后撤回，表结构仍保持原样", v["structure"]["structure_ok"],
          str(v["structure"]["columns"]))
    check("S3 新查询成功返回 3 行且无 note 列",
          v["s3"]["ok"] and len(v["s3"]["rows"]) == 3
          and "note" not in v["s3"]["columns"], str(v["s3"]))
    check("旧读已结束，核对项里无 s1_probe", v["s1_probe"] is None)
    cols, n = _columns_of_orders()
    check("独立连接复核：orders 仍是 4 列 3 行",
          cols == ["id", "order_no", "total", "status"] and n == 3, f"{cols} / {n} 行")
    drill.release()


def test_drill_timeout_and_rerun():
    print("== 迁移撤回演练 · 超时释放与重跑 ==")
    drill = _start_drill(timeout=2.0)
    check("短超时演练进入排队状态", drill.snapshot()["state"] == QUEUED)
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline and drill.snapshot()["state"] not in (TIMED_OUT,):
        time.sleep(0.1)
    check("超时后进入 timed_out 终态", drill.snapshot()["state"] == TIMED_OUT,
          drill.snapshot()["state"])
    check("超时后三条会话连接全部关闭",
          all(s.closed for s in (drill.s1, drill.s2, drill.s3)))
    cols, n = _columns_of_orders()
    check("超时清理后 orders 仍是 4 列 3 行",
          cols == ["id", "order_no", "total", "status"] and n == 3, f"{cols} / {n} 行")

    # 终态上再操作应被拒绝
    try:
        drill.cancel_migration()
        check("终态上拒绝再次撤回", False)
    except DrillError:
        check("终态上拒绝再次撤回", True)

    # 重跑：新一轮从样例数据重新建立等待链
    drill2 = _start_drill(timeout=15.0)
    check("超时后可立即重跑并再次形成等待链",
          drill2.snapshot()["state"] == QUEUED)
    drill2.cancel_migration()
    check("重跑后的撤回核对通过",
          drill2.snapshot()["verification"]["structure"]["structure_ok"])
    drill2.release()


def test_drill_manager_mutex():
    print("== 迁移撤回演练 · 管理器互斥 ==")
    mgr = DrillManager()
    released = []
    snap = mgr.start(conninfo(), 15.0, on_terminal=lambda d: released.append(d.state))
    check("管理器启动演练成功", snap["state"] == QUEUED)
    try:
        mgr.start(conninfo(), 15.0, on_terminal=lambda d: None)
        check("演练进行中拒绝再开一轮", False)
    except DrillError:
        check("演练进行中拒绝再开一轮", True)
    mgr.action("cancel_migration")
    check("撤回后管理器快照为终态", mgr.snapshot()["state"] == CANCELED)
    check("终态回调被触发（用于释放全局运行锁）", released == [CANCELED], str(released))
    # 终态之后允许再开一轮
    snap2 = mgr.start(conninfo(), 15.0, on_terminal=lambda d: None)
    check("终态后允许重新开始", snap2["state"] == QUEUED)
    mgr.action("release")


def main():
    test_parser()
    test_write_skew()
    test_lock_wait()
    test_timeout_and_rerun()
    test_no_block_branch()
    test_drill_queued_cancel()
    test_drill_lock_held_cancel()
    test_drill_timeout_and_rerun()
    test_drill_manager_mutex()
    print()
    if FAILURES:
        print(f"共 {len(FAILURES)} 项失败：")
        for name in FAILURES:
            print("  -", name)
        return 1
    print("全部自测通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
