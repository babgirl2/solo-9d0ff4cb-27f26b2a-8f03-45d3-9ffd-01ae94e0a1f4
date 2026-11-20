"""Flask 入口：页面 + 运行接口。

环境变量：PGHOST / PGPORT / PGDATABASE / PGUSER / PGPASSWORD / PORT
"""
import os
import threading

from flask import Flask, jsonify, render_template, request

from drill import DrillError, DrillManager
from engine import run_experiment
from presets import PRESETS
from script_parser import ScriptError, parse_script

app = Flask(__name__)

# 所有请求共用一个沙箱库：实验与迁移演练同一时刻只允许一个在跑，避免互相重置数据
RUN_LOCK = threading.Lock()
DRILL_MANAGER = DrillManager()

DEFAULT_TIMEOUT = 5.0
MAX_TIMEOUT = 60.0
DRILL_DEFAULT_TIMEOUT = 30.0
DRILL_MIN_TIMEOUT = 5.0
DRILL_MAX_TIMEOUT = 120.0


def conninfo():
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "dbname": os.environ.get("PGDATABASE", "sandbox"),
        "user": os.environ.get("PGUSER", "postgres"),
        "password": os.environ.get("PGPASSWORD", ""),
        "connect_timeout": 10,
    }


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/presets")
def get_presets():
    return jsonify(PRESETS)


@app.post("/api/run")
def run():
    body = request.get_json(force=True, silent=True) or {}
    init_sql = (body.get("init_sql") or "").strip()
    script = (body.get("script") or "").strip()
    check_sql = (body.get("check_sql") or "").strip()
    try:
        timeout_s = float(body.get("timeout_s") or DEFAULT_TIMEOUT)
    except (TypeError, ValueError):
        timeout_s = DEFAULT_TIMEOUT
    timeout_s = min(max(timeout_s, 1.0), MAX_TIMEOUT)

    if not init_sql:
        return jsonify({"error": "初始数据 SQL 不能为空"}), 400
    if not check_sql:
        return jsonify({"error": "核对查询不能为空"}), 400
    try:
        steps = parse_script(script)
    except ScriptError as exc:
        return jsonify({"error": f"脚本解析失败：{exc}"}), 400

    if not RUN_LOCK.acquire(blocking=False):
        return jsonify({"error": "沙箱库正忙（实验或迁移演练在跑），请稍候"}), 409
    try:
        rounds = run_experiment(conninfo(), init_sql, steps, check_sql, timeout_s)
    finally:
        RUN_LOCK.release()
    return jsonify({"rounds": rounds, "timeout_s": timeout_s})


# ---------------- 迁移撤回演练 ----------------

def _drill_timeout(body):
    try:
        timeout_s = float(body.get("timeout_s") or DRILL_DEFAULT_TIMEOUT)
    except (TypeError, ValueError):
        timeout_s = DRILL_DEFAULT_TIMEOUT
    return min(max(timeout_s, DRILL_MIN_TIMEOUT), DRILL_MAX_TIMEOUT)


@app.post("/api/drill/start")
def drill_start():
    body = request.get_json(force=True, silent=True) or {}
    timeout_s = _drill_timeout(body)
    if not RUN_LOCK.acquire(blocking=False):
        return jsonify({"error": "沙箱库正忙（实验或另一轮演练在跑），请稍候"}), 409

    def on_terminal(_drill):
        # 演练进入终态（撤回/释放/超时）后归还全局运行锁
        try:
            RUN_LOCK.release()
        except RuntimeError:
            pass

    try:
        snapshot = DRILL_MANAGER.start(conninfo(), timeout_s, on_terminal)
    except DrillError as exc:
        RUN_LOCK.release()
        return jsonify({"error": str(exc)}), 409
    except Exception as exc:
        RUN_LOCK.release()
        return jsonify({"error": f"演练启动失败：{exc}"}), 500
    return jsonify({"drill": snapshot})


@app.get("/api/drill/status")
def drill_status():
    return jsonify({"drill": DRILL_MANAGER.snapshot()})


@app.post("/api/drill/action")
def drill_action():
    body = request.get_json(force=True, silent=True) or {}
    name = body.get("action") or ""
    if name not in ("end_old_read", "cancel_migration", "probe_old_read", "release"):
        return jsonify({"error": "未知演练操作"}), 400
    try:
        snapshot = DRILL_MANAGER.action(name)
    except DrillError as exc:
        return jsonify({"error": str(exc)}), 409
    return jsonify({"drill": snapshot})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), threaded=True)
