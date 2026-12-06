"""Flask Web 层：配额演练的 REST API 与页面。"""

from __future__ import annotations

import threading
import uuid
from flask import Flask, jsonify, render_template, request

from .simulator import ConfigError, Simulation, RUNNING, STUCK, DONE


def create_app() -> Flask:
    app = Flask(__name__)
    store: dict[str, Simulation] = {}
    lock = threading.Lock()

    INT_FIELDS = {
        "replicas": "副本数",
        "min_ready": "就绪下限",
        "quota": "Pod 配额",
        "startup": "启动耗时",
        "shutdown": "退出耗时",
    }

    def _parse_ints(payload: dict) -> dict:
        out = {}
        for key, label in INT_FIELDS.items():
            raw = payload.get(key)
            try:
                out[key] = int(raw)
            except (TypeError, ValueError):
                raise ConfigError(f"{label}必须是整数")
        max_ticks = payload.get("max_ticks")
        if max_ticks not in (None, ""):
            try:
                out["max_ticks"] = int(max_ticks)
            except (TypeError, ValueError):
                raise ConfigError("最大步数必须是整数")
        return out

    def _get_or_404(sim_id: str) -> Simulation:
        sim = store.get(sim_id)
        if sim is None:
            raise KeyError(sim_id)
        return sim

    @app.errorhandler(ConfigError)
    def _handle_config_error(exc: ConfigError):
        return jsonify({"error": str(exc)}), 400

    @app.errorhandler(KeyError)
    def _handle_missing(exc: KeyError):
        return jsonify({"error": "演练不存在或已过期，请重新创建"}), 404

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.post("/api/simulations")
    def create_simulation():
        payload = request.get_json(silent=True) or {}
        cfg = _parse_ints(payload)
        with lock:
            sim = Simulation(**cfg)
            sim.sim_id = uuid.uuid4().hex[:12]
            store[sim.sim_id] = sim
            return jsonify(sim.state()), 201

    @app.get("/api/simulations/<sim_id>")
    def get_simulation(sim_id: str):
        with lock:
            return jsonify(_get_or_404(sim_id).state())

    @app.get("/api/simulations/<sim_id>/diagnosis")
    def get_diagnosis(sim_id: str):
        """发布诊断：ETA / 卡点最低配额 / 步数上限投影（纯预测，不推进时钟）。"""
        with lock:
            sim = _get_or_404(sim_id)
            return jsonify(sim.diagnosis())

    @app.post("/api/simulations/<sim_id>/steps")
    def advance(sim_id: str):
        with lock:
            sim = _get_or_404(sim_id)
            sim.step()
            return jsonify(sim.state())

    @app.post("/api/simulations/<sim_id>/run")
    def auto_run(sim_id: str):
        with lock:
            sim = _get_or_404(sim_id)
            max_steps = None
            raw = (request.get_json(silent=True) or {}).get("max_steps")
            if raw not in (None, ""):
                try:
                    max_steps = int(raw)
                except (TypeError, ValueError):
                    raise ConfigError("max_steps 必须是整数")
            sim.run(max_steps)
            return jsonify(sim.state())

    @app.post("/api/simulations/<sim_id>/quota")
    def change_quota(sim_id: str):
        payload = request.get_json(silent=True) or {}
        try:
            new_quota = int(payload.get("quota"))
        except (TypeError, ValueError):
            raise ConfigError("Pod 配额必须是整数")
        with lock:
            sim = _get_or_404(sim_id)
            sim.set_quota(new_quota)
            return jsonify(sim.state())

    @app.delete("/api/simulations/<sim_id>")
    def delete_simulation(sim_id: str):
        with lock:
            _get_or_404(sim_id)
            store.pop(sim_id, None)
            return jsonify({"ok": True})

    @app.get("/api/health")
    def health():
        return jsonify({"status": "ok", "simulations": len(store)})

    return app
