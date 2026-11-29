"""Flask 联调页：Modbus RTU 批次规划、实发与本地 TCP 网关入口。"""
from __future__ import annotations

import os
import threading
import time
from urllib.parse import urlsplit


from flask import Flask, jsonify, render_template, request

from .batch import BatchService
from .gateway import (DEFAULT_HOST, DEFAULT_PORT, ModbusTcpGateway,
                      new_tx_id, tcp_read)
from .meter import SampleMeter
from .serial_bus import SerialBus


class BackgroundBatch:
    """后台执行原批，让 TCP 网关与页面能在批次运行期间并发工作。"""

    def __init__(self, service: BatchService):
        self.service = service
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._running = False
        self._started_at: float | None = None
        self._finished_at: float | None = None
        self._payload: dict | None = None
        self._result: dict | None = None
        self._error: str | None = None
        self._gateway_demo: dict | None = None

    def start(self, payload: dict) -> bool:
        with self._lock:
            if self._running:
                return False
            self._running = True
            self._payload = payload
            self._result = None
            self._error = None
            self._gateway_demo = None
            self._started_at = time.time()
            self._finished_at = None
            self._thread = threading.Thread(
                target=self._run, name="batch-runner", daemon=True)
            self._thread.start()
            return True

    def _run(self) -> None:
        try:
            result = self.service.run(self._payload or {})
            with self._lock:
                self._result = result
        except Exception as exc:  # 传到页面，便于排查
            with self._lock:
                self._error = f"{type(exc).__name__}: {exc}"
        finally:
            with self._lock:
                self._running = False
                self._finished_at = time.time()

    def set_gateway_demo(self, demo: dict) -> None:
        with self._lock:
            self._gateway_demo = demo

    def status(self) -> dict:
        with self._lock:
            running = self._running
            return {
                "running": running,
                "elapsed_ms": round(((self._finished_at or time.time())
                                     - self._started_at) * 1000, 1)
                if self._started_at else None,
                "result": None if running else self._result,
                "error": None if running else self._error,
                "gateway_demo": self._gateway_demo,
            }

    def wait(self, timeout: float = 10.0) -> None:
        with self._lock:
            thread = self._thread
        if thread is not None:
            thread.join(timeout)


def create_app(meter: SampleMeter | None = None,
               gateway: ModbusTcpGateway | None = None,
               gateway_host: str | None = None,
               gateway_port: int | None = None,
               serial_timeout: float | None = None) -> Flask:
    app = Flask(__name__)
    meter = meter or SampleMeter()
    bus = SerialBus(meter.port)

    env_host = os.environ.get("RTU_GATEWAY_HOST")
    env_port = os.environ.get("RTU_GATEWAY_PORT")
    env_timeout = os.environ.get("RTU_GATEWAY_TIMEOUT")
    gateway_host = gateway_host or env_host or DEFAULT_HOST
    gateway_port = (gateway_port if gateway_port is not None
                    else int(env_port) if env_port else DEFAULT_PORT)
    serial_timeout = (serial_timeout if serial_timeout is not None
                      else float(env_timeout) if env_timeout
                      else 0.6)

    if gateway is None:
        gateway = ModbusTcpGateway(meter, bus, host=gateway_host,
                                   port=gateway_port,
                                   serial_timeout=serial_timeout)
        gateway.start()
    service = BatchService(meter, bus=bus, gateway=gateway)
    batch = BackgroundBatch(service)
    demo_lock = threading.Lock()

    app.extensions["rtu_lab"] = {
        "meter": meter, "bus": bus, "gateway": gateway,
        "service": service, "batch": batch,
    }

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/meter")
    def get_meter():
        return jsonify(meter.snapshot())

    @app.post("/api/meter/reset")
    def reset_meter():
        if batch.status()["running"]:
            return jsonify({"ok": False, "reason": "批次运行中，不能重置读数"}), 409
        meter.reset_readings()
        return jsonify({"ok": True, "meter": meter.snapshot()})

    @app.post("/api/meter/no_reply")
    def set_no_reply():
        data = request.get_json(silent=True) or {}
        meter.set_no_reply(bool(data.get("no_reply", False)))
        return jsonify({"ok": True, "meter": meter.snapshot()})

    @app.post("/api/batch/plan")
    def plan_only():
        from .planner import plan_batch
        data = request.get_json(silent=True) or {}
        try:
            result = plan_batch(
                data.get("requests", []),
                int(data.get("clear_position", 0)),
                bool(data.get("include_clear", True)),
                int(data.get("max_frames", 0)),
                int(data.get("max_bytes", 0)),
            )
        except (TypeError, ValueError) as exc:
            return jsonify({"feasible": False,
                            "reason": f"参数格式错误：{exc}", "frames": []}), 400
        return jsonify(result)

    @app.post("/api/batch/run")
    def run_batch():
        data = request.get_json(silent=True) or {}
        try:
            # 先在调用线程完成参数校验与规划，便于同步返回错误/无解
            from .planner import plan_batch
            plan = plan_batch(
                data.get("requests", []),
                int(data.get("clear_position", 0)),
                bool(data.get("include_clear", True)),
                int(data.get("max_frames", 0)),
                int(data.get("max_bytes", 0)),
            )
        except (TypeError, ValueError) as exc:
            return jsonify({"status": "error",
                            "reason": f"参数格式错误：{exc}"}), 400
        if not plan["feasible"]:
            return jsonify({"status": "infeasible", "plan": plan,
                            "frames": [], "readings": [], "summary": None})
        if not batch.start(data):
            return jsonify({"status": "busy",
                            "reason": "已有批次在运行"}), 409
        return jsonify({"status": "started", "plan": plan})

    @app.get("/api/batch/status")
    def batch_status():
        status = batch.status()
        # 批次结束后（或运行中）都附带当前的串口发送顺序，便于交错观察
        status["serial"] = gateway.bus.snapshot()
        return jsonify(status)

    @app.post("/api/batch/wait")
    def batch_wait():
        data = request.get_json(silent=True) or {}
        batch.wait(float(data.get("timeout", 30.0)))
        status = batch.status()
        status["serial"] = gateway.bus.snapshot()
        return jsonify(status)

    @app.post("/api/serial/clear")
    def serial_clear():
        gateway.bus.clear_log()
        return jsonify({"ok": True, "serial": gateway.bus.snapshot()})

    @app.post("/api/stop")
    def stop():
        # 当前批次为短时同步收发，无独立中止句柄
        if batch.status()["running"]:
            return jsonify({"ok": False, "reason": "批次执行中，当前不支持中止"}), 409
        return jsonify({"ok": False, "reason": "当前没有运行中的批次"})

    # ------------------------------------------------------------------
    # 本地 Modbus TCP 只读网关
    # ------------------------------------------------------------------
    @app.get("/api/gateway")
    def gateway_state():
        info = gateway.snapshot()
        info["client_host"], info["client_port"] = _client_gateway_address(info)
        return jsonify(info)

    @app.post("/api/gateway/read")
    def gateway_read():
        data = request.get_json(silent=True) or {}
        info = gateway.snapshot()
        if not info["running"]:
            return jsonify({"ok": False, "reason": info["error"] or "网关未启动"}), 503
        try:
            tx_id = int(data.get("tx_id", new_tx_id())) & 0xFFFF
            unit = int(data.get("unit", meter.slave_id))
            start = int(data.get("start", 0))
            qty = int(data.get("qty", 1))
        except (TypeError, ValueError) as exc:
            return jsonify({"ok": False, "reason": f"参数格式错误：{exc}"}), 400
        result = tcp_read(info["connect_host"], info["port"], tx_id, unit,
                          start, qty,
                          timeout=float(data.get("timeout", 6.0)),
                          label=str(data.get("label", "")))
        return jsonify(result)

    @app.post("/api/gateway/pair")
    def gateway_pair():
        """两个本地 TCP 连接，用相同事务号并发读不同地址。

        wait_for_batch=true 时先等待批次进入运行态再发起连接，用于在
        原批运行期间演示网关读插入帧间；hold=true 时两条请求先排队，
        由批次在帧间依次办理。两者的报文顺序都记录在串口总线上。
        """
        data = request.get_json(silent=True) or {}
        info = gateway.snapshot()
        if not info["running"]:
            return jsonify({"ok": False, "reason": info["error"] or "网关未启动"}), 503
        try:
            tx_id = int(data.get("tx_id", new_tx_id())) & 0xFFFF
            unit = int(data.get("unit", meter.slave_id))
            a = data.get("a") or {"start": 0, "qty": 2, "label": "连接A"}
            b = data.get("b") or {"start": 8, "qty": 2, "label": "连接B"}
            timeout = float(data.get("timeout", 6.0))
            hold = bool(data.get("hold", False))
            wait_for_batch = bool(data.get("wait_for_batch", False))
            batch_wait_s = float(data.get("batch_wait", 5.0))
        except (TypeError, ValueError) as exc:
            return jsonify({"ok": False, "reason": f"参数格式错误：{exc}"}), 400

        def one(spec, label):
            return tcp_read(info["connect_host"], info["port"], tx_id, unit,
                            int(spec.get("start", 0)), int(spec.get("qty", 1)),
                            timeout=timeout,
                            label=str(spec.get("label") or label))

        with demo_lock:
            # 等待原批进入运行态，确保两条 TCP 读发生在批次进行中
            waited = 0.0
            batch_seen_running = not wait_for_batch
            if wait_for_batch:
                deadline = time.monotonic() + batch_wait_s
                while time.monotonic() < deadline:
                    if batch.status()["running"]:
                        batch_seen_running = True
                        break
                    time.sleep(0.02)
                    waited += 0.02

            if hold:
                # 两条读先排进网关队列，由批次在帧间依次办理，
                # 这样页面能观察到网关报文插入原批帧之间的顺序。
                gateway.hold()
            try:
                results = [None, None]

                def run(index, spec, label):
                    results[index] = one(spec, label)

                threads = [
                    threading.Thread(target=run, args=(0, a, "连接A"), daemon=True),
                    threading.Thread(target=run, args=(1, b, "连接B"), daemon=True),
                ]
                for t in threads:
                    t.start()
                    time.sleep(0.05)
                if hold:
                    # 等两条请求都排进队列（或超时）后再放开后台消费。
                    deadline = time.monotonic() + 2.0
                    while gateway.pending_count() < 2 and time.monotonic() < deadline:
                        time.sleep(0.01)
                    gateway.release_hold()
                for t in threads:
                    t.join(timeout + 5.0)
            finally:
                if hold:
                    gateway.release_hold()

            serial = gateway.bus.snapshot()
            # 从网关服务端记录里补上每条 TCP 读所在的连接号与串口序号。
            # 每条服务端记录只匹配一次，避免同事务号同地址被重复认领。
            recent = list(reversed(gateway.snapshot()["recent"]))
            for result in results:
                if not result:
                    continue
                for pos, entry in enumerate(recent):
                    if (entry["tx_id"] == result["tx_id"]
                            and entry["start"] == result["start"]
                            and entry["qty"] == result["qty"]):
                        result["conn_id"] = entry["conn_id"]
                        result["serial_order"] = entry["serial_order"]
                        recent.pop(pos)
                        break
            demo = {
                "tx_id": tx_id,
                "unit": unit,
                "results": results,
                "hold": hold,
                "batch_seen_running": batch_seen_running,
                "batch_wait_ms": round(waited * 1000, 1),
                "finished_at": time.time(),
                "serial": serial,
            }
            batch.set_gateway_demo(demo)
        return jsonify({"ok": True, "tx_id": tx_id, "results": results,
                        "batch_seen_running": batch_seen_running,
                        "batch_wait_ms": demo["batch_wait_ms"],
                        "serial": serial})

    return app


def _client_gateway_address(info: dict) -> tuple[str, int]:
    """页面显示的客户端接入地址：按浏览器当前主机名替换 0.0.0.0。"""
    host = info.get("host") or ""
    port = info.get("port") or 0
    request_host = urlsplit(request.host_url).hostname
    if request_host and host in ("0.0.0.0", "::", ""):
        host = request_host
    return host, port
