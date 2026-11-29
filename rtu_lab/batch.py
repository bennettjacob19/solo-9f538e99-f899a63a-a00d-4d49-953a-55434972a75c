"""批次执行服务：按可行方案经串口实发 Modbus RTU 报文并逐帧记录。

原批与本地 Modbus TCP 网关共用同一根伪终端串口（:class:`SerialBus`）。
原批的一次收发结清后，如果还有批次帧要发、且有网关读在排队，就先由
批次线程实办一条网关读，再发下一帧。批次限额/用量只累计原批自己的帧
与字节，网关流量单独由总线日志统计。
"""
from __future__ import annotations

import time

from . import modbus
from .meter import SampleMeter
from .planner import plan_batch
from .serial_bus import SerialBus

_INTER_FRAME_DELAY = 0.02  # 帧间静默，给从站留出处理时间


class BatchService:
    def __init__(self, meter: SampleMeter, bus: SerialBus | None = None,
                 gateway=None):
        self.meter = meter
        self.port = meter.port
        self.bus = bus if bus is not None else SerialBus(self.port)
        self.gateway = gateway

    def run(self, payload: dict) -> dict:
        rows = payload.get("requests", [])
        try:
            include_clear = bool(payload.get("include_clear", True))
            clear_position = int(payload.get("clear_position", 0))
            max_frames = int(payload.get("max_frames", 0))
            max_bytes = int(payload.get("max_bytes", 0))
            timeout = max(0.1, float(payload.get("timeout", 0.6)))
            # 演示可调帧间延时：给网页留出在批次运行期间发起网关读的窗口
            inter_frame_delay = float(payload.get("inter_frame_delay",
                                                 _INTER_FRAME_DELAY))
            inter_frame_delay = min(1.0, max(0.0, inter_frame_delay))
        except (TypeError, ValueError) as exc:
            return {"status": "error", "reason": f"参数格式错误：{exc}",
                    "plan": None, "frames": [], "readings": [], "summary": None}

        # 先规划，无解则整批不发（不触碰串口、不重置表内读数）
        try:
            plan = plan_batch(rows, clear_position, include_clear,
                              max_frames, max_bytes)
        except (TypeError, ValueError) as exc:
            return {"status": "error", "reason": f"参数格式错误：{exc}",
                    "plan": None, "frames": [], "readings": [], "summary": None}
        if not plan["feasible"]:
            return {"status": "infeasible", "plan": plan,
                    "frames": [], "readings": [], "summary": None}

        # 可行：先清空串口发送顺序日志（网页观察用），再让网关暂停自动
        # 消费（在途网关读收尾），最后重填读数。
        self.bus.clear_log()
        if self.gateway is not None:
            self.gateway.set_batch_active(True)
        self.meter.set_no_reply(bool(payload.get("no_reply", False)))
        self.meter.reset_readings()

        records: list[dict] = []
        readings: list[dict] = []
        tx_total = rx_total = 0
        seq = 0
        clear_unconfirmed = False
        stopped_early = False
        gateway_served = 0

        try:
            steps = plan["frames"]
            for index, step in enumerate(steps):
                seq += 1
                if clear_unconfirmed:
                    # 清零未确认：后续读取停发
                    stopped_early = True
                    records.append({
                        "seq": seq, "kind": step["kind"],
                        "start": step.get("start"), "qty": step.get("qty"),
                        "covers": step.get("covers", []),
                        "status": "skipped",
                        "detail": "清零命令未确认，后续读取停止下发",
                        "tx_hex": "", "rx_hex": "",
                        "tx_bytes": 0, "rx_bytes": 0, "values": None,
                        "serial_order": None, "source": "batch",
                    })
                else:
                    if step["kind"] == "clear":
                        rec, unconfirmed = self._do_clear(seq, step, timeout)
                        clear_unconfirmed = unconfirmed
                    else:
                        rec = self._do_read(seq, step, timeout)
                        for req_index in step["covers"]:
                            row = rows[req_index]
                            offset = int(row["start"]) - step["start"]
                            values = rec["values"] or []
                            readings.append({
                                "request_index": req_index + 1,
                                "start": int(row["start"]),
                                "qty": int(row["qty"]),
                                "frame_seq": seq,
                                "values": list(values[offset:offset + int(row["qty"])]),
                                "status": rec["status"],
                            })
                    records.append(rec)
                    tx_total += rec["tx_bytes"]
                    rx_total += rec["rx_bytes"]
                    if index < len(steps) - 1:
                        time.sleep(inter_frame_delay)

                # 本次收发（或停发判定）已结清。若后面还有批次帧要处理，
                # 且有网关读在等，先实办一条网关读，再进入下一帧。
                if (self.gateway is not None and index < len(steps) - 1
                        and self.gateway.pending_count() > 0):
                    if self.gateway.serve_one() is not None:
                        gateway_served += 1
        finally:
            if self.gateway is not None:
                self.gateway.set_batch_active(False)

        meter_snapshot = self.meter.snapshot()
        summary = {
            "request_frame_count": plan["request_frame_count"],
            "frames_sent": sum(1 for r in records if r["tx_bytes"] > 0),
            "frames_skipped": sum(1 for r in records if r["status"] == "skipped"),
            "tx_bytes": tx_total,
            "rx_bytes": rx_total,
            "total_bytes": tx_total + rx_total,
            "max_frames": max_frames,
            "max_bytes": max_bytes,
            "clear_unconfirmed": clear_unconfirmed,
            "stopped_early": stopped_early,
            "gateway_served_between_frames": gateway_served,
            "meter_cleared": meter_snapshot["cleared"],
            "within_limits": (
                tx_total + rx_total <= max_bytes
                and sum(1 for r in records if r["tx_bytes"] > 0) <= max_frames
            ),
            # 原批限额与用量只来自本批记录，不含网关流量
            "counts_gateway_traffic": False,
        }
        status = "clear_unconfirmed" if clear_unconfirmed else "completed"
        return {
            "status": status,
            "plan": plan,
            "frames": records,
            "readings": readings,
            "summary": summary,
            "meter": meter_snapshot,
        }

    # ------------------------------------------------------------------
    def _do_read(self, seq: int, step: dict, timeout: float) -> dict:
        frame = modbus.build_read_request(
            self.meter.slave_id, step["start"], step["qty"])
        raw, entry = self.bus.transact(
            frame, timeout=timeout, source="batch",
            expected_len=modbus.read_response_length(frame),
            meta={"seq": seq, "kind": "read", "start": step["start"],
                  "qty": step["qty"]})
        return self._record_response(seq, "read", step, frame, raw, entry)

    def _do_clear(self, seq: int, step: dict, timeout: float) -> tuple[dict, bool]:
        frame = modbus.build_write_request(
            self.meter.slave_id, step["address"], step["value"])
        raw, entry = self.bus.transact(
            frame, timeout=timeout, source="batch", expected_len=8,
            meta={"seq": seq, "kind": "clear"})
        rec = self._record_response(seq, "clear", step, frame, raw, entry)
        return rec, rec["status"] == "timeout"

    def _record_response(self, seq: int, kind: str, step: dict,
                         frame: bytes, raw: bytes, entry: dict) -> dict:
        base = {
            "seq": seq, "kind": kind,
            "start": step.get("start"), "qty": step.get("qty"),
            "covers": step.get("covers", []),
            "tx_hex": frame.hex(" ").upper(),
            "tx_bytes": len(frame),
            "serial_order": entry["order"],
            "source": "batch",
            "elapsed_ms": entry["elapsed_ms"],
        }
        if not raw:
            return {**base, "rx_hex": "", "rx_bytes": 0,
                    "status": "timeout",
                    "detail": "等待应答超时（从站无回执）", "values": None}

        parsed = modbus.parse_response(raw)
        if parsed is None:
            return {**base, "rx_hex": raw.hex(" ").upper(), "rx_bytes": len(raw),
                    "status": "bad_frame",
                    "detail": "应答 CRC 错误或报文结构非法", "values": None}

        if isinstance(parsed, modbus.ExceptionResponse):
            return {**base, "rx_hex": raw.hex(" ").upper(), "rx_bytes": len(raw),
                    "status": "exception",
                    "detail": f"从站异常应答，异常码 0x{parsed.code:02X}",
                    "values": None}

        if kind == "read":
            if not isinstance(parsed, modbus.ReadResponse) or \
                    len(parsed.values) != step["qty"]:
                return {**base, "rx_hex": raw.hex(" ").upper(),
                        "rx_bytes": len(raw), "status": "bad_frame",
                        "detail": "应答与请求不匹配", "values": None}
            return {**base, "rx_hex": raw.hex(" ").upper(),
                    "rx_bytes": len(raw), "status": "ok",
                    "detail": f"实收 {len(parsed.values)} 个寄存器",
                    "values": list(parsed.values)}

        # FC06 回执
        if not isinstance(parsed, modbus.WriteResponse):
            return {**base, "rx_hex": raw.hex(" ").upper(),
                    "rx_bytes": len(raw), "status": "bad_frame",
                    "detail": "FC06 应答类型不匹配", "values": None}
        return {**base, "rx_hex": raw.hex(" ").upper(),
                "rx_bytes": len(raw), "status": "ok",
                "detail": "清零命令已确认，读数区已置零", "values": None}
