"""串口总线仲裁：原批与 TCP 网关共用同一伪终端串口。

规则（对应需求）：

- 同一时刻只允许一帧在串口上收发；
- 写出一帧后必须等到完整应答或超时，才允许下一帧发出；
- 每次收发都记入全局有序日志，网页据此展示原批 / 网关报文在串口上的
  实际发送顺序；
- 日志与字节统计只描述串口本身，批次限额仍由批次自己的记录单独计算。
"""
from __future__ import annotations

import threading
import time
from collections import deque

from . import modbus

_LOG_LIMIT = 2000


class SerialBus:
    def __init__(self, port):
        self.port = port
        self._lock = threading.Lock()
        self._log_lock = threading.Lock()
        self._log: deque[dict] = deque(maxlen=_LOG_LIMIT)
        self._order = 0
        self._tx_bytes = 0
        self._rx_bytes = 0
        self._frames = 0
        self._timeouts = 0

    # ------------------------------------------------------------------
    def transact(self, request: bytes, *, timeout: float, source: str,
                 expected_len: int | None = None,
                 meta: dict | None = None) -> tuple[bytes, dict]:
        """在串口上严格完成一次「发送 → 等应答或超时」。

        返回 (原始应答字节, 日志条目)。返回时总线锁才释放，因此下一帧
        一定发生在本帧应答结束或超时之后。
        """
        if timeout <= 0:
            timeout = 0.6
        with self._lock:
            # 上一帧若超时，总线上可能残留迟到的应答，先丢弃再发新帧。
            try:
                self.port.reset_input_buffer()
            except Exception:
                pass

            started = time.monotonic()
            self.port.timeout = timeout
            self.port.write(request)
            raw, framing = self._read_response(timeout)
            elapsed_ms = round((time.monotonic() - started) * 1000.0, 1)

            status = self._classify(raw, framing)
            entry = {
                "order": self._next_order(),
                "source": source,
                "source_label": "原批" if source == "batch" else "网关",
                "tx_hex": request.hex(" ").upper(),
                "rx_hex": raw.hex(" ").upper(),
                "tx_bytes": len(request),
                "rx_bytes": len(raw),
                "elapsed_ms": elapsed_ms,
                "status": status,
                "expected_len": expected_len,
                "meta": dict(meta or {}),
            }
            with self._log_lock:
                self._frames += 1
                self._tx_bytes += len(request)
                self._rx_bytes += len(raw)
                if status == "timeout":
                    self._timeouts += 1
                self._log.append(entry)
            return raw, entry

    # ------------------------------------------------------------------
    def _read_response(self, timeout: float) -> tuple[bytes, bool]:
        """读到完整应答帧或超时。返回 (字节, 是否已构成完整帧)。

        先读头部识别帧长，再按剩余长度阻塞读取；整个过程不超过 timeout，
        因此调用方（串口总线）不会提前放出下一帧。
        """
        deadline = time.monotonic() + timeout
        buf = bytearray()

        # 头部 1..3 字节：足够推断 FC03 / FC06 / 异常应答的整帧长度。
        while len(buf) < 3:
            expected = _frame_length(bytes(buf))
            if expected is not None:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return bytes(buf), False
            self.port.timeout = remaining
            try:
                chunk = self.port.read(1)
            except Exception:
                return bytes(buf), False
            if not chunk:
                return bytes(buf), False
            buf.extend(chunk)

        expected = _frame_length(bytes(buf))
        if expected is None:
            return bytes(buf), False
        if len(buf) < expected:
            remaining = max(0.0, deadline - time.monotonic())
            self.port.timeout = remaining
            try:
                rest = self.port.read(expected - len(buf))
            except Exception:
                rest = b""
            buf.extend(rest)
        return bytes(buf), len(buf) >= expected

    @staticmethod
    def _classify(raw: bytes, complete: bool) -> str:
        if not raw:
            return "timeout"
        if not complete:
            return "partial"
        if not modbus.check_crc(raw):
            return "bad_crc"
        return "ok"

    def _next_order(self) -> int:
        with self._log_lock:
            self._order += 1
            return self._order

    # ------------------------------------------------------------------
    def clear_log(self) -> None:
        """清空发送顺序日志与累计量（不影响批次自己的限额记录）。"""
        with self._log_lock:
            self._log.clear()
            self._order = 0
            self._frames = 0
            self._tx_bytes = 0
            self._rx_bytes = 0
            self._timeouts = 0

    def snapshot(self) -> dict:
        """按发送顺序返回最近的串口收发日志与累计量。"""
        with self._log_lock:
            return {
                "frames": self._frames,
                "tx_bytes": self._tx_bytes,
                "rx_bytes": self._rx_bytes,
                "timeouts": self._timeouts,
                "log": [dict(entry) for entry in self._log],
            }


def _frame_length(buf: bytes) -> int | None:
    """根据 Modbus 应答头推断整帧长度；信息不足或非法时返回 None。"""
    if len(buf) < 2:
        return None
    func = buf[1]
    if func & 0x80:
        return 5  # 异常应答：站号 + 功能码 + 异常码 + CRC
    if func == 0x03:
        if len(buf) < 3:
            return None
        byte_count = buf[2]
        if byte_count > 250 or byte_count % 2:
            return None
        return 3 + byte_count + 2
    if func == 0x06:
        return 8
    return None
