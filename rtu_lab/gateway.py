"""本地 Modbus TCP 只读入口（网关）。

客户端用标准 Modbus TCP（MBAP 头 + PDU）连接本机 TCP 端口，网关把 FC03
请求转成 RTU 报文，经与网页批次**同一根伪终端串口**实发，收到从站应答后
再封装回 TCP 应答，MBAP 事务号原样返回给发起该请求的连接。

关键约束：

- 入口只读：只接受 FC03；其它功能码直接回异常应答，不占用串口；
- 每帧必须等应答或超时，串口由 :class:`~rtu_lab.serial_bus.SerialBus` 串行化；
- 批次运行期间网关请求先排队，由批次在两次收发之间显式「让一条」，
  从而保证原批与网关报文按需求交错；批次结束后由后台线程继续处理。
"""
from __future__ import annotations

import socket
import struct
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field

from . import modbus
from .serial_bus import SerialBus

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 15020

# Modbus 异常码（TCP 侧）
EXC_GATEWAY_TARGET_FAILED = 0x0B   # 网关目标设备无应答
EXC_GATEWAY_PATH = 0x0A            # 网关路径不可用

_RECENT_LIMIT = 200


@dataclass
class GatewayJob:
    tx_id: int
    unit: int
    start: int
    qty: int
    conn_id: int
    created_at: float = field(default_factory=time.time)
    done: threading.Event = field(default_factory=threading.Event)
    rt_raw: bytes = b""
    serial_order: int | None = None
    error: str | None = None
    values: tuple[int, ...] | None = None

    def wait(self, timeout: float) -> bool:
        return self.done.wait(timeout)


class ModbusTcpGateway:
    def __init__(self, meter, bus: SerialBus, host: str = DEFAULT_HOST,
                 port: int = DEFAULT_PORT, serial_timeout: float = 0.6):
        self.meter = meter
        self.bus = bus
        self.host = host
        self.port = port
        self.serial_timeout = serial_timeout
        self.slave_id = meter.slave_id

        self._cond = threading.Condition()
        self._pending: deque[GatewayJob] = deque()
        self._batch_active = False
        self._hold = False
        self._executing = 0
        self._stop = threading.Event()

        self._sock: socket.socket | None = None
        self._bound_host: str | None = None
        self._bound_port: int | None = None
        self._listen_error: str | None = None
        self._accept_thread: threading.Thread | None = None
        self._worker_thread: threading.Thread | None = None
        self._conn_seq = 0

        self._stats_lock = threading.Lock()
        self._requests = 0
        self._ok = 0
        self._errors = 0
        self._connections = 0
        self._client_errors = 0
        self._recent: deque[dict] = deque(maxlen=_RECENT_LIMIT)

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def start(self) -> bool:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((self.host, self.port))
            sock.listen(16)
            sock.settimeout(0.2)
        except OSError as exc:
            self._listen_error = f"{self.host}:{self.port} 监听失败：{exc}"
            try:
                sock.close()
            except OSError:
                pass
            return False

        self._sock = sock
        self._bound_host, self._bound_port = sock.getsockname()[:2]
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name="gateway-accept", daemon=True)
        self._worker_thread = threading.Thread(
            target=self._worker_loop, name="gateway-worker", daemon=True)
        self._accept_thread.start()
        self._worker_thread.start()
        return True

    def close(self) -> None:
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        for thread in (self._accept_thread, self._worker_thread):
            if thread is not None:
                thread.join(timeout=1)
        # 唤醒仍在等串口结果的 TCP 客户端
        with self._cond:
            while self._pending:
                self._pending.popleft().done.set()

    # ------------------------------------------------------------------
    # 批次协作接口
    # ------------------------------------------------------------------
    def set_batch_active(self, active: bool) -> None:
        """批次开始/结束时调用；开始时等待在途网关读收尾。"""
        with self._cond:
            self._batch_active = bool(active)
            if active:
                while self._executing > 0 and not self._stop.is_set():
                    self._cond.wait(0.05)
            self._cond.notify_all()

    def serve_one(self) -> GatewayJob | None:
        """由批次在两次收发之间调用：若有网关读在等，先办一条。

        返回被处理的作业（没有则 None）。执行发生在当前线程，且串口
        收发严格完成后才返回，之后批次才可发下一帧。
        """
        with self._cond:
            if not self._pending:
                return None
            job = self._pending.popleft()
        self._execute(job)
        return job

    def pending_count(self) -> int:
        with self._cond:
            return len(self._pending)

    def hold(self) -> None:
        """暂不处理排队请求（交错演示用来先把两条网关读排到队里）。"""
        with self._cond:
            self._hold = True
            self._cond.notify_all()

    def release_hold(self) -> None:
        with self._cond:
            self._hold = False
            self._cond.notify_all()

    # ------------------------------------------------------------------
    # 后台处理（无批次运行时）
    # ------------------------------------------------------------------
    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            with self._cond:
                while (not self._stop.is_set()
                       and (not self._pending or self._batch_active
                            or self._hold)):
                    self._cond.wait(0.1)
                if self._stop.is_set():
                    return
                job = self._pending.popleft()
                self._executing += 1
            try:
                self._execute(job)
            finally:
                with self._cond:
                    self._executing -= 1
                    self._cond.notify_all()

    def _execute(self, job: GatewayJob) -> None:
        try:
            request = modbus.build_read_request(self.slave_id, job.start, job.qty)
            raw, entry = self.bus.transact(
                request,
                timeout=self.serial_timeout,
                source="gateway",
                expected_len=3 + 2 * job.qty + 2,
                meta={"tx_id": job.tx_id, "unit": job.unit, "start": job.start,
                      "qty": job.qty, "conn": job.conn_id},
            )
            job.serial_order = entry["order"]
            job.rt_raw = raw
            if not raw:
                job.error = "serial_timeout"
            elif not modbus.check_crc(raw):
                job.error = "bad_response"
            else:
                parsed = modbus.parse_response(raw)
                if isinstance(parsed, modbus.ReadResponse) and \
                        len(parsed.values) == job.qty:
                    job.values = tuple(parsed.values)
                elif isinstance(parsed, modbus.ExceptionResponse):
                    job.error = f"meter_exception_0x{parsed.code:02X}"
                else:
                    job.error = "bad_response"
        except Exception as exc:  # 防御：socket/串口异常不能卡死客户端
            job.error = f"gateway_error:{exc}"
        finally:
            job.done.set()

    # ------------------------------------------------------------------
    # TCP 接入
    # ------------------------------------------------------------------
    def _accept_loop(self) -> None:
        sock = self._sock
        while not self._stop.is_set() and sock is not None:
            try:
                conn, addr = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self._cond:
                self._conn_seq += 1
                conn_id = self._conn_seq
            with self._stats_lock:
                self._connections += 1
            threading.Thread(target=self._client_loop, args=(conn, addr, conn_id),
                             name=f"gateway-client-{conn_id}", daemon=True).start()

    def _client_loop(self, conn: socket.socket, addr, conn_id: int) -> None:
        conn.settimeout(10.0)
        try:
            while not self._stop.is_set():
                header = _recv_exact(conn, 7)
                if header is None:
                    return
                tx_id, protocol, length, unit = struct.unpack(">HHHB", header)
                if protocol != 0 or not 2 <= length <= 254:
                    return  # 非 Modbus TCP 或长度非法，关闭连接
                pdu = _recv_exact(conn, length - 1)
                if pdu is None:
                    return
                resp_pdu = self._handle_pdu(tx_id, unit, pdu, conn_id)
                if resp_pdu is None:
                    return
                frame = struct.pack(">HHHB", tx_id, 0, len(resp_pdu) + 1, unit) + resp_pdu
                conn.sendall(frame)
        except (socket.timeout, ConnectionError, OSError):
            return
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _handle_pdu(self, tx_id: int, unit: int, pdu: bytes,
                    conn_id: int) -> bytes | None:
        if not pdu:
            return None
        func = pdu[0]
        with self._stats_lock:
            self._requests += 1

        if func != 0x03:
            # 只读入口：写功能码一律拒绝，不触碰串口
            return self._record_result(
                tx_id, unit, None, None, None, None,
                self._exception_pdu(func, modbus.EXC_ILLEGAL_FUNCTION),
                "readonly_rejected", conn_id)

        if len(pdu) != 5:
            return self._record_result(
                tx_id, unit, None, None, None, None,
                self._exception_pdu(func, modbus.EXC_ILLEGAL_VALUE),
                "bad_pdu_length", conn_id)

        start, qty = struct.unpack(">HH", pdu[1:5])
        if not 1 <= qty <= modbus.MAX_READ_QTY or \
                start + qty > modbus.REGISTER_COUNT:
            return self._record_result(
                tx_id, unit, start, qty, None, None,
                self._exception_pdu(func, modbus.EXC_ILLEGAL_ADDRESS),
                "illegal_address_or_qty", conn_id)

        if unit != self.slave_id:
            return self._record_result(
                tx_id, unit, start, qty, None, None,
                self._exception_pdu(func, EXC_GATEWAY_TARGET_FAILED),
                "unknown_unit", conn_id)

        job = GatewayJob(tx_id=tx_id, unit=unit, start=start, qty=qty,
                         conn_id=conn_id)
        with self._cond:
            self._pending.append(job)
            self._cond.notify_all()

        if not job.wait(self.serial_timeout + 5.0):
            job.error = "gateway_timeout"

        if job.error:
            return self._record_result(
                tx_id, unit, start, qty, job.values, job,
                self._exception_pdu(func, EXC_GATEWAY_TARGET_FAILED),
                job.error, conn_id)

        # RTU 应答 PDU（去掉站号与 CRC）即可回给 TCP 客户端
        resp_pdu = job.rt_raw[1:-2]
        return self._record_result(tx_id, unit, start, qty, job.values, job,
                                   resp_pdu, "ok", conn_id)

    @staticmethod
    def _exception_pdu(func: int, code: int) -> bytes:
        return bytes((func | 0x80, code))

    def _record_result(self, tx_id, unit, start, qty, values, job, pdu,
                       status, conn_id) -> bytes:
        ok = status == "ok"
        with self._stats_lock:
            if ok:
                self._ok += 1
            else:
                self._errors += 1
            self._recent.append({
                "tx_id": tx_id,
                "unit": unit,
                "start": start,
                "qty": qty,
                "values": list(values) if values is not None else None,
                "status": status,
                "serial_order": job.serial_order if job is not None else None,
                "conn_id": conn_id,
                "time": time.time(),
            })
        return pdu

    # ------------------------------------------------------------------
    def snapshot(self) -> dict:
        with self._stats_lock:
            recent = [dict(r) for r in self._recent]
            stats = {
                "requests": self._requests,
                "ok": self._ok,
                "errors": self._errors,
                "connections": self._connections,
                "client_errors": self._client_errors,
            }
        with self._cond:
            pending = len(self._pending)
            batch_active = self._batch_active
            held = self._hold
        return {
            "running": self._sock is not None and self._listen_error is None,
            "host": self._bound_host or self.host,
            "connect_host": "127.0.0.1" if (self._bound_host or self.host) in
                            ("0.0.0.0", "::", "") else (self._bound_host or self.host),
            "port": self._bound_port if self._bound_port is not None else self.port,
            "error": self._listen_error,
            "pending": pending,
            "batch_active": batch_active,
            "held": held,
            "stats": stats,
            "recent": recent,
        }


def _recv_exact(conn: socket.socket, n: int) -> bytes | None:
    buf = bytearray()
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


# ----------------------------------------------------------------------
# 本地 TCP 测试客户端（网页「双连接」按钮与自测共用）
# ----------------------------------------------------------------------
def tcp_read(host: str, port: int, tx_id: int, unit: int,
             start: int, qty: int, timeout: float = 6.0,
             label: str = "") -> dict:
    """发起一条本地 Modbus TCP 读，返回事务号、实收值和原始报文字节。"""
    result = {
        "label": label, "ok": False, "tx_id": tx_id, "unit": unit,
        "start": start, "qty": qty, "values": None,
        "exception_code": None, "error": None,
        "request_hex": "", "response_hex": "", "elapsed_ms": None,
    }
    pdu = struct.pack(">BHH", 0x03, start, qty)
    request = struct.pack(">HHHB", tx_id, 0, len(pdu) + 1, unit) + pdu
    result["request_hex"] = request.hex(" ").upper()
    started = time.monotonic()
    try:
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(request)
            header = _recv_exact(sock, 7)
            if header is None:
                result["error"] = "连接被关闭"
                return result
            rtx, proto, length, runit = struct.unpack(">HHHB", header)
            body = _recv_exact(sock, length - 1)
            if body is None:
                result["error"] = "应答不完整"
                return result
            response = header + body
            result["response_hex"] = response.hex(" ").upper()
            result["elapsed_ms"] = round((time.monotonic() - started) * 1000, 1)
            result["tx_id_echoed"] = rtx
            result["unit_echoed"] = runit
            if proto != 0:
                result["error"] = "协议号非 0"
                return result
            func = body[0]
            if func & 0x80:
                result["exception_code"] = body[1] if len(body) > 1 else None
                result["error"] = f"Modbus 异常 0x{result['exception_code']:02X}" \
                    if result["exception_code"] is not None else "异常应答"
                return result
            byte_count = body[1]
            result["values"] = list(struct.unpack(
                ">" + "H" * (byte_count // 2), body[2:2 + byte_count]))
            result["ok"] = True
    except socket.timeout:
        result["error"] = "TCP 等待超时"
    except OSError as exc:
        result["error"] = f"TCP 连接错误：{exc}"
    finally:
        if result["elapsed_ms"] is None:
            result["elapsed_ms"] = round((time.monotonic() - started) * 1000, 1)
    return result


def new_tx_id() -> int:
    return uuid.uuid4().int & 0xFFFF
