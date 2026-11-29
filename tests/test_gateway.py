"""本地 Modbus TCP 只读网关 + 串口总线交错读取测试。"""
import socket
import struct
import threading
import time
import unittest

from rtu_lab import modbus
from rtu_lab.app import create_app
from rtu_lab.batch import BatchService
from rtu_lab.gateway import (EXC_GATEWAY_TARGET_FAILED, ModbusTcpGateway,
                             tcp_read)
from rtu_lab.meter import SampleMeter
from rtu_lab.serial_bus import SerialBus


def _tcp_frame(tx_id, unit, pdu):
    return struct.pack(">HHHB", tx_id, 0, len(pdu) + 1, unit) + pdu


def _recv_frame(sock):
    header = b""
    while len(header) < 7:
        chunk = sock.recv(7 - len(header))
        if not chunk:
            return None
        header += chunk
    tx_id, proto, length, unit = struct.unpack(">HHHB", header)
    body = b""
    while len(body) < length - 1:
        chunk = sock.recv(length - 1 - len(body))
        if not chunk:
            return None
        body += chunk
    return tx_id, proto, unit, header + body


class GatewayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.meter = SampleMeter()
        cls.bus = SerialBus(cls.meter.port)
        cls.gateway = ModbusTcpGateway(cls.meter, cls.bus, port=0,
                                       serial_timeout=0.4)
        assert cls.gateway.start(), cls.gateway.snapshot()["error"]
        cls.service = BatchService(cls.meter, bus=cls.bus, gateway=cls.gateway)
        info = cls.gateway.snapshot()
        cls.host, cls.port = info["host"], info["port"]

    @classmethod
    def tearDownClass(cls):
        cls.gateway.close()
        cls.meter.close()

    def setUp(self):
        self.meter.set_no_reply(False)
        self.meter.reset_readings()
        self.gateway.hold()
        self.gateway.release_hold()
        # 等后台线程把可能残留的作业清完
        deadline = time.monotonic() + 2
        while self.gateway.pending_count() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.gateway.bus.clear_log()

    # ------------------------------------------------------------------
    def test_01_gateway_read_echo_tx_id_and_real_values(self):
        res = tcp_read(self.host, self.port, 0x1234, 1, 4, 3)
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["tx_id_echoed"], 0x1234)
        self.assertEqual(res["values"], [500, 600, 700])
        # 应答确实是 MBAP + RTU 应答 PDU（站号/功能码/字节数/数据/CRC 去掉站号与CRC）
        raw = bytes.fromhex(res["response_hex"].replace(" ", ""))
        self.assertEqual(struct.unpack(">HHHB", raw[:7])[0], 0x1234)

    def test_02_same_tx_id_two_connections_different_addresses(self):
        results = [None, None]

        def run(i, start):
            results[i] = tcp_read(self.host, self.port, 0x2222, 1, start, 2)

        threads = [threading.Thread(target=run, args=(0, 8)),
                   threading.Thread(target=run, args=(1, 16))]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertTrue(all(r and r["ok"] for r in results), results)
        self.assertEqual(results[0]["tx_id_echoed"], 0x2222)
        self.assertEqual(results[1]["tx_id_echoed"], 0x2222)
        self.assertEqual(results[0]["values"], [900, 1000])
        self.assertEqual(results[1]["values"], [1700, 1800])
        # 两次 TCP 连接各占一条串口收发，顺序日志完整
        log = self.bus.snapshot()["log"]
        self.assertEqual(len(log), 2)
        self.assertEqual([e["source"] for e in log], ["gateway", "gateway"])
        self.assertEqual({e["meta"]["tx_id"] for e in log}, {0x2222})

    def test_03_write_function_rejected_without_serial(self):
        with socket.create_connection((self.host, self.port), timeout=3) as sock:
            sock.settimeout(3)
            sock.sendall(_tcp_frame(0x3333, 1, struct.pack(">BHH", 0x06, 64, 0)))
            frame = _recv_frame(sock)
        self.assertIsNotNone(frame)
        tx_id, _, _, raw = frame
        self.assertEqual(tx_id, 0x3333)
        self.assertEqual(raw[7], 0x86)          # 异常功能码
        self.assertEqual(raw[8], modbus.EXC_ILLEGAL_FUNCTION)
        self.assertEqual(self.bus.snapshot()["frames"], 0)  # 未占用串口
        self.assertFalse(self.meter.snapshot()["cleared"])

    def test_04_serial_one_transaction_at_a_time(self):
        # 4 个并发连接，串口日志必须严格成对且顺序完整
        errors = []

        def run(start):
            r = tcp_read(self.host, self.port, 0x4444, 1, start, 1)
            if not r["ok"]:
                errors.append(r)

        threads = [threading.Thread(target=run, args=(s,))
                   for s in (0, 8, 16, 24)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(errors, [])
        log = self.bus.snapshot()["log"]
        self.assertEqual(len(log), 4)
        self.assertEqual([e["order"] for e in log], [1, 2, 3, 4])
        self.assertTrue(all(e["status"] == "ok" for e in log))
        # 串口累计收发 = 4 × (8 发 + 7 收)
        snap = self.bus.snapshot()
        self.assertEqual((snap["tx_bytes"], snap["rx_bytes"]), (32, 28))

    def test_05_unit_and_range_validation(self):
        unknown_unit = tcp_read(self.host, self.port, 1, 2, 0, 1)
        self.assertFalse(unknown_unit["ok"])
        self.assertEqual(unknown_unit["exception_code"],
                         EXC_GATEWAY_TARGET_FAILED)
        bad = tcp_read(self.host, self.port, 2, 1, 60, 8)
        self.assertFalse(bad["ok"])
        self.assertEqual(bad["exception_code"], modbus.EXC_ILLEGAL_ADDRESS)
        self.assertEqual(self.bus.snapshot()["frames"], 0)


class InterleaveTests(unittest.TestCase):
    """原批与网关交错：批次帧之间先办一条网关读。"""

    def setUp(self):
        self.meter = SampleMeter()
        self.bus = SerialBus(self.meter.port)
        self.gateway = ModbusTcpGateway(self.meter, self.bus, port=0,
                                        serial_timeout=0.5)
        assert self.gateway.start()
        info = self.gateway.snapshot()
        self.host, self.port = info["host"], info["port"]
        self.service = BatchService(self.meter, bus=self.bus,
                                    gateway=self.gateway)

    def tearDown(self):
        self.gateway.close()
        self.meter.close()

    def _payload(self, **over):
        p = {
            "requests": [{"start": 0, "qty": 2},
                         {"start": 20, "qty": 2},
                         {"start": 40, "qty": 2},
                         {"start": 60, "qty": 2}],
            "include_clear": False,
            "clear_position": 0,
            "max_frames": 10,
            "max_bytes": 1000,
            "timeout": 0.5,
            "inter_frame_delay": 0.25,
        }
        p.update(over)
        return p

    def test_01_gateway_reads_served_between_batch_frames(self):
        results = {}
        errors = []
        started = threading.Event()

        def runner():
            started.set()
            results["batch"] = self.service.run(self._payload())

        batch_thread = threading.Thread(target=runner)
        batch_thread.start()
        started.wait(2)

        # 等原批发出第一帧后再排两条网关读，保证它们在帧间被办理
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            log = self.bus.snapshot()["log"]
            if any(e["source"] == "batch" for e in log):
                break
            time.sleep(0.005)

        self.gateway.hold()
        gw_results = {}

        def gw(label, start):
            gw_results[label] = tcp_read(self.host, self.port, 0x5151, 1, start, 1)

        threads = [threading.Thread(target=gw, args=("A", 4)),
                   threading.Thread(target=gw, args=("B", 14))]
        for t in threads:
            t.start()
            time.sleep(0.03)
        deadline = time.monotonic() + 2
        while self.gateway.pending_count() < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.gateway.release_hold()
        for t in threads:
            t.join(10)
        batch_thread.join(10)

        self.assertTrue(gw_results["A"]["ok"], gw_results["A"])
        self.assertTrue(gw_results["B"]["ok"], gw_results["B"])
        self.assertEqual(gw_results["A"]["values"], [500])
        self.assertEqual(gw_results["B"]["values"], [1500])
        self.assertEqual(gw_results["A"]["tx_id_echoed"], 0x5151)
        self.assertEqual(gw_results["B"]["tx_id_echoed"], 0x5151)

        res = results["batch"]
        self.assertEqual(res["status"], "completed")
        self.assertEqual(res["summary"]["gateway_served_between_frames"], 2)

        log = self.bus.snapshot()["log"]
        sources = [e["source"] for e in log]
        # 原批第一帧之后必定先插入网关读，再出现原批下一帧
        self.assertEqual(sources[:4], ["batch", "gateway", "batch", "gateway"])
        # 网关读不会排在最后一批帧之后（批次结束前已办完）
        self.assertEqual(sources[4], "batch")
        # 每条网关读的串口序号都能在批次帧上对得上，且严格递增
        self.assertEqual([e["order"] for e in log],
                         list(range(1, len(log) + 1)))
        # 原批限额只算自己的 4 帧：4×8 发 + 4×9 收（每帧 2 个寄存器）
        s = res["summary"]
        self.assertEqual((s["frames_sent"], s["tx_bytes"], s["rx_bytes"]),
                         (4, 32, 36))
        self.assertEqual(s["total_bytes"], 68)

    def test_02_clear_timeout_stops_batch_but_gateway_still_reads(self):
        self.meter.set_no_reply(True)
        results = {}
        started = threading.Event()

        def runner():
            started.set()
            results["batch"] = self.service.run(self._payload(
                requests=[{"start": 0, "qty": 2},
                          {"start": 20, "qty": 2},
                          {"start": 40, "qty": 2}],
                include_clear=True, clear_position=1, timeout=0.3,
                no_reply=True, inter_frame_delay=0.25))

        batch_thread = threading.Thread(target=runner)
        batch_thread.start()
        started.wait(2)
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if any(e["source"] == "batch"
                   for e in self.bus.snapshot()["log"]):
                break
            time.sleep(0.005)

        self.gateway.hold()
        gw = tcp_read(self.host, self.port, 0x6262, 1, 50, 2)
        self.gateway.release_hold()
        batch_thread.join(10)

        # 网关读照常实发并取到清零前的值
        self.assertTrue(gw["ok"], gw)
        self.assertEqual(gw["values"], [5100, 5200])
        self.assertEqual(gw["tx_id_echoed"], 0x6262)

        res = results["batch"]
        self.assertEqual(res["status"], "clear_unconfirmed")
        # 原批停发后续读，清零后那条读为 skipped
        frames = res["frames"]
        self.assertEqual([f["status"] for f in frames],
                         ["ok", "timeout", "skipped", "skipped"])
        self.assertEqual(res["summary"]["frames_skipped"], 2)
        # 原批限额只计原批自己的 2 帧
        self.assertEqual((res["summary"]["tx_bytes"],
                          res["summary"]["rx_bytes"]), (16, 9))
        # 表内读数保留（无回执不清零）
        self.assertFalse(self.meter.snapshot()["cleared"])

        # 串口顺序：原批读 → 网关读 → 原批 FC06 超时；日志里没有 skipped 帧
        log = self.bus.snapshot()["log"]
        self.assertEqual([e["source"] for e in log],
                         ["batch", "gateway", "batch"])
        self.assertEqual(log[2]["status"], "timeout")
        # 超时后下一帧不再下发：日志总数 3，skipped 未占用串口
        self.assertEqual(len(log), 3)

    def test_03_gateway_reads_after_batch_when_not_interleaved(self):
        res = self.service.run(self._payload(
            requests=[{"start": 0, "qty": 1}], include_clear=False))
        self.assertEqual(res["status"], "completed")
        gw = tcp_read(self.host, self.port, 0x7373, 1, 8, 1)
        self.assertTrue(gw["ok"])
        self.assertEqual(gw["values"], [900])
        log = self.bus.snapshot()["log"]
        self.assertEqual([e["source"] for e in log], ["batch", "gateway"])


class FlaskGatewayApiTests(unittest.TestCase):
    def setUp(self):
        self.app = create_app(gateway_port=0, serial_timeout=0.4)
        self.ext = self.app.extensions["rtu_lab"]
        self.client = self.app.test_client()
        self.meter = self.ext["meter"]
        self.gateway = self.ext["gateway"]
        self.meter.set_no_reply(False)
        self.meter.reset_readings()

    def tearDown(self):
        self.gateway.close()
        self.meter.close()

    def test_gateway_endpoints(self):
        state = self.client.get("/api/gateway").get_json()
        self.assertTrue(state["running"])
        r = self.client.post("/api/gateway/read",
                             json={"tx_id": 0x1111, "start": 0, "qty": 2})
        body = r.get_json()
        self.assertTrue(body["ok"], body)
        self.assertEqual(body["tx_id_echoed"], 0x1111)
        self.assertEqual(body["values"], [100, 200])

        r = self.client.post("/api/gateway/pair", json={
            "tx_id": 0x2222,
            "a": {"start": 8, "qty": 1},
            "b": {"start": 16, "qty": 1},
        })
        body = r.get_json()
        self.assertTrue(body["ok"], body)
        self.assertEqual(body["results"][0]["tx_id_echoed"], 0x2222)
        self.assertEqual(body["results"][1]["tx_id_echoed"], 0x2222)
        self.assertEqual(body["results"][0]["values"], [900])
        self.assertEqual(body["results"][1]["values"], [1700])

    def test_async_batch_with_pair_while_running(self):
        payload = {
            "requests": [{"start": 0, "qty": 2}, {"start": 20, "qty": 2},
                         {"start": 40, "qty": 2}, {"start": 60, "qty": 2}],
            "include_clear": False, "clear_position": 0,
            "max_frames": 10, "max_bytes": 1000, "timeout": 0.5,
            "inter_frame_delay": 0.25,
        }
        r = self.client.post("/api/batch/run", json=payload)
        self.assertEqual(r.get_json()["status"], "started")
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if self.client.get("/api/batch/status").get_json()["running"]:
                break
            time.sleep(0.005)

        r = self.client.post("/api/gateway/pair", json={
            "tx_id": 0x3333, "wait_for_batch": True, "hold": True,
            "a": {"start": 4, "qty": 1}, "b": {"start": 14, "qty": 1},
        })
        body = r.get_json()
        self.assertTrue(body["ok"], body)
        self.assertTrue(body["batch_seen_running"])
        self.assertEqual([x["values"] for x in body["results"]], [[500], [1500]])

        status = self.client.post("/api/batch/wait", json={}).get_json()
        self.assertFalse(status["running"])
        res = status["result"]
        self.assertEqual(res["status"], "completed")
        self.assertEqual(res["summary"]["gateway_served_between_frames"], 2)
        sources = [e["source"] for e in status["serial"]["log"]]
        self.assertEqual(sources[:4], ["batch", "gateway", "batch", "gateway"])

    def test_batch_rejects_when_running(self):
        payload = {"requests": [{"start": 0, "qty": 1}],
                   "include_clear": False, "clear_position": 0,
                   "max_frames": 5, "max_bytes": 100, "timeout": 0.5,
                   "inter_frame_delay": 0.4}
        self.assertEqual(
            self.client.post("/api/batch/run", json=payload).get_json()["status"],
            "started")
        second = self.client.post("/api/batch/run", json=payload)
        self.assertEqual(second.status_code, 409)
        self.client.post("/api/batch/wait", json={})

    def test_serial_clear_endpoint(self):
        self.client.post("/api/gateway/read", json={"start": 0, "qty": 1})
        r = self.client.post("/api/serial/clear", json={})
        self.assertEqual(r.get_json()["serial"]["log"], [])


if __name__ == "__main__":
    unittest.main()
