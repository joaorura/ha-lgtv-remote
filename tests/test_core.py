"""Unit tests for lgtv_remote (sanitizing, frames, keys, config).

No network and no TV: only pure functions and command dispatch with fakes.
Run with:  python3 -m unittest discover -s tests -v
"""

import asyncio
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lgtv_remote import core as li  # noqa: E402


class TestMove(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(li.sanitize_move({"dx": 5, "dy": -3, "drag": 0}),
                         {"dx": 5, "dy": -3, "drag": 0})

    def test_clamp(self):
        self.assertEqual(li.sanitize_move({"dx": 999, "dy": -999}),
                         {"dx": 40, "dy": -40, "drag": 0})

    def test_float_rounds(self):
        self.assertEqual(li.sanitize_move({"dx": 2.6, "dy": -2.4})["dx"], 3)

    def test_drag_bool(self):
        self.assertEqual(li.sanitize_move({"dx": 1, "dy": 1, "drag": True})["drag"], 1)

    def test_invalid(self):
        for p in ({"dx": "5", "dy": 0}, {"dx": None}, {"dx": float("nan")},
                  {"dx": float("inf")}, {"dx": True}, {"dx": 1, "drag": 2},
                  {"dx": 1, "drag": "1"}, [], "x", None):
            self.assertIsNone(li.sanitize_move(p), p)


class TestScroll(unittest.TestCase):
    def test_clamp(self):
        self.assertEqual(li.sanitize_scroll({"dx": 0, "dy": -10}), {"dx": 0, "dy": -3})

    def test_invalid(self):
        self.assertIsNone(li.sanitize_scroll({"dy": "abc"}))
        self.assertIsNone(li.sanitize_scroll(None))


class TestText(unittest.TestCase):
    def test_truncates(self):
        self.assertEqual(len(li.sanitize_text({"text": "a" * 2000})), 512)

    def test_empty_ok(self):
        self.assertEqual(li.sanitize_text({"text": ""}), "")

    def test_invalid(self):
        for p in ({"text": 5}, {}, {"text": None}, "abc"):
            self.assertIsNone(li.sanitize_text(p))


class TestFrames(unittest.TestCase):
    def test_move_without_drag_yields_pair(self):
        self.assertEqual(li.move_frames(5, 6, 0), [
            {"type": "move", "dx": 5, "dy": 6, "down": 0},
            {"type": "move", "dx": 0, "dy": 0, "down": 0}])

    def test_move_with_drag_single_frame(self):
        self.assertEqual(li.move_frames(5, 6, 1),
                         [{"type": "move", "dx": 5, "dy": 6, "down": 1}])

    def test_click_scroll(self):
        self.assertEqual(li.click_frames(), [{"type": "click"}])
        self.assertEqual(li.scroll_frames(0, -2),
                         [{"type": "scroll", "dx": 0, "dy": -2}])


class TestSerialization(unittest.TestCase):
    """Pointer socket text format (same as aiowebostv)."""

    def test_move(self):
        self.assertEqual(li.serialize_frame(li.move_frames(5, -2, 0)[0]),
                         "type:move\ndx:5\ndy:-2\ndown:0\n\n")

    def test_click_scroll_button(self):
        self.assertEqual(li.serialize_frame(li.click_frames()[0]), "type:click\n\n")
        self.assertEqual(li.serialize_frame(li.scroll_frames(0, 3)[0]),
                         "type:scroll\ndx:0\ndy:3\n\n")
        self.assertEqual(li.serialize_frame(li.button_frames("HOME")[0]),
                         "type:button\nname:HOME\n\n")


class TestButton(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(li.sanitize_button({"name": "up"}), "UP")
        self.assertEqual(li.sanitize_button({"button": " volumeup "}), "VOLUMEUP")
        self.assertEqual(li.sanitize_button({"name": "5"}), "5")

    def test_invalid(self):
        for p in ({"name": "RM -RF"}, {"name": "type:click\n"}, {"name": 3}, {}, None):
            self.assertIsNone(li.sanitize_button(p), p)


class TestKeyboardFocus(unittest.TestCase):
    def test_events(self):
        self.assertTrue(li.keyboard_focus({"payload": {"currentWidget": {"focus": True}}}))
        self.assertFalse(li.keyboard_focus({"payload": {"currentWidget": {"focus": False}}}))
        self.assertIsNone(li.keyboard_focus({"payload": {"subscribed": True}}))
        self.assertIsNone(li.keyboard_focus("x"))


class TestKey(unittest.TestCase):
    def test_backspace(self):
        a = li.map_key("backspace")
        self.assertEqual(a["uri"], "ssap://com.webos.service.ime/deleteCharacters")
        self.assertEqual(a["payload"], {"count": 1})

    def test_enter(self):
        self.assertEqual(li.map_key(" ENTER ")["uri"],
                         "ssap://com.webos.service.ime/sendEnterKey")

    def test_unknown(self):
        self.assertIsNone(li.map_key("F13"))
        self.assertIsNone(li.map_key(None))
        self.assertIsNone(li.sanitize_key({"key": "  "}))


class TestStatus(unittest.TestCase):
    def test_ok_depends_on_tv_and_mqtt(self):
        s = li.build_status(True, False, "h", 1.9)
        self.assertEqual(s, {"ok": True, "tv_ws": True, "pointer": False,
                             "keyboard": None, "host": "h", "ts": 1})
        self.assertTrue(li.build_status(True, True, "h", 0, keyboard=1)["keyboard"])
        self.assertFalse(li.build_status(True, True, "h", 0, mqtt_ok=False)["ok"])
        self.assertFalse(li.build_status(False, True, "h", 0)["ok"])


class TestConfig(unittest.TestCase):
    def _cfg(self, data):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w") as fh:
            fh.write(data if isinstance(data, str) else json.dumps(data))
        os.chmod(path, 0o600)
        self.addCleanup(os.unlink, path)
        return path

    def test_valid_with_defaults(self):
        cfg = li.load_config(self._cfg({"host": "192.0.2.10", "client_key": "k",
                                        "mqtt_host": "b"}), environment={})
        self.assertEqual(cfg["mqtt_port"], 1883)
        self.assertEqual(cfg["topic_prefix"], "lgtv/input")
        self.assertIsNone(cfg["mqtt_username"])
        self.assertIsNone(cfg["log_file"])

    def test_environment_takes_precedence(self):
        cfg = li.load_config(
            self._cfg({"host": "192.0.2.10", "client_key": "k", "mqtt_host": "b"}),
            environment={"LGTV_HOST": "192.0.2.99", "MQTT_PORT": "8883",
                         "MQTT_USERNAME": "u", "MQTT_PASSWORD": "p",
                         "LGTV_TOPIC_PREFIX": "x/y"})
        self.assertEqual((cfg["host"], cfg["mqtt_port"], cfg["mqtt_username"],
                          cfg["mqtt_password"], cfg["topic_prefix"]),
                         ("192.0.2.99", 8883, "u", "p", "x/y"))

    def test_environment_only_without_file(self):
        cfg = li.load_config("/does/not/exist.json", require_file=False,
                             environment={"LGTV_HOST": "h", "LGTV_CLIENT_KEY": "k",
                                          "MQTT_HOST": "b"})
        self.assertEqual(cfg["host"], "h")

    def test_invalid(self):
        for data in ("{not json", [], {"host": "", "client_key": "k", "mqtt_host": "b"},
                     {"host": "h", "client_key": "k", "mqtt_host": "b", "mqtt_port": "x"},
                     {"host": "h", "client_key": "k", "mqtt_host": "b", "mqtt_port": 0}):
            with self.assertRaises(li.InvalidConfig):
                li.load_config(self._cfg(data), environment={})

    def test_missing_file(self):
        with self.assertRaises(li.InvalidConfig):
            li.load_config("/does/not/exist.json", environment={})


class NullLog:
    def __init__(self):
        self.lines = []

    def info(self, m):
        self.lines.append(("info", m))

    warning = error = debug = info


class TestDispatch(unittest.TestCase):
    """run_command with fake pointer/SSAP: never takes the daemon down."""

    def setUp(self):
        cfg = {"host": "h", "client_key": "k", "mqtt_host": "b",
               "mqtt_port": 1883, "topic_prefix": "lgtv/input"}
        self.d = li.Daemon(cfg, NullLog())
        self.sent = []
        self.ssap = []

        async def send_pointer(frames):
            self.sent.extend(frames)
            return True

        async def ssap_request(uri, payload=None):
            self.ssap.append((uri, payload))
            return {"returnValue": True}

        self.d.send_pointer = send_pointer
        self.d.ssap_request = ssap_request
        self.d.publish_error = lambda *a: None

    def run_cmd(self, sub, payload):
        asyncio.run(self.d.run_command(sub, payload))

    def test_move(self):
        self.run_cmd("move", {"dx": 100, "dy": 1, "drag": 0})
        self.assertEqual(self.sent[0], {"type": "move", "dx": 40, "dy": 1, "down": 0})
        self.assertEqual(len(self.sent), 2)

    def test_invalid_move_sends_nothing(self):
        self.run_cmd("move", {"dx": "x"})
        self.assertEqual(self.sent, [])

    def test_text_and_key(self):
        self.run_cmd("text", {"text": "hi"})
        self.run_cmd("key", {"key": "BACKSPACE"})
        self.run_cmd("key", {"key": "F13"})
        self.assertEqual(self.ssap, [
            ("ssap://com.webos.service.ime/insertText", {"text": "hi", "replace": 0}),
            ("ssap://com.webos.service.ime/deleteCharacters", {"count": 1})])

    def test_button(self):
        self.run_cmd("button", {"name": "info"})
        self.run_cmd("button", {"name": "DOES_NOT_EXIST"})
        self.assertEqual(self.sent, [{"type": "button", "name": "INFO"}])

    def test_enter_falls_back_to_button(self):
        async def fail(uri, payload=None):
            raise RuntimeError("refused")
        self.d.ssap_request = fail
        self.run_cmd("key", {"key": "ENTER"})
        self.assertEqual(self.sent, [{"type": "button", "name": "ENTER"}])

    def test_unknown_topic(self):
        self.run_cmd("xyz", {})
        self.assertEqual(self.sent + self.ssap, [])


class FakeWs:
    """Fake WebSocket: records what was sent and answers with `reply`."""

    def __init__(self, reply):
        self.reply = reply
        self.sent = []
        self.queue = asyncio.Queue()

    async def send(self, raw):
        body = json.loads(raw)
        self.sent.append(body)
        r = dict(self.reply)
        r["id"] = body["id"]
        await self.queue.put(json.dumps(r))

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self.queue.get()

    async def close(self):
        pass


class TestSSAP(unittest.TestCase):
    """The TV answers 404 to URIs without the ssap:// prefix."""

    ERROR_404 = {"type": "error", "error": "404 no such service or method",
                 "payload": {}}

    def test_uri_gets_prefix(self):
        self.assertEqual(li.ssap_uri("com.webos.service.ime/insertText"),
                         "ssap://com.webos.service.ime/insertText")
        self.assertEqual(li.ssap_uri("ssap://a/b"), "ssap://a/b")

    def test_response_error(self):
        self.assertEqual(li.response_error(self.ERROR_404),
                         "404 no such service or method")
        self.assertEqual(li.response_error(
            {"type": "response", "payload": {"returnValue": False,
                                             "errorText": "x"}}), "x")
        self.assertIsNone(li.response_error(
            {"type": "response", "payload": {"returnValue": True}}))

    def test_request_sends_prefixed_uri(self):
        async def scenario():
            ws = FakeWs({"type": "response", "payload": {"returnValue": True}})
            client = li.SSAPClient(ws, None)
            await client.request("com.webos.service.ime/insertText",
                                 {"text": "hi", "replace": 0})
            await client.close()
            return ws.sent
        sent = asyncio.run(scenario())
        self.assertEqual(sent[0]["uri"],
                         "ssap://com.webos.service.ime/insertText")

    def test_daemon_does_not_swallow_tv_error(self):
        cfg = {"host": "h", "client_key": "k", "mqtt_host": "b",
               "mqtt_port": 1883, "topic_prefix": "lgtv/input"}
        d = li.Daemon(cfg, NullLog())

        async def scenario():
            d.ssap = li.SSAPClient(FakeWs(self.ERROR_404), None)
            d.tv_ws_ok = True
            try:
                with self.assertRaises(RuntimeError) as ctx:
                    await d.ssap_request("com.webos.service.ime/insertText",
                                         {"text": "hi", "replace": 0})
            finally:
                await d.ssap.close()
            return str(ctx.exception)
        self.assertIn("404", asyncio.run(scenario()))


if __name__ == "__main__":
    unittest.main()
