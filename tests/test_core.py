"""Unit tests for lgtv_remote (sanitizing, frames, keys, config, capture, state).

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


# --------------------------------------------------------------------------
# 1.2.0: screen capture, TV state, Jellyfin and discovery
# --------------------------------------------------------------------------

BASE_CFG = {"host": "10.0.0.5", "client_key": "k", "mqtt_host": "b",
            "mqtt_port": 1883, "topic_prefix": "lgtv/input"}


def synthetic_jpeg(color=(0, 0, 0), size=(320, 180)):
    """Real JPEG through Pillow, or None when Pillow is not installed."""
    try:
        from PIL import Image
    except ImportError:
        return None
    import io
    buf = io.BytesIO()
    Image.new("RGB", size, color).save(buf, "JPEG", quality=90)
    return buf.getvalue()


def jpeg_with_sof(width, height, total):
    """Minimal SOI + SOF0 header (no image data) padded up to `total`."""
    sof = (b"\xff\xc0\x00\x11\x08" + height.to_bytes(2, "big")
           + width.to_bytes(2, "big") + b"\x03" + b"\x00" * 9)
    body = b"\xff\xd8" + sof
    return body + b"\x00" * max(0, total - len(body))


class TestTopics(unittest.TestCase):
    def test_default_derives_from_base(self):
        self.assertEqual(li.output_topics(BASE_CFG), {
            "state": "lgtv/state", "image": "lgtv/screen/image",
            "meta": "lgtv/screen/meta"})

    def test_three_level_prefix(self):
        t = li.output_topics(dict(BASE_CFG, topic_prefix="a/tv/input/"))
        self.assertEqual(t["state"], "a/tv/state")
        self.assertEqual(t["image"], "a/tv/screen/image")

    def test_override(self):
        t = li.output_topics(dict(BASE_CFG, state_topic="x/state",
                                  screen_topic="x/screen/"))
        self.assertEqual((t["state"], t["image"], t["meta"]),
                         ("x/state", "x/screen/image", "x/screen/meta"))


class TestCaptureUri(unittest.TestCase):
    def test_valid(self):
        r = {"type": "response", "payload": {
            "returnValue": True,
            "imageUri": "http://10.0.0.5:3000/resources/abc/capture.jpg"}}
        self.assertEqual(li.capture_uri(r, "10.0.0.5"),
                         "http://10.0.0.5:3000/resources/abc/capture.jpg")

    def test_rejects_other_host_or_scheme(self):
        for uri in ("http://evil.example/x.jpg", "file:///etc/passwd",
                    "https://10.0.0.5:3001/x.jpg", "", None):
            self.assertIsNone(li.capture_uri({"payload": {"imageUri": uri}},
                                             "10.0.0.5"), uri)
        self.assertIsNone(li.capture_uri({"payload": {}}, "10.0.0.5"))
        self.assertIsNone(li.capture_uri("x", "10.0.0.5"))


class TestBlackScreen(unittest.TestCase):
    def test_size_from_sof(self):
        self.assertEqual(li.jpeg_size(jpeg_with_sof(1920, 1080, 100)),
                         (1920, 1080))
        self.assertIsNone(li.jpeg_size(b"not a jpeg"))

    def test_size_heuristic_without_pillow(self):
        # 1920x1080 * 0.01 = 20 736 bytes
        self.assertEqual(li.is_black(jpeg_with_sof(1920, 1080, 15000),
                                     pil=False), (True, "size"))
        self.assertEqual(li.is_black(jpeg_with_sof(1920, 1080, 128000),
                                     pil=False), (False, "size"))
        self.assertEqual(li.is_black(b"", pil=False), (None, "empty"))
        self.assertEqual(li.is_black(b"junk", pil=False), (None, "unknown"))

    def test_luminance_with_pillow(self):
        black = synthetic_jpeg((0, 0, 0))
        if black is None:
            self.skipTest("Pillow not installed")
        self.assertEqual(li.is_black(black), (True, "luminance"))
        self.assertEqual(li.is_black(synthetic_jpeg((200, 30, 30))),
                         (False, "luminance"))
        self.assertEqual(li.jpeg_size(black), (320, 180))


class TestMeta(unittest.TestCase):
    def test_ok_and_drm(self):
        m = li.build_meta(True, 100, "netflix", "Netflix", size=9000,
                          dims=(1920, 1080), black=True, method="luminance")
        self.assertTrue(m["ok"] and m["drm_suspected"] and m["black"])
        self.assertEqual((m["width"], m["height"], m["bytes"]),
                         (1920, 1080, 9000))
        self.assertIsNone(m["error"])

    def test_error(self):
        m = li.build_meta(False, 100, error=RuntimeError("TV offline"),
                          trigger="auto")
        self.assertFalse(m["ok"] or m["drm_suspected"])
        self.assertEqual((m["error"], m["trigger"]), ("TV offline", "auto"))
        self.assertIn("T", m["time"])


class TestNamesAndInputs(unittest.TestCase):
    def test_names(self):
        apps = {"payload": {"apps": [{"id": "a", "title": "App A"},
                                     {"id": "b"}]}}
        lps = {"payload": {"launchPoints": [{"id": "c", "title": "C"}]}}
        inputs = li.external_inputs({"payload": {"devices": [
            {"id": "HDMI_1", "label": "HDMI 1", "appId": "com.webos.app.hdmi1",
             "connected": True}, {"label": "no id"}]}})
        self.assertEqual(inputs, [{"id": "HDMI_1", "label": "HDMI 1",
                                   "app_id": "com.webos.app.hdmi1",
                                   "connected": True}])
        names = li.app_names(apps, lps, inputs)
        self.assertEqual((names["a"], names["c"], names["com.webos.app.hdmi1"],
                          names[li.APP_LIVETV]),
                         ("App A", "C", "HDMI 1", "Live TV"))
        self.assertNotIn("b", names)
        self.assertEqual(li.app_names(None, {"type": "error"}),
                         li.FIXED_APP_NAMES)


TV_SESSION = {
    "Client": "Jellyfin for WebOS", "DeviceName": "LG Smart TV",
    "RemoteEndPoint": "10.0.0.5", "LastActivityDate": "2026-01-01T22:00:00Z",
    "NowPlayingItem": {"Name": "Pilot", "Type": "Episode",
                       "SeriesName": "Show X", "ParentIndexNumber": 1,
                       "IndexNumber": 2, "Id": "i1",
                       "RunTimeTicks": 26_000_000_000},
    "PlayState": {"PositionTicks": 6_000_000_000, "IsPaused": True},
}


class TestJellyfin(unittest.TestCase):
    def test_tv_session_by_ip(self):
        other = dict(TV_SESSION, Client="Jellyfin Web", DeviceName="Firefox",
                     RemoteEndPoint="10.0.0.9")
        np = li.jellyfin_now_playing([other, TV_SESSION], "10.0.0.5")
        self.assertEqual(np["title"], "Show X S01E02 — Pilot")
        self.assertEqual((np["position_s"], np["duration_s"], np["paused"]),
                         (600, 2600, True))
        self.assertEqual((np["season"], np["episode"], np["source"]),
                         (1, 2, "jellyfin"))

    def test_mapped_ipv4_and_port(self):
        s = dict(TV_SESSION, Client="x", DeviceName="y",
                 RemoteEndPoint="::ffff:10.0.0.5")
        self.assertIsNotNone(li.jellyfin_now_playing([s], "10.0.0.5"))
        s = dict(s, RemoteEndPoint="10.0.0.5:51234")
        self.assertIsNotNone(li.jellyfin_now_playing([s], "10.0.0.5"))

    def test_device_filter(self):
        self.assertIsNone(li.jellyfin_now_playing([TV_SESSION], "10.0.0.5",
                                                  device="Bedroom"))
        self.assertIsNotNone(li.jellyfin_now_playing([TV_SESSION], "1.2.3.4",
                                                     device="lg smart"))

    def test_not_playing_or_invalid(self):
        idle = {k: v for k, v in TV_SESSION.items() if k != "NowPlayingItem"}
        self.assertIsNone(li.jellyfin_now_playing([idle], "10.0.0.5"))
        self.assertIsNone(li.jellyfin_now_playing({"error": 1}, "10.0.0.5"))
        other = dict(TV_SESSION, Client="Web", DeviceName="PC",
                     RemoteEndPoint="10.0.0.9")
        self.assertIsNone(li.jellyfin_now_playing([other], "10.0.0.5"))

    def test_titles(self):
        self.assertEqual(li.item_title({"Name": "Film", "Type": "Movie",
                                        "ProductionYear": 1999}), "Film (1999)")
        self.assertEqual(li.item_title({"Name": "Track", "Type": "Audio",
                                        "Artists": ["A", "B"]}), "A, B — Track")
        self.assertIsNone(li.item_title({}))


class TestProgram(unittest.TestCase):
    def test_picks_by_time(self):
        r = {"payload": {"programList": [
            {"programName": "Before", "localStartTime": "2026,01,01,19,00,00",
             "localEndTime": "2026,01,01,20,00,00"},
            {"programName": "Now", "localStartTime": "2026,01,01,20,00,00",
             "localEndTime": "2026,01,01,21,00,00", "description": "d"}]}}
        self.assertEqual(li.current_program(r, "2026,01,01,20,30,00")["title"],
                         "Now")
        self.assertEqual(li.current_program(r)["title"], "Before")
        self.assertIsNone(li.current_program({"payload": {}}))


def resp(**payload):
    return {"type": "response", "payload": dict(payload, returnValue=True)}


class TestTVState(unittest.TestCase):
    def setUp(self):
        self.s = li.TVState()
        self.s.connected = True
        self.s.names = li.app_names(
            {"payload": {"apps": [{"id": "youtube.leanback.v4",
                                   "title": "YouTube"}]}})
        self.s.inputs = [{"id": "HDMI_1", "label": "HDMI 1",
                          "app_id": "com.webos.app.hdmi1"}]

    def test_basic_events(self):
        self.s.apply_power(resp(state="Active"))
        self.s.apply_app(resp(appId="youtube.leanback.v4"))
        self.s.apply_volume(resp(volume=40, muted=False))
        self.s.apply_sound_output(resp(soundOutput="tv_speaker"))
        snap = self.s.snapshot(10)
        self.assertEqual((snap["power"], snap["app_id"], snap["app_name"],
                          snap["volume"], snap["muted"], snap["sound_output"],
                          snap["ts"]),
                         ("Active", "youtube.leanback.v4", "YouTube", 40, False,
                          "tv_speaker", 10))
        self.assertIsNone(snap["media_state"])
        self.assertIsNone(snap["input"])

    def test_volume_formats(self):
        self.s.apply_volume(resp(volume=12, mute=True))
        self.assertEqual((self.s.volume, self.s.muted), (12, True))
        self.s.apply_volume(resp(volumeStatus={"volume": 7,
                                               "muteStatus": False}))
        self.assertEqual((self.s.volume, self.s.muted), (7, False))

    def test_errors_do_not_change_state(self):
        self.s.apply_power(resp(state="Active"))
        self.s.apply_power({"type": "error", "error": "401"})
        self.s.apply_app({"type": "response",
                          "payload": {"returnValue": False}})
        self.assertEqual((self.s.power, self.s.app_id), ("Active", None))

    def test_hdmi_input(self):
        self.s.apply_app(resp(appId="com.webos.app.hdmi1"))
        snap = self.s.snapshot(0)
        self.assertEqual(snap["input"], {"id": "HDMI_1", "label": "HDMI 1"})
        self.assertEqual(snap["app_name"], "HDMI 1")

    def test_jellyfin_title_and_state(self):
        self.s.apply_app(resp(appId=li.APP_JELLYFIN))
        self.s.now_playing = li.jellyfin_now_playing([TV_SESSION], "10.0.0.5")
        snap = self.s.snapshot(0)
        self.assertEqual((snap["media_state"], snap["title"]),
                         ("paused", "Show X S01E02 — Pilot"))
        self.s.apply_app(resp(appId="youtube.leanback.v4"))
        self.assertIsNone(self.s.snapshot(0)["now_playing"])

    def test_channel_and_program(self):
        self.s.apply_app(resp(appId=li.APP_LIVETV))
        self.s.apply_channel(resp(channelNumber="5-1", channelName="News",
                                  channelId="c1"))
        self.s.program = {"title": "Evening news"}
        snap = self.s.snapshot(0)
        self.assertEqual(snap["channel"], {"number": "5-1", "name": "News",
                                           "id": "c1"})
        self.assertEqual((snap["title"], snap["app_name"]),
                         ("Evening news", "Live TV"))
        self.s.apply_channel(resp())  # outside live TV
        self.assertIsNone(self.s.channel)
        self.assertIsNone(self.s.program)

    def test_disconnect(self):
        self.s.apply_app(resp(appId="youtube.leanback.v4"))
        self.s.disconnect()
        snap = self.s.snapshot(0)
        self.assertEqual((snap["connected"], snap["power"], snap["app_id"]),
                         (False, "Off", None))


class TestDiscovery(unittest.TestCase):
    def test_entities(self):
        topics = li.output_topics(BASE_CFG)
        items = dict(li.discovery_configs(BASE_CFG, topics, "9.9"))
        img = items["homeassistant/image/lgtv_remote/screen/config"]
        self.assertEqual((img["image_topic"], img["content_type"]),
                         ("lgtv/screen/image", "image/jpeg"))
        bt = items["homeassistant/button/lgtv_remote/capture/config"]
        self.assertEqual(bt["command_topic"], "lgtv/input/capture")
        st = items["homeassistant/sensor/lgtv_remote/state/config"]
        self.assertEqual(st["json_attributes_topic"], "lgtv/state")
        ids = [c["unique_id"] for c in items.values()]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertTrue(all(c["device"]["sw_version"] == "9.9"
                            for c in items.values()))
        for key in ("sensor/lgtv_remote/app", "sensor/lgtv_remote/title",
                    "sensor/lgtv_remote/media_state",
                    "sensor/lgtv_remote/capture_time"):
            self.assertIn("homeassistant/%s/config" % key, items)

    def test_prefix_and_node_configurable(self):
        cfg = dict(BASE_CFG, discovery_prefix="ha/", discovery_node_id="tv2")
        topic = li.discovery_configs(cfg, li.output_topics(cfg))[0][0]
        self.assertEqual(topic, "ha/image/tv2/screen/config")


class TestNewConfig(unittest.TestCase):
    def _cfg(self, extra):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w") as fh:
            json.dump(dict({"host": "h", "client_key": "k", "mqtt_host": "b"},
                           **extra), fh)
        os.chmod(path, 0o600)
        self.addCleanup(os.unlink, path)
        return path

    def test_defaults(self):
        cfg = li.load_config(self._cfg({}), environment={})
        self.assertEqual(cfg["capture_interval_s"], 0)
        self.assertIsNone(cfg["jellyfin_url"])
        self.assertTrue(cfg["discovery"])

    def test_interval_and_environment(self):
        cfg = li.load_config(self._cfg({"capture_interval_s": 30}),
                             environment={"JELLYFIN_URL": "http://j:8096",
                                          "JELLYFIN_API_KEY": "x",
                                          "LGTV_CAPTURE_INTERVAL": "60"})
        self.assertEqual((cfg["capture_interval_s"], cfg["jellyfin_url"],
                          cfg["jellyfin_api_key"]), (60, "http://j:8096", "x"))

    def test_invalid_interval(self):
        for value in (-1, "x", 2):
            with self.assertRaises(li.InvalidConfig, msg=value):
                li.load_config(self._cfg({"capture_interval_s": value}),
                               environment={})


class TestCapture(unittest.TestCase):
    """Daemon.capture with fake SSAP, download and MQTT."""

    def setUp(self):
        self.d = li.Daemon(dict(BASE_CFG), NullLog())
        self.published = []
        self.d._publish = lambda t, p, retain=False: self.published.append(
            (t, p, retain))
        self.d.tv_ws_ok = True
        self.d.state.app_id = "youtube.leanback.v4"
        self.d.state.names["youtube.leanback.v4"] = "YouTube"
        self.uris = []

        async def ssap_request(uri, payload=None):
            self.uris.append(uri)
            return {"type": "response", "payload": {
                "returnValue": True,
                "imageUri": "http://10.0.0.5:3000/resources/h/capture.jpg"}}
        self.d.ssap_request = ssap_request
        self.image = jpeg_with_sof(1920, 1080, 128000)
        self.d.download = lambda uri: self.image

    def meta(self):
        return [json.loads(p) for t, p, r in self.published
                if t == "lgtv/screen/meta"][-1]

    def test_publishes_image_and_meta(self):
        meta = asyncio.run(self.d.capture("manual"))
        self.assertEqual(self.uris, ["ssap://tv/executeOneShot"])
        image = [(p, r) for t, p, r in self.published
                 if t == "lgtv/screen/image"]
        self.assertEqual(image, [(self.image, True)])
        self.assertEqual(self.meta(), meta)
        self.assertTrue(meta["ok"])
        self.assertEqual((meta["app_id"], meta["app_name"], meta["width"],
                          meta["bytes"]),
                         ("youtube.leanback.v4", "YouTube", 1920, 128000))
        self.assertFalse(meta["drm_suspected"])

    def test_black_screen_flags_drm(self):
        self.image = synthetic_jpeg((0, 0, 0)) or jpeg_with_sof(1920, 1080,
                                                                9000)
        meta = asyncio.run(self.d.capture("auto"))
        self.assertTrue(meta["black"] and meta["drm_suspected"])
        self.assertEqual(meta["trigger"], "auto")

    def test_tv_disconnected(self):
        self.d.tv_ws_ok = False
        self.d.ssap_request = li.Daemon.ssap_request.__get__(self.d)
        meta = asyncio.run(self.d.capture("manual"))
        self.assertFalse(meta["ok"])
        self.assertTrue(meta["error"])
        self.assertFalse(any(t == "lgtv/screen/image"
                             for t, p, r in self.published))

    def test_foreign_uri_is_not_downloaded(self):
        async def ssap_request(uri, payload=None):
            return {"payload": {"imageUri": "http://other:3000/x.jpg"}}
        self.d.ssap_request = ssap_request
        self.d.download = lambda uri: self.fail("must not download")
        meta = asyncio.run(self.d.capture("manual"))
        self.assertFalse(meta["ok"])

    def test_download_failure(self):
        def download(uri):
            raise OSError("timeout")
        self.d.download = download
        meta = asyncio.run(self.d.capture("manual"))
        self.assertFalse(meta["ok"])
        self.assertIn("timeout", meta["error"])

    def test_capture_command(self):
        calls = []

        async def capture(trigger="manual"):
            calls.append(trigger)
        self.d.capture = capture
        asyncio.run(self.d.run_command("capture", {}))
        self.assertEqual(calls, ["manual"])


class TestPublishState(unittest.TestCase):
    def setUp(self):
        self.d = li.Daemon(dict(BASE_CFG), NullLog())
        self.published = []
        self.d._publish = lambda t, p, retain=False: self.published.append(
            (t, p, retain))

    def test_publishes_only_on_change(self):
        self.d.state.connected = True
        self.d.state.app_id = "a"
        self.assertTrue(self.d.publish_state())
        self.assertFalse(self.d.publish_state())
        self.d.state.volume = 3
        self.assertTrue(self.d.publish_state())
        self.assertTrue(self.d.publish_state(force=True))
        self.assertEqual(len(self.published), 3)
        topic, payload, retain = self.published[-1]
        self.assertEqual((topic, retain), ("lgtv/state", True))
        self.assertEqual(json.loads(payload)["volume"], 3)

    def test_jellyfin_only_with_jellyfin_app(self):
        self.d.cfg.update(jellyfin_url="http://j", jellyfin_api_key="x")
        self.d.fetch_jellyfin = lambda: [TV_SESSION]
        self.d.state.app_id = "youtube.leanback.v4"
        asyncio.run(self.d.refresh_jellyfin())
        self.assertIsNone(self.d.state.now_playing)
        self.d.state.app_id = li.APP_JELLYFIN
        asyncio.run(self.d.refresh_jellyfin())
        self.assertEqual(self.d.state.now_playing["item_id"], "i1")

    def test_jellyfin_without_config_does_not_fetch(self):
        self.d.fetch_jellyfin = lambda: self.fail("no config, no fetch")
        self.d.state.app_id = li.APP_JELLYFIN
        asyncio.run(self.d.refresh_jellyfin())
        self.assertIsNone(self.d.state.now_playing)


if __name__ == "__main__":
    unittest.main()
