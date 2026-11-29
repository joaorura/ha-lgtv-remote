"""lgtv-remote: pointer (Magic Remote), keyboard (IME) and remote buttons for
LG webOS TVs, driven over MQTT.

Keeps a persistent SSAP connection to the TV and a pointer socket
(``netinput.pointer.sock``) obtained on demand. Consumes commands from the MQTT
broker and publishes the daemon state.

MQTT contract (JSON payloads, all under ``<prefix>/``; default ``lgtv/input``):

    move   {"dx": -40..40, "dy": -40..40, "drag": 0|1}
           -> pointer: {"type":"move","dx":dx,"dy":dy,"down":drag}
              and, when drag==0, right after {"type":"move","dx":0,"dy":0,"down":0}
    click  {}
           -> pointer: {"type":"click"}
    scroll {"dx": 0, "dy": -3..3}
           -> pointer: {"type":"scroll","dx":dx,"dy":dy}
    text   {"text": "..."}  (up to 512 characters)
           -> SSAP ssap://com.webos.service.ime/insertText {"text":..., "replace":0}
    key    {"key": "BACKSPACE"|"ENTER"}
           BACKSPACE -> SSAP ssap://com.webos.service.ime/deleteCharacters {"count":1}
           ENTER     -> SSAP ssap://com.webos.service.ime/sendEnterKey {}
                        (if the TV refuses, falls back to the pointer ENTER button)
    button {"name": "UP"|"DOWN"|"LEFT"|"RIGHT"|"ENTER"|"BACK"|"HOME"|...}
           -> pointer: type:button name:<NAME>

Pointer socket frames are plain text ("type:move\\ndx:5\\ndy:5\\ndown:0\\n\\n"),
the same format used by aiowebostv (the library behind Home Assistant's
webostv integration).

TV keyboard: the daemon subscribes to
ssap://com.webos.service.ime/registerRemoteKeyboard and publishes (retained)
<prefix>/keyboard {"focus": bool, "ts": <epoch>} -- focus=true while a text
field is open on the TV.

Published state (retain=True every 30 s and on every transition):
    <prefix>/status
    {"ok": bool, "tv_ws": bool, "pointer": bool, "keyboard": bool|null,
     "host": "...", "ts": <epoch>}

Configuration: JSON file (--config, $LGTV_REMOTE_CONFIG or
~/.config/lgtv-remote.json) and/or environment variables, which take
precedence:
    LGTV_HOST, LGTV_CLIENT_KEY, MQTT_HOST, MQTT_PORT, MQTT_USERNAME,
    MQTT_PASSWORD, LGTV_TOPIC_PREFIX, LGTV_REMOTE_LOG

Usage:
    lgtv-remote                     daemon (systemd)
    lgtv-remote --self-test         connect, get the pointer, move +3/+3
    lgtv-remote --self-test --full  same + click, scroll, insertText, Enter
    lgtv-remote --self-test --button INFO  same + one remote button
    lgtv-remote --status            read the last retained status from the broker
    lgtv-remote --verbose           detailed logging on stderr
    lgtv-remote --config PATH       alternative configuration file

Exit codes: 0 ok, 2 invalid configuration, 3 connection failure in --self-test
(or in --status when there is no retained status).
"""

import argparse
import asyncio
import json
import math
import os
import random
import shutil
import signal
import sys
import threading
import time
from datetime import datetime

import paho.mqtt.client as mqtt
import websockets

from . import __version__

DEFAULT_CONFIG = os.path.join(
    os.environ.get("XDG_CONFIG_HOME") or os.path.expanduser("~/.config"),
    "lgtv-remote.json")

# environment variable -> config key (the environment takes precedence)
ENV_CONFIG = {
    "LGTV_HOST": "host",
    "LGTV_CLIENT_KEY": "client_key",
    "MQTT_HOST": "mqtt_host",
    "MQTT_PORT": "mqtt_port",
    "MQTT_USERNAME": "mqtt_username",
    "MQTT_PASSWORD": "mqtt_password",
    "LGTV_TOPIC_PREFIX": "topic_prefix",
    "LGTV_REMOTE_LOG": "log_file",
}

# Buttons accepted by the pointer socket (webOS / aiowebostv names).
BUTTONS = frozenset("""
    UP DOWN LEFT RIGHT ENTER BACK EXIT HOME MENU INFO QMENU DASH GUIDE LIST
    VOLUMEUP VOLUMEDOWN MUTE CHANNELUP CHANNELDOWN PLAY PAUSE STOP REWIND
    FASTFORWARD RECORD RED GREEN YELLOW BLUE ASPECT_RATIO CC SCREEN_REMOTE
    MYAPPS RECENT LIVE_ZOOM MAGNIFIER_ZOOM AD SAP 3D_MODE PROGRAM FAVORITES
    TELETEXT TEXTOPTION AUDIODESCRIPTION POWER
    0 1 2 3 4 5 6 7 8 9
""".split())

MOVE_LIMIT = 40
SCROLL_LIMIT = 3
TEXT_LIMIT = 512
LOG_MAX_BYTES = 5 * 1024 * 1024
STATUS_INTERVAL = 30

BACKOFF_MIN = 1.0
BACKOFF_MAX = 30.0

DEFAULTS = {
    "mqtt_port": 1883,
    "topic_prefix": "lgtv/input",
    "mqtt_username": None,
    "mqtt_password": None,
    "log_file": None,  # None = stderr only (journald under systemd)
}


class InvalidConfig(Exception):
    """Fatal configuration error -- exit code 2."""


# --------------------------------------------------------------------------
# utilities
# --------------------------------------------------------------------------


def now_iso():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _number(value):
    """Convert to a finite number; reject bool, strings and NaN/inf."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    if not math.isfinite(value):
        return None
    return value


def _clamp(value, limit):
    return int(max(-limit, min(limit, round(value))))


# --------------------------------------------------------------------------
# payload sanitizing and frame building (pure, testable without a network)
# --------------------------------------------------------------------------


def sanitize_move(payload):
    """Validate/normalize {"dx","dy","drag"}. Returns a dict or None (invalid)."""
    if not isinstance(payload, dict):
        return None
    dx = _number(payload.get("dx", 0))
    dy = _number(payload.get("dy", 0))
    if dx is None or dy is None:
        return None
    drag = payload.get("drag", 0)
    if isinstance(drag, bool):
        drag = 1 if drag else 0
    elif isinstance(drag, (int, float)) and drag in (0, 1):
        drag = int(drag)
    else:
        return None
    return {"dx": _clamp(dx, MOVE_LIMIT), "dy": _clamp(dy, MOVE_LIMIT),
            "drag": drag}


def sanitize_scroll(payload):
    """Validate/normalize the scroll {"dx","dy"}. Returns a dict or None."""
    if not isinstance(payload, dict):
        return None
    dx = _number(payload.get("dx", 0))
    dy = _number(payload.get("dy", 0))
    if dx is None or dy is None:
        return None
    return {"dx": _clamp(dx, SCROLL_LIMIT), "dy": _clamp(dy, SCROLL_LIMIT)}


def sanitize_text(payload):
    """Extract "text" (str), truncated to 512 chars. Returns a str or None."""
    if not isinstance(payload, dict):
        return None
    text = payload.get("text")
    if not isinstance(text, str):
        return None
    return text[:TEXT_LIMIT]


def sanitize_key(payload):
    """Extract "key" (non-empty str, upper case). Returns a str or None."""
    if not isinstance(payload, dict):
        return None
    key = payload.get("key")
    if not isinstance(key, str):
        return None
    key = key.strip().upper()
    return key or None


def sanitize_button(payload):
    """Extract the button name ("name" or "button"). Returns a str or None."""
    if not isinstance(payload, dict):
        return None
    name = payload.get("name", payload.get("button"))
    if not isinstance(name, str):
        return None
    name = name.strip().upper()
    return name if name in BUTTONS else None


def serialize_frame(frame):
    """dict -> pointer socket text ("type:x\\nkey:value\\n\\n")."""
    lines = ["type:%s" % frame["type"]]
    for key, value in frame.items():
        if key == "type":
            continue
        lines.append("%s:%s" % (key, value))
    return "\n".join(lines) + "\n\n"


def button_frames(name):
    return [{"type": "button", "name": name}]


def move_frames(dx, dy, drag):
    """Pointer frames for a move. drag==0 yields the pair (move + reset)."""
    frames = [{"type": "move", "dx": int(dx), "dy": int(dy), "down": int(drag)}]
    if int(drag) == 0:
        frames.append({"type": "move", "dx": 0, "dy": 0, "down": 0})
    return frames


def click_frames():
    return [{"type": "click"}]


def scroll_frames(dx, dy):
    return [{"type": "scroll", "dx": int(dx), "dy": int(dy)}]


def keyboard_focus(message):
    """Interpret a registerRemoteKeyboard event. Returns a bool or None."""
    if not isinstance(message, dict):
        return None
    payload = message.get("payload")
    if not isinstance(payload, dict):
        return None
    widget = payload.get("currentWidget")
    if isinstance(widget, dict) and "focus" in widget:
        return bool(widget.get("focus"))
    if "focus" in payload:
        return bool(payload.get("focus"))
    return None


def ssap_uri(uri):
    """Ensure the ssap:// prefix (without it the TV answers 404 no such service)."""
    return uri if uri.startswith("ssap://") else "ssap://" + uri


def response_error(response):
    """Error text of an SSAP response, or None if it was accepted.

    The TV reports errors in two ways: {"type": "error", "error": "..."} or
    {"type": "response", "payload": {"returnValue": false, "errorText": ...}}.
    """
    if not isinstance(response, dict):
        return "invalid response"
    payload = response.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    if response.get("type") == "error":
        return str(response.get("error") or payload.get("errorText") or "error")
    if payload.get("returnValue") is False or response.get("returnValue") is False:
        return str(payload.get("errorText") or payload.get("errorCode")
                   or response.get("errorText") or "returnValue=false")
    return None


def map_key(key):
    """Map a key to its SSAP action. Returns a dict or None (unsupported)."""
    if not isinstance(key, str):
        return None
    key = key.strip().upper()
    if key == "BACKSPACE":
        return {"kind": "ssap",
                "uri": "ssap://com.webos.service.ime/deleteCharacters",
                "payload": {"count": 1}}
    if key == "ENTER":
        return {"kind": "ssap",
                "uri": "ssap://com.webos.service.ime/sendEnterKey",
                "payload": {}}
    return None


def build_status(tv_ws, pointer, host, ts, mqtt_ok=True, keyboard=None):
    """Build the status object published on <prefix>/status."""
    return {
        "ok": bool(tv_ws and mqtt_ok),
        "tv_ws": bool(tv_ws),
        "pointer": bool(pointer),
        "keyboard": None if keyboard is None else bool(keyboard),
        "host": str(host),
        "ts": int(ts),
    }


# --------------------------------------------------------------------------
# size-rotated log (no external dependency)
# --------------------------------------------------------------------------


class Log:
    """Optional size-rotated log file + mirror on stderr (journal)."""

    def __init__(self, path=None, verbose=False, max_bytes=LOG_MAX_BYTES,
                 rotate_dir=None):
        self.path = path
        self.verbose = verbose
        self.limit = int(max_bytes)
        self.rotate_dir = rotate_dir or (
            os.path.dirname(os.path.abspath(path)) if path else None)
        self._lock = threading.Lock()
        self._fh = None
        self._bytes = 0
        if path:
            self._open()

    def _open(self):
        try:
            self._fh = open(self.path, "a", encoding="utf-8")
            try:
                self._bytes = os.path.getsize(self.path)
            except OSError:
                self._bytes = 0
        except OSError as exc:
            self._fh = None
            print("WARNING: log file %s unavailable (%s); using stderr only"
                  % (self.path, exc), file=sys.stderr)

    def _rotate(self):
        """Copy the log to ``<name>.1`` and truncate the original."""
        try:
            self._fh.close()
        except OSError:
            pass
        target = os.path.join(self.rotate_dir,
                              os.path.basename(self.path) + ".1")
        try:
            os.makedirs(self.rotate_dir, exist_ok=True)
            shutil.copyfile(self.path, target)
        except OSError as exc:
            print("WARNING: rotation could not save a copy in %s: %s"
                  % (self.rotate_dir, exc), file=sys.stderr)
        try:
            with open(self.path, "w", encoding="utf-8"):
                pass
        except OSError:
            pass
        self._open()

    def _write(self, level, message):
        line = "%s %s %s" % (now_iso(), level, message)
        with self._lock:
            try:
                print(line, file=sys.stderr, flush=True)
            except OSError:
                pass
            if self._fh is None:
                return
            try:
                self._fh.write(line + "\n")
                self._fh.flush()
                self._bytes += len(line.encode("utf-8")) + 1
                if self._bytes > self.limit:
                    self._rotate()
            except OSError:
                pass

    def info(self, message):
        self._write("[INFO]", message)

    def warning(self, message):
        self._write("[WARN]", message)

    def error(self, message):
        self._write("[ERROR]", message)

    def debug(self, message):
        """stderr only, and only with --verbose."""
        if not self.verbose:
            return
        try:
            print("%s [DEBUG] %s" % (now_iso(), message), file=sys.stderr,
                  flush=True)
        except OSError:
            pass


# --------------------------------------------------------------------------
# SSAP client (main TV websocket)
# --------------------------------------------------------------------------


class SSAPClient:
    """Sends SSAP requests and matches responses by their "id" field."""

    def __init__(self, ws, log=None):
        self.ws = ws
        self.log = log
        self.pending = {}
        self.subscriptions = {}
        self.counter = 0
        self.on_close = None
        self.reader = asyncio.get_running_loop().create_task(self._read())

    def next_id(self):
        self.counter += 1
        return str(self.counter)

    async def _read(self):
        try:
            async for raw in self.ws:
                try:
                    message = json.loads(raw)
                except (ValueError, TypeError):
                    continue
                if not isinstance(message, dict):
                    continue
                mid = message.get("id")
                if mid is None:
                    continue
                future = self.pending.pop(str(mid), None)
                if future is not None and not future.done():
                    future.set_result(message)
                callback = self.subscriptions.get(str(mid))
                if callback is not None:
                    try:
                        callback(message)
                    except Exception as exc:
                        if self.log is not None:
                            self.log.warning("SSAP subscription: %s: %s"
                                             % (type(exc).__name__, exc))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self.log is not None:
                self.log.debug("SSAP reader ended: %s: %s"
                               % (type(exc).__name__, exc))
        finally:
            for future in list(self.pending.values()):
                if not future.done():
                    future.set_exception(ConnectionError(
                        "SSAP connection closed"))
            self.pending.clear()
            if self.on_close is not None:
                try:
                    self.on_close()
                except Exception:
                    pass

    async def _request(self, body, timeout=10):
        mid = self.next_id()
        body = dict(body)
        body["id"] = mid
        future = asyncio.get_running_loop().create_future()
        self.pending[mid] = future
        try:
            await self.ws.send(json.dumps(body))
            return await asyncio.wait_for(future, timeout=timeout)
        finally:
            self.pending.pop(mid, None)

    async def register(self, client_key, timeout=12):
        return await self._request({
            "type": "register",
            "payload": {
                "forcePairing": False,
                "pairingType": "PROMPT",
                "client-key": client_key,
            },
        }, timeout=timeout)

    async def request(self, uri, payload=None, timeout=10):
        return await self._request({"type": "request", "uri": ssap_uri(uri),
                                    "payload": payload or {}},
                                   timeout=timeout)

    async def subscribe(self, uri, callback, payload=None, timeout=10):
        """type=subscribe: the 1st response is returned, later ones go to callback."""
        mid = self.next_id()
        self.subscriptions[mid] = callback
        future = asyncio.get_running_loop().create_future()
        self.pending[mid] = future
        try:
            await self.ws.send(json.dumps({"id": mid, "type": "subscribe",
                                           "uri": ssap_uri(uri),
                                           "payload": payload or {}}))
            return await asyncio.wait_for(future, timeout=timeout)
        except Exception:
            self.subscriptions.pop(mid, None)
            raise
        finally:
            self.pending.pop(mid, None)

    async def close(self):
        self.reader.cancel()
        try:
            await self.reader
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
        try:
            await self.ws.close()
        except Exception:
            pass


def _is_open(ws):
    state = getattr(ws, "state", None)
    return state is not None and getattr(state, "name", "") == "OPEN"


# --------------------------------------------------------------------------
# daemon
# --------------------------------------------------------------------------


class Daemon:
    def __init__(self, cfg, log):
        self.cfg = cfg
        self.log = log
        self.prefix = cfg["topic_prefix"].rstrip("/")
        self.status_topic = self.prefix + "/status"
        self.error_topic = self.prefix + "/error"
        self.keyboard_topic = self.prefix + "/keyboard"
        self.keyboard_focus = None
        self.loop = None
        self.stop = None
        self.queue = None
        self.ssap = None
        self.pointer_ws = None
        self.pointer_path = None
        self.tv_ws_ok = False
        self.tv_closed = None
        self.mqtt = None
        self.mqtt_ok = False

    # -- MQTT ----------------------------------------------------------
    def start_mqtt(self):
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id="lgtv-remote-%d" % os.getpid(),
            protocol=mqtt.MQTTv311,
        )
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        if self.cfg.get("mqtt_username"):
            client.username_pw_set(self.cfg["mqtt_username"],
                                   self.cfg.get("mqtt_password") or None)
        client.will_set(self.status_topic, json.dumps(build_status(
            False, False, self.cfg["host"], 0, False)), qos=0, retain=True)
        client.on_connect = self._mqtt_connected
        client.on_disconnect = self._mqtt_disconnected
        client.on_message = self._mqtt_message
        self.mqtt = client
        try:
            client.connect_async(self.cfg["mqtt_host"],
                                 int(self.cfg["mqtt_port"]), keepalive=30)
            client.loop_start()
        except Exception as exc:
            self.log.warning("MQTT: failed to start client: %s" % exc)

    def _mqtt_connected(self, client, userdata, flags, reason_code, properties):
        if reason_code != 0:
            self.log.warning("MQTT: connection refused (%s)" % reason_code)
            return
        self.mqtt_ok = True
        client.subscribe(self.prefix + "/+", qos=0)
        self.log.info("MQTT: connected to %s:%s; subscribing to %s/+"
                      % (self.cfg["mqtt_host"], self.cfg["mqtt_port"],
                         self.prefix))
        self.publish_status()

    def _mqtt_disconnected(self, client, userdata, flags, reason_code,
                           properties):
        if self.mqtt_ok:
            self.log.warning("MQTT: disconnected (%s); reconnecting with backoff"
                             % reason_code)
        self.mqtt_ok = False

    def _mqtt_message(self, client, userdata, message):
        topic = message.topic
        if topic in (self.status_topic, self.error_topic,
                     self.keyboard_topic):
            return  # do not reprocess what we published ourselves
        if not topic.startswith(self.prefix + "/"):
            return
        sub = topic[len(self.prefix) + 1:]
        if not sub or "/" in sub:
            self.log.warning("MQTT: unexpected topic ignored: %s" % topic)
            return
        try:
            text = message.payload.decode("utf-8")
        except UnicodeDecodeError:
            self.log.warning("MQTT: non-UTF8 payload on %s ignored" % topic)
            return
        try:
            payload = json.loads(text) if text.strip() else {}
        except ValueError:
            self.log.warning("MQTT: invalid JSON on %s ignored: %.80s"
                             % (topic, text))
            return
        if not isinstance(payload, dict):
            self.log.warning("MQTT: payload of %s is not a JSON object; ignored"
                             % topic)
            return
        try:
            asyncio.run_coroutine_threadsafe(
                self._enqueue(sub, payload), self.loop)
        except RuntimeError:
            pass  # loop already closed

    async def _enqueue(self, sub, payload):
        try:
            self.queue.put_nowait((sub, payload))
        except asyncio.QueueFull:
            self.log.warning("queue full; command %s dropped" % sub)

    # -- status --------------------------------------------------------
    def publish_status(self):
        state = build_status(
            self.tv_ws_ok,
            self.pointer_ws is not None and _is_open(self.pointer_ws),
            self.cfg["host"], time.time(), self.mqtt_ok, self.keyboard_focus,
        )
        payload = json.dumps(state, ensure_ascii=False)
        if self.mqtt is not None and self.mqtt_ok:
            try:
                self.mqtt.publish(self.status_topic, payload, qos=0,
                                  retain=True)
            except Exception as exc:
                self.log.debug("status: failed to publish: %s" % exc)
        self.log.debug("status: %s" % payload)

    def publish_keyboard(self, focus):
        if focus == self.keyboard_focus:
            return
        self.keyboard_focus = focus
        self.log.info("TV: keyboard %s" % (
            "unknown" if focus is None else
            ("open (text field focused)" if focus else "closed")))
        if self.mqtt is not None and self.mqtt_ok:
            try:
                self.mqtt.publish(self.keyboard_topic, json.dumps(
                    {"focus": focus, "ts": int(time.time())}), qos=0,
                    retain=True)
            except Exception:
                pass
        self.publish_status()

    def _keyboard_event(self, message):
        focus = keyboard_focus(message)
        if focus is not None:
            self.publish_keyboard(focus)

    async def periodic_status(self):
        while True:
            await asyncio.sleep(STATUS_INTERVAL)
            self.publish_status()

    def publish_error(self, command, detail):
        payload = json.dumps({
            "error": str(detail),
            "command": str(command),
            "ts": int(time.time()),
        }, ensure_ascii=False)
        if self.mqtt is not None and self.mqtt_ok:
            try:
                self.mqtt.publish(self.error_topic, payload, qos=0,
                                  retain=False)
            except Exception:
                pass

    # -- TV (SSAP) -----------------------------------------------------
    async def tv_supervisor(self):
        backoff = BACKOFF_MIN
        while not self.stop.is_set():
            try:
                await self.connect_tv()
                backoff = BACKOFF_MIN
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.log.warning("TV: %s: %s" % (type(exc).__name__, exc))
            finally:
                self.tv_ws_ok = False
                self.keyboard_focus = None
                ssap, self.ssap = self.ssap, None
                if ssap is not None:
                    await ssap.close()
                await self.close_pointer()
                self.publish_status()
            if self.stop.is_set():
                break
            delay = min(BACKOFF_MAX, backoff) * random.uniform(0.8, 1.2)
            self.log.info("TV: retrying in %.1f s" % delay)
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=delay)
                break
            except asyncio.TimeoutError:
                pass
            backoff = min(BACKOFF_MAX, backoff * 2)

    async def connect_tv(self):
        uri = "ws://%s:3000" % self.cfg["host"]
        self.log.info("TV: connecting to %s" % uri)
        ws = await websockets.connect(uri, open_timeout=10, ping_interval=None)
        self.tv_closed = asyncio.Event()
        ssap = SSAPClient(ws, self.log)
        ssap.on_close = self.tv_closed.set
        try:
            response = await ssap.register(self.cfg["client_key"])
        except Exception:
            await ssap.close()
            raise
        if response.get("type") != "registered":
            await ssap.close()
            raise RuntimeError("registration refused by the TV: %.200s"
                               % json.dumps(response, ensure_ascii=False))
        self.ssap = ssap
        self.tv_ws_ok = True
        self.log.info("TV: registered (main ws)")
        self.publish_status()
        try:
            response = await ssap.subscribe(
                "ssap://com.webos.service.ime/registerRemoteKeyboard",
                self._keyboard_event)
            self._keyboard_event(response)
        except Exception as exc:
            self.log.warning("TV: registerRemoteKeyboard unavailable: %s" % exc)
        await self.tv_closed.wait()

    # -- pointer -------------------------------------------------------
    async def close_pointer(self):
        ws, self.pointer_ws = self.pointer_ws, None
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass

    async def ensure_pointer(self):
        if self.pointer_ws is not None:
            if _is_open(self.pointer_ws):
                return self.pointer_ws
            await self.close_pointer()
        if self.ssap is None or not self.tv_ws_ok:
            raise ConnectionError("main ws unavailable")
        response = await self.ssap.request(
            "ssap://com.webos.service.networkinput/getPointerInputSocket", {})
        path = (response.get("payload") or {}).get("socketPath")
        if not path:
            raise RuntimeError("TV did not return a socketPath: %.200s"
                               % json.dumps(response, ensure_ascii=False))
        if self.pointer_path is not None and path != self.pointer_path:
            self.log.info("TV: pointer socketPath changed; reconnecting "
                          "(%s -> %s)" % (self.pointer_path, path))
            await self.close_pointer()
        self.pointer_ws = await websockets.connect(
            path, open_timeout=10, ping_interval=None)
        self.pointer_path = path
        self.log.info("TV: pointer connected (%s)" % path)
        self.publish_status()
        return self.pointer_ws

    async def send_pointer(self, frames):
        """Send frames; recreate the socket once if the write fails."""
        for attempt in (1, 2):
            try:
                ws = await self.ensure_pointer()
                for frame in frames:
                    await ws.send(serialize_frame(frame))
                return True
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.log.warning("pointer: failure (%s: %s); recreating socket"
                                 % (type(exc).__name__, exc))
                await self.close_pointer()
                if attempt == 2:
                    self.publish_status()
                    return False

    # -- commands ------------------------------------------------------
    async def ssap_request(self, uri, payload=None):
        if self.ssap is None or not self.tv_ws_ok:
            raise ConnectionError("main ws unavailable")
        response = await self.ssap.request(uri, payload or {}, timeout=10)
        error = response_error(response)
        if error is not None:
            raise RuntimeError("TV refused %s: %s" % (uri, error))
        return response

    async def run_command(self, sub, payload):
        if sub == "move":
            cmd = sanitize_move(payload)
            if cmd is None:
                self.log.warning("move: invalid payload ignored: %.120s"
                                 % json.dumps(payload, ensure_ascii=False))
                return
            ok = await self.send_pointer(
                move_frames(cmd["dx"], cmd["dy"], cmd["drag"]))
            if ok:
                self.log.info("command move: dx=%d dy=%d drag=%d (pointer ok)"
                              % (cmd["dx"], cmd["dy"], cmd["drag"]))
            else:
                self.log.warning("command move: pointer unavailable")

        elif sub == "click":
            ok = await self.send_pointer(click_frames())
            if ok:
                self.log.info("command click: sent (pointer ok)")
            else:
                self.log.warning("command click: pointer unavailable")

        elif sub == "scroll":
            cmd = sanitize_scroll(payload)
            if cmd is None:
                self.log.warning("scroll: invalid payload ignored: %.120s"
                                 % json.dumps(payload, ensure_ascii=False))
                return
            ok = await self.send_pointer(
                scroll_frames(cmd["dx"], cmd["dy"]))
            if ok:
                self.log.info("command scroll: dx=%d dy=%d (pointer ok)"
                              % (cmd["dx"], cmd["dy"]))
            else:
                self.log.warning("command scroll: pointer unavailable")

        elif sub == "text":
            text = sanitize_text(payload)
            if text is None:
                self.log.warning("text: invalid payload ignored: %.120s"
                                 % json.dumps(payload, ensure_ascii=False))
                return
            if len(payload.get("text", "")) > TEXT_LIMIT:
                self.log.warning("text: truncated to %d characters"
                                 % TEXT_LIMIT)
            try:
                await self.ssap_request(
                    "ssap://com.webos.service.ime/insertText",
                    {"text": text, "replace": 0})
            except (ConnectionError, RuntimeError, asyncio.TimeoutError) as exc:
                self.log.warning("command text: %s" % exc)
                self.publish_error("text", exc)
                return
            self.log.info("command text: insertText of %d character(s) ok"
                          % len(text))

        elif sub == "key":
            key = sanitize_key(payload)
            if key is None:
                self.log.warning("key: invalid payload ignored: %.120s"
                                 % json.dumps(payload, ensure_ascii=False))
                return
            action = map_key(key)
            if action is None:
                self.log.warning("key: unsupported key '%s'" % key)
                self.publish_error("key/%s" % key,
                                   "key not supported by this implementation")
                return
            try:
                await self.ssap_request(action["uri"], action["payload"])
            except (ConnectionError, RuntimeError, asyncio.TimeoutError) as exc:
                if key == "ENTER" and await self.send_pointer(
                        button_frames("ENTER")):
                    self.log.info("command key: ENTER via IME failed (%s); "
                                  "sent the pointer ENTER button instead" % exc)
                    return
                self.log.warning("command key %s: %s" % (key, exc))
                self.publish_error("key/%s" % key, exc)
                return
            self.log.info("command key: %s -> %s ok" % (key, action["uri"]))

        elif sub == "button":
            name = sanitize_button(payload)
            if name is None:
                self.log.warning("button: invalid payload / unknown button "
                                 "ignored: %.120s"
                                 % json.dumps(payload, ensure_ascii=False))
                return
            ok = await self.send_pointer(button_frames(name))
            if ok:
                self.log.info("command button: %s (pointer ok)" % name)
            else:
                self.log.warning("command button: pointer unavailable")

        else:
            self.log.warning("unknown topic ignored: %s/%s"
                             % (self.prefix, sub))

    async def process(self):
        while True:
            sub, payload = await self.queue.get()
            try:
                await self.run_command(sub, payload)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.log.warning("command %s failed: %s: %s"
                                 % (sub, type(exc).__name__, exc))
            finally:
                self.queue.task_done()

    # -- lifecycle -----------------------------------------------------
    async def run(self):
        self.loop = asyncio.get_running_loop()
        self.stop = asyncio.Event()
        self.queue = asyncio.Queue(maxsize=200)
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                self.loop.add_signal_handler(sig, self.stop.set)
            except (NotImplementedError, RuntimeError):
                pass

        self.start_mqtt()
        tasks = [
            asyncio.create_task(self.tv_supervisor(), name="tv"),
            asyncio.create_task(self.process(), name="queue"),
            asyncio.create_task(self.periodic_status(), name="status"),
        ]
        self.log.info("started %s: TV %s, MQTT %s:%s%s, prefix %s"
                      % (__version__, self.cfg["host"], self.cfg["mqtt_host"],
                         self.cfg["mqtt_port"],
                         " (authenticated)" if self.cfg.get("mqtt_username")
                         else "", self.prefix))
        await self.stop.wait()
        self.log.info("shutting down (signal received)")
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self.close_pointer()
        if self.ssap is not None:
            await self.ssap.close()
            self.ssap = None
        if self.mqtt is not None:
            try:
                self.mqtt.loop_stop()
                self.mqtt.disconnect()
            except Exception:
                pass


# --------------------------------------------------------------------------
# configuration
# --------------------------------------------------------------------------


def config_from_environment(environment=None):
    environment = os.environ if environment is None else environment
    return {key: environment[var] for var, key in ENV_CONFIG.items()
            if environment.get(var)}


def load_config(path, environment=None, require_file=True):
    raw = {}
    if os.path.isfile(path):
        try:
            with open(path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except OSError as exc:
            raise InvalidConfig("could not read %s: %s" % (path, exc))
        except ValueError as exc:
            raise InvalidConfig("invalid JSON in %s: %s" % (path, exc))
        if not isinstance(raw, dict):
            raise InvalidConfig("the configuration must be a JSON object")
    elif require_file:
        raise InvalidConfig("configuration file not found: %s" % path)

    cfg = dict(DEFAULTS)
    cfg.update(raw)
    cfg.update(config_from_environment(environment))

    for key in ("host", "client_key", "mqtt_host", "topic_prefix"):
        value = cfg.get(key)
        if not isinstance(value, str) or not value.strip():
            raise InvalidConfig("'%s' missing or empty" % key)
        cfg[key] = value.strip()

    try:
        cfg["mqtt_port"] = int(cfg["mqtt_port"])
    except (TypeError, ValueError):
        raise InvalidConfig("'mqtt_port' must be an integer")
    if not 1 <= cfg["mqtt_port"] <= 65535:
        raise InvalidConfig("'mqtt_port' out of range 1..65535")

    for key in ("mqtt_username", "mqtt_password"):
        if cfg.get(key) is not None and not isinstance(cfg[key], str):
            raise InvalidConfig("'%s' must be a string" % key)

    try:
        mode = os.stat(path).st_mode & 0o777
    except OSError:
        mode = None
    if mode is not None and mode & 0o077:
        print("WARNING: %s has permissions %o; 600 is recommended (it holds "
              "secrets)" % (path, mode), file=sys.stderr)

    return cfg


# --------------------------------------------------------------------------
# --status
# --------------------------------------------------------------------------


def cmd_status(cfg):
    topic = cfg["topic_prefix"].rstrip("/") + "/status"
    received = {}
    event = threading.Event()

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            client.subscribe(topic, qos=0)
        else:
            print("MQTT: connection refused (%s)" % reason_code,
                  file=sys.stderr)
            event.set()

    def on_message(client, userdata, message):
        received["payload"] = message.payload.decode("utf-8", "replace")
        received["retain"] = bool(message.retain)
        event.set()

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="lgtv-remote-status-%d" % os.getpid(),
    )
    client.on_connect = on_connect
    client.on_message = on_message
    if cfg.get("mqtt_username"):
        client.username_pw_set(cfg["mqtt_username"],
                               cfg.get("mqtt_password") or None)
    try:
        client.connect(cfg["mqtt_host"], int(cfg["mqtt_port"]), keepalive=15)
    except OSError as exc:
        print("MQTT: failed to connect to %s:%s: %s"
              % (cfg["mqtt_host"], cfg["mqtt_port"], exc), file=sys.stderr)
        return 3
    client.loop_start()
    try:
        if not event.wait(5):
            print("MQTT: no retained message on %s (daemon stopped?)"
                  % topic, file=sys.stderr)
            return 3
    finally:
        client.loop_stop()
        try:
            client.disconnect()
        except Exception:
            pass

    if "payload" not in received:
        return 3
    try:
        data = json.loads(received["payload"])
    except ValueError:
        data = received["payload"]
    if isinstance(data, (dict, list)):
        print(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(data)
    print("(retain=%s)" % received.get("retain"))
    return 0


# --------------------------------------------------------------------------
# --self-test
# --------------------------------------------------------------------------


async def self_test(cfg, log, full=False, button=None):
    """Connect, get the pointer and do a small (harmless) move.

    With full=True it also exercises click, scroll, insertText and
    sendEnterKey, which can change the TV state; hence they sit behind
    --full.

    Exit 0 if connection + pointer worked (even if one specific command is
    refused by the TV); 3 if the connection could not be made.
    """
    failures = []
    uri = "ws://%s:3000" % cfg["host"]

    def step(name, ok, detail=""):
        mark = "OK  " if ok else "FAIL"
        print("[%s] %s%s" % (mark, name,
                             (" -- " + detail) if detail else ""), flush=True)
        if not ok:
            failures.append(name)
        return ok

    print("self-test lgtv-remote %s -- TV %s" % (__version__, cfg["host"]))
    try:
        ws = await asyncio.wait_for(
            websockets.connect(uri, open_timeout=10, ping_interval=None),
            timeout=15)
    except Exception as exc:
        print("[FAIL] connection ws://%s:3000 -- %s: %s"
              % (cfg["host"], type(exc).__name__, exc), flush=True)
        print("TV is off, unreachable, or port 3000 is closed.", flush=True)
        return 3

    ssap = SSAPClient(ws, log)
    pws = None
    try:
        response = await ssap.register(cfg["client_key"])
        ok = response.get("type") == "registered"
        step("SSAP registration", ok, "type=%s" % response.get("type"))
        if not ok:
            return 3

        response = await ssap.request(
            "ssap://com.webos.service.networkinput/getPointerInputSocket", {})
        path = (response.get("payload") or {}).get("socketPath")
        if not step("getPointerInputSocket", bool(path),
                    str(path or response)[:200]):
            return 3

        try:
            pws = await asyncio.wait_for(
                websockets.connect(path, open_timeout=10,
                                   ping_interval=None), timeout=15)
        except Exception as exc:
            step("connect pointer socket", False,
                 "%s: %s" % (type(exc).__name__, exc))
            return 3
        step("connect pointer socket", True, path)

        for frame in move_frames(3, 3, 0):
            await pws.send(serialize_frame(frame))
        step("move +3/+3", True, "2 frames (move + reset)")

        if button:
            await pws.send(serialize_frame(button_frames(button)[0]))
            step("button %s" % button, True, "type:button name:%s" % button)

        if not full:
            print("(safe mode: click/scroll/IME skipped; use --full)",
                  flush=True)
            return 0

        await pws.send(serialize_frame(click_frames()[0]))
        step("click", True, '{"type":"click"}')

        await pws.send(serialize_frame(scroll_frames(0, -1)[0]))
        step("scroll dy=-1", True, '{"type":"scroll","dx":0,"dy":-1}')

        try:
            response = await ssap.request(
                "ssap://com.webos.service.ime/insertText",
                {"text": "", "replace": 0})
            ok = response_error(response) is None
            step("insertText ''", ok, json.dumps(response,
                                                 ensure_ascii=False)[:200])
        except Exception as exc:
            step("insertText ''", False, "%s: %s"
                 % (type(exc).__name__, exc))

        try:
            response = await ssap.request(
                "ssap://com.webos.service.ime/sendEnterKey", {})
            ok = response_error(response) is None
            step("sendEnterKey (ENTER probe)", ok,
                 json.dumps(response, ensure_ascii=False)[:200])
        except Exception as exc:
            step("sendEnterKey (ENTER probe)", False, "%s: %s"
                 % (type(exc).__name__, exc))
    except Exception as exc:
        print("[FAIL] %s: %s" % (type(exc).__name__, exc), flush=True)
        return 3
    finally:
        if pws is not None:
            try:
                await pws.close()
            except Exception:
                pass
        await ssap.close()

    if failures:
        print("self-test finished with %d command failure(s): %s"
              % (len(failures), ", ".join(failures)), flush=True)
    else:
        print("self-test finished: all steps OK", flush=True)
    return 0


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="lgtv-remote",
        description="Pointer, keyboard and remote buttons for LG webOS TVs "
                    "over MQTT.")
    parser.add_argument("--version", action="version",
                        version="%(prog)s " + __version__)
    parser.add_argument("--self-test", action="store_true",
                        help="connect to the TV and test each command type")
    parser.add_argument("--full", action="store_true",
                        help="with --self-test, also test click/scroll/IME "
                             "(may change the TV state)")
    parser.add_argument("--button", default=None, metavar="NAME",
                        help="with --self-test, also send this button "
                             "(e.g. INFO)")
    parser.add_argument("--status", action="store_true",
                        help="read the last retained status from the MQTT "
                             "broker")
    parser.add_argument("--verbose", action="store_true",
                        help="detailed logging on stderr")
    parser.add_argument("--config", default=None,
                        help="alternative configuration file path")
    args = parser.parse_args(argv)

    path = (args.config or os.environ.get("LGTV_REMOTE_CONFIG")
            or DEFAULT_CONFIG)
    try:
        cfg = load_config(path, require_file=bool(args.config))
        if args.button is not None:
            args.button = sanitize_button({"name": args.button})
            if args.button is None:
                raise InvalidConfig("--button: unknown button")
    except InvalidConfig as exc:
        print("FATAL configuration error: %s" % exc, file=sys.stderr)
        return 2

    if args.status:
        return cmd_status(cfg)

    log = Log(cfg["log_file"], verbose=args.verbose)
    if args.self_test:
        return asyncio.run(self_test(cfg, log, full=args.full,
                                     button=args.button))

    try:
        asyncio.run(Daemon(cfg, log).run())
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        log.error("fatal error: %s: %s" % (type(exc).__name__, exc))
        return 1
    return 0
