"""lgtv-remote: pointer (Magic Remote), keyboard (IME), remote buttons, screen
capture and TV state for LG webOS TVs, driven over MQTT.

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

    capture {}
           -> SSAP ssap://tv/executeOneShot; downloads the JPEG from the TV and
              publishes <base>/screen/image (JPEG bytes, retained) and
              <base>/screen/meta (retained JSON: ok, time, app_id, app_name,
              bytes, width, height, black, drm_suspected, error). <base> is
              the prefix without its last level (lgtv/input -> lgtv).
              "capture_interval_s" > 0 captures automatically.

TV state (retained JSON on <base>/state, published on every change): power,
foreground app (id + name), volume/mute, sound output, external input,
channel/program (live TV) and, with Jellyfin configured and the Jellyfin app
in the foreground, now_playing (title, series, episode, position, duration,
paused). It comes from SSAP subscriptions; only Jellyfin and the EPG are
polled. The daemon also publishes Home Assistant MQTT discovery (image,
capture button and sensors).

Daemon status (retain=True every 30 s and on every transition):
    <prefix>/status
    {"ok": bool, "tv_ws": bool, "pointer": bool, "keyboard": bool|null,
     "host": "...", "ts": <epoch>}

Configuration: JSON file (--config, $LGTV_REMOTE_CONFIG or
~/.config/lgtv-remote.json) and/or environment variables, which take
precedence:
    LGTV_HOST, LGTV_CLIENT_KEY, MQTT_HOST, MQTT_PORT, MQTT_USERNAME,
    MQTT_PASSWORD, LGTV_TOPIC_PREFIX, LGTV_REMOTE_LOG, LGTV_CAPTURE_INTERVAL,
    JELLYFIN_URL, JELLYFIN_API_KEY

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
    "LGTV_CAPTURE_INTERVAL": "capture_interval_s",
    "JELLYFIN_URL": "jellyfin_url",
    "JELLYFIN_API_KEY": "jellyfin_api_key",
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
    "capture_interval_s": 0,      # 0 = automatic capture disabled
    "state_topic": None,          # default <base>/state
    "screen_topic": None,         # default <base>/screen
    "discovery": True,
    "discovery_prefix": "homeassistant",
    "discovery_node_id": "lgtv_remote",
    "device_name": "LG TV",
    "jellyfin_url": None,         # optional: title/position from Jellyfin
    "jellyfin_api_key": None,
    "jellyfin_device": None,      # DeviceName substring; default: TV IP
    "jellyfin_poll_s": 10,
}
CAPTURE_INTERVAL_MIN = 5
PROGRAM_INTERVAL = 60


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
# screen capture and TV state (pure, testable without network)
# --------------------------------------------------------------------------

APP_JELLYFIN = "org.jellyfin.webos"
APP_LIVETV = "com.webos.app.livetv"
FIXED_APP_NAMES = {APP_LIVETV: "Live TV"}
CAPTURE_MAX_BYTES = 8 * 1024 * 1024
BLACK_THRESHOLD = 16          # max luminance (0..255) for a "black screen"
BLACK_BYTES_PER_PIXEL = 0.01  # heuristic without Pillow: nearly empty JPEG
TICKS_PER_SECOND = 10_000_000

try:  # Pillow is optional: without it black detection uses the JPEG size
    from PIL import Image as _PIL_IMAGE
except ImportError:  # pragma: no cover - depends on the environment
    _PIL_IMAGE = None


def output_topics(cfg):
    """Topics outside the command prefix: TV state and screen image.

    Default: the "base" is the prefix without its last level
    (lgtv/input -> lgtv): <base>/state, <base>/screen/image, <base>/screen/meta.
    """
    prefix = cfg["topic_prefix"].rstrip("/")
    base = prefix.rsplit("/", 1)[0] if "/" in prefix else prefix
    state = (cfg.get("state_topic") or base + "/state").rstrip("/")
    screen = (cfg.get("screen_topic") or base + "/screen").rstrip("/")
    return {"state": state, "image": screen + "/image",
            "meta": screen + "/meta"}


def capture_uri(response, host):
    """Extract and validate executeOneShot's imageUri (plain http, TV only)."""
    payload = response.get("payload") if isinstance(response, dict) else None
    uri = payload.get("imageUri") if isinstance(payload, dict) else None
    if not isinstance(uri, str) or not uri:
        return None
    from urllib.parse import urlsplit
    parts = urlsplit(uri)
    if parts.scheme != "http" or parts.hostname != host:
        return None
    return uri


def jpeg_size(data):
    """(width, height) read from the JPEG SOF marker, or None."""
    if not isinstance(data, (bytes, bytearray)) or data[:2] != b"\xff\xd8":
        return None
    i = 2
    while i + 9 < len(data):
        if data[i] != 0xFF:
            i += 1
            continue
        marker = data[i + 1]
        if marker in (0xD8, 0x01) or 0xD0 <= marker <= 0xD7:
            i += 2
            continue
        length = int.from_bytes(data[i + 2:i + 4], "big")
        if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9,
                      0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
            height = int.from_bytes(data[i + 5:i + 7], "big")
            width = int.from_bytes(data[i + 7:i + 9], "big")
            return width, height
        i += 2 + length
    return None


def is_black(data, pil=None, threshold=BLACK_THRESHOLD):
    """Detect an all-black capture (what DRM-protected apps usually yield).

    Returns (black: bool|None, method). With Pillow it checks the maximum
    luminance of a downscaled image; without it, a JPEG under 0.01
    byte/pixel counts as black (heuristic). None when it cannot tell.
    """
    pil = _PIL_IMAGE if pil is None else pil
    if not data:
        return None, "empty"
    if pil is not False and pil is not None:
        try:
            import io
            with pil.open(io.BytesIO(data)) as img:
                img.draft("L", (img.width // 8 or 1, img.height // 8 or 1))
                gray = img.convert("L")
                gray.thumbnail((160, 90))
                _low, high = gray.getextrema()
            return high <= threshold, "luminance"
        except Exception:
            pass
    dims = jpeg_size(data)
    if not dims or not dims[0] or not dims[1]:
        return None, "unknown"
    return len(data) < dims[0] * dims[1] * BLACK_BYTES_PER_PIXEL, "size"


def build_meta(ok, ts, app_id=None, app_name=None, trigger="manual",
               error=None, size=None, dims=None, black=None, method=None):
    """Object published on <base>/screen/meta for every capture attempt."""
    return {
        "ok": bool(ok),
        "ts": int(ts),
        "time": datetime.fromtimestamp(int(ts)).astimezone().isoformat(
            timespec="seconds"),
        "trigger": trigger,
        "app_id": app_id,
        "app_name": app_name,
        "error": None if error is None else str(error),
        "bytes": size,
        "width": dims[0] if dims else None,
        "height": dims[1] if dims else None,
        "black": black,
        "black_method": method,
        "drm_suspected": bool(ok and black),
    }


def app_names(apps_response=None, launch_response=None, inputs=None):
    """Build {appId: name} from listApps, listLaunchPoints and the inputs."""
    names = dict(FIXED_APP_NAMES)
    for response, list_key in ((apps_response, "apps"),
                               (launch_response, "launchPoints")):
        payload = (response or {}).get("payload") if isinstance(
            response, dict) else None
        for item in (payload or {}).get(list_key) or []:
            if isinstance(item, dict) and item.get("id") and item.get("title"):
                names[str(item["id"])] = str(item["title"])
    for entry in inputs or []:
        if entry.get("app_id") and entry.get("label"):
            names[entry["app_id"]] = entry["label"]
    return names


def external_inputs(response):
    """tv/getExternalInputList as a list of id, label, app_id, connected."""
    payload = (response or {}).get("payload") if isinstance(response,
                                                            dict) else None
    out = []
    for d in (payload or {}).get("devices") or []:
        if isinstance(d, dict) and d.get("id"):
            out.append({"id": d.get("id"), "label": d.get("label"),
                        "app_id": d.get("appId"),
                        "connected": bool(d.get("connected"))})
    return out


def _session_ip(endpoint):
    text = str(endpoint or "").strip()
    if text.startswith("::ffff:"):
        text = text[7:]
    if text.startswith("[") and "]" in text:
        return text[1:text.index("]")]
    if text.count(":") == 1:
        text = text.split(":", 1)[0]
    return text


def _seconds(ticks):
    value = _number(ticks)
    return None if value is None else int(value // TICKS_PER_SECOND)


def item_title(item):
    """Human-readable title of a Jellyfin NowPlayingItem."""
    name = item.get("Name") or ""
    kind = item.get("Type")
    if kind == "Episode" and item.get("SeriesName"):
        season, episode = item.get("ParentIndexNumber"), item.get(
            "IndexNumber")
        sxe = ""
        if isinstance(season, int) and isinstance(episode, int):
            sxe = " S%02dE%02d" % (season, episode)
        return ("%s%s — %s" % (item["SeriesName"], sxe, name)).strip(" —")
    if kind == "Movie" and item.get("ProductionYear"):
        return "%s (%s)" % (name, item["ProductionYear"])
    if kind == "Audio" and item.get("Artists"):
        return "%s — %s" % (", ".join(map(str, item["Artists"])), name)
    return name or None


def jellyfin_now_playing(sessions, tv_host, device=None):
    """Jellyfin session playing on the TV -> now_playing dict, or None.

    The TV session is matched by IP (RemoteEndPoint == TV host), by a
    configurable DeviceName substring, or by a webOS client.
    """
    if not isinstance(sessions, list):
        return None
    matches = []
    for s in sessions:
        if not isinstance(s, dict) or not isinstance(
                s.get("NowPlayingItem"), dict):
            continue
        device_name = str(s.get("DeviceName") or "").lower()
        client = str(s.get("Client") or "").lower()
        if device:
            match = device.lower() in device_name
        else:
            match = (_session_ip(s.get("RemoteEndPoint")) == tv_host
                     or "webos" in client or "webos" in device_name)
        if match:
            matches.append(s)
    if not matches:
        return None
    matches.sort(key=lambda s: str(s.get("LastActivityDate") or ""),
                 reverse=True)
    s = matches[0]
    item = s["NowPlayingItem"]
    play = s.get("PlayState") if isinstance(s.get("PlayState"), dict) else {}
    return {
        "source": "jellyfin",
        "type": item.get("Type"),
        "title": item_title(item),
        "name": item.get("Name"),
        "series": item.get("SeriesName"),
        "season": item.get("ParentIndexNumber"),
        "episode": item.get("IndexNumber"),
        "year": item.get("ProductionYear"),
        "item_id": item.get("Id"),
        "position_s": _seconds(play.get("PositionTicks")),
        "duration_s": _seconds(item.get("RunTimeTicks")),
        "paused": bool(play.get("IsPaused")),
        "device": s.get("DeviceName"),
    }


def current_program(response, now=None):
    """Program on air from tv/getChannelProgramInfo, or None."""
    payload = (response or {}).get("payload") if isinstance(response,
                                                            dict) else None
    programs = (payload or {}).get("programList") or []
    if not programs:
        return None
    chosen = programs[0]
    if now is not None:
        for p in programs:
            start = str(p.get("localStartTime") or p.get("startTime") or "")
            end = str(p.get("localEndTime") or p.get("endTime") or "")
            if start and end and start <= now <= end:
                chosen = p
                break
    return {"title": chosen.get("programName"),
            "description": chosen.get("description"),
            "start": chosen.get("localStartTime") or chosen.get("startTime"),
            "end": chosen.get("localEndTime") or chosen.get("endTime")}


class TVState:
    """Aggregates what is known about the TV into the <base>/state JSON."""

    def __init__(self):
        self.connected = False
        self.power = None
        self.app_id = None
        self.volume = None
        self.muted = None
        self.sound_output = None
        self.channel = None
        self.program = None
        self.now_playing = None
        self.names = dict(FIXED_APP_NAMES)
        self.inputs = []

    # -- events (each one receives the whole SSAP message) ------------------
    @staticmethod
    def _payload(message):
        if not isinstance(message, dict) or response_error(message):
            return None
        payload = message.get("payload")
        return payload if isinstance(payload, dict) else None

    def apply_app(self, message):
        p = self._payload(message)
        if p is None or "appId" not in p:
            return
        new = p.get("appId") or None
        if new != self.app_id:
            if new != APP_JELLYFIN:
                self.now_playing = None
            if new != APP_LIVETV:
                self.channel = None
                self.program = None
        self.app_id = new

    def apply_power(self, message):
        p = self._payload(message)
        if p is not None and p.get("state"):
            self.power = str(p["state"])

    def apply_volume(self, message):
        p = self._payload(message)
        if p is None:
            return
        volume = p.get("volume")
        if isinstance(p.get("volumeStatus"), dict):  # webOS 5+ format
            volume = p["volumeStatus"].get("volume", volume)
            p = dict(p, muted=p["volumeStatus"].get("muteStatus"))
        if isinstance(volume, (int, float)) and not isinstance(volume, bool):
            self.volume = int(volume)
        muted = p.get("muted", p.get("mute"))
        if isinstance(muted, bool):
            self.muted = muted

    def apply_sound_output(self, message):
        p = self._payload(message)
        if p is not None and p.get("soundOutput"):
            self.sound_output = str(p["soundOutput"])

    def apply_channel(self, message):
        p = self._payload(message)
        if p is None:
            return
        if p.get("channelId") or p.get("channelNumber"):
            new = {"number": p.get("channelNumber"),
                   "name": p.get("channelName"),
                   "id": p.get("channelId")}
            if new != self.channel:
                self.program = None
            self.channel = new
        else:
            self.channel = None
            self.program = None

    def disconnect(self):
        self.connected = False
        self.power = "Off"
        self.app_id = None
        self.channel = None
        self.program = None
        self.now_playing = None

    # -- reading --------------------------------------------------------
    def app_name(self):
        if not self.app_id:
            return None
        if self.app_id in self.names:
            return self.names[self.app_id]
        entry = self.current_input()
        return (entry or {}).get("label") or self.app_id

    def current_input(self):
        for e in self.inputs:
            if self.app_id and e.get("app_id") == self.app_id:
                return {"id": e["id"], "label": e.get("label")}
        return None

    def media_state(self):
        if self.now_playing:
            return "paused" if self.now_playing.get("paused") else "playing"
        return None

    def title(self):
        if self.now_playing and self.now_playing.get("title"):
            return self.now_playing["title"]
        if self.program and self.program.get("title"):
            return self.program["title"]
        return None

    def snapshot(self, ts):
        return {
            "connected": bool(self.connected),
            "power": self.power,
            "app_id": self.app_id,
            "app_name": self.app_name(),
            "media_state": self.media_state(),
            "title": self.title(),
            "volume": self.volume,
            "muted": self.muted,
            "sound_output": self.sound_output,
            "input": self.current_input(),
            "channel": self.channel,
            "program": self.program,
            "now_playing": self.now_playing,
            "ts": int(ts),
        }


def discovery_configs(cfg, topics, version=None):
    """[(topic, config)] for Home Assistant MQTT discovery."""
    prefix = cfg["topic_prefix"].rstrip("/")
    disc = (cfg.get("discovery_prefix") or "homeassistant").rstrip("/")
    node = cfg.get("discovery_node_id") or "lgtv_remote"
    device = {"identifiers": [node],
              "name": cfg.get("device_name") or "LG TV",
              "manufacturer": "LG", "model": "webOS",
              "sw_version": version or __version__}
    availability = [{"topic": prefix + "/status",
                     "value_template":
                         "{{ 'online' if value_json.ok else 'offline' }}"}]
    state = topics["state"]
    items = [
        ("image", "screen", {
            "name": "TV screen", "image_topic": topics["image"],
            "content_type": "image/jpeg", "icon": "mdi:television"}),
        ("button", "capture", {
            "name": "Capture screen", "command_topic": prefix + "/capture",
            "payload_press": "{}", "icon": "mdi:camera",
            "availability": availability}),
        ("sensor", "app", {
            "name": "Current app", "state_topic": state,
            "icon": "mdi:application",
            "value_template": "{% if not value_json.connected %}off"
                              "{% else %}{{ value_json.app_name or "
                              "value_json.app_id or '—' }}{% endif %}"}),
        ("sensor", "title", {
            "name": "Now playing", "state_topic": state,
            "icon": "mdi:play-box-outline",
            "value_template": "{{ (value_json.title or '—')[:250] }}"}),
        ("sensor", "media_state", {
            "name": "Media state", "state_topic": state,
            "icon": "mdi:play-pause",
            "value_template": "{{ value_json.media_state or 'unknown' }}"}),
        ("sensor", "state", {
            "name": "TV state", "state_topic": state,
            "json_attributes_topic": state, "icon": "mdi:code-json",
            "value_template": "{{ value_json.power or 'Off' }}"}),
        ("sensor", "capture_time", {
            "name": "Last capture", "state_topic": topics["meta"],
            "json_attributes_topic": topics["meta"],
            "device_class": "timestamp", "icon": "mdi:camera-timer",
            "value_template": "{{ value_json.time }}"}),
    ]
    out = []
    for component, object_id, config in items:
        config = dict(config)
        config["unique_id"] = "%s_%s" % (node, object_id)
        config["device"] = device
        out.append(("%s/%s/%s/%s/config" % (disc, component, node, object_id),
                    config))
    return out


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
        self.topics = output_topics(cfg)
        self.state = TVState()
        self._last_state = None
        self._capture_lock = None
        self.download = self.download_http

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
        self.publish_discovery()
        self.publish_state(force=True)

    def _mqtt_disconnected(self, client, userdata, flags, reason_code,
                           properties):
        if self.mqtt_ok:
            self.log.warning("MQTT: disconnected (%s); reconnecting with backoff"
                             % reason_code)
        self.mqtt_ok = False

    def _mqtt_message(self, client, userdata, message):
        topic = message.topic
        if topic in (self.status_topic, self.error_topic,
                     self.keyboard_topic) or topic in self.topics.values():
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

    def _publish(self, topic, payload, retain=False):
        if self.mqtt is None or not self.mqtt_ok:
            return False
        try:
            self.mqtt.publish(topic, payload, qos=0, retain=retain)
            return True
        except Exception as exc:
            self.log.debug("MQTT: failed to publish %s: %s" % (topic, exc))
            return False

    def publish_discovery(self):
        if not self.cfg.get("discovery", True):
            return
        for topic, config in discovery_configs(self.cfg, self.topics):
            self._publish(topic, json.dumps(config, ensure_ascii=False),
                          retain=True)

    # -- TV state ----------------------------------------------------------
    def publish_state(self, force=False):
        """Publish <base>/state (retained) when something changed."""
        snap = self.state.snapshot(time.time())
        key = json.dumps(dict(snap, ts=0), sort_keys=True, ensure_ascii=False)
        if not force and key == self._last_state:
            return False
        self._last_state = key
        self._publish(self.topics["state"],
                      json.dumps(snap, ensure_ascii=False), retain=True)
        self.log.debug("state: %s" % key)
        return True

    def _state_event(self, apply):
        def callback(message):
            app_before = self.state.app_id
            apply(message)
            self.publish_state()
            if self.state.app_id != app_before:
                self.log.info("TV: foreground app: %s"
                              % (self.state.app_name() or "-"))
                if self.loop is not None:
                    self.loop.create_task(self.refresh_extras())
        return callback

    async def refresh_extras(self):
        """Data that depends on the current app (Jellyfin, live TV EPG)."""
        try:
            await self.refresh_jellyfin()
            await self.refresh_program()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.log.debug("extras: %s: %s" % (type(exc).__name__, exc))
        self.publish_state()

    def fetch_jellyfin(self):
        """GET Jellyfin /Sessions (blocking; runs in a thread)."""
        import urllib.request
        url = self.cfg["jellyfin_url"].rstrip("/") + \
            "/Sessions?ActiveWithinSeconds=900"
        request = urllib.request.Request(url, headers={
            "Authorization": 'MediaBrowser Token="%s"'
                             % self.cfg["jellyfin_api_key"],
            "Accept": "application/json"})
        with urllib.request.urlopen(request, timeout=8) as r:
            return json.loads(r.read(4 * 1024 * 1024).decode("utf-8"))

    async def refresh_jellyfin(self):
        if self.state.app_id != APP_JELLYFIN:
            self.state.now_playing = None
            return
        if not (self.cfg.get("jellyfin_url")
                and self.cfg.get("jellyfin_api_key")):
            return
        try:
            sessions = await asyncio.to_thread(self.fetch_jellyfin)
        except Exception as exc:
            self.log.debug("Jellyfin: %s: %s" % (type(exc).__name__, exc))
            return
        self.state.now_playing = jellyfin_now_playing(
            sessions, self.cfg["host"], self.cfg.get("jellyfin_device"))

    async def refresh_program(self):
        if self.state.app_id != APP_LIVETV or self.ssap is None:
            self.state.program = None
            return
        try:
            response = await self.ssap.request(
                "ssap://tv/getChannelProgramInfo", {}, timeout=8)
        except Exception as exc:
            self.log.debug("program: %s" % exc)
            return
        if response_error(response) is None:
            self.state.program = current_program(
                response, datetime.now().strftime("%Y,%m,%d,%H,%M,%S"))

    async def periodic_state(self):
        """Light polling only for what has no subscription (Jellyfin, EPG)."""
        last_program = 0.0
        while True:
            await asyncio.sleep(max(2, int(self.cfg.get("jellyfin_poll_s")
                                           or 10)))
            if not self.tv_ws_ok:
                continue
            if self.state.app_id == APP_JELLYFIN:
                await self.refresh_jellyfin()
            elif self.state.app_id == APP_LIVETV and \
                    time.monotonic() - last_program >= PROGRAM_INTERVAL:
                last_program = time.monotonic()
                await self.refresh_program()
            self.publish_state()

    async def load_catalog(self, ssap):
        """App names and external inputs (once per connection)."""
        responses = {}
        for key, uri in (("apps", "com.webos.applicationManager/listApps"),
                         ("launch",
                          "com.webos.applicationManager/listLaunchPoints"),
                         ("inputs", "tv/getExternalInputList")):
            try:
                responses[key] = await ssap.request(uri, {}, timeout=10)
            except Exception as exc:
                self.log.warning("TV: %s unavailable: %s" % (uri, exc))
        self.state.inputs = external_inputs(responses.get("inputs"))
        self.state.names = app_names(responses.get("apps"),
                                     responses.get("launch"),
                                     self.state.inputs)

    async def subscribe_state(self, ssap):
        for uri, apply in (
                ("com.webos.service.tvpower/power/getPowerState",
                 self.state.apply_power),
                ("com.webos.applicationManager/getForegroundAppInfo",
                 self.state.apply_app),
                ("audio/getVolume", self.state.apply_volume),
                ("com.webos.service.apiadapter/audio/getSoundOutput",
                 self.state.apply_sound_output),
                ("tv/getCurrentChannel", self.state.apply_channel)):
            callback = self._state_event(apply)
            try:
                response = await ssap.subscribe(uri, callback)
                callback(response)
            except Exception as exc:
                self.log.warning("TV: subscription %s unavailable: %s"
                                 % (uri, exc))

    # -- screen capture --------------------------------------------------
    def download_http(self, uri):
        """Download the JPEG from the TV (blocking; runs in a thread)."""
        import urllib.request
        with urllib.request.urlopen(uri, timeout=10) as r:
            data = r.read(CAPTURE_MAX_BYTES + 1)
        if len(data) > CAPTURE_MAX_BYTES:
            raise ValueError("capture larger than %d bytes" % CAPTURE_MAX_BYTES)
        return data

    async def capture(self, trigger="manual"):
        """executeOneShot -> download the JPEG -> publish image and meta."""
        if self._capture_lock is None:
            self._capture_lock = asyncio.Lock()
        async with self._capture_lock:
            ts = time.time()
            app_id, app_name = self.state.app_id, self.state.app_name()
            try:
                response = await self.ssap_request(
                    "ssap://tv/executeOneShot", {})
                uri = capture_uri(response, self.cfg["host"])
                if uri is None:
                    raise RuntimeError("imageUri missing or not on the TV: "
                                       "%.160s" % json.dumps(
                                           response, ensure_ascii=False))
                data = await asyncio.to_thread(self.download, uri)
                if not data:
                    raise RuntimeError("empty capture")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error = exc if isinstance(exc, (RuntimeError,
                                                ConnectionError)) \
                    else "%s: %s" % (type(exc).__name__, exc)
                meta = build_meta(False, ts, app_id, app_name, trigger,
                                  error=error)
                self.log.warning("capture (%s): %s" % (trigger, meta["error"]))
                self._publish(self.topics["meta"],
                              json.dumps(meta, ensure_ascii=False),
                              retain=True)
                return meta
            black, method = is_black(data)
            meta = build_meta(True, ts, app_id, app_name, trigger,
                              size=len(data), dims=jpeg_size(data),
                              black=black, method=method)
            self._publish(self.topics["image"], data, retain=True)
            self._publish(self.topics["meta"],
                          json.dumps(meta, ensure_ascii=False), retain=True)
            self.log.info("capture (%s): %d bytes, app %s%s"
                          % (trigger, len(data), app_name or "-",
                             ", BLACK SCREEN (DRM?)" if black else ""))
            return meta

    async def periodic_capture(self):
        interval = int(self.cfg.get("capture_interval_s") or 0)
        if interval <= 0:
            return
        while True:
            await asyncio.sleep(interval)
            if self.tv_ws_ok and self.state.power in (None, "Active"):
                await self.capture("auto")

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
                self.state.disconnect()
                self.publish_state()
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
        ws = await websockets.connect(uri, open_timeout=10, ping_interval=None,
                                      max_size=8 * 1024 * 1024)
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
        self.state.connected = True
        await self.load_catalog(ssap)
        await self.subscribe_state(ssap)
        await self.refresh_extras()
        self.publish_state(force=True)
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

        elif sub == "capture":
            await self.capture("manual")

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
            asyncio.create_task(self.periodic_state(), name="state"),
            asyncio.create_task(self.periodic_capture(), name="capture"),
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

    for key in ("mqtt_username", "mqtt_password", "jellyfin_url",
                "jellyfin_api_key", "jellyfin_device", "state_topic",
                "screen_topic"):
        if cfg.get(key) is not None and not isinstance(cfg[key], str):
            raise InvalidConfig("'%s' must be a string" % key)

    for key, minimum in (("capture_interval_s", CAPTURE_INTERVAL_MIN),
                         ("jellyfin_poll_s", 2)):
        try:
            value = int(cfg[key])
        except (TypeError, ValueError):
            raise InvalidConfig("'%s' must be an integer" % key)
        if value < 0 or (key == "capture_interval_s" and 0 < value < minimum) \
                or (key != "capture_interval_s" and value < minimum):
            raise InvalidConfig("'%s' invalid (0 or >= %d)" % (key, minimum))
        cfg[key] = value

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
