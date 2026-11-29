# ha-lgtv-remote

Pointer / touchpad, on-screen keyboard, remote buttons, **screen capture** and a
rich **TV state** feed for **LG webOS TVs** in **Home Assistant**, driven over MQTT.

Home Assistant's built-in `webostv` integration can power the TV on/off, change
inputs and send some buttons, but it does not expose the Magic Remote **pointer**
socket nor the **remote keyboard** (IME). This project fills that gap with a small
Python daemon plus three Lovelace cards:

    HA card --mqtt.publish--> MQTT broker --> lgtv-remote daemon --SSAP/ws:3000--> TV

## Features

- **Pointer / touchpad**: move the cursor, click, drag and two-finger scroll
  (`custom:lgtv-touchpad`).
- **Keyboard**: type text into the field currently open on the TV (webOS IME
  `insertText`), plus Backspace and Enter (`custom:lgtv-keyboard`). The card knows
  whether a text field is focused on the TV.
- **Remote buttons**: D-pad, OK, Back, Home, Info, volume, channel, playback, ...
  (`custom:lgtv-remote`).
- **Screen capture**: grabs what is on the TV screen (`ssap://tv/executeOneShot`, a
  1920x1080 JPEG) and publishes it to an MQTT `image` entity; on demand (button) or on
  an interval. All-black captures (typical of DRM-protected apps) are flagged.
- **TV state**: power, foreground app (id + friendly name), volume/mute, sound output,
  external input, live TV channel/program and, optionally, the exact title / episode /
  position from **Jellyfin** when the Jellyfin app is playing. Published as one retained
  JSON document, event-driven through SSAP subscriptions. Handy as context for a voice
  assistant or LLM agent.
- **Home Assistant MQTT discovery** for the screen image, a capture button and sensors.
- Daemon health published as a retained MQTT status; automatic reconnection to the
  TV and to the broker; commands are validated and clamped before being sent.

## Requirements

- An LG webOS TV on the same network (port 3000 reachable) with "LG Connect Apps" /
  mobile connection enabled.
- An MQTT broker that Home Assistant is connected to (e.g. Mosquitto).
- A host to run the daemon: Python 3.11+, `websockets >= 12`, `paho-mqtt >= 2.0`.
  [Pillow](https://pypi.org/project/pillow/) is optional (better black-screen detection;
  without it the JPEG size is used as a heuristic).
- Home Assistant with the MQTT integration (the cards call `mqtt.publish`).

## Install the daemon

```bash
sudo mkdir -p /opt/ha-lgtv-remote
sudo python3 -m venv /opt/ha-lgtv-remote/venv
sudo /opt/ha-lgtv-remote/venv/bin/pip install .          # from a clone of this repo
```

Create the configuration (it contains secrets, keep it `chmod 600`):

```bash
mkdir -p ~/.config
cp examples/config.example.json ~/.config/lgtv-remote.json
chmod 600 ~/.config/lgtv-remote.json
$EDITOR ~/.config/lgtv-remote.json
```

| key | default | meaning |
|---|---|---|
| `host` | (required) | TV IP address or hostname |
| `client_key` | (required) | SSAP client key of an already accepted pairing (see below) |
| `mqtt_host` | (required) | broker host |
| `mqtt_port` | `1883` | broker port |
| `mqtt_username` / `mqtt_password` | `null` | broker credentials, if any |
| `topic_prefix` | `lgtv/input` | MQTT topic prefix; must match the cards |
| `log_file` | `null` | optional rotated log file; by default logs go to stderr/journald |
| `capture_interval_s` | `0` | automatic screen capture interval in seconds (`0` = off, minimum 5) |
| `state_topic` / `screen_topic` | `<base>/state`, `<base>/screen` | override the output topics (`<base>` = prefix without its last level) |
| `discovery` / `discovery_prefix` | `true` / `homeassistant` | publish Home Assistant MQTT discovery |
| `discovery_node_id` / `device_name` | `lgtv_remote` / `LG TV` | discovery node id and HA device name |
| `jellyfin_url` / `jellyfin_api_key` | `null` | optional Jellyfin server and API key for `now_playing` |
| `jellyfin_device` | `null` | DeviceName substring of the TV session; default: match by the TV IP |
| `jellyfin_poll_s` | `10` | Jellyfin polling interval while the Jellyfin app is in the foreground |

Environment variables take precedence over the file: `LGTV_HOST`, `LGTV_CLIENT_KEY`,
`MQTT_HOST`, `MQTT_PORT`, `MQTT_USERNAME`, `MQTT_PASSWORD`, `LGTV_TOPIC_PREFIX`,
`LGTV_REMOTE_LOG`, `LGTV_CAPTURE_INTERVAL`, `JELLYFIN_URL`, `JELLYFIN_API_KEY`. The config path can also be given with `--config` or
`$LGTV_REMOTE_CONFIG` (default `~/.config/lgtv-remote.json`).

Try it before enabling the service:

```bash
/opt/ha-lgtv-remote/venv/bin/lgtv-remote --self-test                  # connect, open pointer, move +3/+3
/opt/ha-lgtv-remote/venv/bin/lgtv-remote --self-test --button INFO    # ... and press one button
/opt/ha-lgtv-remote/venv/bin/lgtv-remote --self-test --full           # + click, scroll, insertText, Enter
/opt/ha-lgtv-remote/venv/bin/lgtv-remote --status                     # retained status from the broker
```

Run as a service (`systemd/lgtv-remote.service` is a template; the instance name is
the Linux user that runs the daemon and owns the config file):

```bash
sudo cp systemd/lgtv-remote.service /etc/systemd/system/lgtv-remote@.service
sudo systemctl daemon-reload
sudo systemctl enable --now lgtv-remote@$USER
journalctl -u lgtv-remote@$USER -f
```

Secrets can alternatively go into `/etc/default/lgtv-remote` (`KEY=value` lines, read by
`EnvironmentFile=`). If you set `log_file`, add a matching `ReadWritePaths=` to the unit,
because it runs with `ProtectSystem=strict`.

## Getting the client key

The daemon needs the `client-key` of a pairing that the TV has already accepted.

1. **From Home Assistant's `webostv` integration** (easiest). If the TV is already set up
   there, the key is stored in `<ha-config>/.storage/core.config_entries`, in the entry
   whose `"domain"` is `"webostv"`, as `data.client_secret`:

   ```bash
   python3 - <<'PY'
   import json
   entries = json.load(open("/config/.storage/core.config_entries"))["data"]["entries"]
   for e in entries:
       if e["domain"] == "webostv":
           print(e["data"]["host"], e["data"]["client_secret"])
   PY
   ```

2. **Pair manually.** Install [`aiowebostv`](https://pypi.org/project/aiowebostv/) in a
   scratch virtualenv and accept the prompt that appears on the TV:

   ```bash
   python3 - <<'PY'
   import asyncio
   from aiowebostv import WebOsClient

   async def main():
       client = WebOsClient("192.168.1.50")      # your TV
       await client.connect()                     # accept the pairing prompt on the TV
       print("client key:", client.client_key)
       await client.disconnect()

   asyncio.run(main())
   PY
   ```

Treat the key like a password: anyone who has it can control the TV.

## MQTT topics

All topics live under `topic_prefix` (default `lgtv/input`). Payloads are JSON objects.

| topic | payload | effect |
|---|---|---|
| `move` | `{"dx":-40..40,"dy":-40..40,"drag":0\|1}` | move the cursor |
| `click` | `{}` | click |
| `scroll` | `{"dx":0,"dy":-3..3}` | scroll |
| `button` | `{"name":"UP"}` (UP, DOWN, LEFT, RIGHT, ENTER, BACK, HOME, MENU, INFO, VOLUMEUP, MUTE, CHANNELUP, PLAY, PAUSE, ...) | press a remote key |
| `text` | `{"text":"..."}` (up to 512 chars) | type into the open text field (IME `insertText`) |
| `key` | `{"key":"BACKSPACE"\|"ENTER"}` | `deleteCharacters` / `sendEnterKey` (falls back to the ENTER button) |
| `status` (published, retained) | `{"ok","tv_ws","pointer","keyboard","host","ts"}` | daemon health |
| `keyboard` (published, retained) | `{"focus":bool,"ts"}` | a text field is open on the TV |
| `error` (published) | `{"error","command","ts"}` | command failure |
| `capture` | `{}` | capture the TV screen |

Output topics outside the prefix (`<base>` is the prefix without its last level, so
`lgtv/input` gives `lgtv`):

| topic | payload |
|---|---|
| `<base>/screen/image` (retained) | raw JPEG bytes |
| `<base>/screen/meta` (retained) | `{"ok","ts","time","trigger","app_id","app_name","error","bytes","width","height","black","black_method","drm_suspected"}` |
| `<base>/state` (retained, on change) | `{"connected","power","app_id","app_name","media_state","title","volume","muted","sound_output","input","channel","program","now_playing","ts"}` |

Example `lgtv/state` while the Jellyfin app plays an episode:

```json
{"connected": true, "power": "Active", "app_id": "org.jellyfin.webos",
 "app_name": "Jellyfin", "media_state": "playing", "title": "Show S01E02 — Pilot",
 "volume": 12, "muted": false, "sound_output": "tv_speaker", "input": null,
 "channel": null, "program": null,
 "now_playing": {"source": "jellyfin", "type": "Episode", "title": "Show S01E02 — Pilot",
   "series": "Show", "season": 1, "episode": 2, "position_s": 600, "duration_s": 2600,
   "paused": false, "...": "..."},
 "ts": 1767312000}
```

### Home Assistant entities (MQTT discovery)

With `device_name` `LG TV` the daemon creates: `image.lg_tv_tv_screen` (TV screen),
`button.lg_tv_capture_screen`, and the sensors `lg_tv_current_app`, `lg_tv_now_playing`,
`lg_tv_media_state`, `lg_tv_tv_state` (the full state JSON as attributes) and
`lg_tv_last_capture` (capture metadata as attributes).

### What webOS exposes (tested on webOS 4.5)

| SSAP endpoint | works | gives |
|---|---|---|
| `tv/executeOneShot` | yes | `imageUri` of a 1920x1080 JPEG served by the TV on port 3000 |
| `com.webos.applicationManager/getForegroundAppInfo` | yes, subscribable | foreground `appId` |
| `com.webos.applicationManager/listApps`, `listLaunchPoints` | yes | app ids and titles |
| `com.webos.media/getForegroundAppInfo` | no on 4.5 (404; webOS 5+) | media pipeline play state |
| `audio/getVolume`, `audio/getStatus` | yes, subscribable | volume and mute |
| `com.webos.service.apiadapter/audio/getSoundOutput` | yes, subscribable | sound output |
| `tv/getExternalInputList` | yes | inputs with label, appId and connected flag |
| `tv/getCurrentChannel` / `tv/getChannelProgramInfo` | yes / live TV only | channel and EPG |
| `com.webos.service.tvpower/power/getPowerState` | yes, subscribable | `Active`, `Screen Off`, ... |
| `settings/getSystemSettings` | partial | backlight/contrast/brightness/color; `pictureMode` and `soundMode` refused |
| `com.webos.service.update/getCurrentSWInformation` | no (401) | |

Limitations: on webOS 4.5 there is no media play state over SSAP, so `media_state` only
comes from Jellyfin. For YouTube, the TV's DIAL endpoint (`http://<tv>:36866/apps/YouTube`)
only says whether the app is running; reading the current video would require joining the
YouTube "Lounge" as a remote, which pops a notification on the TV, so it is not done. DRM
apps (Netflix, Disney+, ...) may return a black capture; the meta then has
`"black": true, "drm_suspected": true`.

Quick test without the cards:

```bash
mosquitto_pub -h mqtt.local -t lgtv/input/button -m '{"name":"HOME"}'
mosquitto_pub -h mqtt.local -t lgtv/input/text   -m '{"text":"hello"}'
```

The pointer socket does not speak JSON: it takes **text frames** such as
`type:move\ndx:5\ndy:0\ndown:0\n\n` (the same format `aiowebostv` uses). The daemon
builds these frames for you.

## Lovelace cards

1. Copy `www/lgtv-input-cards.js` to your Home Assistant `config/www/` folder.
2. Settings > Dashboards > three-dots menu > **Resources** > add
   `/local/lgtv-input-cards.js` as a **JavaScript module**.
3. Add the cards to a dashboard (see `examples/dashboard.example.yaml`):

```yaml
type: vertical-stack
cards:
  - type: custom:lgtv-remote
    topic_prefix: lgtv/input
    show_extra: true
  - type: custom:lgtv-touchpad
    topic_prefix: lgtv/input
    sensitivity: 1.6
  - type: custom:lgtv-keyboard
    topic_prefix: lgtv/input
```

`topic_prefix` must equal the daemon's. The status dot and the keyboard hint use
`mqtt/subscribe` over the Home Assistant websocket, which requires an **administrator**
user; for non-admin users the cards still send commands and the dot stays grey.
The card UI is in English, or Portuguese when the browser language is `pt*`.

The screen and state entities need no custom card:

```yaml
type: vertical-stack
cards:
  - type: picture-entity
    entity: image.lg_tv_tv_screen
    show_state: false
  - type: entities
    entities:
      - button.lg_tv_capture_screen
      - sensor.lg_tv_last_capture
      - sensor.lg_tv_current_app
      - sensor.lg_tv_now_playing
      - sensor.lg_tv_media_state
      - sensor.lg_tv_tv_state
```

## Troubleshooting

- **`--self-test` fails to connect**: the TV is off/asleep, on another network/VLAN, or
  port 3000 is closed. Check `nc -vz <tv-ip> 3000`.
- **Registration refused / pairing prompt**: the `client_key` is wrong or was revoked on the
  TV. Re-read it from HA or pair again (see above).
- **Pointer works but typing does nothing**: a text field must be open on the TV. Watch
  `lgtv/input/keyboard` (`focus: true`) or the hint in the keyboard card.
- **Cards show "custom element doesn't exist"**: the resource was not added as a
  *JavaScript module*, or the browser cache is stale (hard refresh).
- **Status dot always grey**: the HA user is not an administrator, or the daemon is not
  publishing (`lgtv-remote --status`).
- **Nothing happens on commands**: the card `topic_prefix` differs from the daemon's, or HA's
  MQTT integration is not connected to the same broker.
- Use `lgtv-remote --verbose` for detailed logs on stderr.

## Development

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python3 -m unittest discover -s tests -v
```

## Em português (resumo)

Daemon Python + 3 cards Lovelace que adicionam ao Home Assistant o touchpad (ponteiro do
Magic Remote), o teclado e os botões do controle de TVs LG webOS, via MQTT, além da captura
da tela (entidade `image`) e de um JSON de estado da TV (app aberto, volume, entrada, canal
e, opcionalmente, o que o Jellyfin está tocando). Instale o
daemon (veja *Install the daemon*), obtenha a `client_key` da integração `webostv`
(`.storage/core.config_entries`, campo `client_secret`) e copie `www/lgtv-input-cards.js` para
`config/www/`, registrando-o como recurso *módulo JavaScript*. Os cards usam português
automaticamente quando o idioma do navegador é `pt*`.

## License

MIT, see [LICENSE](LICENSE).
