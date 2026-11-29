/*
 * lgtv-input-cards.js (v1.1.0) — custom:lgtv-touchpad, custom:lgtv-keyboard and
 * custom:lgtv-remote cards for Home Assistant.
 *
 * They publish, via mqtt.publish, the commands consumed by the lgtv-remote
 * daemon, all under <topic_prefix> (card option; default "lgtv/input"):
 *   <p>/move   {"dx":-40..40,"dy":-40..40,"drag":0|1}
 *   <p>/click  {}
 *   <p>/scroll {"dx":0,"dy":-3..3}
 *   <p>/text   {"text":"..."}   (<= 512 chars)
 *   <p>/key    {"key":"BACKSPACE"|"ENTER"}
 *   <p>/button {"name":"UP"|"DOWN"|"LEFT"|"RIGHT"|"ENTER"|"BACK"|"HOME"|...}
 * State (retained, read with mqtt/subscribe — requires an admin user in HA):
 *   <p>/status {"ok","tv_ws","pointer","keyboard",...}
 *   <p>/keyboard {"focus": bool}
 * No external dependencies, no build step.
 * UI language: English, or Portuguese when the browser language is pt*.
 */

const LGTV_PREFIX = "lgtv/input";
const MOVE_INTERVAL_MS = 40; // ~25/s
const TAP_MAX_PX = 8;
const TAP_MAX_MS = 350;
const SCROLL_PX_PER_STEP = 18;

const I18N = {
  en: {
    touchpad: "Touchpad",
    keyboard: "Keyboard",
    remote: "Remote",
    unknown: "daemon state unknown",
    connected: "lgtv-remote connected to the TV",
    disconnected: "lgtv-remote has no connection to the TV",
    padHint: "tap to click · drag to move · two fingers to scroll",
    kbPlaceholder: "Text to send to the TV",
    kbHint: "type while a text field is open on the TV",
    kbFocus: "text field open on the TV — go ahead and type",
    kbNoFocus: "open a text field on the TV to type",
    send: "Send",
    bksp: "Delete on the TV",
    enter: "Enter on the TV",
    info: "Info", ok: "OK", back: "Back", home: "Home",
    volDown: "Vol −", mute: "Mute", volUp: "Vol +",
    chDown: "Ch −", settings: "Settings", chUp: "Ch +",
    rewind: "Rewind", play: "Play", pause: "Pause",
    forward: "Forward", exit: "Exit", qmenu: "Quick menu",
    padDesc: "LG TV pointer via lgtv-remote (MQTT)",
    kbDesc: "Type on the LG TV via lgtv-remote (MQTT)",
    remoteDesc: "D-pad and buttons for the LG TV via lgtv-remote (MQTT)",
  },
  pt: {
    touchpad: "Touchpad",
    keyboard: "Teclado",
    remote: "Controle",
    unknown: "estado do daemon desconhecido",
    connected: "lgtv-remote conectado à TV",
    disconnected: "lgtv-remote sem conexão com a TV",
    padHint: "toque para clicar · arraste para mover · dois dedos para rolar",
    kbPlaceholder: "Texto para a TV",
    kbHint: "digite com um campo de texto aberto na TV",
    kbFocus: "campo de texto aberto na TV — pode digitar",
    kbNoFocus: "abra um campo de texto na TV para digitar",
    send: "Enviar",
    bksp: "Apagar na TV",
    enter: "Enter na TV",
    info: "Info", ok: "OK", back: "Voltar", home: "Início",
    volDown: "Vol −", mute: "Mudo", volUp: "Vol +",
    chDown: "Canal −", settings: "Ajustes", chUp: "Canal +",
    rewind: "Retroceder", play: "Play", pause: "Pausa",
    forward: "Avançar", exit: "Sair", qmenu: "Menu rápido",
    padDesc: "Ponteiro da TV LG via lgtv-remote (MQTT)",
    kbDesc: "Digita na TV LG via lgtv-remote (MQTT)",
    remoteDesc: "D-pad e botões da TV LG via lgtv-remote (MQTT)",
  },
};

function t(key) {
  const lang = ((typeof navigator !== "undefined" && navigator.language) || "en").toLowerCase();
  const table = lang.startsWith("pt") ? I18N.pt : I18N.en;
  return table[key] || I18N.en[key] || key;
}

const clamp = (v, lim) => Math.max(-lim, Math.min(lim, Math.round(v)));

function publish(hass, topic, obj, prefix) {
  if (!hass) return;
  hass
    .callService("mqtt", "publish", {
      topic: `${prefix || LGTV_PREFIX}/${topic}`,
      payload: JSON.stringify(obj),
    })
    .catch((e) => console.warn("lgtv-remote:", topic, e));
}

const BASE_CSS = `
  :host { display: block; }
  ha-card { padding: 12px 14px 14px; }
  .head { display: flex; align-items: center; gap: 8px; margin-bottom: 10px;
          font-weight: 500; color: var(--primary-text-color); }
  .head ha-icon { --mdc-icon-size: 20px; color: var(--secondary-text-color); }
  .dot { width: 8px; height: 8px; border-radius: 50%; margin-left: auto;
         background: var(--disabled-text-color, #9e9e9e); transition: background .15s; }
  .dot.ok { background: var(--success-color, #43a047); }
  .dot.warn { background: var(--warning-color, #ffa000); }
  .hint { font-size: 12px; color: var(--secondary-text-color); opacity: .75;
          margin-top: 8px; text-align: center; }
`;

/* Subscribe to an MQTT topic over the HA websocket; returns a promise of the unsubscribe function. */
function subscribeTopic(hass, topic, cb) {
  try {
    return hass.connection
      .subscribeMessage((msg) => {
        let data = null;
        try { data = JSON.parse(msg.payload); } catch (e) { /* ignore */ }
        if (data) cb(data);
      }, { type: "mqtt/subscribe", topic })
      .catch(() => null);
  } catch (e) {
    return Promise.resolve(null);
  }
}

function applyStatusDot(dot, st) {
  if (!dot) return;
  const ok = !!(st.ok && st.tv_ws);
  dot.classList.toggle("ok", ok);
  dot.classList.toggle("warn", !ok);
  dot.title = ok ? t("connected") : t("disconnected");
}

/* Common base: config, hass, subscriptions tied to the element lifecycle. */
class LgtvBase extends HTMLElement {
  static getStubConfig() {
    return { topic_prefix: LGTV_PREFIX };
  }

  setConfig(config) {
    this._config = { topic_prefix: LGTV_PREFIX, ...this.constructor.defaults, ...(config || {}) };
    if (!this.shadowRoot) this._render();
  }

  set hass(hass) {
    this._hass = hass;
    if (!this._subs && this.isConnected) this._subscribe();
  }

  connectedCallback() {
    if (this._hass && !this._subs) this._subscribe();
  }

  disconnectedCallback() {
    (this._subs || []).forEach((p) => Promise.resolve(p).then((u) => typeof u === "function" && u()));
    this._subs = null;
  }

  _subscribe() {
    if (!this._hass || !this._hass.connection) return;
    this._subs = this.topics().map(([sub, cb]) =>
      subscribeTopic(this._hass, `${this._config.topic_prefix}/${sub}`, cb));
  }

  topics() {
    return [["status", (st) => applyStatusDot(this.shadowRoot && this.shadowRoot.querySelector(".dot"), st)]];
  }

  pub(sub, obj) {
    publish(this._hass, sub, obj, this._config.topic_prefix);
  }
}

class LgtvTouchpad extends LgtvBase {
  static get defaults() {
    return { sensitivity: 1.6 };
  }

  getCardSize() {
    return 6;
  }

  disconnectedCallback() {
    super.disconnectedCallback();
    clearInterval(this._timer);
    this._timer = null;
  }

  _render() {
    const root = this.attachShadow({ mode: "open" });
    root.innerHTML = `
      <style>
        ${BASE_CSS}
        .pad {
          position: relative; height: 260px; border-radius: 16px; overflow: hidden;
          touch-action: none; user-select: none; -webkit-user-select: none; cursor: crosshair;
          background:
            radial-gradient(circle at 50% 50%,
              color-mix(in srgb, var(--primary-color) 14%, transparent) 0%,
              color-mix(in srgb, var(--primary-color) 4%, transparent) 55%,
              transparent 100%),
            color-mix(in srgb, var(--primary-text-color) 4%, var(--card-background-color, #fff));
          border: 1px solid color-mix(in srgb, var(--primary-text-color) 10%, transparent);
          transition: box-shadow .15s ease;
        }
        @media (max-width: 600px) { .pad { height: 200px; } }
        .pad.active { box-shadow: inset 0 0 0 2px color-mix(in srgb, var(--primary-color) 45%, transparent),
                                  0 0 18px color-mix(in srgb, var(--primary-color) 25%, transparent); }
        .anchor { position: absolute; left: 50%; top: 50%; transform: translate(-50%, -50%);
                  --mdc-icon-size: 34px; color: var(--primary-color); opacity: .35; pointer-events: none; }
        .ripple { position: absolute; width: 56px; height: 56px; margin: -28px 0 0 -28px;
                  border-radius: 50%; pointer-events: none;
                  background: color-mix(in srgb, var(--primary-color) 35%, transparent);
                  animation: rip .15s ease-out forwards; }
        @keyframes rip { from { transform: scale(.3); opacity: .9; } to { transform: scale(1); opacity: 0; } }
        @media (prefers-reduced-motion: reduce) {
          .pad { transition: none; } .ripple { animation: none; opacity: .4; }
        }
      </style>
      <ha-card>
        <div class="head"><ha-icon icon="mdi:gesture-tap"></ha-icon>${t("touchpad")}<span class="dot" title="${t("unknown")}"></span></div>
        <div class="pad"><ha-icon class="anchor" icon="mdi:cursor-default-outline"></ha-icon></div>
        <div class="hint">${t("padHint")}</div>
      </ha-card>`;
    this._pad = root.querySelector(".pad");
    this._pointers = new Map();
    this._accX = 0; this._accY = 0; this._accScroll = 0;
    const pad = this._pad;
    pad.addEventListener("pointerdown", (e) => this._down(e));
    pad.addEventListener("pointermove", (e) => this._move(e));
    pad.addEventListener("pointerup", (e) => this._up(e, false));
    pad.addEventListener("pointercancel", (e) => this._up(e, true));
    pad.addEventListener("contextmenu", (e) => e.preventDefault());
  }

  _down(e) {
    e.preventDefault();
    try { this._pad.setPointerCapture(e.pointerId); } catch (_) { /* ok */ }
    this._pointers.set(e.pointerId, { x: e.clientX, y: e.clientY });
    if (this._pointers.size === 1) {
      this._gesture = { t0: performance.now(), dist: 0, multi: false, x0: e.clientX, y0: e.clientY };
      this._accX = this._accY = this._accScroll = 0;
    } else {
      this._gesture.multi = true;
    }
    this._pad.classList.add("active");
    if (!this._timer) this._timer = setInterval(() => this._flush(false), MOVE_INTERVAL_MS);
  }

  _move(e) {
    const p = this._pointers.get(e.pointerId);
    if (!p) return;
    e.preventDefault();
    const dx = e.clientX - p.x;
    const dy = e.clientY - p.y;
    p.x = e.clientX; p.y = e.clientY;
    const g = this._gesture;
    g.dist += Math.hypot(dx, dy);
    if (this._pointers.size >= 2) {
      // average of the fingers: each finger contributes 1/n
      this._accScroll += dy / this._pointers.size;
    } else if (!g.multi) {
      const s = this._config.sensitivity;
      this._accX += dx * s;
      this._accY += dy * s;
    }
  }

  _up(e, cancelled) {
    if (!this._pointers.has(e.pointerId)) return;
    this._pointers.delete(e.pointerId);
    if (this._pointers.size > 0) return;
    const g = this._gesture;
    clearInterval(this._timer);
    this._timer = null;
    this._pad.classList.remove("active");
    const isTap = !cancelled && !g.multi && g.dist < TAP_MAX_PX && performance.now() - g.t0 < TAP_MAX_MS;
    if (isTap) {
      this._accX = this._accY = 0;
      this._ripple(e);
      publish(this._hass, "click", {}, this._config.topic_prefix);
    } else {
      this._flush(true);
    }
    this._accScroll = 0;
  }

  _flush(final) {
    const pre = this._config.topic_prefix;
    if (this._gesture && this._gesture.multi) {
      const steps = Math.trunc(this._accScroll / SCROLL_PX_PER_STEP);
      if (steps !== 0) {
        this._accScroll -= steps * SCROLL_PX_PER_STEP;
        publish(this._hass, "scroll", { dx: 0, dy: clamp(steps, 3) }, pre);
      }
      return;
    }
    // do not move while it can still be a tap
    if (!final && this._gesture && this._gesture.dist < TAP_MAX_PX) return;
    const dx = clamp(this._accX, 40);
    const dy = clamp(this._accY, 40);
    if (dx === 0 && dy === 0) return;
    this._accX -= dx; this._accY -= dy;
    publish(this._hass, "move", { dx, dy, drag: 0 }, pre);
  }

  _ripple(e) {
    const r = this._pad.getBoundingClientRect();
    const el = document.createElement("span");
    el.className = "ripple";
    el.style.left = `${e.clientX - r.left}px`;
    el.style.top = `${e.clientY - r.top}px`;
    this._pad.appendChild(el);
    setTimeout(() => el.remove(), 400);
  }
}

class LgtvKeyboard extends LgtvBase {
  static get defaults() {
    return {};
  }

  getCardSize() {
    return 2;
  }

  topics() {
    return super.topics().concat([["keyboard", (k) => {
      const hint = this.shadowRoot && this.shadowRoot.querySelector(".hint");
      if (!hint) return;
      hint.classList.toggle("focus", !!k.focus);
      hint.textContent = k.focus
        ? t("kbFocus")
        : t("kbNoFocus");
    }]]);
  }

  _render() {
    const root = this.attachShadow({ mode: "open" });
    root.innerHTML = `
      <style>
        ${BASE_CSS}
        .row { display: flex; gap: 6px; align-items: center; }
        input {
          flex: 1; min-width: 0; height: 40px; padding: 0 12px; font: inherit; font-size: 16px;
          border-radius: 10px; outline: none; box-sizing: border-box;
          color: var(--primary-text-color);
          background: color-mix(in srgb, var(--primary-text-color) 5%, var(--card-background-color, #fff));
          border: 1px solid color-mix(in srgb, var(--primary-text-color) 15%, transparent);
          transition: border-color .15s;
        }
        input:focus { border-color: var(--primary-color); }
        button {
          width: 40px; height: 40px; border: none; border-radius: 10px; cursor: pointer;
          display: inline-flex; align-items: center; justify-content: center; flex: none;
          background: color-mix(in srgb, var(--primary-color) 12%, transparent);
          color: var(--primary-color); transition: background .15s, opacity .15s;
        }
        button:hover:not([disabled]) { background: color-mix(in srgb, var(--primary-color) 22%, transparent); }
        button[disabled] { opacity: .35; cursor: default; }
        button.sent { color: var(--success-color, #43a047); }
        .hint.focus { color: var(--success-color, #43a047); opacity: 1; }
        @media (prefers-reduced-motion: reduce) { input, button { transition: none; } }
      </style>
      <ha-card>
        <div class="head"><ha-icon icon="mdi:keyboard-outline"></ha-icon>${t("keyboard")}<span class="dot" title="${t("unknown")}"></span></div>
        <div class="row">
          <input type="text" placeholder="${t("kbPlaceholder")}" maxlength="512"
                 autocomplete="off" autocapitalize="off" spellcheck="false" enterkeyhint="send">
          <button class="send" title="${t("send")}" disabled><ha-icon icon="mdi:send"></ha-icon></button>
          <button class="bksp" title="${t("bksp")}"><ha-icon icon="mdi:backspace-outline"></ha-icon></button>
          <button class="enter" title="${t("enter")}"><ha-icon icon="mdi:keyboard-return"></ha-icon></button>
        </div>
        <div class="hint">${t("kbHint")}</div>
      </ha-card>`;
    const input = root.querySelector("input");
    const send = root.querySelector(".send");
    input.addEventListener("input", () => { send.disabled = input.value.length === 0; });
    const doSend = () => {
      const text = input.value.slice(0, 512);
      if (!text) return;
      this.pub("text", { text });
      input.value = "";
      send.disabled = true;
      input.focus();
      const ic = send.querySelector("ha-icon");
      send.classList.add("sent");
      ic.setAttribute("icon", "mdi:check");
      clearTimeout(this._sentT);
      this._sentT = setTimeout(() => { send.classList.remove("sent"); ic.setAttribute("icon", "mdi:send"); }, 1000);
    };
    send.addEventListener("click", doSend);
    input.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && !e.isComposing) { e.preventDefault(); doSend(); }
    });
    root.querySelector(".bksp").addEventListener("click", () => this.pub("key", { key: "BACKSPACE" }));
    root.querySelector(".enter").addEventListener("click", () => this.pub("key", { key: "ENTER" }));
  }
}


/* Remote control: pointer-socket buttons via <p>/button. Labels are i18n keys. */
const REMOTE_ROWS = [
  [["POWER_SPACER"], ["UP", "mdi:chevron-up"], ["INFO", "mdi:information-outline", "info"]],
  [["LEFT", "mdi:chevron-left"], ["ENTER", "mdi:circle-medium", "ok"], ["RIGHT", "mdi:chevron-right"]],
  [["BACK", "mdi:arrow-u-left-top", "back"], ["DOWN", "mdi:chevron-down"], ["HOME", "mdi:home-outline", "home"]],
];
const REMOTE_EXTRA = [
  ["VOLUMEDOWN", "mdi:volume-minus", "volDown"], ["MUTE", "mdi:volume-mute", "mute"], ["VOLUMEUP", "mdi:volume-plus", "volUp"],
  ["CHANNELDOWN", "mdi:minus-box-outline", "chDown"], ["MENU", "mdi:cog-outline", "settings"], ["CHANNELUP", "mdi:plus-box-outline", "chUp"],
  ["REWIND", "mdi:rewind", "rewind"], ["PLAY", "mdi:play", "play"], ["PAUSE", "mdi:pause", "pause"],
  ["FASTFORWARD", "mdi:fast-forward", "forward"], ["EXIT", "mdi:exit-to-app", "exit"], ["QMENU", "mdi:dots-horizontal-circle-outline", "qmenu"],
];

class LgtvRemote extends LgtvBase {
  static get defaults() {
    return { show_extra: true };
  }

  getCardSize() {
    return this._config && this._config.show_extra ? 7 : 4;
  }

  _render() {
    const root = this.attachShadow({ mode: "open" });
    const btn = ([name, icon, key]) => {
      if (name === "POWER_SPACER") return `<span></span>`;
      const label = key ? t(key) : name;
      return `<button data-b="${name}" title="${label}" aria-label="${label}"
             class="${name === "ENTER" ? "ok" : ""}"><ha-icon icon="${icon}"></ha-icon></button>`;
    };
    root.innerHTML = `
      <style>
        ${BASE_CSS}
        .pad { display: grid; grid-template-columns: repeat(3, 64px); gap: 8px; justify-content: center; }
        .extra { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin-top: 14px; }
        button {
          height: 52px; border: none; border-radius: 14px; cursor: pointer; font: inherit;
          display: inline-flex; align-items: center; justify-content: center;
          background: color-mix(in srgb, var(--primary-text-color) 6%, var(--card-background-color, #fff));
          color: var(--primary-text-color); transition: background .15s, transform .1s;
          -webkit-tap-highlight-color: transparent; touch-action: manipulation;
        }
        button:hover { background: color-mix(in srgb, var(--primary-color) 14%, transparent); }
        button:active { transform: scale(.94); background: color-mix(in srgb, var(--primary-color) 26%, transparent); }
        button.ok { border-radius: 50%; width: 64px; height: 64px; justify-self: center; align-self: center;
                    background: color-mix(in srgb, var(--primary-color) 18%, transparent); color: var(--primary-color); }
        .pad button { width: 64px; height: 64px; }
        .extra button { height: 44px; }
        @media (prefers-reduced-motion: reduce) { button { transition: none; } button:active { transform: none; } }
      </style>
      <ha-card>
        <div class="head"><ha-icon icon="mdi:remote-tv"></ha-icon>${t("remote")}<span class="dot" title="${t("unknown")}"></span></div>
        <div class="pad">${REMOTE_ROWS.flat().map(btn).join("")}</div>
        ${this._config.show_extra ? `<div class="extra">${REMOTE_EXTRA.map(btn).join("")}</div>` : ""}
      </ha-card>`;
    root.querySelectorAll("button[data-b]").forEach((b) =>
      b.addEventListener("click", () => this.pub("button", { name: b.dataset.b })));
  }
}

if (!customElements.get("lgtv-touchpad")) customElements.define("lgtv-touchpad", LgtvTouchpad);
if (!customElements.get("lgtv-keyboard")) customElements.define("lgtv-keyboard", LgtvKeyboard);
if (!customElements.get("lgtv-remote")) customElements.define("lgtv-remote", LgtvRemote);

window.customCards = window.customCards || [];
if (!window.customCards.some((c) => c.type === "lgtv-touchpad")) {
  window.customCards.push(
    { type: "lgtv-touchpad", name: "LG TV Touchpad", description: t("padDesc") },
    { type: "lgtv-keyboard", name: "LG TV Keyboard", description: t("kbDesc") },
    { type: "lgtv-remote", name: "LG TV Remote", description: t("remoteDesc") }
  );
}
