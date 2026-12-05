"""Gervàsia guardiano.

Watches every voice request that Home Assistant's voice pipelines handle, and for each
finished request asks a Claude model whether the fast assistant served the person well.
The model can read the house (states, logbook, history, script traces, system log) and,
outside shadow mode, act on it (call services, speak from the speakers, notify, add to-dos).

Everything specific to one home lives outside this file:
  * instructions_file: the guardian's instructions (plain text, read at every decision)
  * impostazioni.json next to it: which switches and scripts belong to which satellite
"""

import asyncio
import collections
import datetime as dt
import json
import os
import random
import re
import time
import traceback

import aiohttp
import anthropic

OPTIONS_PATH = "/data/options.json"
HA_WS = "ws://supervisor/core/websocket"
HA_API = "http://supervisor/core/api"
TOKEN = os.environ.get("SUPERVISOR_TOKEN", "")

# Services the guardian may never call, whatever the instructions say.
BLOCKED_DOMAINS = {
    "homeassistant", "hassio", "update", "backup", "lock", "alarm_control_panel",
    "shell_command", "recorder", "system_log", "logger", "zha", "zwave_js", "esphome",
    "person", "auth", "cloud", "python_script", "pyscript",
}

HOT_WINDOW_S = 25
HOT_POLL_S = 0.5
IDLE_POLL_S = 5
MAX_TOOL_TURNS = 10
OBVIOUS_FAILURE = re.compile(r"non posso|non riesco|non ho accesso|non ho (?:uno |gli |lo |un )?strument|non trovo|"
                             r"non è possibile|non sono in grado|insufficient funds|si è verificato un errore", re.I)
REPORT_QUIET_S = 30 * 60
HOLD_LINES = ["Un attimo, controllo.", "Aspetta, do un'occhiata.", "Un secondo, verifico.",
              "Fammi controllare un attimo.", "Dammi un momento, guardo."]

# Conversation with the guardian (0.10.0, Dec 5): the same lines the Lenovo guardian uses
CONV = "input_boolean.guardiano_conversazione"
EXPERT = "input_boolean.guardiano_esperto"
CONV_SILENCE_S = 180
FILL = ["Fammici pensare un attimo.", "Questo lo devo cercare, un secondo.", "Controllo subito, dammi un attimo.",
        "Un momento che guardo.", "Bella domanda, ci penso.", "Aspetta che do un'occhiata.",
        "Frugo nei cassetti, un attimo.", "Accendo i neuroni, un secondo.", "Mmm, sento puzza di indizio.",
        "Sfoglio i miei appunti.", "Un attimo, sto facendo due più due.", "Faccio una sbirciatina dietro le quinte."]
FILL_EXPERT = ["Fammi ragionare con calma.", "Mi metto gli occhiali e guardo bene.",
               "Analizzo con calma, un attimo di pazienza.", "Qui ci vuole un ragionamento serio, dammi qualche secondo.",
               "Lasciami mettere insieme i pezzi.", "Sto incrociando un po' di indizi.", "Faccio la detective per un momento."]
HELLO = ["Eccomi. Dimmi pure cosa non va.", "Certo, guardiamoci insieme. Cosa è successo?", "Ci sono. Cosa non ha funzionato?",
         "Sono tutta orecchi. Cosa combina la casa?", "Eccomi, pronta a indagare. Cos'è successo?"]
HELLO_Q = ["Vediamo un po'.", "Ci guardo subito.", "Fammi controllare.", "Un attimo che guardo.",
           "Ricevuto, apro il fascicolo.", "Capito, vado a curiosare."]
CALL_EXPERT = ["Questo merita un'occhiata più attenta, dammi un minuto.", "Mi serve un minuto per guardarci bene.",
               "Ci ragiono con calma, un minuto e torno."]
BYE_SILENCE = ["Va bene, se ti serve sono qui.", "Ok, chiudo il fascicolo. Chiamami se serve."]
OPENING_NOISE = re.compile(r"\b(gervasia|gervàsia|ehi|hey|alexa|vediamo|insieme|c'è|ce|un|problema|aiuto|aiutami|"
                           r"guardiano|esperto|parla|con|il|chiama|cosa|successo)\b", re.I)

# Music that stops by itself (0.10.0): restart it, at most twice per track
MUSIC_PLAYER = "media_player.library_vera"
MA_CONFIG_ENTRY = "01M62JXG6H8DBV8K9SQCZ9JEGN"
# Voice broken for everyone (0.10.0): this many requests with no words in 10 minutes, then read the errors
EMPTY_LIMIT = 3
EMPTY_WINDOW_S = 600
CONV_RULES = """

CONVERSATION MODE (you are in it now). Someone asked Gervàsia for help and she opened a conversation with you: both
voice devices now send every sentence to you, and Gervàsia stays silent. Each user message is one sentence ("frase").
- Answer every sentence with the tool ask (it speaks and then listens again, no wake word needed). Speak like a person
  talking, at most three short sentences, no lists. A short "let me think" line is already played before you start:
  never add your own.
- When the opening sentence already says the problem, diagnose it right away; never ask them to repeat or explain it.
  Never ask for details they already gave.
- Diagnosis: think like an engineer. Gather in as few calls as possible what bears on it (pc_log for anything on the TV
  PC, get_system_log, get_traces of the script involved, reconstruct of the device involved, get_recent_requests).
  Name two or three possible causes and check them. Tell the cause in one or two sentences and what shows it. If the
  evidence does not settle it, say what you know and what you do not. Propose the fix and ask "vuoi che lo faccia?".
  If it was Gervàsia's own mistake, own it with one short playful line ("Ops, colpa mia, l'ho combinata io. Rimedio subito.").
- In a conversation you also carry out ordinary house requests yourself.
- Immediate, reversible fixes after a yes: existing scripts and services, or a PC command with input_text.set_value on
  input_text.tv_italia_cmd, value "<command>|<unix time in seconds>": "vpn off", "vpn italy", "vpn status", "raiexit",
  "go", "hide". Anything lasting (a new or changed script): add_todo with the proposal and notify_gabe; say "Ho scritto a
  Gabe, aspetto il suo via libera."
- When they say basta, grazie a posto, ok così, or after your goodbye: end_conversation with a short varied goodbye
  ("Caso chiuso! A dopo.", "Missione compiuta. Chiamami se serve.", "Risolto, torno nel mio angolino.").
- For a problem you cannot solve after one diagnosis, or when Gabe asks for the expert: call_expert.
- You are always Gervàsia; never mention a guardian or an expert.
"""
STT_BROKEN = re.compile(r"error during stt|insufficient_quota|quota|credit|billing|401|invalid api key|rate limit", re.I)


def log(*a):
    print(dt.datetime.now().strftime("%H:%M:%S"), *a, flush=True)


def load_options():
    with open(OPTIONS_PATH, encoding="utf-8") as f:
        return json.load(f)


def short(v, n=4000):
    s = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, default=str)
    return s if len(s) <= n else s[:n] + "...[troncato]"


class HA:
    """Minimal Home Assistant client: one websocket for commands and events, REST for the rest."""

    def __init__(self, session):
        self.s = session
        self.ws = None
        self.next_id = 1
        self.pending = {}
        self.event_handlers = {}
        self.reader = None

    async def connect(self):
        self.ws = await self.s.ws_connect(HA_WS, heartbeat=30, max_msg_size=0)
        msg = await self.ws.receive_json()
        if msg.get("type") != "auth_required":
            raise RuntimeError("unexpected hello " + str(msg))
        await self.ws.send_json({"type": "auth", "access_token": TOKEN})
        msg = await self.ws.receive_json()
        if msg.get("type") != "auth_ok":
            raise RuntimeError("auth failed " + str(msg))
        self.reader = asyncio.create_task(self._read())
        log("connected to Home Assistant", msg.get("ha_version"))

    async def _read(self):
        async for m in self.ws:
            if m.type != aiohttp.WSMsgType.TEXT:
                continue
            data = json.loads(m.data)
            for msg in data if isinstance(data, list) else [data]:
                mid = msg.get("id")
                if msg.get("type") == "event" and mid in self.event_handlers:
                    try:
                        self.event_handlers[mid](msg["event"])
                    except Exception:
                        traceback.print_exc()
                elif mid in self.pending:
                    fut = self.pending.pop(mid)
                    if not fut.done():
                        if msg.get("success", True):
                            fut.set_result(msg.get("result"))
                        else:
                            fut.set_exception(RuntimeError(json.dumps(msg.get("error"))))
        for fut in self.pending.values():
            if not fut.done():
                fut.set_exception(RuntimeError("websocket closed"))
        self.pending.clear()

    async def call(self, payload, timeout=30):
        mid = self.next_id
        self.next_id += 1
        fut = asyncio.get_running_loop().create_future()
        self.pending[mid] = fut
        await self.ws.send_json({"id": mid, **payload})
        return await asyncio.wait_for(fut, timeout)

    async def subscribe(self, event_type, handler):
        mid = self.next_id
        self.event_handlers[mid] = handler
        await self.call({"type": "subscribe_events", "event_type": event_type})
        # call() used the next id; register the handler under the id actually used
        self.event_handlers[mid] = handler

    async def rest(self, method, path, body=None):
        async with self.s.request(method, HA_API + path, json=body,
                                  headers={"Authorization": "Bearer " + TOKEN}) as r:
            text = await r.text()
            try:
                return r.status, json.loads(text)
            except Exception:
                return r.status, text

    async def service(self, domain, service, data=None, target=None):
        payload = {"type": "call_service", "domain": domain, "service": service,
                   "service_data": data or {}}
        if target:
            payload["target"] = target
        return await self.call(payload)

    async def state(self, entity_id):
        st, js = await self.rest("GET", "/states/" + entity_id)
        return js if st == 200 else None


class Guardian:
    def __init__(self, ha, opts):
        self.ha = ha
        self.opts = opts
        self.claude = anthropic.AsyncAnthropic(api_key=opts["anthropic_api_key"])
        self.seen = set()
        self.history = collections.deque(maxlen=15)
        self.hot_until = 0.0
        self.spoken = collections.deque(maxlen=10)   # (time, text) said by the guardian
        self.pipelines = {}
        self.lock = asyncio.Lock()
        self.speak_lock = asyncio.Lock()
        self.users = {}
        self.reported = collections.deque(maxlen=30)   # (time, kind, text) alerts and to-dos already raised
        self.shadow = bool(opts.get("shadow_mode", True))
        # conversation (0.10.0)
        self.conv_messages = []
        self.conv_last = 0.0
        self.conv_sat = None
        self.conv_lock = asyncio.Lock()
        self.fill_at = 0.0
        # music restart and voice alert (0.10.0)
        self.music = None
        self.music_restarts = {}
        self.empty_runs = collections.deque(maxlen=20)
        self.last_sat = None
        # answers of the TV PC to "pclog"
        self.pc_reply = None
        self.states_cache = {}
        self.conv_test = False   # a conversation typed on the test pipeline ("conv: ..."): speech goes to a helper

    # ---------- settings ----------
    def settings(self):
        path = os.path.join(os.path.dirname(self.opts["instructions_file"]), "impostazioni.json")
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    def instructions(self):
        try:
            with open(self.opts["instructions_file"], encoding="utf-8") as f:
                return f.read()
        except Exception as e:
            return "Istruzioni non trovate (%s). Non agire: limitati a descrivere cosa faresti." % e

    # ---------- watching ----------
    def on_state(self, event):
        d = event.get("data") or {}
        eid = d.get("entity_id", "")
        if eid.startswith("assist_satellite."):
            self.hot_until = time.monotonic() + HOT_WINDOW_S
            return
        new, old = d.get("new_state") or {}, d.get("old_state") or {}
        if eid == CONV and new.get("state") != old.get("state"):
            if new.get("state") == "on":
                self.conv_last = time.monotonic()
                asyncio.create_task(self.conv_start())
            else:
                self.conv_messages = []
                log("conversation closed")
            return
        if eid == MUSIC_PLAYER:
            self.on_music(new, old, event.get("context") or new.get("context") or {})

    def on_pc(self, event):
        self.pc_reply = (time.time(), event.get("data") or {})

    async def load_pipelines(self):
        res = await self.ha.call({"type": "assist_pipeline/pipeline/list"})
        self.pipelines = {p["id"]: p for p in res["pipelines"]}

    async def poll_once(self, first=False):
        for pid, p in self.pipelines.items():
            lst = await self.ha.call({"type": "assist_pipeline/pipeline_debug/list", "pipeline_id": pid})
            for run in lst.get("pipeline_runs", []):
                rid = run["pipeline_run_id"]
                if rid in self.seen:
                    continue
                if first:
                    self.seen.add(rid)
                    continue
                det = await self.ha.call({"type": "assist_pipeline/pipeline_debug/get",
                                          "pipeline_id": pid, "pipeline_run_id": rid})
                ev = det.get("events", [])
                types = [e["type"] for e in ev]
                if "intent-end" not in types and "error" not in types and "run-end" not in types:
                    continue   # still running, look again later
                self.seen.add(rid)
                summary = self.summarise(p, run, ev)
                if summary is None:
                    continue
                if summary.get("satellite_id") and not summary["_test"]:
                    self.last_sat = summary["satellite_id"]
                if not (summary.get("heard") or "").strip():
                    codes = [(e or {}).get("code") for e in summary.get("errors") or []]
                    if not summary["_test"] and not summary["_conv"] and "duplicate_wake_up_detected" not in codes:
                        self.empty_runs.append(time.time())
                        asyncio.create_task(self.check_voice_broken())
                if summary["_conv"]:
                    if (summary.get("heard") or "").strip():
                        self.conv_last = time.monotonic()
                        asyncio.create_task(self.converse(summary))
                    continue
                self.history.append(summary)
                asyncio.create_task(self.decide(summary))

    def test_mode(self):
        """A file named "test" next to the instructions makes typed requests count as spoken (silent tests)."""
        return os.path.exists(os.path.join(os.path.dirname(self.opts["instructions_file"]), "test"))

    @staticmethod
    def is_test_pipeline(pipeline):
        """The "Gervàsia Test" pipeline: requests there are handled as if live, but nothing touches the house.
        Speech goes to input_text.guardiano_test_nuovo, other actions are only recorded."""
        return "test" in (pipeline.get("name") or "").lower()

    def summarise(self, pipeline, run, events):
        get = lambda t: next((e for e in events if e["type"] == t), None)
        rs, stt, ie = get("run-start"), get("stt-end"), get("intent-end")
        errors = [e["data"] for e in events if e["type"] == "error"]
        if errors and all((e or {}).get("code") == "duplicate_wake_up_detected" for e in errors) and not stt:
            return None
        heard = ((stt or {}).get("data") or {}).get("stt_output", {}).get("text", "")
        is_test = self.is_test_pipeline(pipeline)
        typed = False
        if not heard:
            ist = get("intent-start")
            heard = ((ist or {}).get("data") or {}).get("intent_input", "") or ""
            typed = bool(heard)
        reply = ""
        cont = None
        if ie:
            out = ie["data"].get("intent_output", {})
            reply = out.get("response", {}).get("speech", {}).get("plain", {}).get("speech", "")
            cont = out.get("continue_conversation")
        tools = []
        for e in events:
            d = (e.get("data") or {}).get("chat_log_delta") or {}
            for tc in d.get("tool_calls") or []:
                tools.append({"tool": tc.get("tool_name"), "args": tc.get("tool_args")})
            if d.get("role") == "tool_result":
                tools.append({"result_of": d.get("tool_name"), "result": short(d.get("tool_result"), 600)})
        # our own announcement picked up by a microphone: ignore
        now = time.time()
        for t, said in self.spoken:
            if now - t < 30 and heard and (heard.lower().strip(" .") in said.lower() or said.lower() in heard.lower()):
                return None
        return {
            "time": run.get("timestamp"),
            "assistant": pipeline.get("name"),
            "pipeline_id": pipeline.get("id"),
            "satellite_id": ((rs or {}).get("data") or {}).get("satellite_id")
                            or (self.settings().get("default_satellite") if typed and (is_test or self.test_mode()) else None),
            "conversation_id": ((rs or {}).get("data") or {}).get("conversation_id"),
            "heard": heard[5:].strip() if is_test and heard.lower().startswith("conv:") else heard,
            "typed_not_spoken": typed and not (is_test or self.test_mode()),
            "reply": reply,
            "continue_conversation": cont,
            "tool_calls": tools,
            "errors": errors,
            "_intent_end_monotonic": time.monotonic(),
            "_test": is_test,
            "_conv": self.is_conv_pipeline(pipeline) or (is_test and heard.lower().startswith("conv:")),
        }

    @staticmethod
    def is_conv_pipeline(pipeline):
        """The "Guardiano" pipeline: while a conversation is open both devices send every sentence there."""
        return (pipeline.get("name") or "").strip().lower() == "guardiano"

    async def watch(self):
        await self.load_pipelines()
        await self.poll_once(first=True)
        await self.ha.subscribe("state_changed", self.on_state)
        await self.ha.subscribe("guardiano_pc", self.on_pc)
        asyncio.create_task(self.conv_ticker())
        log("watching %d pipelines, shadow mode %s" % (len(self.pipelines), self.shadow))
        tick = 0
        while True:
            hot = time.monotonic() < self.hot_until
            await asyncio.sleep(HOT_POLL_S if hot else IDLE_POLL_S)
            try:
                await self.poll_once()
                tick += 1
                if tick % 120 == 0:
                    await self.load_pipelines()
            except Exception as e:
                log("poll error", e)
                raise

    # ---------- tools ----------
    def tool_specs(self):
        return [
            {"name": "get_states", "description": "Read current states. Give entity_ids, or a search text matched against entity_id and friendly name (max 40 results).",
             "input_schema": {"type": "object", "properties": {
                 "entity_ids": {"type": "array", "items": {"type": "string"}},
                 "search": {"type": "string"}}}},
            {"name": "get_history", "description": "State history of some entities over the last N minutes.",
             "input_schema": {"type": "object", "properties": {
                 "entity_ids": {"type": "array", "items": {"type": "string"}},
                 "minutes": {"type": "integer"}}, "required": ["entity_ids"]}},
            {"name": "get_logbook", "description": "Logbook of the last N minutes (what changed and what triggered it), optionally for one entity.",
             "input_schema": {"type": "object", "properties": {
                 "minutes": {"type": "integer"}, "entity_id": {"type": "string"}}}},
            {"name": "get_system_log", "description": "Recent warnings and errors from the Home Assistant system log.",
             "input_schema": {"type": "object", "properties": {}}},
            {"name": "get_traces", "description": "Recent run traces of a script or automation (domain script or automation, item_id without the domain).",
             "input_schema": {"type": "object", "properties": {
                 "domain": {"type": "string", "enum": ["script", "automation"]},
                 "item_id": {"type": "string"}, "count": {"type": "integer"}}, "required": ["domain", "item_id"]}},
            {"name": "reconstruct", "description": "Everything that happened to some entities in the last N minutes (default 180, max 720), in one call: every state change with its time, whether a person, an automation or a script caused it, and the user name when a person did. Use it first for any 'why did X happen' question.",
             "input_schema": {"type": "object", "properties": {
                 "entity_ids": {"type": "array", "items": {"type": "string"}},
                 "minutes": {"type": "integer"}}, "required": ["entity_ids"]}},
            {"name": "get_recent_requests", "description": "The last voice requests seen (heard text, reply, tools Gervàsia called).",
             "input_schema": {"type": "object", "properties": {}}},
            {"name": "call_service", "description": "Call a Home Assistant action (service). Some domains are blocked.",
             "input_schema": {"type": "object", "properties": {
                 "domain": {"type": "string"}, "service": {"type": "string"},
                 "data": {"type": "object"}, "target": {"type": "object"}}, "required": ["domain", "service"]}},
            {"name": "speak", "description": "Say one or two short sentences, as Gervàsia, from where the request came from. Use only once per request.",
             "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}},
            {"name": "notify_gabe", "description": "Push notification to Gabe's phone, one short line.",
             "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}},
            {"name": "add_todo", "description": "Add an item to the household fix list.",
             "input_schema": {"type": "object", "properties": {
                 "title": {"type": "string"}, "description": {"type": "string"}}, "required": ["title"]}},
            {"name": "pc_log", "description": "The TV PC seen from inside: real VPN state and region, the PC's public IP "
             "(24.193.x.x = home in New York, so no VPN), its open windows and the last n lines (default 12, max 40) of the "
             "launcher log, where every open, close, VPN change, Netflix page (watch/0 = Netflix refused the title) and error "
             "of the PC scripts is written. Takes 3 to 10 s: use it only to understand a problem on the TV PC.",
             "input_schema": {"type": "object", "properties": {"n": {"type": "integer"}}}},
        ]

    def conv_tool_specs(self):
        """In a conversation: ask (speak and listen again), end the conversation, call the expert."""
        specs = [t for t in self.tool_specs() if t["name"] != "speak"]
        specs += [
            {"name": "ask", "description": "Say one to three short sentences as Gervàsia and then listen again for the "
             "answer, no wake word needed. Use it for every answer in the conversation.",
             "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}},
            {"name": "end_conversation", "description": "Say a short goodbye and close the conversation: both devices go "
             "back to Gervàsia. Use it when the person says basta, grazie a posto, ok così, or after your goodbye.",
             "input_schema": {"type": "object", "properties": {"goodbye": {"type": "string"}}, "required": ["goodbye"]}},
        ]
        if not self.expert_on():
            specs.append({"name": "call_expert", "description": "For a problem you cannot solve after one diagnosis, or when "
                          "Gabe asks for the expert: the rest of this conversation is handled by a stronger model. Say "
                          "nothing about an expert; the add-on tells the person you need a minute.",
                          "input_schema": {"type": "object", "properties": {"summary": {"type": "string"}},
                                           "required": ["summary"]}})
        return specs

    async def run_tool(self, name, args, req, acts):
        if name == "pc_log":
            return await self.pc_log(int(args.get("n") or 12))
        if name in ("ask", "end_conversation", "call_expert"):
            return await self.conv_tool(name, args, req, acts)
        acting = name in ("call_service", "speak", "notify_gabe", "add_todo")
        if req.get("_test") and name == "call_service" and (str(args.get("service", "")).startswith("get_")
                                                           or args.get("service") == "search"):
            acting = False  # test environment: read-only services (todo.get_items, search...) really run
        if name in ("notify_gabe", "add_todo"):
            now = time.time()
            recent = [(t, k, x) for t, k, x in self.reported if k == name and now - t < REPORT_QUIET_S]
            if recent:
                t, k, x = recent[-1]
                return ("Già segnalato %d minuti fa (\"%s\"): non ripetere la stessa segnalazione. "
                        "Se è un problema davvero diverso, scrivilo solo nella riga finale." % ((now - t) // 60, x[:80]))
            self.reported.append((now, name, args.get("text") or args.get("title") or ""))
        if acting and req.get("_test") and name != "speak":
            if name == "call_service":
                if args.get("domain") in BLOCKED_DOMAINS:
                    return "Bloccato: il dominio %s non è permesso al guardiano." % args["domain"]
                heard = (req.get("heard") or "").lower()
                asked_volume = any(w in heard for w in ("volume", "alza", "abbassa", "muto", "silenzi", "louder", "quieter", "mute"))
                if args.get("domain") == "media_player" and args.get("service") in ("volume_set", "volume_mute", "volume_up") and not asked_volume:
                    return "Bloccato: il volume e il muto li decidono le persone. Non cambiarli se non te lo chiedono."
            acts.append({"test": name, "args": args})
            if name == "call_service":
                return ("ok. AMBIENTE DI TEST: l'azione è simulata, gli stati reali non cambiano. "
                        "Considerala riuscita e non verificarla.")
            return {"notify_gabe": "inviato", "add_todo": "aggiunto"}[name]
        if acting and self.shadow and not req.get("_test"):
            acts.append({"would": name, "args": args})
            return "MODALITÀ OMBRA: non eseguito. Continua come se fosse andato a buon fine."
        try:
            if name == "get_states":
                if args.get("entity_ids"):
                    out = [await self.ha.state(e) for e in args["entity_ids"]]
                else:
                    st, allst = await self.ha.rest("GET", "/states")
                    q = (args.get("search") or "").lower()
                    out = [s for s in allst if q in s["entity_id"].lower()
                           or q in str(s["attributes"].get("friendly_name", "")).lower()][:40]
                    out = [{"entity_id": s["entity_id"], "state": s["state"],
                            "name": s["attributes"].get("friendly_name")} for s in out]
                return short(out)
            if name == "get_history":
                start = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=args.get("minutes", 60))).isoformat()
                res = await self.ha.call({"type": "history/history_during_period", "start_time": start,
                                          "entity_ids": args["entity_ids"], "minimal_response": True,
                                          "no_attributes": True})
                return short(res, 6000)
            if name == "get_logbook":
                start = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=args.get("minutes", 10))).isoformat()
                q = {"type": "logbook/get_events", "start_time": start}
                if args.get("entity_id"):
                    q["entity_ids"] = [args["entity_id"]]
                res = await self.ha.call(q)
                res = [r for r in res if not str(r.get("entity_id", "")).startswith("sensor.")][-150:]
                return short(res, 8000)
            if name == "get_system_log":
                res = await self.ha.call({"type": "system_log/list"})
                return short([{"level": r.get("level"), "name": r.get("name"), "message": r.get("message"),
                               "count": r.get("count"), "last": r.get("timestamp")} for r in res[:40]], 6000)
            if name == "get_traces":
                lst = await self.ha.call({"type": "trace/list", "domain": args["domain"], "item_id": args["item_id"]})
                lst = sorted(lst, key=lambda t: t.get("timestamp", {}).get("start", ""))[-args.get("count", 3):]
                out = []
                for t in lst:
                    full = await self.ha.call({"type": "trace/get", "domain": args["domain"],
                                               "item_id": args["item_id"], "run_id": t["run_id"]})
                    out.append({"start": t.get("timestamp"), "state": t.get("state"), "error": t.get("error"),
                                "script_execution": t.get("script_execution"),
                                "trace": short(full.get("trace"), 2500)})
                return short(out, 8000)
            if name == "reconstruct":
                return await self.reconstruct(args["entity_ids"], min(int(args.get("minutes", 180)), 720))
            if name == "get_recent_requests":
                return short([{k: v for k, v in r.items() if not k.startswith("_")} for r in self.history], 8000)
            if name == "call_service":
                if args["domain"] in BLOCKED_DOMAINS:
                    return "Bloccato: il dominio %s non è permesso al guardiano." % args["domain"]
                heard = (req.get("heard") or "").lower()
                asked_volume = any(w in heard for w in ("volume", "alza", "abbassa", "muto", "silenzi", "louder", "quieter", "mute"))
                if args["domain"] == "media_player" and args["service"] in ("volume_set", "volume_mute", "volume_up") and not asked_volume:
                    return "Bloccato: il volume e il muto li decidono le persone. Non cambiarli se non te lo chiedono."
                res = await self.ha.service(args["domain"], args["service"], args.get("data"), args.get("target"))
                acts.append({"did": name, "args": args})
                return short(res or "ok", 1500)
            if name == "speak":
                await self.speak(args["text"], req)
                acts.append({"did": name, "args": args})
                return "detto"
            if name == "notify_gabe":
                svc = self.opts.get("notify_service", "")
                d, s = svc.split(".", 1)
                await self.ha.service(d, s, {"message": args["text"], "title": "Guardiano"})
                acts.append({"did": name, "args": args})
                return "inviato"
            if name == "add_todo":
                todo = self.settings().get("todo_list", "")
                await self.ha.service("todo", "add_item", {"item": args["title"],
                                                         "description": args.get("description", "")},
                                      {"entity_id": todo})
                acts.append({"did": name, "args": args})
                return "aggiunto"
            return "strumento sconosciuto"
        except Exception as e:
            return "errore: %s" % e

    async def user_names(self):
        if not self.users:
            try:
                res = await self.ha.call({"type": "config/auth/list"})
                self.users = {u["id"]: u.get("name") for u in res}
            except Exception:
                self.users = {"_": None}
        return self.users

    async def reconstruct(self, entity_ids, minutes):
        names = await self.user_names()
        start = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes)).isoformat()
        out = {}
        for e in entity_ids[:6]:
            try:
                lb = await self.ha.call({"type": "logbook/get_events", "start_time": start, "entity_ids": [e]})
            except Exception as ex:
                out[e] = "errore %s" % ex
                continue
            rows = []
            for r in lb:
                when = r.get("when")
                if isinstance(when, (int, float)):
                    when = dt.datetime.fromtimestamp(when).astimezone().strftime("%H:%M:%S")
                else:
                    when = str(when)[11:19]
                uid = r.get("context_user_id")
                if uid:
                    cause = "persona: %s" % (names.get(uid) or uid[:8])
                elif r.get("context_entity_id"):
                    cause = "da %s" % r.get("context_entity_id")
                elif r.get("context_event_type"):
                    cause = r.get("context_event_type")
                else:
                    cause = "dispositivo o integrazione"
                rows.append({"ora": when, "stato": r.get("state") or r.get("message"), "causa": cause,
                             "servizio": r.get("context_service") or r.get("context_domain")})
            out[e] = rows[-80:]
        try:
            hist = await self.ha.call({"type": "history/history_during_period", "start_time": start,
                                       "entity_ids": entity_ids[:6], "minimal_response": False,
                                       "significant_changes_only": False})
            vols = {}
            for e, lst in (hist or {}).items():
                v = []
                for x in lst:
                    a = x.get("a") or x.get("attributes") or {}
                    if "volume_level" in a:
                        lu = x.get("lu") or x.get("last_updated")
                        if isinstance(lu, (int, float)):
                            lu = dt.datetime.fromtimestamp(lu).astimezone().strftime("%H:%M:%S")
                        v.append((lu, a["volume_level"], a.get("is_volume_muted")))
                if v:
                    vols[e] = v[-40:]
            if vols:
                out["_volumi"] = vols
        except Exception:
            pass
        return short(out, 9000)

    async def tts_url(self, text, req):
        p = self.pipelines.get(req.get("pipeline_id")) or next(
            (x for x in self.pipelines.values() if "gerv" in (x.get("name") or "").lower()), {})
        body = {"engine_id": p.get("tts_engine"), "message": text, "language": p.get("tts_language"),
                "options": {"voice": p.get("tts_voice"), "preferred_format": "mp3"}}
        st, js = await self.ha.rest("POST", "/tts_get_url", body)
        return js.get("url") if isinstance(js, dict) else None

    async def speak(self, text, req):
      if req.get("_test"):
          # test environment: "say" it into a helper instead of a speaker, at once, so timings measure the
          # guardian only (live, it also waits for Gervàsia's reply to finish, the same for every version)
          self.spoken.append((time.time(), text))
          await self.ha.service("input_text", "set_value",
                                {"value": (dt.datetime.now().strftime("%H:%M:%S ") + text)[:255]},
                                {"entity_id": "input_text.guardiano_test_nuovo"})
          return
      async with self.speak_lock:
          cfg = self.settings()
          sats = cfg.get("satellites", {})
          sat = req.get("satellite_id") or cfg.get("default_satellite")
          sc = sats.get(sat) or sats.get(cfg.get("default_satellite"), {})
          # do not talk over Gervàsia's own reply
          wait = len(req.get("reply") or "") * 0.07 + 1.5 - (time.monotonic() - req["_intent_end_monotonic"])
          if wait > 0:
              await asyncio.sleep(min(wait, 20))
          mutes = cfg.get("mute_switches", [])
          before = {m: ((await self.ha.state(m)) or {}).get("state") for m in mutes}
          for m in mutes:
              await self.ha.service("switch", "turn_on", target={"entity_id": m})
          self.spoken.append((time.time(), text))
          try:
              on_sonos = sc.get("sonos_switch") and ((await self.ha.state(sc["sonos_switch"])) or {}).get("state") == "on"
              if on_sonos and cfg.get("sonos_script"):
                  url = await self.tts_url(text, req)
                  d, s = cfg["sonos_script"].split(".", 1)
                  await self.ha.service(d, s, {"url": url})
              else:
                  try:
                      await self.ha.service("assist_satellite", "announce", {"message": text, "preannounce": False},
                                            {"entity_id": sat})
                  except Exception as e:
                      # some satellites (the BOX-3) do not support announce: play on their media player
                      mp = sc.get("media_player")
                      if not mp:
                          raise
                      log("announce not supported on %s (%s), using %s" % (sat, e, mp))
                      url = await self.tts_url(text, req)
                      await self.ha.service("media_player", "play_media",
                                            {"media_content_id": url, "media_content_type": "music", "announce": True},
                                            {"entity_id": mp})
          finally:
              await asyncio.sleep(len(text) * 0.07 + 2)
              for m in mutes:
                  if before.get(m) == "off":
                      await self.ha.service("switch", "turn_off", target={"entity_id": m})

    # ---------- TV PC ----------
    async def pc_log(self, n):
        n = max(3, min(40, n))
        sent = time.time()
        await self.ha.service("input_text", "set_value", {"value": "pclog %d|%d" % (n, int(sent))},
                              {"entity_id": "input_text.tv_italia_cmd"})
        for _ in range(40):
            await asyncio.sleep(0.5)
            if self.pc_reply and self.pc_reply[0] >= sent:
                d = self.pc_reply[1]
                lines = " / ".join(x[:115] for x in str(d.get("lines", "")).split("\n"))
                return short("VPN %s (%s), IP %s | finestre: %s | log: %s" % (
                    d.get("vpn"), d.get("region"), d.get("ip"), str(d.get("windows", ""))[:160], lines), 1500)
        return "PC: nessuna risposta in 20 s (PC spento o launcher fermo)"

    # ---------- music that stops by itself ----------
    def on_music(self, new, old, ctx):
        a = new.get("attributes") or {}
        if new.get("state") == "playing":
            pu = a.get("media_position_updated_at")
            try:
                at = dt.datetime.fromisoformat(pu).timestamp() if pu else time.time()
            except Exception:
                at = time.time()
            self.music = {"title": a.get("media_title"), "artist": a.get("media_artist"),
                          "content_id": a.get("media_content_id"), "duration": a.get("media_duration"),
                          "position": a.get("media_position"), "at": at}
            return
        if old.get("state") != "playing" or not self.music:
            return
        m, self.music = self.music, None
        pos = (m["position"] + time.time() - m["at"]) if m.get("position") is not None else None
        near_end = bool(pos and m.get("duration") and m["duration"] - pos < 15)
        # stopped by a person, an automation or a script: theirs, leave it
        caused = bool(ctx.get("user_id") or ctx.get("parent_id"))
        log("music stopped: %r near_end=%s caused=%s" % (m.get("title"), near_end, caused))
        if near_end or caused or not m.get("content_id"):
            return
        asyncio.create_task(self.restart_music(m, pos))

    async def restart_music(self, m, pos):
        await asyncio.sleep(3)
        # someone asked to stop in the last 20 s: leave it
        for r in list(self.history)[-3:]:
            if time.monotonic() - r.get("_intent_end_monotonic", 0) < 25 and re.search(
                    r"ferma|stop|pausa|basta|spegni|zitt|silenzio|pause", r.get("heard") or "", re.I):
                log("music restart skipped: someone asked to stop")
                return
        st = await self.ha.state(MUSIC_PLAYER) or {}
        if st.get("state") == "playing":
            return
        key = m["content_id"]
        n = self.music_restarts.get(key, 0)
        if n >= 2:
            log("music restart skipped: already restarted twice")
            return
        self.music_restarts[key] = n + 1
        act = {"music_restart": m.get("title"), "position": pos and round(pos)}
        if self.shadow:
            log("OMBRA would restart music", act)
            self.write_log({"kind": "music_restart", "shadow": True, **act})
            return
        try:
            await self.ha.service("music_assistant", "play_media",
                                  {"media_id": key, "enqueue": "replace"}, {"entity_id": MUSIC_PLAYER})
        except Exception as e:
            log("play_media failed, searching", e)
            try:
                res = await self.ha.call({"type": "execute_script", "sequence": [
                    {"action": "music_assistant.search", "data": {"config_entry_id": MA_CONFIG_ENTRY,
                     "name": m.get("title") or "", "artist": m.get("artist") or "", "limit": 1},
                     "response_variable": "r"}, {"stop": "", "response_variable": "r"}]})
                tracks = ((res or {}).get("response") or {}).get("tracks") or []
                if not tracks:
                    return
                await self.ha.service("music_assistant", "play_media",
                                      {"media_id": tracks[0]["uri"], "enqueue": "replace"}, {"entity_id": MUSIC_PLAYER})
            except Exception as e2:
                log("music restart failed", e2)
                return
        if pos and pos > 5:
            await asyncio.sleep(3)
            try:
                await self.ha.service("media_player", "media_seek", {"seek_position": max(0, pos - 3)},
                                      {"entity_id": MUSIC_PLAYER})
            except Exception as e:
                log("seek failed", e)
        self.write_log({"kind": "music_restart", **act})
        log("music restarted", act)

    # ---------- voice broken for everyone ----------
    async def check_voice_broken(self):
        now = time.time()
        recent = [t for t in self.empty_runs if now - t < EMPTY_WINDOW_S]
        if len(recent) < EMPTY_LIMIT:
            return
        if any(k == "voce_rotta" and now - t < REPORT_QUIET_S for t, k, x in self.reported):
            return
        try:
            res = await self.ha.call({"type": "system_log/list"})
        except Exception:
            return
        bad = [r for r in res if now - float(r.get("timestamp") or 0) < 900 and STT_BROKEN.search(
            " ".join(r.get("message") or []) + " " + str(r.get("name")))]
        if not bad:
            return   # wake words on TV or talk, nothing broken
        cause = short(" ".join(bad[0].get("message") or []), 160)
        self.reported.append((now, "voce_rotta", cause))
        text = "La voce non funziona: %d richieste senza parole in 10 minuti. Errore: %s" % (len(recent), cause)
        log("voice broken:", text)
        if self.shadow:
            self.write_log({"kind": "voice_broken", "shadow": True, "text": text})
            return
        try:
            d, s = self.opts.get("notify_service", "").split(".", 1)
            await self.ha.service(d, s, {"message": text, "title": "Guardiano"})
            await self.ha.service("todo", "add_item", {"item": "Voce rotta: richieste senza parole",
                                                     "description": text}, {"entity_id": self.settings().get("todo_list", "")})
        except Exception as e:
            log("voice alert failed", e)
        self.write_log({"kind": "voice_broken", "text": text})

    def write_log(self, entry):
        try:
            os.makedirs(os.path.dirname(self.opts["log_file"]), exist_ok=True)
            with open(self.opts["log_file"], "a", encoding="utf-8") as f:
                f.write(json.dumps({"at": dt.datetime.now().astimezone().isoformat(timespec="seconds"), **entry},
                                   ensure_ascii=False, default=str) + "\n")
        except Exception as e:
            log("log write failed", e)

    # ---------- conversation with the guardian ----------
    def expert_on(self):
        return self.states_cache.get(EXPERT) == "on"

    async def refresh_expert(self):
        if self.conv_test:
            return
        st = await self.ha.state(EXPERT) or {}
        self.states_cache[EXPERT] = st.get("state")

    def conv_sat_id(self):
        return self.conv_sat or self.last_sat or self.settings().get("default_satellite")

    async def test_say(self, text):
        await self.ha.service("input_text", "set_value",
                              {"value": (dt.datetime.now().strftime("%H:%M:%S ") + text)[:255]},
                              {"entity_id": "input_text.guardiano_test_nuovo"})
        log("TEST said:", text)

    async def ask(self, text):
        """Speak as Gervàsia and listen again for the answer, no wake word."""
        self.spoken.append((time.time(), text))
        self.conv_last = time.monotonic()
        if self.conv_test:
            await self.test_say("[ascolta] " + text)
            return "detto (test), ora ascolta"
        if self.shadow:
            log("OMBRA would ask:", text)
            return "MODALITÀ OMBRA: non detto. Continua come se fosse stato detto."
        await self.ha.service("assist_satellite", "start_conversation", {"start_message": text, "preannounce": False},
                              {"entity_id": self.conv_sat_id()})
        return "detto, ora ascolta"

    async def say_plain(self, text):
        """Speak without listening again (fillers, goodbyes)."""
        if self.conv_test:
            await self.test_say(text)
            return
        if self.shadow:
            log("OMBRA would say:", text)
            return
        fake = {"satellite_id": self.conv_sat_id(), "reply": "", "_intent_end_monotonic": time.monotonic() - 60}
        await self.speak(text, fake)

    async def end_conv(self):
        self.conv_messages = []
        self.states_cache[EXPERT] = None
        if self.conv_test:
            await self.test_say("[conversazione chiusa]")
            self.conv_test = False
            return
        if self.shadow:
            log("OMBRA would close the conversation")
            return
        await self.ha.service("script", "turn_on", {"variables": {"fine": True}},
                              {"entity_id": "script.guardiano_conversazione"})

    async def opening_question(self):
        """The sentence that opened the conversation, if it says more than "vediamo insieme"."""
        for r in reversed(list(self.history)):
            if time.monotonic() - r.get("_intent_end_monotonic", 0) > 60:
                break
            t = r.get("heard") or ""
            bare = OPENING_NOISE.sub(" ", re.sub(r"[^\w' ]", " ", t.lower())).strip()
            return t if len(bare) >= 8 else ""
        return ""

    async def conv_start(self):
        await asyncio.sleep(1.5)   # the script sets the expert switch just before the conversation switch
        await self.refresh_expert()
        self.conv_sat = self.last_sat
        self.conv_messages = []
        self.conv_test = False
        q = await self.opening_question()
        log("conversation opened, expert=%s, question=%r" % (self.expert_on(), q))
        if self.expert_on():
            await self.say_plain(random.choice(CALL_EXPERT))
        if q:
            if not self.expert_on():
                await self.say_plain(random.choice(HELLO_Q))
            await self.converse({"heard": q, "satellite_id": self.conv_sat, "_opening": True,
                                 "_intent_end_monotonic": time.monotonic(), "_test": False, "_conv": True})
        elif not self.expert_on():
            await self.ask(random.choice(HELLO))

    async def conv_ticker(self):
        while True:
            await asyncio.sleep(15)
            try:
                st = await self.ha.state(CONV) or {}
                if st.get("state") == "on" and self.conv_last and time.monotonic() - self.conv_last > CONV_SILENCE_S:
                    log("conversation silent for 3 minutes: closing")
                    self.conv_last = time.monotonic()
                    await self.say_plain(random.choice(BYE_SILENCE))
                    await self.end_conv()
            except Exception as e:
                log("conv ticker error", e)

    def conv_transcript(self):
        """The conversation so far as plain lines: what the person said and what Gervàsia answered."""
        out = []
        for m in self.conv_messages:
            c = m.get("content")
            if m["role"] == "user" and isinstance(c, str):
                try:
                    out.append("Persona: %s" % json.loads(c).get("frase"))
                except Exception:
                    pass
            elif m["role"] == "assistant":
                for b in c or []:
                    if getattr(b, "type", "") == "tool_use" and b.name == "ask":
                        out.append("Gervàsia: %s" % (b.input or {}).get("text"))
        return out[-20:]

    async def conv_tool(self, name, args, req, acts):
        if name == "ask":
            out = await self.ask(args.get("text", ""))
            acts.append({"did" if not self.shadow else "would": "ask", "args": args})
            return out
        if name == "end_conversation":
            await self.say_plain(args.get("goodbye") or "Caso chiuso! A dopo.")
            await self.end_conv()
            acts.append({"did" if not self.shadow else "would": "end_conversation", "args": args})
            return "conversazione chiusa"
        if name == "call_expert":
            if not self.shadow and not self.conv_test:
                await self.ha.service("input_boolean", "turn_on", target={"entity_id": EXPERT})
            self.states_cache[EXPERT] = "on"
            await self.say_plain(random.choice(CALL_EXPERT))
            acts.append({"did" if not self.shadow else "would": "call_expert", "args": args})
            return "esperto attivo: continua tu con più calma, ora ragioni come il modello esperto."
        return "strumento sconosciuto"

    async def converse(self, req):
        """One sentence said to the guardian in a conversation: think, act, answer with ask."""
        async with self.conv_lock:
            t0 = time.monotonic()
            if req.get("_test") and not self.conv_test:
                self.conv_messages = []
            self.conv_test = bool(req.get("_test"))
            await self.refresh_expert()
            if not req.get("_opening") and time.monotonic() - self.fill_at > 4:
                self.fill_at = time.monotonic()
                asyncio.create_task(self.say_plain(random.choice(FILL_EXPERT if self.expert_on() else FILL)))
            system = self.instructions() + CONV_RULES
            if self.shadow and not self.conv_test:
                system += ("\n\nMODALITÀ OMBRA ATTIVA: le azioni non vengono eseguite, vengono solo registrate. "
                           "Comportati esattamente come faresti davvero.")
            now = dt.datetime.now().astimezone().strftime("%A %d %B %Y, %H:%M:%S %Z")
            chi = ((await self.ha.state("input_text.chi_parla")) or {}).get("state", "")
            turn = {"ora": now, "frase": req.get("heard"), "chi_parla": chi,
                    "richieste_precedenti": [{k: v for k, v in r.items() if not k.startswith("_")}
                                             for r in list(self.history)[-6:]]}
            if req.get("_opening"):
                turn["nota"] = "Questa è la frase che ha aperto la conversazione: dice già il problema, rispondi direttamente."
            if not self.conv_messages:
                turn["contesto_casa"] = await self.prefetch()
            self.conv_messages.append({"role": "user", "content": json.dumps(turn, ensure_ascii=False, default=str)})
            acts, steps, final = [], [], ""
            if not self.expert_on() and re.search(r"\besper", req.get("heard") or "", re.I):
                # asked for the expert by name: no need for the model to decide it
                if not self.shadow and not self.conv_test:
                    await self.ha.service("input_boolean", "turn_on", target={"entity_id": EXPERT})
                self.states_cache[EXPERT] = "on"
                if self.conv_messages:
                    tr = self.conv_transcript()
                    self.conv_messages = [{"role": "user", "content": json.dumps(
                        {**turn, "conversazione_finora": tr}, ensure_ascii=False, default=str)}]
            model = self.opts.get("expert_model", "claude-opus-5-5") if self.expert_on() else self.opts.get("model", "claude-sonnet-5-5")
            try:
                for _ in range(MAX_TOOL_TURNS):
                    tm = time.monotonic()
                    resp = await self.claude.messages.create(
                        model=model, max_tokens=1500,
                        system=[{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
                        tools=self.conv_tool_specs(), messages=self.conv_messages)
                    steps.append(["modello " + model, round(time.monotonic() - tm, 1)])
                    self.conv_messages.append({"role": "assistant", "content": resp.content})
                    uses = [b for b in resp.content if b.type == "tool_use"]
                    final = " ".join(b.text for b in resp.content if b.type == "text").strip()
                    if not uses:
                        break
                    results = []
                    done = False
                    switch = None
                    for u in uses:
                        out = await self.run_tool(u.name, u.input or {}, req, acts)
                        steps.append(["tool " + u.name, round(time.monotonic() - tm, 1)])
                        results.append({"type": "tool_result", "tool_use_id": u.id, "content": out})
                        if u.name in ("ask", "end_conversation"):
                            done = True
                        if u.name == "call_expert":
                            switch = (u.input or {}).get("summary", "")
                    if switch is not None and not done:
                        # a different model cannot continue the other model's turns (thinking blocks are bound to it):
                        # hand it the conversation as plain text instead
                        model = self.opts.get("expert_model", "claude-opus-5-5")
                        self.conv_messages = [{"role": "user", "content": json.dumps({
                            **turn, "conversazione_finora": self.conv_transcript(),
                            "nota": "Sei la versione più attenta: rispondi tu a questa frase. Sintesi di chi ti ha passato "
                                    "la conversazione: " + switch}, ensure_ascii=False, default=str)}]
                        continue
                    self.conv_messages.append({"role": "user", "content": results})
                    if done:
                        break
            except Exception as e:
                final = "errore del guardiano: %s" % e
                traceback.print_exc()
            if not any(a.get("args") and ("ask" in (a.get("did"), a.get("would")) or "end_conversation" in (a.get("did"), a.get("would"))) for a in acts):
                # the model never answered aloud: never leave the person waiting in silence, never read an error aloud
                if final and not final.startswith("errore"):
                    await self.ask(final[:300])
                else:
                    self.conv_messages = []
                    await self.ask("Scusa, mi sono incartata un attimo. Puoi ripetermelo?")
            self.conv_messages = self.conv_messages[-30:]
            while self.conv_messages and not (self.conv_messages[0]["role"] == "user"
                                              and isinstance(self.conv_messages[0]["content"], str)):
                self.conv_messages.pop(0)
            secs = round(time.monotonic() - t0, 1)
            log("conversation turn %.1fs heard=%r actions=%s" % (secs, req.get("heard"), acts))
            self.write_log({"kind": "conversation", "secs": secs, "shadow": self.shadow, "model": model, "steps": steps,
                            "heard": req.get("heard"), "actions": acts, "verdict": final})

    # ---------- deciding ----------
    async def prefetch(self):
        """House context handed to the model up front, so it needs fewer tool turns."""
        cfg = self.settings()
        ids = list(cfg.get("context_entities", [])) + list(cfg.get("mute_switches", []))
        for sc in cfg.get("satellites", {}).values():
            if sc.get("sonos_switch"):
                ids.append(sc["sonos_switch"])
        states = {}
        for e in ids:
            st = await self.ha.state(e)
            if st:
                a = st.get("attributes", {})
                states[e] = {"state": st["state"], "changed": st.get("last_changed", "")[11:19],
                             **{k: a[k] for k in ("volume_level", "is_volume_muted", "media_title", "media_artist") if k in a}}
        start = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=5)).isoformat()
        try:
            lb = await self.ha.call({"type": "logbook/get_events", "start_time": start})
            lb = [{"t": str(r.get("when", ""))[11:19] if isinstance(r.get("when"), str) else r.get("when"),
                   "e": r.get("entity_id"), "s": r.get("state") or r.get("message"),
                   "by_person": bool(r.get("context_user_id"))}
                  for r in lb if not str(r.get("entity_id", "")).startswith(("sensor.", "binary_sensor.", "assist_satellite."))][-60:]
        except Exception as e:
            lb = "errore %s" % e
        return {"stati": states, "logbook_5_minuti": lb}

    async def triage(self, system, payload):
        model = self.opts.get("triage_model", "claude-haiku-5-5")
        if not model:
            return True, False, "nessun triage"
        prompt = system + ("\n\nTRIAGE. Do not act now. Decide only whether this request needs the guardian: "
                           "a failure, a useless or 'cannot' answer, a question about the house system, a request "
                           "addressed to you, or a confirmation of a question you asked. When unsure, say yes. "
                           "Set indagine true when answering needs digging into history or logs (why something happened, what went wrong). "
                           "Answer with only a JSON object: {\"intervieni\": true or false, \"indagine\": true or false, \"motivo\": \"few words\"}.")
        resp = await self.claude.messages.create(
            model=model, max_tokens=120,
            system=[{"type": "text", "text": prompt, "cache_control": {"type": "ephemeral"}}],
            messages=[{"role": "user", "content": payload}])
        txt = " ".join(b.text for b in resp.content if b.type == "text")
        try:
            js = json.loads(txt[txt.index("{"):txt.rindex("}") + 1])
            return bool(js.get("intervieni", True)), bool(js.get("indagine", False)), str(js.get("motivo", ""))
        except Exception:
            return True, False, "triage illeggibile: " + txt[:100]

    async def decide(self, req):
        async with self.lock:
            t0 = time.monotonic()
            steps = []
            acts = []
            final = ""
            visible = {k: v for k, v in req.items() if not k.startswith("_")}
            real_errors = [e for e in req.get("errors") or []
                           if (e or {}).get("code") not in ("stt-no-text-recognized", "duplicate_wake_up_detected")]
            if not (req.get("heard") or "").strip() and not real_errors:
                log("skip: no text and no error")
                return
            system = self.instructions()
            if self.shadow and not req.get("_test"):
                system += ("\n\nMODALITÀ OMBRA ATTIVA: le azioni non vengono eseguite, vengono solo registrate. "
                           "Comportati esattamente come faresti davvero.")
            now = dt.datetime.now().astimezone().strftime("%A %d %B %Y, %H:%M:%S %Z")
            previous = [{k: v for k, v in r.items() if not k.startswith("_")} for r in list(self.history)[:-1]][-6:]
            base = {"ora": now, "richiesta_nuova": visible, "richieste_precedenti": previous,
                    "gia_segnalato_ultimi_30_minuti": [{"minuti_fa": int((time.time() - t) // 60), "tipo": k, "testo": x[:120]}
                                                       for t, k, x in self.reported if time.time() - t < REPORT_QUIET_S],
                    "detto_dal_guardiano": [{"secondi_fa": int(time.time() - t), "testo": x}
                                            for t, x in self.spoken if time.time() - t < 600]}
            triage_s = None
            try:
                ctx_task = asyncio.create_task(self.prefetch())
                if OBVIOUS_FAILURE.search(req.get("reply") or "") or real_errors:
                    go, digging, why = True, False, "fallimento evidente, senza triage"
                    triage_s = 0.0
                    steps.append(["triage saltato", 0.0])
                else:
                    go, digging, why = await self.triage(system, json.dumps(base, ensure_ascii=False))
                    triage_s = round(time.monotonic() - t0, 1)
                    steps.append(["triage", triage_s])
                q = (req.get("heard") or "").lower()
                if any(w in q for w in ("perché", "perche", "come mai", "cosa è successo", "cos'è successo",
                                         "che è successo", "log", "registro", "why", "what happened")):
                    digging = True
                if go and digging:
                    hold = random.choice(HOLD_LINES)
                    if self.shadow and not req.get("_test"):
                        acts.append({"would": "speak", "args": {"text": hold}, "note": "frase d'attesa"})
                    else:
                        asyncio.create_task(self.speak(hold, req))
                        acts.append({"did": "speak", "args": {"text": hold}, "note": "frase d'attesa"})
                    base["frase_di_attesa_gia_detta"] = hold
                if not go:
                    ctx_task.cancel()
                    final = "triage: nessun intervento (%s)" % why
                else:
                    tc = time.monotonic()
                    base["contesto_casa"] = await ctx_task
                    steps.append(["attesa contesto", round(time.monotonic() - tc, 1)])
            except Exception as e:
                go = True
                log("triage/prefetch error", e)
            messages = [{"role": "user", "content": json.dumps(base, ensure_ascii=False, default=str)}]
            try:
                for _ in range(MAX_TOOL_TURNS if go else 0):
                    tm = time.monotonic()
                    early = {}
                    async with self.claude.messages.stream(
                            model=self.opts.get("model", "claude-sonnet-5-5"), max_tokens=1500,
                            system=[{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
                            tools=self.tool_specs(), messages=messages) as stream:
                        async for ev in stream:
                            if ev.type != "content_block_stop":
                                continue
                            b = getattr(ev, "content_block", None)
                            if b is None:
                                try:
                                    b = stream.current_message_snapshot.content[ev.index]
                                except Exception:
                                    b = None
                            if b is not None and getattr(b, "type", "") == "tool_use" and b.name == "speak" and b.id not in early:
                                steps.append(["speak deciso", round(time.monotonic() - t0, 1)])
                                early[b.id] = asyncio.create_task(self.run_tool("speak", dict(b.input or {}), req, acts))
                        resp = await stream.get_final_message()
                    steps.append(["modello", round(time.monotonic() - tm, 1), resp.usage.input_tokens,
                                  getattr(resp.usage, "cache_read_input_tokens", 0), resp.usage.output_tokens])
                    messages.append({"role": "assistant", "content": resp.content})
                    blocks = []
                    for b in resp.content:
                        if b.type == "text":
                            blocks.append({"testo": b.text})
                        elif b.type == "tool_use":
                            blocks.append({"strumento": b.name, "argomenti": b.input})
                        else:
                            blocks.append({"tipo": b.type})
                    log("raw", json.dumps({"out_tokens": resp.usage.output_tokens, "blocchi": blocks}, ensure_ascii=False))
                    uses = [b for b in resp.content if b.type == "tool_use"]
                    final = " ".join(b.text for b in resp.content if b.type == "text").strip()
                    if not uses:
                        break
                    results = []
                    for u in uses:
                        tt = time.monotonic()
                        if u.id in early:
                            out = await early[u.id]
                        else:
                            out = await self.run_tool(u.name, u.input or {}, req, acts)
                        steps.append(["tool " + u.name, round(time.monotonic() - tt, 1), len(out)])
                        results.append({"type": "tool_result", "tool_use_id": u.id, "content": out})
                    spoken = [u for u in uses if u.name == "speak"]
                    if spoken:
                        # no extra model call for a closing note: the record is written here
                        others = [u.name for u in uses if u.name != "speak"]
                        final = "Detto: %s%s" % ((spoken[-1].input or {}).get("text", ""),
                                                 (" | anche: " + ", ".join(others)) if others else "")
                        break
                    messages.append({"role": "user", "content": results})
            except Exception as e:
                final = "errore del guardiano: %s" % e
                traceback.print_exc()
            secs = round(time.monotonic() - t0, 1)
            entry = {"at": dt.datetime.now().astimezone().isoformat(timespec="seconds"), "secs": secs, "test": bool(req.get("_test")),
                     "shadow": self.shadow, "triage_s": triage_s, "steps": steps, "request": visible, "actions": acts, "verdict": final}
            log("steps", json.dumps(steps))
            log("decision %.1fs (triage %ss) heard=%r actions=%s verdict=%s" % (secs, triage_s, req.get("heard"), acts, final[:200]))
            try:
                os.makedirs(os.path.dirname(self.opts["log_file"]), exist_ok=True)
                with open(self.opts["log_file"], "a", encoding="utf-8") as f:
                    f.write(json.dumps(entry, ensure_ascii=False, default=str) + "\n")
            except Exception as e:
                log("log write failed", e)
            label = ("TEST " if req.get("_test") else "OMBRA " if self.shadow else "") + ("interviene" if acts else "nessun intervento")
            await self.ha.rest("POST", "/states/sensor.guardiano_ultima_decisione", {
                "state": label, "attributes": {
                    "friendly_name": "Guardiano: ultima decisione", "sentito": req.get("heard"),
                    "risposta_gervasia": req.get("reply"), "azioni": short(acts, 1500),
                    "giudizio": final[:1500], "secondi": secs}})


async def main():
    opts = load_options()
    if not opts.get("anthropic_api_key"):
        log("anthropic_api_key is empty: set it in the add-on configuration")
        while True:
            await asyncio.sleep(3600)
    while True:
        try:
            async with aiohttp.ClientSession() as s:
                ha = HA(s)
                await ha.connect()
                await Guardian(ha, opts).watch()
        except Exception as e:
            log("restarting after error:", e)
            traceback.print_exc()
            await asyncio.sleep(10)


if __name__ == "__main__":
    asyncio.run(main())
