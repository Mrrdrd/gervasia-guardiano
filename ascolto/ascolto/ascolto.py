"""Ascolto: rolling recorder for the ReSpeaker, to collect real device audio
for retraining "Ehi Gervàsia".

What it does, in plain words:
  1. Receives the ReSpeaker microphone over the network (UDP) and keeps only
     the last N minutes in memory (a ring buffer). Nothing is kept on disk
     unless something interesting happens.
  2. Saves a short clip to /share/ascolto/<day>/ when:
       - a satellite (ReSpeaker or BOX) starts listening  -> "wake_<device>"
         (a BOX wake with the ReSpeaker idle is a ReSpeaker MISS: gold)
       - someone says "segna" to Gervàsia (seen in the Chi parla log),
         or presses the "Segna" button                   -> "segna" (last 30 s)
       - the shadow detector (same model, run here on the stream) sees a
         near miss (probability between near_min and the cutoff) -> "near"
       - the shadow detector fires but the ReSpeaker did not wake -> "shadow"
  3. Writes one line per clip in index.csv, so labelling later is easy.

It never sends audio anywhere else and never plays anything.
"""
import asyncio
import collections
import csv
import datetime as dt
import json
import logging
import os
import shutil
import struct
import sys
import time
import wave

import numpy as np

LOG = logging.getLogger("ascolto")
RATE = 16000
CH = 2


def load_options(path="/data/options.json"):
    opts = {
        "udp_port": 5055,
        "buffer_minutes": 20,
        "out_dir": "/share/ascolto",
        "keep_days": 365,
        "warn_days": 14,
        "max_clips_per_hour": 60,
        "wake_before_s": 8,
        "wake_after_s": 4,
        "segna_before_s": 30,
        "respeaker_entity": "assist_satellite.respeaker_salotto_assist_satellite",
        "other_satellites": ["assist_satellite.esp32_s3_box_3_63bb38_assist_satellite"],
        "chi_parla_log": "/share/chi_parla/log.jsonl",
        "segna_words": ["segna", "segno", "segnalo", "non mi hai sentito"],
        "shadow_model": "/config/esphome/hey_gervasia_v2/hey_gervasia_v2.json",
        "shadow_cutoff": 0.50,
        "near_min": 0.20,
        "shadow_channel": 0,
    }
    if os.path.exists(path):
        with open(path) as f:
            opts.update(json.load(f))
    return opts


class Ring:
    """Last N minutes of audio, indexed by the device frame counter."""

    def __init__(self, minutes, ch=CH):
        self.ch = ch
        self.size = int(minutes * 60 * RATE)
        self.buf = np.zeros((self.size, ch), dtype=np.int16)
        self.head = None      # device frame number of the next sample to write
        self.lost = 0
        self.wall = None      # wall clock time of frame `head`

    def push(self, seq, pcm):
        frames = pcm.reshape(-1, self.ch)
        n = len(frames)
        if self.head is None:
            self.head = seq
        gap = (seq - self.head) & 0xFFFFFFFF
        back = (self.head - seq) & 0xFFFFFFFF
        if gap >= 0x80000000 and back <= RATE * 5:
            # slightly late or duplicate packet, drop it
            return
        if gap > RATE * 5:
            # long jump forward or backward (the ReSpeaker restarted and its
            # counter began again from zero, or WiFi was out): restart counting
            self.head = seq
            gap = 0
        if gap:
            self.lost += gap
            self._write(np.zeros((min(gap, self.size), self.ch), np.int16))
        self._write(frames)
        self.wall = time.time()

    def _write(self, frames):
        n = len(frames)
        if n >= self.size:
            frames = frames[-self.size:]
            n = self.size
        i = self.head % self.size
        first = min(n, self.size - i)
        self.buf[i:i + first] = frames[:first]
        if first < n:
            self.buf[:n - first] = frames[first:]
        self.head = (self.head + n) & 0xFFFFFFFF

    def last(self, seconds):
        """Return the last `seconds` of audio (or less if not yet filled)."""
        if self.head is None:
            return np.zeros((0, self.ch), np.int16)
        n = min(int(seconds * RATE), self.size)
        i = self.head % self.size
        if n <= i:
            return self.buf[i - n:i].copy()
        return np.concatenate([self.buf[self.size - (n - i):], self.buf[:i]])


class Recorder:
    def __init__(self, opts):
        self.o = opts
        self.ring = Ring(opts["buffer_minutes"])
        # BOX-3 microphone (Gabe, Dec 6): mono, packets tagged "GVB1"
        self.box_ring = Ring(opts["buffer_minutes"], ch=1)
        self.box_packets = 0
        self.clip_times = collections.deque()
        self.respeaker_state = "idle"
        self.last_respeaker_wake = 0.0
        self.pending = []
        self.shadow = None
        self.shadow_feat = None
        self.shadow_best = 0.0
        self.shadow_best_t = 0.0
        self.shadow_cool = 0.0
        self.packets = 0
        self._init_shadow()

    # ---------- shadow detector ----------
    def _init_shadow(self):
        path = self.o.get("shadow_model")
        if not path or not os.path.exists(path):
            LOG.warning("shadow detector off: model not found at %s", path)
            return
        try:
            from pymicro_wakeword import MicroWakeWord, MicroWakeWordFeatures
            self.shadow = MicroWakeWord.from_config(path)
            self.shadow_feat = MicroWakeWordFeatures()
            LOG.info("shadow detector on: %s", path)
        except Exception as e:  # keep recording even if this fails
            LOG.warning("shadow detector off: %s", e)

    def _shadow(self, mono):
        if not self.shadow:
            return
        now = time.time()
        for f in self.shadow_feat.process_streaming(mono.tobytes()):
            p = self.shadow.process_streaming_prob(f) or 0.0
            if p > self.shadow_best:
                self.shadow_best, self.shadow_best_t = p, now
        # decide once per second on the best value seen in the last second
        if now - self.shadow_best_t > 1.0 and self.shadow_best > 0:
            p, t = self.shadow_best, self.shadow_best_t
            self.shadow_best = 0.0
            if now < self.shadow_cool:
                return
            woke = abs(self.last_respeaker_wake - t) < 3
            if p >= self.o["shadow_cutoff"] and not woke:
                self.schedule("shadow", t, 6, 2, {"prob": round(p, 3)})
                self.shadow_cool = now + 5
            elif self.o["near_min"] <= p < self.o["shadow_cutoff"]:
                self.schedule("near", t, 6, 2, {"prob": round(p, 3)})
                self.shadow_cool = now + 5

    # ---------- audio in ----------
    def on_packet(self, data):
        if len(data) >= 10 and data[:4] == b"GVB1":
            seq = struct.unpack("<I", data[4:8])[0]
            pcm = np.frombuffer(data[8:8 + ((len(data) - 8) // 2) * 2], dtype="<i2")
            self.box_ring.push(seq, pcm)
            self.box_packets += 1
            return
        if len(data) < 12 or data[:4] != b"GVA1":
            return
        seq = struct.unpack("<I", data[4:8])[0]
        pcm = np.frombuffer(data[8:8 + ((len(data) - 8) // 4) * 4], dtype="<i2")
        self.ring.push(seq, pcm)
        self.packets += 1
        self._shadow(pcm.reshape(-1, CH)[:, self.o["shadow_channel"]].copy())

    # ---------- events ----------
    def schedule(self, kind, t_event, before, after, extra=None):
        """Save audio from t_event-before to t_event+after, once `after` has passed."""
        self.pending.append((t_event + after + 0.3, kind, t_event, before, after, extra or {}))

    def on_satellite(self, entity, new, old):
        if new != "listening" or old == "listening":
            if entity == self.o["respeaker_entity"]:
                self.respeaker_state = new
            return
        now = time.time()
        if entity == self.o["respeaker_entity"]:
            self.respeaker_state = new
            self.last_respeaker_wake = now
            self.schedule("wake_respeaker", now, self.o["wake_before_s"], self.o["wake_after_s"])
        elif entity in self.o["other_satellites"]:
            # another device woke. If the ReSpeaker stayed idle, it missed this call.
            missed = now - self.last_respeaker_wake > 3
            name = entity.split(".")[1].split("_assist")[0]
            self.schedule("missed_by_respeaker" if missed else "wake_" + name, now,
                          self.o["wake_before_s"], self.o["wake_after_s"], {"device": entity})

    def on_segna(self, why):
        now = time.time()
        self.schedule("segna", now, self.o["segna_before_s"], 1, {"why": why})

    async def tick(self):
        while True:
            await asyncio.sleep(0.5)
            now = time.time()
            due = [p for p in self.pending if p[0] <= now]
            self.pending = [p for p in self.pending if p[0] > now]
            for _, kind, t_event, before, after, extra in due:
                self.save(kind, t_event, before, after, extra)

    def save(self, kind, t_event, before, after, extra):
        self._save_box(kind, t_event, before, after, extra)
        if self.ring.wall is None:
            LOG.info("skip %s: no audio received yet", kind)
            return
        if time.time() - self.ring.wall > 5:
            LOG.info("skip %s: no audio from the ReSpeaker for %d s", kind, time.time() - self.ring.wall)
            return
        now = time.time()
        while self.clip_times and now - self.clip_times[0] > 3600:
            self.clip_times.popleft()
        if len(self.clip_times) >= self.o["max_clips_per_hour"] and kind == "near":
            LOG.info("skip %s: hourly limit", kind)
            return
        # The newest sample in the ring arrived at ring.wall. The clip must end at
        # t_event + after, so skip the audio that came in after that moment.
        extra_tail = max(0.0, self.ring.wall - (t_event + after))
        audio = self.ring.last(before + after + extra_tail)
        cut = int(extra_tail * RATE)
        if cut:
            audio = audio[:-cut]
        if len(audio) == 0:
            return
        day = dt.datetime.fromtimestamp(t_event).strftime("%Y%m%d")
        stamp = dt.datetime.fromtimestamp(t_event).strftime("%H%M%S")
        folder = os.path.join(self.o["out_dir"], day)
        os.makedirs(folder, exist_ok=True)
        name = f"{stamp}_{kind}.wav"
        path = os.path.join(folder, name)
        with wave.open(path, "wb") as w:
            w.setnchannels(CH)
            w.setsampwidth(2)
            w.setframerate(RATE)
            w.writeframes(audio.astype("<i2").tobytes())
        self.clip_times.append(now)
        idx = os.path.join(folder, "index.csv")
        new = not os.path.exists(idx)
        with open(idx, "a", newline="") as f:
            wr = csv.writer(f)
            if new:
                wr.writerow(["file", "kind", "time", "seconds", "event_at_s", "extra", "label"])
            wr.writerow([name, kind, dt.datetime.fromtimestamp(t_event).isoformat(timespec="seconds"),
                         round(len(audio) / RATE, 2), before, json.dumps(extra), ""])
        LOG.info("saved %s (%.1f s) %s", path, len(audio) / RATE, extra)

    def _save_box(self, kind, t_event, before, after, extra):
        """Same moment, from the BOX microphone: <time>_<kind>_box.wav (mono)."""
        try:
            r = self.box_ring
            if r.wall is None or time.time() - r.wall > 5:
                return
            extra_tail = max(0.0, r.wall - (t_event + after))
            audio = r.last(before + after + extra_tail)
            cut = int(extra_tail * RATE)
            if cut:
                audio = audio[:-cut]
            if len(audio) == 0:
                return
            day = dt.datetime.fromtimestamp(t_event).strftime("%Y%m%d")
            stamp = dt.datetime.fromtimestamp(t_event).strftime("%H%M%S")
            folder = os.path.join(self.o["out_dir"], day)
            os.makedirs(folder, exist_ok=True)
            name = f"{stamp}_{kind}_box.wav"
            with wave.open(os.path.join(folder, name), "wb") as w:
                w.setnchannels(1)
                w.setsampwidth(2)
                w.setframerate(RATE)
                w.writeframes(audio.astype("<i2").tobytes())
            idx = os.path.join(folder, "index.csv")
            new = not os.path.exists(idx)
            with open(idx, "a", newline="") as f:
                wr = csv.writer(f)
                if new:
                    wr.writerow(["file", "kind", "time", "seconds", "event_at_s", "extra", "label"])
                wr.writerow([name, kind + "_box", dt.datetime.fromtimestamp(t_event).isoformat(timespec="seconds"),
                             round(len(audio) / RATE, 2), before, json.dumps(extra), ""])
            LOG.info("saved %s (%.1f s, box)", name, len(audio) / RATE)
        except Exception as e:
            LOG.warning("box clip: %s", e)

    async def cleanup(self):
        """Delete day folders older than keep_days. Gabe, Dec 6: keep a year, and
        warn him (phone + HA notification) warn_days before a folder is deleted."""
        warned_path = os.path.join(self.o["out_dir"], ".warned.json")
        while True:
            try:
                today = dt.date.today()
                limit = (today - dt.timedelta(days=self.o["keep_days"])).strftime("%Y%m%d")
                warn = (today - dt.timedelta(days=self.o["keep_days"] - self.o["warn_days"])).strftime("%Y%m%d")
                try:
                    warned = dict(json.load(open(warned_path)))  # day folder -> date warned
                except Exception:
                    warned = {}
                stamp = today.isoformat()

                def mark(ds):
                    for d in ds:
                        warned[d] = stamp
                    json.dump(warned, open(warned_path, "w"))
                if os.path.isdir(self.o["out_dir"]):
                    days = sorted(d for d in os.listdir(self.o["out_dir"]) if d.isdigit() and len(d) == 8)
                    soon = [d for d in days if limit <= d < warn and d not in warned]
                    if soon:
                        msg = ("Ascolto: le registrazioni dei giorni %s saranno cancellate tra circa %d giorni "
                               "(si tengono %d giorni). Se servono, spostale da /share/ascolto."
                               % (", ".join(soon), self.o["warn_days"], self.o["keep_days"]))
                        if await notify(msg):
                            mark(soon)
                    for d in days:
                        if d < limit:
                            if d not in warned:
                                # never delete without a warning first
                                if await notify("Ascolto: le registrazioni del %s stanno per essere cancellate "
                                                "(piu vecchie di %d giorni). Verranno cancellate tra %d giorni."
                                                % (d, self.o["keep_days"], self.o["warn_days"])):
                                    mark([d])
                                continue
                            # and only warn_days after that warning
                            if (today - dt.date.fromisoformat(warned[d])).days < self.o["warn_days"]:
                                continue
                            shutil.rmtree(os.path.join(self.o["out_dir"], d), ignore_errors=True)
                            LOG.info("removed old day %s", d)
            except Exception as e:
                LOG.warning("cleanup: %s", e)
            await asyncio.sleep(3600)

    async def status(self):
        while True:
            await asyncio.sleep(300)
            LOG.info("packets %d, frames lost %d, pending %d, box packets %d, box frames lost %d",
                     self.packets, self.ring.lost, len(self.pending), self.box_packets, self.box_ring.lost)


async def notify(message):
    """Phone notification to Gabe plus a Home Assistant notification. True if sent."""
    token = os.environ.get("SUPERVISOR_TOKEN")
    if not token:
        LOG.warning("notify skipped (no token): %s", message)
        return False
    import aiohttp
    ok = False
    try:
        async with aiohttp.ClientSession(headers={"Authorization": "Bearer " + token}) as s:
            for svc, data in (("notify/mobile_app_rdr_iphone", {"title": "Registrazioni Gervasia", "message": message}),
                              ("persistent_notification/create", {"title": "Registrazioni Gervasia", "message": message})):
                async with s.post("http://supervisor/core/api/services/" + svc, json=data) as r:
                    ok = ok or r.status < 300
        LOG.info("notified: %s", message)
    except Exception as e:
        LOG.warning("notify failed: %s", e)
    return ok


class Udp(asyncio.DatagramProtocol):
    def __init__(self, rec):
        self.rec = rec

    def datagram_received(self, data, addr):
        try:
            self.rec.on_packet(data)
        except Exception as e:
            LOG.warning("packet: %s", e)


async def ha_events(rec, url, token):
    """Follow satellite state changes and the 'segna' button event in Home Assistant."""
    import aiohttp
    watched = {rec.o["respeaker_entity"], *rec.o["other_satellites"]}
    while True:
        try:
            async with aiohttp.ClientSession() as s, s.ws_connect(url, heartbeat=30) as ws:
                await ws.receive_json()
                await ws.send_json({"type": "auth", "access_token": token})
                if (await ws.receive_json()).get("type") != "auth_ok":
                    raise RuntimeError("HA auth failed")
                await ws.send_json({"id": 1, "type": "subscribe_events", "event_type": "state_changed"})
                await ws.send_json({"id": 2, "type": "subscribe_events", "event_type": "esphome.ascolto_segna"})
                LOG.info("connected to Home Assistant")
                async for msg in ws:
                    m = json.loads(msg.data)
                    if m.get("type") != "event":
                        continue
                    ev = m["event"]
                    if ev["event_type"] == "esphome.ascolto_segna":
                        rec.on_segna("button")
                        continue
                    d = ev["data"]
                    if d.get("entity_id") in watched:
                        new = (d.get("new_state") or {}).get("state")
                        old = (d.get("old_state") or {}).get("state")
                        rec.on_satellite(d["entity_id"], new, old)
        except Exception as e:
            LOG.warning("HA connection: %s, retry in 10 s", e)
            await asyncio.sleep(10)


async def follow_chi_parla(rec):
    """Tail the Chi parla log: a transcript containing a 'segna' word marks a miss."""
    path = rec.o["chi_parla_log"]
    words = [w.lower() for w in rec.o["segna_words"]]
    pos = os.path.getsize(path) if os.path.exists(path) else 0
    while True:
        await asyncio.sleep(1)
        try:
            size = os.path.getsize(path)
        except OSError:
            continue
        if size < pos:
            pos = 0
        if size == pos:
            continue
        with open(path, encoding="utf-8", errors="replace") as f:
            f.seek(pos)
            chunk = f.read()
            pos = f.tell()
        for line in chunk.splitlines():
            try:
                text = str(json.loads(line).get("testo") or json.loads(line).get("text") or "")
            except Exception:
                text = line
            if any(w in text.lower() for w in words):
                rec.on_segna("voice: " + text[:80])


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    opts = load_options(sys.argv[1] if len(sys.argv) > 1 else "/data/options.json")
    rec = Recorder(opts)
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(lambda: Udp(rec), local_addr=("0.0.0.0", opts["udp_port"]))
    LOG.info("listening for audio on UDP %d, buffer %d min", opts["udp_port"], opts["buffer_minutes"])
    tasks = [rec.tick(), rec.cleanup(), rec.status(), follow_chi_parla(rec)]
    token = os.environ.get("SUPERVISOR_TOKEN")
    if token and not opts.get("no_ha"):
        tasks.append(ha_events(rec, "ws://supervisor/core/websocket", token))
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
