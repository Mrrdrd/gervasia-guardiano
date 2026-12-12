"""Train "Ehi Gervasia" v4 on the HP (Gabe, Dec 3 2026).

Same recipe as hey_gervasia_training.ipynb (the Colab notebook behind v2 and v3),
run without anyone clicking, plus the new real material:
  * family recordings (phone)             /homeassistant/wake_training/ehi_gervasia_*.zip
  * Pina through the ReSpeaker            /homeassistant/wake_recordings/9e18.../Gervasia
  * ReSpeaker clips saved by Ascolto      /share/ascolto/<day>/*.wav + labels.csv + wakes.json
      positives: the 2 s just before a real "Ehi Gervasia" wake, or before another
                 device woke, or around a near miss where speech recognition heard it
      negatives: near misses and false wakes with no "Gervasia" in them (TV, chatter)
A random 20% of the real ReSpeaker clips is kept out of training and used at the end
to compare v4 with v2 honestly. Output: /share/ascolto/train/.
"""
import csv, glob, hashlib, json, os, random, re, shutil, subprocess, sys, time, wave, zipfile
import numpy as np

OUT = "/share/ascolto/train"
WORK = "/data/work"
os.makedirs(OUT, exist_ok=True)
os.makedirs(WORK, exist_ok=True)
os.chdir(WORK)
LOGF = open(os.path.join(OUT, "log.txt"), "a")


def log(*a):
    s = time.strftime("%Y-%m-%d %H:%M:%S ") + " ".join(str(x) for x in a)
    print(s, flush=True)
    LOGF.write(s + "\n")
    LOGF.flush()


def sh(cmd):
    log("$", cmd[:200])
    r = subprocess.run(["bash", "-o", "pipefail", "-c", cmd])
    if r.returncode:
        raise RuntimeError(f"failed ({r.returncode}): {cmd[:200]}")


opts = json.load(open("/data/options.json")) if os.path.exists("/data/options.json") else {}
THREADS = int(opts.get("threads", 4))
for v in ("OMP_NUM_THREADS", "TF_NUM_INTRAOP_THREADS", "TF_NUM_INTEROP_THREADS", "MKL_NUM_THREADS"):
    os.environ[v] = str(THREADS)
SAMPLES = int(opts.get("samples_per_combo", 1200))
STEPS = int(opts.get("training_steps", 20000))
# v4b (Dec 3): v4 woke on far too much TV. Leave out the positives cut by guesswork
# and give the real ReSpeaker negatives more weight.
SKIP = set(opts.get("skip_labels", ["pos_failed_before_alexa", "pos_near"]))
REAL_NEG_WEIGHT = float(opts.get("real_neg_weight", 15.0))

CONFIG = {
    "WAKE_WORD_NAME": "hey_gervasia",
    "CLIP_DURATION_MS": 1800,
    "VARIANTS": ["ehi gervàsia", "hey gervàsia"],
    "LANGUAGE": "it_IT",
    "EXTRA_VOICES": ["en_US-libritts_r-medium"],
    "EXTRA_VARIANTS": ["hey jer vah zee ah", "ay jair vah zee ah"],
    "REAL_SAMPLE_COPIES": 30,
    "NEGATIVE_CLASS_WEIGHT": 20,
}
log("start", json.dumps({"samples": SAMPLES, "steps": STEPS, "threads": THREADS}))


def done(step):
    return os.path.exists(f"{WORK}/.done_{step}")


def mark(step):
    open(f"{WORK}/.done_{step}", "w").write(time.ctime())
    log("step done:", step)


# ---------------------------------------------------------------- audio helpers
def read_wav(path):
    with wave.open(path) as w:
        ch, sr, n = w.getnchannels(), w.getframerate(), w.getnframes()
        a = np.frombuffer(w.readframes(n), dtype="<i2")
    if ch > 1:
        a = a.reshape(-1, ch)[:, 0]
    if sr != 16000:
        raise ValueError(f"{path}: {sr} Hz")
    return a.copy()


def write_wav(path, a):
    with wave.open(path, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(16000)
        w.writeframes(np.asarray(a, dtype="<i2").tobytes())


def cut(a, start_s, end_s):
    s, e = max(0, int(start_s * 16000)), min(len(a), int(end_s * 16000))
    return a[s:e]


# ---------------------------------------------------------------- audit mode
# Gabe, Dec 12: sort the clips saved since v4e (Dec 5) by which wake word they hold,
# so he only listens to the doubtful ones. Nothing is trained, nothing is deleted:
# clips are COPIED into /share/ascolto/review/<folder>/, numbered after the last
# number already used, and every score goes in a CSV.
if opts.get("mode") == "audit":
    import datetime as dt
    from pymicro_wakeword import MicroWakeWord, MicroWakeWordFeatures, Model

    A_FROM = str(opts.get("audit_from", "20261205"))
    A_TO = str(opts.get("audit_to", dt.date.today().strftime("%Y%m%d")))
    SRC = "/share/ascolto"
    REV = f"{SRC}/review"
    DEST = f"{REV}/" + opts.get("audit_folder", "7 Since v4e")
    GERV = ["/config/esphome/hey_gervasia_v4e/hey_gervasia_v4e.json",
            "/config/esphome/hey_gervasia_v2/hey_gervasia_v2.json"]
    GERV = [g if os.path.exists(g) else g.replace("/config/", "/homeassistant/") for g in GERV]

    def scores(a, make, window):
        """Highest average of `window` consecutive model outputs, like the device does."""
        mw = make()
        ft = MicroWakeWordFeatures()
        x = np.concatenate([np.zeros(8000, np.int16), a, np.zeros(8000, np.int16)])
        hist, best_w, best_t = [], 0.0, 0.0
        n = 0
        for i in range(0, len(x) - 160, 160):
            for f in ft.process_streaming(x[i:i + 160].tobytes()):
                pr = mw.process_streaming_prob(f)
                if pr is None:
                    # the model only answers every few frames; a missing answer is not a 0
                    continue
                hist.append(pr)
                n += 1
                if len(hist) > window:
                    hist.pop(0)
                m = sum(hist) / len(hist)
                if m > best_w:
                    best_w, best_t = m, i / 16000 - 0.5
        mw.close()
        return best_w, best_t

    def read_any(path):
        with wave.open(path) as w:
            ch, n = w.getnchannels(), w.getnframes()
            a = np.frombuffer(w.readframes(n), dtype="<i2")
        return [a.reshape(-1, ch)[:, c].copy() for c in range(ch)] if ch > 1 else [a.copy()]

    # transcripts said right after each moment (Chi parla log)
    talk = []
    try:
        for line in open("/share/chi_parla/log.jsonl", encoding="utf-8", errors="replace"):
            try:
                j = json.loads(line)
                talk.append((float(j.get("t", 0)), str(j.get("testo") or "")))
            except Exception:
                pass
    except OSError:
        pass

    def said_after(t):
        return " | ".join(x for tt, x in talk if t - 1 <= tt <= t + 30 and x)[:200]

    # last number already used in the review folders
    last = 0
    for f in glob.glob(f"{SRC}/review*.csv") + glob.glob(f"{REV}/**/*.csv", recursive=True):
        try:
            for row in csv.reader(open(f)):
                for c in row[:2]:
                    if c.strip().isdigit():
                        last = max(last, int(c))
        except Exception:
            pass
    for f in glob.glob(f"{REV}/**/*.wav", recursive=True):
        m = re.match(r"(\d+)", os.path.basename(f))
        if m:
            last = max(last, int(m.group(1)))
    log("audit", A_FROM, "to", A_TO, "numbering after", last)

    rows = []
    days = sorted(d for d in os.listdir(SRC) if d.isdigit() and A_FROM <= d <= A_TO)
    for d in days:
        idx = f"{SRC}/{d}/index.csv"
        if not os.path.exists(idx):
            continue
        for r in csv.DictReader(open(idx)):
            f = f"{SRC}/{d}/{r['file']}"
            if not os.path.exists(f):
                continue
            try:
                chans = read_any(f)
            except Exception as e:
                log("skip", f, e)
                continue
            g, gt, gm = 0.0, 0.0, ""
            for path in GERV:
                for a in chans:
                    sc, t = scores(a, lambda: MicroWakeWord.from_config(path), 5)
                    if sc > g:
                        g, gt, gm = sc, t, os.path.basename(path).split("_")[-1].split(".")[0]
            al = max(scores(a, lambda: MicroWakeWord.from_builtin(Model.ALEXA), 5)[0] for a in chans)
            ja = max(scores(a, lambda: MicroWakeWord.from_builtin(Model.HEY_JARVIS), 5)[0] for a in chans)
            t_ev = dt.datetime.fromisoformat(r["time"]).timestamp()
            if g >= 0.6 and g > al + 0.15:
                group = "1 Ehi Gervasia"
            elif al >= 0.6 and al > g + 0.15:
                group = "3 Alexa"
            elif ja >= 0.6 and ja > g + 0.15:
                group = "3 Alexa"
            elif max(g, al) >= 0.25:
                group = "2 Unsure"
            else:
                group = "4 Nothing"
            rows.append(dict(day=d, file=r["file"], kind=r["kind"], gervasia=round(g, 3), model=gm,
                             at_s=round(gt, 1), alexa=round(al, 3), jarvis=round(ja, 3), group=group,
                             said_after=said_after(t_ev)))
        log("audit day", d, "done,", len(rows), "clips so far")

    # copy: everything except plain "near"/"_box" clips that hold nothing
    os.makedirs(DEST, exist_ok=True)
    order = {"1 Ehi Gervasia": 0, "2 Unsure": 1, "3 Alexa": 2, "4 Nothing": 3}
    rows.sort(key=lambda x: (order[x["group"]], x["day"], x["file"]))
    n = last
    for x in rows:
        x["number"] = ""
        if x["group"] == "4 Nothing" and (x["kind"].startswith("near") or x["kind"].endswith("_box")):
            continue
        n += 1
        x["number"] = n
        folder = f"{DEST}/{x['group']}"
        os.makedirs(folder, exist_ok=True)
        shutil.copy(f"{SRC}/{x['day']}/{x['file']}", f"{folder}/{n:03d} {x['day'][4:]} {x['file']}")
    with open(f"{DEST}/scores.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["number", "group", "day", "file", "kind", "gervasia", "model",
                                           "at_s", "alexa", "jarvis", "said_after"])
        w.writeheader()
        for x in rows:
            w.writerow(x)
    summary = {}
    for x in rows:
        k = (x["group"], x["kind"].replace("_esp32_s3_box_3_63bb38", "_box"))
        summary[k] = summary.get(k, 0) + 1
    with open(f"{DEST}/summary.txt", "w") as fh:
        fh.write(f"Clips {A_FROM} to {A_TO}: {len(rows)} scored, numbered {last + 1} to {n}\n")
        for (gname, kind), c in sorted(summary.items()):
            fh.write(f"{gname:16s} {kind:28s} {c}\n")
    log("audit finished:", len(rows), "clips scored, copied", n - last, "numbered", last + 1, "to", n)
    sys.exit(0)


# ---------------------------------------------------------------- 1. voices
import urllib.request

if not done("voices"):
    vj = f"{WORK}/voices.json"
    urllib.request.urlretrieve("https://huggingface.co/rhasspy/piper-voices/resolve/main/voices.json", vj)
    allv = json.load(open(vj))
    voices = {}
    for key, info in allv.items():
        if key.startswith(CONFIG["LANGUAGE"]) or key in CONFIG["EXTRA_VOICES"]:
            l = info["language"]["code"]
            spk = key.replace(f"{l}-", "").rsplit("-", 1)[0]
            voices[key] = f"https://huggingface.co/rhasspy/piper-voices/resolve/main/{l.split('_')[0]}/{l}/{spk}/{info['quality']}/{key}.onnx"
    for name, url in voices.items():
        urllib.request.urlretrieve(url, f"{WORK}/{name}.onnx")
        urllib.request.urlretrieve(url + ".json", f"{WORK}/{name}.onnx.json")
    json.dump(voices, open(f"{WORK}/voices_used.json", "w"))
    log("voices", list(voices))
    mark("voices")
voices = json.load(open(f"{WORK}/voices_used.json"))

# ---------------------------------------------------------------- 2. synthetic samples
GEN = f"{WORK}/generated_samples"
if not done("synthetic"):
    shutil.rmtree(GEN, ignore_errors=True)
    os.makedirs(GEN)
    idx = 0
    jobs = []
    for name in voices:
        words = CONFIG["EXTRA_VARIANTS"] if name in CONFIG["EXTRA_VOICES"] else CONFIG["VARIANTS"]
        for w in words:
            jobs.append((name, w))
    for name, w in jobs:
        tmp = f"{WORK}/tmp_gen"
        shutil.rmtree(tmp, ignore_errors=True)
        sh(f'cd /opt/piper-sample-generator && python -m piper_sample_generator "{w}" '
           f'--model {WORK}/{name}.onnx --max-samples {SAMPLES} --batch-size 50 --output-dir {tmp}')
        for f in sorted(os.listdir(tmp)):
            if f.endswith(".wav"):
                os.rename(f"{tmp}/{f}", f"{GEN}/{idx}.wav")
                idx += 1
        log("synthetic", name, w, "total", idx)
    open(f"{WORK}/.n_synthetic", "w").write(str(idx))
    mark("synthetic")

# ---------------------------------------------------------------- 3. real positives and negatives
# v4c (Dec 4): the clips were checked one by one with speech recognition and the
# good ones saved in /share/ascolto/clean (pos = real calls, neg = false wakes).
CLEAN = "/share/ascolto/clean"
USE_CLEAN = bool(opts.get("use_clean", True)) and os.path.isdir(f"{CLEAN}/pos")
# v4d (Dec 4 evening): Gabe listened to every clip. Only what he passed is used.
#   gabe_not_good.txt   clips he rejected (calls and November recordings), never used
#   gabe_test_calls.txt real calls kept only for testing (file,folder)
#   gabe_noise.txt      unsure clips he called noise -> "don't wake" examples
#   neg_v4c/            clips v4c woke on that he confirmed contain no call
# The ~400 TV/chatter "near" clips nobody listened to are left out (too risky).
MODEL = "v4e"
def _lines(p):
    return [l.strip() for l in open(p)] if os.path.exists(p) else []
NOT_GOOD = set(l for l in _lines(f"{CLEAN}/gabe_not_good.txt") if l)
TEST_CALLS = [l.split(",") for l in _lines(f"{CLEAN}/gabe_test_calls.txt") if l]
NOISE = [l.split(",") for l in _lines(f"{CLEAN}/gabe_noise.txt") if l]
# v4e (Dec 4, 19:53): Gabe asked to put the ~400 TV/chatter clips back as "don't wake" examples
USE_NEAR = bool(opts.get("use_unreviewed_near", True))
# clips already used elsewhere (checked clean set, v4c false wakes incl. test call 167) are not reused
USED_ELSEWHERE = set()
if os.path.exists(f"{CLEAN}/index.csv"):
    for _r in csv.DictReader(open(f"{CLEAN}/index.csv")):
        _d, _f = _r["source_clip"].split("/")
        USED_ELSEWHERE.add(f"{_d}_{_f[:6]}")
for _p in glob.glob("/share/ascolto/v4c_false_wakes/*.wav"):
    USED_ELSEWHERE.add(os.path.basename(_p)[:15])
RECIPE = json.dumps({"skip": sorted(SKIP), "neg": REAL_NEG_WEIGHT, "clean": USE_CLEAN, "model": MODEL,
                     "n_clean": len(glob.glob(f"{CLEAN}/*/*.wav")) if USE_CLEAN else 0,
                     "not_good": len(NOT_GOOD), "near": USE_NEAR, "noise": len(NOISE), "fix": 1, "nov_test": 1,
                     "nov": int(sum(os.path.getmtime(p) for p in glob.glob("/share/ascolto/nov_trimmed/*.wav")))})
old_recipe = open(f"{WORK}/.recipe").read() if os.path.exists(f"{WORK}/.recipe") else None
if done("real") and old_recipe != RECIPE:
    log("recipe changed, redoing from the real clips:", RECIPE)
    nsyn = int(open(f"{WORK}/.n_synthetic").read()) if os.path.exists(f"{WORK}/.n_synthetic") else 12000
    for f in os.listdir(GEN):
        if f.endswith(".wav") and int(f[:-4]) >= nsyn:
            os.remove(f"{GEN}/{f}")
    for st in ("real", "features", "train"):
        if os.path.exists(f"{WORK}/.done_{st}"):
            os.remove(f"{WORK}/.done_{st}")
REALNEG = f"{WORK}/real_negatives"
HELD = f"{WORK}/heldout"
if not done("real"):
    shutil.rmtree(REALNEG, ignore_errors=True)
    shutil.rmtree(HELD, ignore_errors=True)
    os.makedirs(REALNEG)
    os.makedirs(f"{HELD}/pos")
    os.makedirs(f"{HELD}/neg")
    start = len(glob.glob(f"{GEN}/*.wav"))
    n = 0

    def add_positive(a, copies, tag):
        global n
        for _ in range(copies):
            write_wav(f"{GEN}/{start + n}.wav", a)
            n += 1

    # family phone recordings, same treatment as the notebook (silence trimmed)
    raw = f"{WORK}/real_raw"
    shutil.rmtree(raw, ignore_errors=True)
    os.makedirs(raw)
    if os.path.isdir("/share/ascolto/nov_trimmed"):
        # the same recordings with the start chime cut off (Dec 4)
        fam = sorted(glob.glob("/share/ascolto/nov_trimmed/*.wav"))
    else:
        for z in glob.glob("/homeassistant/wake_training/ehi_gervasia_*.zip"):
            zipfile.ZipFile(z).extractall(raw)
        fam = [p for p in glob.glob(f"{raw}/**/*", recursive=True) if p.lower().endswith((".wav", ".m4a", ".mp3"))]
    fam = [p for p in fam if os.path.basename(p) not in NOT_GOOD]
    pina = [p for p in glob.glob("/homeassistant/wake_recordings/9e18ee8aa82ee3847dbdbf593e754f7d/Gervasia/*/*.wav")
            if f"pina-respeaker_{os.path.basename(os.path.dirname(p))}.wav" not in NOT_GOOD]
    # Gabe (Dec 4): use some of the original recordings, chime included, as a test.
    # 1 in 5 November recordings is kept out of training and tested in its original form.
    nov_test = [p for p in fam if "/nov_trimmed/" in p and int(hashlib.md5(os.path.basename(p).encode()).hexdigest(), 16) % 5 == 0]
    for p in nov_test:
        orig = glob.glob(f"/share/ascolto/nov_raw/*/{os.path.basename(p)}")
        if orig:
            write_wav(f"{HELD}/pos/nov_{os.path.basename(p)}", read_wav(orig[0]))
    fam = [p for p in fam if p not in nov_test]
    log("November recordings kept for the test (original, with chime):", len(nov_test))
    for p in fam + pina:
        sh(f"ffmpeg -y -loglevel error -i '{p}' -ac 1 -ar 16000 -af silenceremove=start_periods=1:start_threshold=-45dB:stop_periods=1:stop_threshold=-45dB {WORK}/t.wav")
        add_positive(read_wav(f"{WORK}/t.wav"), CONFIG["REAL_SAMPLE_COPIES"], "family")
    log("family + pina recordings", len(fam), len(pina), "-> samples", n)

    # ReSpeaker clips from Ascolto
    wakes = json.load(open("/share/ascolto/wakes.json"))
    rows = list(csv.DictReader(open("/share/ascolto/labels.csv")))
    import calendar

    def clip_time(r):
        # file names carry the local time (New York, UTC-5 in winter)
        st = time.strptime(r["day"] + r["file"][:6], "%Y%m%d%H%M%S")
        return calendar.timegm(st) + 5 * 3600

    def heldout(r):
        return int(hashlib.md5(r["file"].encode() + r["day"].encode()).hexdigest(), 16) % 5 == 0

    gerv = re.compile(r"gerv|jerv|ervàs|ervas|vàsia|vasia", re.I)
    risky = re.compile(r"\b(hey|ehi|ei|alexa|jarvis)\b|gerv|jerv|vasia", re.I)
    stats = {}
    for r in rows:
        path = f"/share/ascolto/{r['day']}/{r['file']}"
        if not os.path.exists(path):
            continue
        a = read_wav(path)
        secs = len(a) / 16000
        says = r["says_gervasia"] == "1"
        text = r["transcript"] or ""
        kind = r["kind"]
        t = clip_time(r)
        word = None
        for w in wakes:
            if abs(w["t"] - t) <= 3:
                word = w["word"]
                break
        piece, copies, label = None, 0, None
        if kind == "wake_respeaker" and word == "Ehi Gervàsia":
            ev = secs - 4
            if not says and not r["request_after"]:
                # woke on "Ehi Gervasia" but nobody said it and nobody asked anything
                piece, copies, label = a, 0, "neg_false_wake"
            else:
                piece, copies, label = cut(a, ev - 1.9, ev + 0.1), 20, "pos_hit"
        elif kind == "wake_respeaker" and word in ("Alexa", "Hey Jarvis") and says and re.match(r"^\W*(hey|ehi|ei)?\W*gerv", text, re.I):
            # a failed "Ehi Gervasia" just before the person fell back on Alexa:
            # take the first burst of speech in the 8 s before the wake
            ev = secs - 4
            seg = cut(a, ev - 8, ev - 0.6).astype(np.float32)
            fr = seg[: len(seg) // 160 * 160].reshape(-1, 160)
            e = np.sqrt((fr ** 2).mean(1))
            thr = max(np.median(e) * 3, 300)
            on = np.where(e > thr)[0]
            if len(on):
                s0 = (ev - 8) + on[0] * 0.01
                piece, copies, label = cut(a, s0 - 0.15, s0 + 1.65), 10, "pos_failed_before_alexa"
        elif kind == "missed_by_respeaker" and says:
            ev = secs - 4
            piece, copies, label = cut(a, ev - 1.9, ev + 0.1), 20, "pos_missed"
        elif kind in ("near", "shadow") and says:
            piece, copies, label = cut(a, 4.4, 6.2), 10, "pos_near"
        elif kind in ("near", "shadow") and not says and not risky.search(text):
            piece, copies, label = a, 0, "neg_near"
        if label is None or label in SKIP:
            continue
        if USE_CLEAN and (label != "neg_near" or not USE_NEAR):
            continue
        if USE_CLEAN and f"{r['day']}_{r['file'][:6]}" in USED_ELSEWHERE:
            continue  # calls and false wakes come from the checked clean set below
        stats[label] = stats.get(label, 0) + 1
        name = f"{r['day']}_{r['file'][:-4]}_{label}.wav"
        if heldout(r):
            write_wav(f"{HELD}/{'pos' if label.startswith('pos') else 'neg'}/{name}", a if label.startswith("neg") else piece)
            continue
        if label.startswith("pos"):
            add_positive(piece, copies, label)
        else:
            write_wav(f"{REALNEG}/{name}", piece)
    if USE_CLEAN:
        # group by source clip minute, so near-duplicates of one call stay on the same side
        for r in csv.DictReader(open(f"{CLEAN}/index.csv")):
            if r["folder"] not in ("pos", "neg"):
                continue
            if r["file"] in NOT_GOOD:
                continue
            src = r["source_clip"]
            key = src.split("/")[0] + src.split("/")[1][:4]
            label = "clean_" + r["folder"]
            stats[label] = stats.get(label, 0) + 1
            a = read_wav(f"{CLEAN}/{r['folder']}/{r['file']}")
            if int(hashlib.md5(key.encode()).hexdigest(), 16) % 5 == 0:
                write_wav(f"{HELD}/{r['folder']}/{r['file']}", a)
            elif r["folder"] == "pos":
                add_positive(a, 20, label)
            else:
                write_wav(f"{REALNEG}/{r['file']}", a)
        # extra "don't wake" clips Gabe confirmed by ear: same 1 in 5 kept for testing
        extra = [(f"/share/ascolto/{fo}/{f}", f) for f, fo in NOISE]
        extra += [(p, os.path.basename(p)) for p in sorted(glob.glob(f"{CLEAN}/neg_v4c/*.wav"))]
        for p, f in extra:
            if not os.path.exists(p):
                continue
            stats["gabe_neg"] = stats.get("gabe_neg", 0) + 1
            a = read_wav(p)
            if int(hashlib.md5(f[:13].encode()).hexdigest(), 16) % 5 == 0:
                write_wav(f"{HELD}/neg/{f}", a)
            else:
                write_wav(f"{REALNEG}/{f}", a)
        # real calls Gabe marked as test only
        for f, fo in TEST_CALLS:
            p = f"/share/ascolto/{fo}/{f}"
            if os.path.exists(p):
                write_wav(f"{HELD}/pos/test_{f}", read_wav(p))
                stats["test_calls"] = stats.get("test_calls", 0) + 1
    log("ascolto clips used", json.dumps(stats), "positive samples now", n,
        "held out", len(os.listdir(f"{HELD}/pos")), "pos", len(os.listdir(f"{HELD}/neg")), "neg")
    open(f"{WORK}/.recipe", "w").write(RECIPE)
    mark("real")

# ---------------------------------------------------------------- 4. augmentation data (as notebook)
if not done("augment_data"):
    import scipy.io.wavfile
    import soundfile as sf
    from datasets import Audio, load_dataset
    from pathlib import Path

    os.makedirs("mit_rirs", exist_ok=True)
    ds = load_dataset("davidscripka/MIT_environmental_impulse_responses", split="train")
    ds = ds.cast_column("audio", Audio(decode=False))
    for i, row in enumerate(ds):
        p = row["audio"]["path"]
        if p and os.path.exists(p):
            data, sr = sf.read(p)
            if len(data.shape) > 1:
                data = data[:, 0]
            if sr != 16000:
                import librosa
                data = librosa.resample(data, orig_sr=sr, target_sr=16000)
            scipy.io.wavfile.write(f"mit_rirs/rir_{i}.wav", 16000, (data * 32767).astype(np.int16))
    # AudioSet moved from tar files to parquet shards (Dec 2026); one shard, about 700 MB
    os.makedirs("audioset", exist_ok=True)
    sh("wget -q -O audioset/bal_train_09.parquet https://huggingface.co/datasets/agkphysics/AudioSet/resolve/main/data/bal_train/09.parquet")
    os.makedirs("audioset_16k", exist_ok=True)
    import io
    import pyarrow.parquet as pq
    pf = pq.ParquetFile("audioset/bal_train_09.parquet")
    audio_col = [c for c in pf.schema_arrow.names if "audio" in c.lower() or "flac" in c.lower()][0]
    k = 0
    for batch in pf.iter_batches(batch_size=64, columns=[audio_col]):
        for item in batch.column(0).to_pylist():
            try:
                raw = item["bytes"] if isinstance(item, dict) else item
                data, sr = sf.read(io.BytesIO(raw))
                if len(data.shape) > 1:
                    data = data[:, 0]
                if sr != 16000:
                    import librosa
                    data = librosa.resample(data, orig_sr=sr, target_sr=16000)
                scipy.io.wavfile.write(f"audioset_16k/as_{k}.wav", 16000, (data * 32767).astype(np.int16))
                k += 1
            except Exception:
                pass
    log("audioset clips", k)
    os.remove("audioset/bal_train_09.parquet")
    os.makedirs("fma", exist_ok=True)
    sh("wget -q -O fma/fma_xs.zip https://huggingface.co/datasets/mchl914/fma_xsmall/resolve/main/fma_xs.zip && cd fma && unzip -q -o fma_xs.zip")
    os.makedirs("fma_16k", exist_ok=True)
    from pydub import AudioSegment
    for mp3 in Path("fma/fma_small").glob("**/*.mp3"):
        try:
            au = AudioSegment.from_mp3(str(mp3)).set_frame_rate(16000).set_channels(1)
            scipy.io.wavfile.write(f"fma_16k/{mp3.stem}.wav", 16000, np.array(au.get_array_of_samples(), dtype=np.int16))
        except Exception:
            pass
    shutil.rmtree("audioset/audio", ignore_errors=True)
    mark("augment_data")

# ---------------------------------------------------------------- patch (as notebook cell 3)
# A plain pip install of microWakeWord leaves out its audio subpackage (the notebook used
# an editable install). Use a source checkout of the same commit instead.
try:
    import microwakeword.audio.augmentation  # noqa: F401
except ModuleNotFoundError:
    src = "/opt/mww"
    if not os.path.isdir(src):
        sh(f"git clone -q https://github.com/kahrendt/microWakeWord {src} && cd {src} && git checkout -q 4665173cd35f1cff9a61e06fc427f124766c488e")
    sys.path.insert(0, src)
    os.environ["PYTHONPATH"] = src + os.pathsep + os.environ.get("PYTHONPATH", "")
    for m in [m for m in sys.modules if m.startswith("microwakeword")]:
        del sys.modules[m]
import microwakeword

up = os.path.join(os.path.dirname(microwakeword.__file__), "utils.py")
code = open(up).read()
old = "            assert spectrogram.shape[0] % stride == 0"
if old in code:
    code = code.replace(old, "            remainder = spectrogram.shape[0] % stride\n            if remainder != 0:\n                spectrogram = spectrogram[:spectrogram.shape[0] - remainder]")
    open(up, "w").write(code)
    log("patched utils.py")

# ---------------------------------------------------------------- 5. features
from mmap_ninja.ragged import RaggedMmap
from microwakeword.audio.augmentation import Augmentation
from microwakeword.audio.clips import Clips
from microwakeword.audio.spectrograms import SpectrogramGeneration

if not done("features"):
    shutil.rmtree("generated_augmented_features", ignore_errors=True)
    clips = Clips(input_directory="generated_samples", file_pattern="*.wav", max_clip_duration_s=None,
                  remove_silence=False, random_split_seed=10, split_count=0.1)
    aug = Augmentation(
        augmentation_duration_s=3.2,
        augmentation_probabilities={"SevenBandParametricEQ": 0.1, "TanhDistortion": 0.1, "PitchShift": 0.1,
                                    "BandStopFilter": 0.1, "AddColorNoise": 0.1, "AddBackgroundNoise": 0.75,
                                    "Gain": 1.0, "RIR": 0.5},
        impulse_paths=["mit_rirs"], background_paths=["fma_16k", "audioset_16k"],
        background_min_snr_db=-5, background_max_snr_db=10, min_jitter_s=0.195, max_jitter_s=0.205)
    for split in ["training", "validation", "testing"]:
        d = os.path.join("generated_augmented_features", split)
        os.makedirs(d, exist_ok=True)
        sg = SpectrogramGeneration(clips=clips, augmenter=aug, slide_frames=1 if split == "testing" else 10, step_ms=10)
        RaggedMmap.from_generator(out_dir=os.path.join(d, "wakeword_mmap"),
                                  sample_generator=sg.spectrogram_generator(
                                      split={"training": "train", "validation": "validation", "testing": "test"}[split],
                                      repeat=2 if split == "training" else 1),
                                  batch_size=100, verbose=True)
    log("positive features done")
    # real ReSpeaker negatives: no augmentation, cut in 3 s pieces
    shutil.rmtree("real_negative_features", ignore_errors=True)
    if len(glob.glob(f"{REALNEG}/*.wav")) >= 10:
        nclips = Clips(input_directory=REALNEG, file_pattern="*.wav", max_clip_duration_s=None,
                       remove_silence=False, random_split_seed=10, split_count=0.1)
        for split in ["training", "validation", "testing"]:
            d = os.path.join("real_negative_features", split)
            os.makedirs(d, exist_ok=True)
            sg = SpectrogramGeneration(clips=nclips, augmenter=None, step_ms=10, split_spectrogram_duration_s=3.0)
            RaggedMmap.from_generator(out_dir=os.path.join(d, "respeaker_mmap"),
                                      sample_generator=sg.spectrogram_generator(
                                          split={"training": "train", "validation": "validation", "testing": "test"}[split]),
                                      batch_size=100, verbose=True)
    log("real negative features done")
    mark("features")

# ---------------------------------------------------------------- 6. negative datasets (as notebook)
if not done("negatives"):
    os.makedirs("negative_datasets", exist_ok=True)
    for f in ["dinner_party.zip", "no_speech.zip", "speech.zip"]:
        sh(f"wget -q -O negative_datasets/{f} https://huggingface.co/datasets/kahrendt/microwakeword/resolve/main/{f} "
           f"&& unzip -q -o negative_datasets/{f} -d negative_datasets && rm negative_datasets/{f}")
    mark("negatives")

# ---------------------------------------------------------------- 7. train
import yaml

try:
    import tensorboard  # noqa: F401
except ModuleNotFoundError:
    sh(f"{sys.executable} -m pip install -q tensorboard")

if not done("train"):
    feats = [
        {"features_dir": "generated_augmented_features", "sampling_weight": 2.0, "penalty_weight": 1.0, "truth": True, "truncation_strategy": "truncate_start", "type": "mmap"},
        {"features_dir": "negative_datasets/speech", "sampling_weight": 10.0, "penalty_weight": 1.0, "truth": False, "truncation_strategy": "random", "type": "mmap"},
        {"features_dir": "negative_datasets/dinner_party", "sampling_weight": 10.0, "penalty_weight": 1.0, "truth": False, "truncation_strategy": "random", "type": "mmap"},
        {"features_dir": "negative_datasets/no_speech", "sampling_weight": 5.0, "penalty_weight": 1.0, "truth": False, "truncation_strategy": "random", "type": "mmap"},
    ]
    if os.path.isdir("real_negative_features"):
        feats.append({"features_dir": "real_negative_features", "sampling_weight": REAL_NEG_WEIGHT, "penalty_weight": 1.0, "truth": False, "truncation_strategy": "random", "type": "mmap"})
    cfg = {
        "window_step_ms": 10, "train_dir": "trained_models/hey_gervasia", "features": feats,
        "training_steps": [STEPS], "positive_class_weight": [1], "negative_class_weight": [CONFIG["NEGATIVE_CLASS_WEIGHT"]],
        "learning_rates": [0.001], "batch_size": 128, "time_mask_max_size": [0], "time_mask_count": [0],
        "freq_mask_max_size": [0], "freq_mask_count": [0], "eval_step_interval": 2000,
        "clip_duration_ms": CONFIG["CLIP_DURATION_MS"], "target_minimization": 0.9, "minimization_metric": None,
        "maximization_metric": "average_viable_recall",
    }
    yaml.dump(cfg, open("training_parameters.yaml", "w"))
    shutil.rmtree("trained_models", ignore_errors=True)
    sh("python -m microwakeword.model_train_eval --training_config=training_parameters.yaml --train 1 "
       "--restore_checkpoint 1 --test_tf_nonstreaming 0 --test_tflite_nonstreaming 0 "
       "--test_tflite_nonstreaming_quantized 0 --test_tflite_streaming 0 --test_tflite_streaming_quantized 1 "
       "--use_weights best_weights mixednet --pointwise_filters 64,64,64,64 --repeat_in_block 1,1,1,1 "
       "--mixconv_kernel_sizes '[5], [7,11], [9,15], [23]' --residual_connection 0,0,0,0 "
       "--first_conv_filters 32 --first_conv_kernel_size 5 --stride 3 2>&1 | tail -n 200 | tee -a " + os.path.join(OUT, "log.txt"))
    mark("train")

# ---------------------------------------------------------------- 8. export + honest comparison with v2
tfl = [p for p in glob.glob("trained_models/**/*.tflite", recursive=True) if "stream_state_internal_quant" in p]
if not tfl:
    raise RuntimeError("no streaming quantized tflite produced")
if os.path.exists(f"{OUT}/hey_gervasia_v4.tflite") and not os.path.exists(f"{OUT}/hey_gervasia_v4c.tflite"):
    shutil.copy(f"{OUT}/hey_gervasia_v4.tflite", f"{OUT}/hey_gervasia_v4c.tflite")
shutil.copy(tfl[0], f"{OUT}/hey_gervasia_v4.tflite")
shutil.copy(tfl[0], f"{OUT}/hey_gervasia_{MODEL}.tflite")
v2j = json.load(open("/homeassistant/esphome/hey_gervasia_v2/hey_gervasia_v2.json"))
v2j["model"] = "hey_gervasia_v4.tflite"
json.dump(v2j, open(f"{OUT}/hey_gervasia_v4.json", "w"), indent=1)
shutil.copy("/homeassistant/esphome/hey_gervasia_v2/hey_gervasia_v2.tflite", f"{WORK}/hey_gervasia_v2.tflite")
v2c = dict(v2j, model="hey_gervasia_v2.tflite")
json.dump(v2c, open(f"{WORK}/hey_gervasia_v2.json", "w"))
shutil.copy(f"{OUT}/hey_gervasia_v4.tflite", f"{WORK}/hey_gervasia_v4.tflite")
json.dump(dict(v2j), open(f"{WORK}/hey_gervasia_v4.json", "w"))

from pymicro_wakeword import MicroWakeWord, MicroWakeWordFeatures


def best(model_json, a):
    mw = MicroWakeWord.from_config(model_json)
    ft = MicroWakeWordFeatures()
    x = np.concatenate([np.zeros(8000, np.int16), a, np.zeros(8000, np.int16)])
    b = 0.0
    for i in range(0, len(x) - 160, 160):
        for f in ft.process_streaming(x[i:i + 160].tobytes()):
            p = mw.process_streaming_prob(f) or 0.0
            b = max(b, p)
    mw.close()
    return b


lines = []
negfiles = sorted(glob.glob(f"{HELD}/neg/*.wav"))
negscores = {}
models = ["v2", "v4"]
if os.path.exists(f"{OUT}/hey_gervasia_v4c.tflite") and MODEL != "v4c":
    shutil.copy(f"{OUT}/hey_gervasia_v4c.tflite", f"{WORK}/hey_gervasia_v4c.tflite")
    json.dump(dict(v2j, model="hey_gervasia_v4c.tflite"), open(f"{WORK}/hey_gervasia_v4c.json", "w"))
    models = ["v2", "v4c", "v4"]
for m in models:
    mj = f"{WORK}/hey_gervasia_{m}.json"
    pos = [best(mj, read_wav(p)) for p in sorted(glob.glob(f"{HELD}/pos/*.wav"))]
    neg = [best(mj, read_wav(p)) for p in negfiles]
    negscores[m] = neg
    for cut_ in (0.5, 0.6, 0.7, 0.8):
        hit = np.mean([p >= cut_ for p in pos]) * 100 if pos else 0
        fa = sum(p >= cut_ for p in neg)
        lines.append(f"{MODEL if m == 'v4' else m} cutoff {cut_}: heard {hit:.0f}% of {len(pos)} held-out real calls, false wakes on {fa} of {len(neg)} held-out TV/chatter clips")
    lines.append(f"{MODEL if m == 'v4' else m} median score on real calls {np.median(pos) if pos else 0:.2f}")
open(f"{OUT}/comparison.txt", "w").write("\n".join(lines) + "\n")

# every held-out "should not wake" clip with both scores, and a folder with the ones
# the new model wakes on (cutoff 0.5), so they can be played from the HA media browser
FW = f"/share/ascolto/{MODEL}_false_wakes"
shutil.rmtree(FW, ignore_errors=True)
os.makedirs(FW)
texts = {}
for r in csv.DictReader(open("/share/ascolto/labels.csv")):
    texts[f"{r['day']}_{r['file'][:6]}"] = r["transcript"] or ""
with open(f"{OUT}/heldout_neg_scores.csv", "w", newline="") as fh:
    wr = csv.writer(fh)
    wr.writerow(["file", "v2", "v4", "transcript"])
    for p, s2, s4 in zip(negfiles, negscores["v2"], negscores["v4"]):
        base = os.path.basename(p)[:-4]
        key = "_".join(base.split("_")[:2])
        tx = texts.get(key, "")
        wr.writerow([base, f"{s2:.2f}", f"{s4:.2f}", tx])
        if s4 >= 0.5:
            short = re.sub(r"[^\w ]", "", tx)[:50].strip().replace(" ", "_") or "silenzio"
            shutil.copy(p, f"{FW}/{base[:15]}_{MODEL}{int(s4 * 100):02d}_v2{int(s2 * 100):02d}_{short}.wav")
log("false wake clips copied to", FW, len(os.listdir(FW)))
for l in lines:
    log(l)
log("FINISHED. Model in", OUT)
