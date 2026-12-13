"""Ascolto revisione: listen to the Ascolto clips, mark "Ehi Gervàsia" and cut it out.

Reads /share/ascolto/<YYYYMMDD>/index.csv and the wav files next to it (written by the Ascolto app),
shows them in a small web page (Home Assistant sidebar, through ingress) and writes every verdict to
/share/ascolto/human_reviews/reviews.csv. For "call" and "other" only the selected part counts: it is cut out and saved in
/share/ascolto/human_reviews/crops/ (Gabe, Dec 13: train "not Ehi Gervàsia" on the selected part too, not the whole
clip). "unclear" clips are not used. Nothing in the day folders is changed or deleted.
Standard library only.
"""
import csv
import fcntl
import hashlib
import io
import json
import os
import re
import sys
import wave
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse, parse_qs

ROOT = os.environ.get('ASCOLTO_DIR', '/share/ascolto')
REVIEWS_DIR = os.path.join(ROOT, 'human_reviews')
REVIEWS = os.path.join(REVIEWS_DIR, 'reviews.csv')
LOCK = os.path.join(REVIEWS_DIR, '.lock')
CROPS = os.path.join(REVIEWS_DIR, 'crops')
HERE = os.path.dirname(os.path.abspath(__file__))
PORT = int(os.environ.get('PORT', '8099'))
LABELS = ('call', 'other', 'unclear')   # same words already used in reviews.csv
# the columns reviews.csv already has, then three for the cut
BASE_COLS = ['file', 'human_label', 'human_speaker', 'kind', 'mark_seconds', 'speaker_estimate', 'pcm_sha256',
             'source', 'reviewed_utc', 'legacy_number', 'legacy_verdict', 'legacy_time', 'legacy_source']
CROP_COLS = ['crop_start_s', 'crop_end_s', 'crop_file']
DAY_RE = re.compile(r'^\d{8}$')
NAME_RE = re.compile(r'^[A-Za-z0-9_.-]+\.wav$')


def since_value():
    """Clips from this moment on (the v4e model went live on the ReSpeaker on Dec 4 at 20:43)."""
    s = os.environ.get('SINCE', '')
    if not s:
        try:
            with open('/data/options.json') as f:
                s = json.load(f).get('since', '')
        except Exception:
            s = ''
    return s or '2026-12-04T20:43:00'


def locked(fn):
    os.makedirs(REVIEWS_DIR, exist_ok=True)
    with open(LOCK, 'a') as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)
        try:
            return fn()
        finally:
            fcntl.flock(lk, fcntl.LOCK_UN)


def read_reviews():
    """Latest verdict per file (a later row for the same file wins)."""
    out = {}
    if not os.path.exists(REVIEWS):
        return out
    with open(REVIEWS, newline='', encoding='utf-8') as f:
        for n, row in enumerate(csv.DictReader(f), 1):
            fn = (row.get('file') or '').strip()
            if fn and (row.get('human_label') or '').strip():
                row['_n'] = n  # order of writing: a higher number is a later review
                out[fn] = row
    return out


def list_clips():
    since = since_value()
    reviews = read_reviews()
    clips = []
    if not os.path.isdir(ROOT):
        return clips
    for day in sorted(os.listdir(ROOT)):
        if not DAY_RE.match(day):
            continue
        idx = os.path.join(ROOT, day, 'index.csv')
        if not os.path.exists(idx):
            continue
        with open(idx, newline='', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                name = (row.get('file') or '').strip()
                t = (row.get('time') or '').strip()
                if not NAME_RE.match(name) or t < since:
                    continue
                if not os.path.exists(os.path.join(ROOT, day, name)):
                    continue
                prob = None
                try:
                    prob = json.loads(row.get('extra') or '{}').get('prob')
                except Exception:
                    pass
                rel = day + '/' + name
                rv = reviews.get(rel)
                lab = (rv or {}).get('human_label') or None
                has_cut = bool(rv and (rv.get('crop_file') or '').strip())
                clips.append({
                    'file': rel, 'kind': (row.get('kind') or '').strip(), 'time': t,
                    'seconds': _num(row.get('seconds')), 'event_at_s': _num(row.get('event_at_s')), 'prob': prob,
                    'label': lab,
                    # Gabe, Dec 13: nothing already reviewed is asked again. Verdicts saved with no selected part
                    # (before 0.1.1, or from the earlier review) are set aside for now: not used for training.
                    'needs_cut': False,
                    'discarded': lab in ('call', 'other') and not has_cut,
                    'crop': [_num((rv or {}).get('crop_start_s')), _num((rv or {}).get('crop_end_s'))] if rv else None,
                    'rn': (rv or {}).get('_n'),
                })
    clips.sort(key=lambda c: c['time'])
    return clips


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def safe_clip(rel):
    parts = rel.split('/')
    if len(parts) != 2 or not DAY_RE.match(parts[0]) or not NAME_RE.match(parts[1]):
        return None
    p = os.path.join(ROOT, parts[0], parts[1])
    return p if os.path.isfile(p) else None


def save_review(rel, label, start, end):
    path = safe_clip(rel)
    if not path:
        raise ValueError('clip non trovata')
    if label not in LABELS:
        raise ValueError('etichetta sconosciuta')
    with wave.open(path, 'rb') as w:
        params = w.getparams()
        frames = w.readframes(w.getnframes())
    rate, width, chans = params.framerate, params.sampwidth, params.nchannels
    total = len(frames) / (width * chans) / rate
    sha = hashlib.sha256(frames).hexdigest()
    crop_file, cs, ce = '', '', ''
    base = rel.replace('/', '_')[:-4]
    for old in ('_ehi_gervasia.wav', '_non_ehi_gervasia.wav'):
        if label == 'call' and old == '_ehi_gervasia.wav' or label == 'other' and old == '_non_ehi_gervasia.wav':
            continue
        try:
            os.remove(os.path.join(CROPS, base + old))
        except FileNotFoundError:
            pass
    if label in ('call', 'other'):
        if start is None or end is None:
            raise ValueError('seleziona il pezzo')
        start, end = max(0.0, float(start)), min(total, float(end))
        if end - start < 0.2:
            raise ValueError('il pezzo selezionato è troppo corto')
        a = int(round(start * rate)) * width * chans
        b = int(round(end * rate)) * width * chans
        os.makedirs(CROPS, exist_ok=True)
        crop_name = base + ('_ehi_gervasia.wav' if label == 'call' else '_non_ehi_gervasia.wav')
        with wave.open(os.path.join(CROPS, crop_name), 'wb') as o:
            o.setnchannels(chans)
            o.setsampwidth(width)
            o.setframerate(rate)
            o.writeframes(frames[a:b])
        crop_file, cs, ce = 'human_reviews/crops/' + crop_name, f'{start:.3f}', f'{end:.3f}'
    kind = clip_kind(rel)
    row = {
        'file': rel, 'human_label': label, 'kind': kind,
        'mark_seconds': f'{(float(cs) + float(ce)) / 2:.3f}' if cs else '',
        'pcm_sha256': sha, 'source': 'ascolto_revisione',
        'reviewed_utc': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'crop_start_s': cs, 'crop_end_s': ce, 'crop_file': crop_file,
    }
    locked(lambda: _append(row))
    return row


def clip_kind(rel):
    """kind of one clip, from its day's index.csv"""
    day, name = rel.split('/')
    with open(os.path.join(ROOT, day, 'index.csv'), newline='', encoding='utf-8') as f:
        for row in csv.DictReader(f):
            if (row.get('file') or '').strip() == name:
                return (row.get('kind') or '').strip()
    return ''


def _append(row):
    """Append one row. The first time, add the three cut columns to the existing header (old rows stay as they are)."""
    if os.path.exists(REVIEWS) and os.path.getsize(REVIEWS) > 0:
        with open(REVIEWS, newline='', encoding='utf-8') as f:
            header = next(csv.reader(f), [])
        if not all(c in header for c in CROP_COLS):
            with open(REVIEWS, encoding='utf-8', newline='') as f:
                text = f.read()
            first, _, rest = text.partition('\n')
            header = header + [c for c in CROP_COLS if c not in header]
            tmp = REVIEWS + '.tmp'
            with open(tmp, 'w', encoding='utf-8', newline='') as f:
                csv.writer(f).writerow(header)
                f.write(rest if rest.endswith('\n') or not rest else rest + '\n')
            os.replace(tmp, REVIEWS)
    else:
        header = BASE_COLS + CROP_COLS
        with open(REVIEWS, 'w', encoding='utf-8', newline='') as f:
            csv.writer(f).writerow(header)
    with open(REVIEWS, 'a', encoding='utf-8', newline='') as f:
        csv.writer(f).writerow([row.get(c, '') for c in header])


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write('%s %s\n' % (self.address_string(), fmt % args))

    def _send(self, code, body, ctype='application/json; charset=utf-8'):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, ensure_ascii=False).encode('utf-8')
        elif isinstance(body, str):
            body = body.encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        p = u.path.rstrip('/') or '/'
        if p in ('/', '/index.html'):
            with open(os.path.join(HERE, 'index.html'), 'rb') as f:
                return self._send(200, f.read(), 'text/html; charset=utf-8')
        if p.endswith('/api/clips') or p == '/api/clips':
            return self._send(200, {'since': since_value(), 'clips': list_clips()})
        if '/api/audio' in p:
            rel = parse_qs(u.query).get('f', [''])[0]
            path = safe_clip(unquote(rel))
            if not path:
                return self._send(404, {'error': 'clip non trovata'})
            with open(path, 'rb') as f:
                return self._send(200, f.read(), 'audio/wav')
        return self._send(404, {'error': 'non trovato'})

    def do_POST(self):
        u = urlparse(self.path)
        if not u.path.rstrip('/').endswith('/api/review'):
            return self._send(404, {'error': 'non trovato'})
        try:
            n = int(self.headers.get('Content-Length') or 0)
            d = json.loads(self.rfile.read(n) or b'{}')
            row = save_review(str(d.get('file', '')), str(d.get('label', '')), d.get('start'), d.get('end'))
            return self._send(200, {'ok': True, 'row': row})
        except ValueError as e:
            return self._send(400, {'ok': False, 'error': str(e)})
        except Exception as e:  # noqa: BLE001
            return self._send(500, {'ok': False, 'error': 'errore: %s' % e})


if __name__ == '__main__':
    print('Ascolto revisione on port %d, clips in %s since %s' % (PORT, ROOT, since_value()), flush=True)
    ThreadingHTTPServer(('0.0.0.0', PORT), Handler).serve_forever()
