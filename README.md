# Gervàsia guardiano

A Home Assistant add-on that watches every request handled by the voice pipelines
(Assist) and asks a Claude model whether the fast assistant served the person well.
If not, it can look around the house (states, logbook, history, traces, system log)
and step in: speak a short answer from the same speaker, call a service, notify, or
add an item to a to-do list.

It starts in **shadow mode**: it only writes what it would do, to
`/share/guardiano/decisioni.jsonl` and to `sensor.guardiano_ultima_decisione`.

## Setup
1. Add this repository in Settings, Add-ons, Add-on store, Repositories.
2. Install "Gervàsia guardiano".
3. Put your Anthropic API key in the add-on configuration.
4. Write the guardian's instructions in `/homeassistant/guardiano/istruzioni.txt`
   and the per-device settings in `/homeassistant/guardiano/impostazioni.json`.
5. Start it. Turn `shadow_mode` off when its decisions look right.

Home-specific instructions and settings never live in this repository.


## Chi parla (chi_parla/)

Speech to text for Gervàsia that also recognises who is speaking. Home Assistant sends each request's audio here over Wyoming; it is streamed on to Home Assistant Cloud speech to text as before, and a local CAM++ model (3D-Speaker) compares the voice with the family voiceprints, writing "Name|alta|time" to input_text.chi_parla before the transcript returns. Voiceprints are kept only on the HP in /share/chi_parla/voiceprints.json, never in this repository. Transcripts that are only the speech to text hint coming back (the whole hint, or since 1.0.6 nothing but names from its list, such as "Gervàsia" or "Il paradiso delle signore") count as nothing heard, so Gervàsia never acts on them.

## Ascolto revisione (ascolto_revisione/)

A page in the Home Assistant sidebar ("Revisione Ehi Gervàsia", also on the phone app) to go through the clips the Ascolto app saved since the v4e model went live (Dec 4, 20:43). For each clip: listen, say whether it is "Ehi Gervàsia", and drag on the waveform to select the part that counts (the wake word, or the word that almost woke it). Only the selected part is used for training, for "Ehi Gervàsia" and for "not Ehi Gervàsia" alike; "unclear" clips are not used. Verdicts are appended to /share/ascolto/human_reviews/reviews.csv (labels call, other, unclear, plus crop_start_s, crop_end_s, crop_file); the selected parts go to /share/ascolto/human_reviews/crops/. The clips themselves are never changed, and no recording is ever kept in this repository. Indietro walks back through past verdicts, newest first; giving a new verdict replaces the old one and removes its piece. These reviews trained v5 (Ascolto Training 0.3.0 on the HP, Dec 13).
