# Ascolto (prepared, not installed)

Rolling recorder for the ReSpeaker so "Ehi Gervàsia" can be retrained on real
device audio instead of phone and synthetic audio.

## Pieces
- `esphome/respeaker_stream_snippet.yaml` + `esphome/ascolto_udp.h`: the ReSpeaker
  also sends its microphone sound to the HP over UDP port 5055 (about 0.5 Mbit/s).
- `config.yaml`, `Dockerfile`, `ascolto/ascolto.py`: local add-on. Keeps the last
  20 minutes in memory, saves clips to `/share/ascolto/<day>/` with an `index.csv`.
- `tools/eval_models.py`: scores the models on a folder of wav files.
- `tools/local_test.py`: fake stream test on localhost, no device needed.

## Clips it saves
| kind | when | length |
|---|---|---|
| wake_respeaker | the ReSpeaker woke | 8 s before, 4 s after |
| missed_by_respeaker | the BOX woke and the ReSpeaker did not | 8 s before, 4 s after |
| shadow | the same model, run on the HP, fired but the ReSpeaker did not wake | 6 s + 2 s |
| near | the model came close (0.20 to cutoff) | 6 s + 2 s |
| segna | someone said "segna" or pressed the Segna button | last 30 s |

Recordings stay on the HP. They never go in this public repo.

## Go steps (only when Gabe says go)
1. Re-check the current ReSpeaker config (someone else may have changed it), back it up.
2. Confirm the real entity ids of the two assist_satellite entities and put them in the options.
3. Copy `ascolto_udp.h` to `/homeassistant/esphome/`, append the snippet, validate, then install OTA.
4. Copy this folder to `/addons/ascolto`, reload add-ons, install, start, read the log.
