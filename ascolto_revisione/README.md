# Ascolto revisione

A page in the Home Assistant sidebar to go through the clips saved by Ascolto since the v4e model went live
(Dec 4, 20:43), say whether each one is "Ehi Gervàsia", and cut out the part with the wake word.

- Reads `/share/ascolto/<day>/index.csv` and the clips next to it. Never changes or deletes them.
- Writes every verdict to `/share/ascolto/human_reviews/reviews.csv` (labels `call`, `other`, `unclear`, the same
  words already in that file), with three extra columns for the cut: `crop_start_s`, `crop_end_s`, `crop_file`.
- A clip marked "Ehi Gervàsia" is also saved cut to the chosen part in `/share/ascolto/human_reviews/crops/`.
- Works on the phone: drag on the waveform to choose the part, tap to listen from there.
