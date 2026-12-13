# Ascolto revisione

A page in the Home Assistant sidebar to go through the clips saved by Ascolto since the v4e model went live
(Dec 4, 20:43), say whether each one is "Ehi Gervàsia", and cut out the part with the wake word.

- Reads `/share/ascolto/<day>/index.csv` and the clips next to it. Never changes or deletes them.
- Writes every verdict to `/share/ascolto/human_reviews/reviews.csv` (labels `call`, `other`, `unclear`, the same
  words already in that file), with three extra columns for the cut: `crop_start_s`, `crop_end_s`, `crop_file`.
- Only the selected part counts, for "Ehi Gervàsia" and for "not Ehi Gervàsia" alike (Dec 13): it is saved cut in
  `/share/ascolto/human_reviews/crops/` (`..._ehi_gervasia.wav` or `..._non_ehi_gervasia.wav`). "Non so" clips are not used.
- Older "Ehi Gervàsia" verdicts with no selected part show up again under "Da rivedere", marked "manca il pezzo".
  Older "not Ehi Gervàsia" verdicts with no part are set aside for now: not used, not asked again (Dec 13).
- Works on the phone: drag on the waveform to choose the part, tap to listen from there.
