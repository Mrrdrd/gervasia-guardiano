FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg git wget unzip ca-certificates && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir torch torchaudio --index-url https://download.pytorch.org/whl/cpu
RUN pip install --no-cache-dir 'git+https://github.com/kahrendt/microWakeWord@4665173cd35f1cff9a61e06fc427f124766c488e' \
 && pip install --no-cache-dir 'datasets==2.21.0' 'git+https://github.com/whatsnowplaying/audio-metadata@d4ebb238e6a401bb1a5aaaac60c9e2b3cb30929f' \
    piper-tts 'piper-phonemize-cross==1.2.1' soundfile pydub librosa scipy tqdm pyyaml pymicro-wakeword==2.5.0
RUN git clone https://github.com/rhasspy/piper-sample-generator /opt/piper-sample-generator
COPY train.py /train.py
CMD ["nice", "-n", "19", "python3", "-u", "/train.py"]
