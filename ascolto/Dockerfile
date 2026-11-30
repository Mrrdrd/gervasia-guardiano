FROM python:3.12-slim-bookworm
RUN pip install --no-cache-dir numpy aiohttp pymicro-wakeword==2.5.0
COPY ascolto/ascolto.py /ascolto.py
CMD ["python3", "-u", "/ascolto.py"]
