FROM python:3.13-slim

WORKDIR /Server

COPY requirements.txt .
COPY wheels /Server/wheels


RUN python3 -m venv /Server/.venv && \
	/Server/.venv/bin/pip install --no-cache-dir \
	--find-links=/Server/wheels -r requirements.txt

COPY app /Server/app
COPY README.md /Server/README.md

ENV VIRTUAL_ENV=/Server/.venv
ENV PATH="/Server/.venv/bin:$PATH"
ENV RELAY_DB=/Server/app/data/events.db
EXPOSE 8089

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8089"]
