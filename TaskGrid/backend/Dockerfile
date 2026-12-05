FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

RUN groupadd --system taskgrid && useradd --system --gid taskgrid --no-create-home taskgrid
COPY requirements.txt /tmp/taskgrid-requirements.txt
RUN pip install --no-cache-dir --disable-pip-version-check -r /tmp/taskgrid-requirements.txt

COPY . /app/backend
USER taskgrid

CMD ["python", "-m", "uvicorn", "backend.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
