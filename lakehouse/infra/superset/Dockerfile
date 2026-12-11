FROM apache/superset:6.0.0

# Superset needs the Trino SQLAlchemy driver. It must go into Superset's own
# virtualenv (/app/.venv), not the system Python.
USER root
RUN (command -v uv >/dev/null || pip install --no-cache-dir uv) \
    && uv pip install --python /app/.venv/bin/python --no-cache trino

# ReAdmit branding: config overrides + logo
COPY superset_config.py /app/pythonpath/superset_config.py
COPY readmit-logo.svg /app/superset/static/assets/images/readmit-logo.svg
USER superset