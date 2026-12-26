# Interface Streamlit de FraudStream : image légère, sans Spark ni JVM.
# Le code (apps/streamlit) est monté en lecture seule par docker-compose : inutile de reconstruire à chaque modification.
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --root-user-action=ignore -r /tmp/requirements.txt
RUN useradd --create-home streamlit
USER streamlit
WORKDIR /app
EXPOSE 8501
CMD ["streamlit", "run", "app.py"]
