FROM python:3.12-slim
WORKDIR /app
ENV PYTHONPATH=/app
RUN pip install --no-cache-dir "pyarrow==26.0.1" "streamlit==1.68.0" "plotly==6.9.0" "pandas==3.1.2" "numpy==2.5.5"
COPY dashboard /app/dashboard
COPY .streamlit /app/.streamlit
COPY contratos/fixtures /app/contratos/fixtures
EXPOSE 8501
CMD ["python", "/app/dashboard/startup.py"]
