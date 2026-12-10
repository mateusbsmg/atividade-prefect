# Mesma versao do server (prefect-server): server e worker com versoes
# diferentes podem ser incompativeis. Exigida pelo enunciado: Prefect 3.7.6.
FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /opt/prefect

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Codigo dos flows embutido na imagem (exigencia do enunciado).
COPY flows/ ./flows/
COPY scripts/ ./scripts/
COPY deploy.py .
COPY carteira.csv .

CMD ["prefect", "worker", "start", "--pool", "calango-agro"]
