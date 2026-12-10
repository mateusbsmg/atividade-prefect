"""
scripts/criar_secret.py - cria/atualiza o Secret Block com a API key do
OpenWeatherMap.

A chave NUNCA aparece em arquivo do repositorio: e lida de uma variavel de
ambiente passada na hora da chamada, e nao de um .env versionado.

Uso (a partir da pasta do projeto, com os containers no ar):

    docker compose run --rm -e OPENWEATHERMAP_API_KEY=xxxxxxxx \
        prefect-worker python scripts/criar_secret.py
"""

import os
import sys

from prefect.blocks.system import Secret

NOME_BLOCK = "openweathermap-api-key"

if __name__ == "__main__":
    chave = os.environ.get("OPENWEATHERMAP_API_KEY")
    if not chave:
        print("Defina OPENWEATHERMAP_API_KEY ao chamar este script (nunca em arquivo).", file=sys.stderr)
        sys.exit(1)

    Secret(value=chave).save(NOME_BLOCK, overwrite=True)
    print(f"Secret Block '{NOME_BLOCK}' criado/atualizado (valor mascarado na UI).")
