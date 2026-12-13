# Atividade 03 - Calango Agro: monitoramento climático para seguro paramétrico (Prefect)

## 1. Contexto

A **Calango Agro**, nova frente de agronegócio da Calango Investimentos, vende seguro
paramétrico a pequenos produtores rurais de Minas Gerais: a indenização é paga automaticamente
quando um índice climático (chuva acumulada abaixo do limite contratado) ultrapassa o gatilho da
apólice, sem vistoria.

O piloto (40 apólices, 20 municípios) rodava num script Python sequencial, agendado no notebook
de um analista. Essa solução validou o produto, mas tinha seis problemas que a diretoria pediu
para resolver com uma solução orquestrada — ver seção 6.

## 2. Arquitetura

```
┌────────────────────────────────────────────────┐
│                    postgres                    │
│            DB "prefect" (metadados)            │
│           DB "calango_agro" (dados)            │
└────────────────────────┬───────────────────────┘
                         │
┌────────────────────────┴───────────────────────┐
│                 prefect-server                 │
│                 UI / API :4200                 │
└────────────────────────┬───────────────────────┘
                         │ prefect-init cria o work pool (one-shot)
┌────────────────────────┴───────────────────────┐
│                 prefect-worker                 │
│               pool calango-agro                │
└────────────────────────┬───────────────────────┘
                         │ executa
          ┌──────────────┴───────────┐             
          ▼                          ▼             
┌─────────┴─────────┐    ┌───────────┴───────────┐
│    coleta-clima   │    │   indenizacao-diaria  │
│     cron 06:00    │    │    sem agendamento    │
│ America/Sao_Paulo │    │        proprio        │
└───────────────────┘    └───────────────────────┘
          │ grava clima/decisoes
          ▼
        Postgres "calango_agro":
        clima_municipios / decisoes_apolices (chave: data_referencia)
```

Os dois pipelines **não se chamam diretamente**: uma **Automation** reage ao estado `Completed`
da run de `coleta-clima` e dispara uma run de `indenizacao-diaria` (ação `RunDeployment`); se a
coleta falhar, esse evento nunca acontece e a indenização não roda. O único dado que trafega
entre os dois é a `data_referencia`, guardada numa **Prefect Variable**
(`calango_agro_data_referencia`) — o resultado em si (clima por município, decisão por apólice)
fica no Postgres acima, identificado pela mesma data, acessível a qualquer worker.

- **postgres**: um único container, duas databases — `prefect` (metadados do Prefect: runs,
  deployments, logs) e `calango_agro` (dados de negócio: clima do dia e decisão de cada apólice).
  Separar os bancos evita acoplar o resultado auditável da operação ao ciclo de vida interno do
  Prefect.
- **prefect-server**: API + UI (`localhost:4200`). Só orquestra — nunca executa código de flow.
- **prefect-init**: serviço one-shot que garante a existência do work pool `calango-agro` (tipo
  `process`), idempotente (`--overwrite`).
- **prefect-worker**: imagem com o código dos dois flows embutido (`flows/coleta.py`,
  `flows/indenizacao.py`), escutando o pool `calango-agro`.
- **Secret Block** `openweathermap-api-key`: guarda a API key do OpenWeatherMap — nunca em código
  ou arquivo do repositório (seção 7).
- **Automation**: liga os dois pipelines sem que um chame o outro diretamente — reage ao estado
  `Completed` da run do deployment `coleta-clima` e dispara uma run do deployment
  `indenizacao-diaria`. Se a coleta falhar, o evento `Completed` nunca acontece e a indenização
  não roda.
- **Prefect Variable** `calango_agro_data_referencia`: único dado que trafega entre os dois
  pipelines — a data de referência (string curta, bem abaixo do limite de 5.000 caracteres das
  Variables). O resultado em si (clima por município, decisão por apólice) fica no Postgres,
  identificado pela mesma data, acessível a qualquer worker.

## 3. Flows

### `coleta-clima` (`flows/coleta.py`)

1. `carregar_municipios`: lê `carteira.csv` e deduplica por município (20 municípios, mesmo com
   40 apólices — cada um é consultado uma única vez).
2. `capturar_municipio.map(...)`: paralelização nativa do Prefect (`.map()`, não threads
   manuais), uma task por município, `retries=3` para falhas transitórias de API. Busca:
   - Open-Meteo (`past_days=30`, `forecast_days=7`, `daily=precipitation_sum`,
     `current=temperature_2m`): chuva acumulada nos 30 dias anteriores a hoje, chuva prevista de
     hoje até +6 dias (7 dias no total) e temperatura atual.
   - OpenWeatherMap (`units=metric`, chave do Secret Block): temperatura atual.
   - Marca `suspeito=True` quando as duas temperaturas divergem mais de 3 °C.
3. Cada `.result(raise_on_failure=False)` é inspecionado no flow: um município que esgotou as 3
   tentativas vira uma falha registrada (`falha=True`, `motivo_falha=...`), sem derrubar os
   demais. Se a taxa de falha > 20%, o flow inteiro levanta exceção e termina em `Failed` — sinal
   de problema sistêmico (API fora do ar, chave inválida), não pontual.
4. `persistir_coleta`: grava todos os municípios do dia em `clima_municipios` (Postgres
   `calango_agro`), identificados por `data_referencia`.
5. Só se tudo correu dentro do limite de falha: grava a `data_referencia` na Prefect Variable.

### `indenizacao-diaria` (`flows/indenizacao.py`)

Sem agendamento próprio — só roda disparada pela Automation (ou manualmente, para teste).

1. Lê a `data_referencia` da Variable.
2. `carregar_clima_do_dia`: busca os municípios dessa data em `clima_municipios`.
3. `decidir_apolices`: para cada uma das 40 apólices —
   - município suspeito ou com falha → **conferência manual** (não gera indenização nem alerta);
   - `acumulado < limite` → **indenização** = `valor_segurado × fator`;
   - `limite ≤ acumulado ≤ 1,2×limite` **e** previsão de 7 dias `< 5mm` → **alerta**;
   - caso contrário → **ok** (nenhuma ação).
4. `persistir_decisoes`: grava a decisão de cada apólice em `decisoes_apolices`, identificada pela
   mesma `data_referencia` — auditoria completa: o que foi decidido, com qual dado climático.

## 4. Como rodar

```bash
cp .env.example .env            # credenciais do Postgres (sem segredos de API)
docker compose up -d --build    # postgres + prefect-server + prefect-init + prefect-worker

# registra os dois deployments (roda dentro da imagem do worker)
docker compose run --rm prefect-worker python deploy.py

# cria o Secret Block com a API key (nunca em arquivo; só na hora da chamada)
docker compose run --rm -e OPENWEATHERMAP_API_KEY=xxxxxxxx \
    prefect-worker python scripts/criar_secret.py

# cria a Automation que liga coleta -> indenizacao
docker compose exec prefect-worker python scripts/criar_automation.py
```

UI: `http://localhost:4200`. Para forçar uma execução imediata da coleta (sem esperar as 06:00):

```bash
docker compose exec prefect-worker prefect deployment run 'coleta-clima/coleta-clima'
```

Consultar o resultado de um dia (auditoria):

```bash
docker compose exec postgres psql -U calango -d calango_agro \
    -c "SELECT * FROM decisoes_apolices WHERE data_referencia = CURRENT_DATE;"
```

## 5. Decisões técnicas por problema da situação-problema

| Problema do piloto | Decisão tomada | Por quê |
|---|---|---|
| **Não termina a tempo** (sequencial, meta de 400 municípios) | `capturar_municipio.map()` — paralelização nativa do Prefect, não threads escritas à mão | O enunciado exige que a concorrência saia do próprio Prefect; `.map()` escala para centenas de municípios sem reescrever a lógica de concorrência |
| **Um erro para tudo** | Cada task de captura roda isolada (`retries=3`); o flow lê `.result(raise_on_failure=False)` e só falha o flow inteiro se > 20% dos municípios falharem | Erro pontual (uma estação fora do ar) não deve impedir o resto da carteira de ser processado; erro sistêmico (API inteira fora do ar) deve, sim, interromper — daí o limiar de 20% |
| **Dados perdidos** (notebook desligado) | Deployment `coleta-clima` com `cron="0 6 * * *"` registrado no `prefect-server`, que roda em container `restart: unless-stopped` — não depende de uma máquina/notebook específico ligado | Agendamento vive no servidor, não no processo do analista |
| **Pagamento indevido** (estação com defeito, 0mm sem conferência) | Confere Open-Meteo × OpenWeatherMap; divergência de temperatura > 3°C marca o município como `suspeito`, e apólices desse município vão para conferência manual — nunca geram indenização automática | Duas fontes independentes discordando é sinal de dado não confiável; a decisão de pagar fica com um humano, não automática |
| **Sem prova** (produtor contesta, empresa não mostra o dado usado) | `clima_municipios` e `decisoes_apolices` gravados no Postgres, identificados por `data_referencia`, e nunca sobrescritos silenciosamente (delete+insert da mesma data, não update linha a linha) | Cada decisão fica rastreável ao dado climático exato que a gerou, para qualquer data passada |
| **Chave exposta** (API key no código, circulando por e-mail) | API key do OpenWeatherMap só existe num **Secret Block** (`openweathermap-api-key`), lida em runtime via `Secret.load(...).get()`; erros de HTTP são tratados sem repassar a URL completa (que incluiria a chave) | Nunca aparece em código, repositório ou log — nem a mensagem de erro padrão do `requests`, que inclui a querystring inteira |

Decisão adicional de modelagem: os dois pipelines **não se chamam diretamente** — a Automation
reage ao evento de conclusão da coleta e dispara a indenização, trocando apenas a
`data_referencia` via Prefect Variable; o dado de verdade (clima, decisões) fica no Postgres,
acessível a qualquer worker, já que coleta e indenização podem rodar em containers diferentes.

## 6. Credenciais

A API key do OpenWeatherMap nunca é escrita em arquivo do repositório. Ela é passada uma única
vez, via variável de ambiente no momento da chamada (`docker compose run --rm -e
OPENWEATHERMAP_API_KEY=...`), para `scripts/criar_secret.py`, que a grava num Secret Block do
Prefect. O código do flow só lê o valor em runtime com `Secret.load("openweathermap-api-key").get()`
e nunca o imprime; erros de HTTP do OpenWeatherMap são capturados e relançados só com o status
code, nunca com a URL (que incluiria `appid=<chave>`).

## 7. Vídeo / evidências

Este trabalho não pede vídeo — a entrega é o link do repositório + `evidencias.pdf` com os prints
de execução (ver `evidencias/`).

## 8. Estrutura do repositório

```
calango-agro-clima/
  docker-compose.yml
  Dockerfile
  deploy.py                     # registra os 2 deployments
  requirements.txt
  carteira.csv                  # carteira de apólices (fornecida)
  README.md                     # este arquivo
  flows/
    coleta.py                   # pipeline de coleta
    indenizacao.py               # pipeline de indenização
  scripts/
    criar_secret.py              # cria o Secret Block (chave via env, nunca em arquivo)
    criar_automation.py          # cria a Automation que liga os dois pipelines
  postgres-init/
    01-init.sql                  # cria a database calango_agro
  evidencias/
    prints/, terminal/           # capturas reais de execução
```
