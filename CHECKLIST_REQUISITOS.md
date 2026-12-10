# Checklist de requisitos — Atividade 03 (Calango Agro - Prefect)

Base: `Atividade 03 - Prefect.pdf`. Todos os itens abaixo foram validados em execução real,
contra uma API key verdadeira do OpenWeatherMap, com `docker compose up -d --build` do zero.

Legenda: ✅ Atendido e validado em execução real · ❌ Pendente.

## 3. Tarefas — pipeline de coleta

| # | Requisito | Onde está implementado | Status | Evidência |
|---|-----------|-------------------------|--------|-----------|
| 1 | Capturar chuva acumulada 30d + prevista 7d (Open-Meteo) e temperatura atual (Open-Meteo + OpenWeatherMap) | `flows/coleta.py` — `capturar_municipio` | ✅ | `evidencias/prints/07_resultado_auditoria.png` — 20 municípios com `chuva_acumulada_30d`, `chuva_prevista_7d`, `temp_open_meteo`, `temp_openweather` reais |
| 2 | Paralelizar a captura entre municípios | `capturar_municipio.map(municipios)` | ✅ | `evidencias/prints/04a_coleta_task_runs_paralelo.png` — 20 tasks com início/fim sobrepostos no mesmo segundo |
| 3 | Marcar município suspeito (divergência de temperatura > 3°C) | `capturar_municipio` — `LIMIAR_DIVERGENCIA_TEMP = 3.0` | ✅ | `evidencias/prints/04b_coleta_log_suspeitos.png` — "Januária SUSPEITO - divergencia de temperatura 3.5 C" (e Sete Lagoas, 3.8°C) |
| 4 | Continuar quando um município falha; falha sistêmica (>20%) derruba a coleta inteira | `coleta_clima` — `futuro.result(raise_on_failure=False)` + `LIMIAR_FALHA_COLETA = 0.20` | ✅ | `evidencias/prints/06_coleta_falha_chave_invalida.png` (100%>20% derruba) + QA `TC02_limiar_falha_borda.txt` (20% não derruba, 25% derruba) |

## 3. Tarefas — pipeline de indenização

| # | Requisito | Onde está implementado | Status | Evidência |
|---|-----------|-------------------------|--------|-----------|
| 5 | Disparado automaticamente só quando a coleta termina com sucesso | `scripts/criar_automation.py` — Automation reage a `Completed` de `coleta-clima` | ✅ | `evidencias/prints/05b_indenizacao_run_log.png` — cabeçalho mostra `Automation coleta-concluida-dispara-indenizacao`; `06_*`/QA TC01/TC05 confirmam que NÃO dispara quando a coleta falha |
| 6 | Indenização = valor_segurado × fator quando acumulado < limite | `flows/indenizacao.py` — `decidir_apolices` | ✅ | `evidencias/prints/05c_indenizacao_log_resumo.png` — "6 indenizacao(oes) (R$ 135.200,00)"; valores conferidos linha a linha no banco |
| 7 | Alerta quando limite ≤ acumulado ≤ 1,2×limite e previsão < 5mm/7d | `decidir_apolices` — `FAIXA_ALERTA`, `CHUVA_PREVISTA_ALERTA_MM` | ✅ | AGR-0011 e AGR-0013 marcadas `alerta` com `detalhe` explicando o motivo (ver seção 4 do README / consulta SQL) |
| 8 | Conferência manual para município suspeito ou com falha (sem indenização/alerta) | `decidir_apolices` — checagem `clima["falha"]`/`clima["suspeito"]` antes de qualquer outra regra | ✅ | AGR-0015/0016 (Januária) e AGR-0035/0036 (Sete Lagoas) — as 4 apólices dos 2 municípios suspeitos, `valor_indenizacao` nulo |

## 4. Requisitos obrigatórios

| # | Requisito | Onde está implementado | Status | Evidência |
|---|-----------|-------------------------|--------|-----------|
| 9 | Carteira via `carteira.csv` fornecido | `carteira.csv` na raiz do repo | ✅ | — |
| 10 | Open-Meteo sem chave; `past_days`/`forecast_days`/`daily=precipitation_sum`/`current=temperature_2m` | `flows/coleta.py` — `capturar_municipio` | ✅ | Rodou com sucesso real contra `api.open-meteo.com` (prints 04/07) |
| 11 | OpenWeatherMap com API key própria, `units=metric` | `capturar_municipio` — `Secret.load("openweathermap-api-key")` | ✅ | Idem — `temp_openweather` real gravado por município |
| 12 | `@flow` e `@task` | Todo `flows/coleta.py` e `flows/indenizacao.py` | ✅ | — |
| 13 | Paralelização via `.map()`/`.submit()`, não threads manuais | `capturar_municipio.map(...)` | ✅ | — |
| 14 | Consultar cada município uma única vez | `carregar_municipios` — `drop_duplicates(subset=["municipio"])` | ✅ | log: "20 municipio(s) distinto(s) de 40 apolice(s)" |
| 15 | Tasks de captura com retries automáticos | `capturar_municipio` — `retries=3, retry_delay_seconds=10` | ✅ | Visível em todos os cenários de falha (`Retry 1/3`, `2/3`, `3/3`) |
| 16 | Os dois pipelines não se chamam diretamente; só dado pequeno trafega | Automation (evento) + Prefect Variable `calango_agro_data_referencia` (só a data) | ✅ | `flows/coleta.py`/`flows/indenizacao.py` não se importam nem se chamam; só a Automation liga os dois |
| 17 | Resultado do dia gravado e identificado pela data, acessível a qualquer worker | Postgres `calango_agro` — tabelas `clima_municipios`/`decisoes_apolices`, chave `data_referencia` | ✅ | `evidencias/terminal/07_resultado_auditoria.png` |
| 18 | Variables até 5.000 caracteres respeitado | Só a data (ISO, ~10 caracteres) trafega pela Variable — o resultado em si fica no Postgres | ✅ | — |
| 19 | API key em Secret Block, nunca em código/repositório/log | `scripts/criar_secret.py` (chave só via env na chamada) + `Secret.load(...).get()` em runtime | ✅ | `evidencias/prints/02_secret_block_mascarado.png` — "Value: ********" |
| 20 | Erro do OpenWeatherMap tratado sem expor a URL (que contém a chave) | `capturar_municipio` — `except requests.HTTPError: raise RuntimeError(f"... HTTP {status}...") from None` | ✅ | `evidencias/prints/06_coleta_falha_chave_invalida.png` — "OpenWeatherMap retornou HTTP 401 para X", sem URL/chave |
| 21 | Coleta agendada todo dia 06:00, timezone America/Sao_Paulo | `deploy.py` — `schedule=CronSchedule(cron="0 6 * * *", timezone="America/Sao_Paulo")` | ✅ | `evidencias/prints/03_agendamento_coleta_timezone.png` — "At 06:00 AM every day" / "America / Sao Paulo" |
| 22 | Indenização sem agendamento próprio | `deploy.py` — deployment `indenizacao-diaria` sem `cron`/`schedule` | ✅ | `evidencias/prints/03_agendamento_coleta.png` (só coleta tem "Schedules"); indenização só aparece disparada por Automation |
| 23 | Prefect 3.7.6 em Docker: server com Postgres e workers num work pool | `docker-compose.yml` — `prefect-server`+`postgres`+`prefect-init`+`prefect-worker`, pool `calango-agro` | ✅ | `evidencias/prints/01a_docker_compose_ps.png` + `01b_work_pool_online.png` |
| 24 | Código dos flows dentro da imagem dos workers | `Dockerfile` — `COPY flows/ scripts/ deploy.py carteira.csv` | ✅ | — |

## 5. Modo de entrega

| # | Requisito | Status | Observação |
|---|-----------|--------|------------|
| 25 | Link do repositório Git no Canvas | ❌ | Pendente — publicar repositório e postar o link |
| 26 | Repositório com código, Dockerfile, docker-compose, script de deploy, `carteira.csv` | ✅ | Tudo neste repositório |
| 27 | README explicando subida/execução, arquitetura, decisão por problema | ✅ | `README.md` seções 2, 4, 5 |
| 28 | `evidencias.pdf` com os 7 prints exigidos | ✅ | `evidencias.pdf` (gerado por `scripts/build_pdf.py`) |

### Prints exigidos no `evidencias.pdf` (seção 5 do PDF)

| # | Print | Status | Arquivo |
|---|-------|--------|---------|
| a | Serviços no ar (server + workers) e work pool com worker(s) Online | ✅ | `01a_docker_compose_ps.png`, `01b_work_pool_online.png` |
| b | Secret Block com o valor mascarado | ✅ | `02_secret_block_mascarado.png` |
| c | Agendamento da coleta — horário e timezone America/Sao_Paulo | ✅ | `03_agendamento_coleta.png`, `03_agendamento_coleta_timezone.png` |
| d | Run da coleta com tasks de captura em paralelo + log de municípios suspeitos/falha | ✅ | `04_coleta_run_paralela.png`, `04a_coleta_task_runs_paralelo.png`, `04b_coleta_log_suspeitos.png` |
| e | Automation configurada + run de indenização disparada por ela, com indenizações/alertas no log | ✅ | `05a_automations_lista.png`, `05b_indenizacao_run_log.png`, `05c_indenizacao_log_resumo.png` |
| f | Coleta com falha (Secret Block com chave inválida) que não disparou a indenização | ✅ | `06_coleta_falha_chave_invalida.png`, `06b_coleta_falha_estado_final.png` |
| g | Resultado gravado de um dia, mostrando onde/como fica guardado para auditoria | ✅ | `07_resultado_auditoria.png` |

## Itens fora do enunciado, adicionados por boas práticas

- `clima_municipios`/`decisoes_apolices` usam `DELETE` + `INSERT` por `data_referencia` em vez de
  `UPDATE` linha a linha — reexecutar o mesmo dia nunca deixa lixo de uma run anterior (provado em
  QA `TC03_idempotencia_mesma_data.txt`: 2 execuções seguidas, contagem idêntica, zero duplicatas).
- Erros de API tratados com `from None` para não vazar a exceção original (que incluiria a URL com
  a chave) nem em tracebacks de log.
- Cópia de QA (`calango-agro-clima-QA/`, fora do git) com 5 TCs de falha proposital, mesmo padrão
  das Atividades 01 e 02: Open-Meteo indisponível (TC01), limiar de falha exatamente na borda de
  20% (TC02), idempotência (TC03), restart do `prefect-server` não afeta o banco de negócio (TC04),
  dado malformado isolado sem derrubar as demais capturas (TC05).
- Correção de uma race condition real encontrada durante o desenvolvimento: `prefect-worker`
  dependia só de `prefect-server` saudável, podendo subir antes do `prefect-init` terminar de criar
  o work pool — corrigido com `depends_on: prefect-init: condition: service_completed_successfully`.
- Correção de `PREFECT_UI_API_URL` ausente no `prefect-server` (a UI tentava falar com
  `0.0.0.0:4200` a partir do navegador em vez de `localhost:4200`).

## Como este checklist foi fechado

1. Stack subida do zero (`docker compose up -d --build`), deployments registrados, Secret Block
   criado com API key real do OpenWeatherMap.
2. Coleta disparada manualmente — sucesso real, 20 municípios, 2 suspeitos, indenização disparada
   sozinha pela Automation (6 indenizações, 2 alertas, 4 conferência manual, de 40 apólices).
3. Coleta forçada a falhar (Secret Block com chave inválida) — confirmado HTTP 401 sanitizado,
   coleta `Failed`, indenização **não** disparou.
4. Cópia de QA com 5 TCs adicionais de falha proposital, nunca tocando o estado da cópia de entrega.
5. Os 7 prints exigidos capturados reais (não mock) e consolidados em `evidencias.pdf`.
