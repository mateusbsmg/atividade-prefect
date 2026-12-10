"""Monta evidencias.pdf a partir de evidencias/prints e evidencias/terminal.

Mesmo padrao usado na Atividade 02: imagens com largura fixa (area util da
pagina), telas aparadas do branco sobrando, fonte Arial para acentuacao.
"""
import os
from PIL import Image, ImageChops
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas
from reportlab.lib.utils import ImageReader, simpleSplit

BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
EV = os.path.join(BASE, "evidencias")

FD = "C:/Windows/Fonts/"
pdfmetrics.registerFont(TTFont("Arial", FD + "arial.ttf"))
pdfmetrics.registerFont(TTFont("Arial-Bold", FD + "arialbd.ttf"))
pdfmetrics.registerFont(TTFont("Arial-Italic", FD + "ariali.ttf"))

W, H = A4
M = 15 * mm
CW = W - 2 * M
IMG_MAX_H = 150 * mm
IMG_MIN_H = 38 * mm

c = canvas.Canvas(os.path.join(BASE, "evidencias.pdf"), pagesize=A4)
c.setTitle("Atividade 03 - Calango Agro - Evidencias de execucao")
y = H - M
page_no = [1]


def footer():
    c.setFont("Arial", 8)
    c.setFillGray(0.4)
    c.drawString(M, 8 * mm, "Orquestracao de Workflows - Atividade 03 - Calango Agro (Prefect)")
    c.drawRightString(W - M, 8 * mm, f"Pagina {page_no[0]}")
    c.setFillGray(0)


def newpage():
    global y
    footer()
    c.showPage()
    page_no[0] += 1
    y = H - M


def need(h):
    if y - h < 16 * mm:
        newpage()


def text(s, size=10, bold=False, gap=4, color=0):
    global y
    font = "Arial-Bold" if bold else "Arial"
    lines = simpleSplit(s, font, size, CW)
    need(len(lines) * (size + 3) + gap)
    c.setFont(font, size)
    c.setFillGray(color)
    for l in lines:
        y -= size + 3
        c.drawString(M, y, l)
    y -= gap
    c.setFillGray(0)


def h1(s, new_page=True):
    global y
    if new_page and y < H - M - 1:
        newpage()
    y -= 6
    c.setFillColorRGB(0.1, 0.25, 0.5)
    c.setFont("Arial-Bold", 15)
    y -= 15
    c.drawString(M, y, s)
    c.setFillGray(0)
    c.setStrokeColorRGB(0.1, 0.25, 0.5)
    c.line(M, y - 3, W - M, y - 3)
    y -= 14


def prepare(rel):
    im = Image.open(os.path.join(EV, rel)).convert("RGB")
    dark = im.getpixel((5, im.height - 5))[0] < 60
    if not dark:
        bg = Image.new("RGB", im.size, (255, 255, 255))
        bbox = ImageChops.difference(im, bg).getbbox()
        if bbox:
            pad = 12
            l, t, r, b = bbox
            im = im.crop((max(0, l - pad), max(0, t - pad), min(im.width, r + pad), min(im.height, b + pad)))
    return im, dark


def img(rel, caption):
    global y
    im, dark = prepare(rel)
    w = CW
    h = w * im.height / im.width
    max_h = IMG_MAX_H
    if h > max_h:
        h = max_h
        w = h * im.width / im.height
    frame_h = max(h, IMG_MIN_H)
    cap = simpleSplit(caption, "Arial-Italic", 8.5, CW)
    need(frame_h + len(cap) * 11 + 12)
    top = y
    y -= frame_h
    if frame_h > h or w < CW:
        c.setFillColorRGB(*((0.05, 0.05, 0.05) if dark else (0.97, 0.97, 0.97)))
        c.rect(M, y, CW, frame_h, stroke=0, fill=1)
    c.drawImage(ImageReader(im), M + (CW - w) / 2, y + (frame_h - h) / 2, w, h)
    c.setStrokeGray(0.7)
    c.rect(M, y, CW, frame_h, stroke=1, fill=0)
    c.setFont("Arial-Italic", 8.5)
    c.setFillGray(0.3)
    for l in cap:
        y -= 11
        c.drawString(M, y, l)
    y -= 10
    c.setFillGray(0)


# ------------------------------------------------------------------ capa
y -= 20
text("Atividade 03 - Calango Agro: monitoramento climatico para seguro parametrico", 20, True, 6)
text("Evidencias de execucao real - Prefect 3.7.6 + Postgres + work pool, API key real do "
     "OpenWeatherMap. Todas as imagens sao capturas reais desta execucao, nunca simuladas.", 10, False, 10, 0.3)

h1("Resumo do enunciado x evidencia", new_page=False)
rows = [
    ("Servicos no ar + work pool com worker Online", "Secao 1"),
    ("Secret Block com valor mascarado", "Secao 2"),
    ("Agendamento da coleta 06:00 America/Sao_Paulo", "Secao 3"),
    ("Run da coleta em paralelo + log de suspeitos", "Secao 4"),
    ("Automation + indenizacao disparada, com indenizacoes/alertas", "Secao 5"),
    ("Coleta com falha (chave invalida) que nao dispara indenizacao", "Secao 6"),
    ("Resultado gravado por dia, auditavel", "Secao 7"),
]
for a, b in rows:
    text("-  " + a + "  ->  " + b, 9.5, False, 2)

# ------------------------------------------------------------------ 1
h1("1. Servicos no ar e work pool")
img("terminal/01a_docker_compose_ps.png", "docker compose ps: postgres, prefect-server e prefect-worker saudaveis/no ar.")
img("prints/01b_work_pool_online.png", "Work pool calango-agro (tipo Process): worker atual Online.")

# ------------------------------------------------------------------ 2
h1("2. Secret Block")
img("prints/02_secret_block_mascarado.png", "Secret Block openweathermap-api-key: valor mascarado (********) na UI.")

# ------------------------------------------------------------------ 3
h1("3. Agendamento da coleta")
img("prints/03_agendamento_coleta.png", "Deployment coleta-clima: schedule 'At 06:00 AM every day', proxima execucao agendada.")
img("prints/03_agendamento_coleta_timezone.png", "Edicao do schedule: cron '0 6 * * *', timezone America / Sao Paulo explicito.")

# ------------------------------------------------------------------ 4
h1("4. Run da coleta em paralelo")
img("prints/04_coleta_run_paralela.png", "Run graceful-pillbug (coleta-clima): Completed, 22 task runs.")
img("prints/04a_coleta_task_runs_paralelo.png", "Timeline: 20 tasks capturar_municipio executando simultaneamente (mesmo intervalo de tempo).")
img("prints/04b_coleta_log_suspeitos.png", "Log: 'Januaria SUSPEITO - divergencia de temperatura 3.5 C' (deteccao de estacao divergente).")

# ------------------------------------------------------------------ 5
h1("5. Automation e indenizacao disparada")
img("prints/05a_automations_lista.png", "Automation 'coleta-concluida-dispara-indenizacao': trigger Completed de coleta-clima, acao Run deployment indenizacao-diaria.")
img("prints/05b_indenizacao_run_log.png", "Run shrewd-jerboa (indenizacao-diaria): campo 'Automation' no cabecalho confirma o disparo automatico.")
img("prints/05c_indenizacao_log_resumo.png", "Log: '6 indenizacao(oes) (R$ 135.200,00), 2 alerta(s), 4 em conferencia manual, de 40 apolice(s)'.")

# ------------------------------------------------------------------ 6
h1("6. Coleta com falha nao dispara indenizacao")
img("prints/06_coleta_falha_chave_invalida.png", "Secret Block com chave invalida: 'OpenWeatherMap retornou HTTP 401' - erro sanitizado, sem URL/chave.")
img("prints/06b_coleta_falha_estado_final.png", "Estado final: RuntimeError 20/20 municipios falharam (100%>20%), flow Failed; nenhuma run de indenizacao foi criada.")

# ------------------------------------------------------------------ 7
h1("7. Resultado gravado por dia (auditoria)")
img("terminal/07_resultado_auditoria.png", "Schema das tabelas clima_municipios/decisoes_apolices (PK por data_referencia) e contagem agregada do dia.")

footer()
c.save()
print("PDF ok, paginas:", page_no[0])
