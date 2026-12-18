"""
📰 Infobae - Centro de Control Editorial
Dashboard Optimizado para Productividad e Impacto Editorial
Arquitectura: Queries Agregadas en BigQuery (NO descarga DataFrames grandes)
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import re
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from google.cloud import bigquery
from google.oauth2 import service_account

# Contexto de ejecución de Streamlit. Hay que propagarlo a los hilos que lanzan
# queries: sin él, los st.error() que emiten las funciones de carga se pierden.
try:
    from streamlit.runtime.scriptrunner import add_script_run_ctx, get_script_run_ctx
except ImportError:  # versiones antiguas de Streamlit
    add_script_run_ctx = None

    def get_script_run_ctx():
        return None

# ═══════════════════════════════════════════════════════════════════════════════
# CONFIGURACIÓN GLOBAL
# ═══════════════════════════════════════════════════════════════════════════════

st.set_page_config(
    page_title="Infobae | Centro de Control Editorial",
    page_icon="📰",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Paleta de colores Infobae
NARANJA_INFOBAE = "#F26522"
NEGRO_PERIODISTICO = "#231F20"
FONDO_CLARO = "#F8F9FA"
GRIS_TEXTO = "#6B7280"
BLANCO = "#FFFFFF"

# Tablas BigQuery
TABLE_PRODUCTIVITY = "data-prod-454014.Gold.GA4_ARC_author_productivity_daily"
TABLE_PRODUCTIVITY_SILVER = "data-prod-454014.Silver.GA4_productivity_cleaned"
TABLE_GEO_SOURCES = "data-prod-454014.Silver.GA4_geo_sources_metrics"
TABLE_EDITORIAL = "data-prod-454014.Silver.arc_editorial_activity"
TABLE_AUTHORS = "data-prod-454014.Bronze.authors_infobae_raw"
# Exportaciones de ScribNews a Arc (job scribnews-exports, diario): quién
# escribió cada nota de Scribnews. Hay datos desde el 22/12/2025.
TABLE_SCRIBNEWS_EXPORTS = "data-prod-454014.Bronze.scribnews_export_arc_logs"
# Firma pública -> persona (se edita a mano) y área de cada persona (RRHH)
TABLE_FIRMAS = "data-prod-454014.Bronze.authors_firma_map"
# Vistas materializadas de la vista por firma (se refrescan solas cuando cambia
# la editorial o el mapa de firmas). Se definen con _EDITORIAL_FIRMA y
# _FIRMA_NOTA: si cambian, recrearlas con ddl_vistas_firma().
TABLE_EDITORIAL_FIRMA = "data-prod-454014.Silver.arc_editorial_activity_firma"
TABLE_FIRMA_NOTA = "data-prod-454014.Silver.arc_firma_nota"
TABLE_AREAS = "data-prod-454014.Bronze.authors_area"

# ═══════════════════════════════════════════════════════════════════════════════
# CSS PERSONALIZADO
# ═══════════════════════════════════════════════════════════════════════════════

st.markdown(f"""
<style>
    .stApp {{ background-color: {FONDO_CLARO}; }}
    h1, h2, h3 {{ color: {NEGRO_PERIODISTICO} !important; font-family: 'Helvetica Neue', Arial, sans-serif; font-weight: 700; }}
    h1 {{ font-size: 2.5rem !important; border-bottom: 4px solid {NARANJA_INFOBAE}; padding-bottom: 10px; margin-bottom: 20px !important; }}
    h2 {{ font-size: 1.5rem !important; color: {NARANJA_INFOBAE} !important; }}
    .main-header {{ font-size: 2.8rem; font-weight: 800; color: {NEGRO_PERIODISTICO}; text-align: center; padding: 20px 0; margin-bottom: 10px; }}
    .main-header .orange {{ color: {NARANJA_INFOBAE}; }}
    .subtitle {{ text-align: center; color: {GRIS_TEXTO}; font-size: 1rem; margin-bottom: 30px; }}
    .kpi-card {{ background: {BLANCO}; padding: 20px 25px; border-radius: 12px; text-align: center; box-shadow: 0 2px 8px rgba(0,0,0,0.08); border-left: 4px solid {NARANJA_INFOBAE}; transition: transform 0.2s ease; }}
    .kpi-card:hover {{ transform: translateY(-2px); box-shadow: 0 4px 12px rgba(0,0,0,0.12); }}
    .kpi-card.highlight {{ background: linear-gradient(135deg, {NARANJA_INFOBAE} 0%, #FF8C42 100%); border-left: none; }}
    .kpi-card.highlight .kpi-value, .kpi-card.highlight .kpi-label {{ color: {BLANCO} !important; }}
    .kpi-value {{ font-size: 2.2rem; font-weight: 800; color: {NEGRO_PERIODISTICO}; line-height: 1.1; }}
    .kpi-value.orange {{ color: {NARANJA_INFOBAE}; }}
    .kpi-label {{ font-size: 0.75rem; color: {GRIS_TEXTO}; text-transform: uppercase; letter-spacing: 0.5px; margin-bottom: 5px; font-weight: 600; }}
    .kpi-delta {{ font-size: 0.85rem; margin-top: 5px; font-weight: 600; }}
    .kpi-delta.positive {{ color: #10B981; }}
    .kpi-delta.negative {{ color: #EF4444; }}
    .section-title {{ font-size: 1.1rem; font-weight: 700; color: {NEGRO_PERIODISTICO}; margin-bottom: 15px; display: flex; align-items: center; gap: 8px; }}
    .section-title::before {{ content: ''; width: 4px; height: 20px; background: {NARANJA_INFOBAE}; border-radius: 2px; }}
    section[data-testid="stSidebar"] {{ background-color: {BLANCO}; border-right: 1px solid #E5E7EB; }}
    section[data-testid="stSidebar"] .stMarkdown h3 {{ color: {NARANJA_INFOBAE} !important; font-size: 0.9rem !important; text-transform: uppercase; letter-spacing: 1px; }}
    .status-badge {{ display: inline-block; padding: 4px 12px; border-radius: 20px; font-size: 0.75rem; font-weight: 600; }}
    .status-connected {{ background: #D1FAE5; color: #065F46; }}
    .status-error {{ background: #FEE2E2; color: #991B1B; }}
    .divider {{ height: 2px; background: linear-gradient(90deg, {NARANJA_INFOBAE} 0%, transparent 100%); margin: 30px 0; }}
    #MainMenu {{visibility: hidden;}}
    footer {{visibility: hidden;}}
</style>
""", unsafe_allow_html=True)

# ═══════════════════════════════════════════════════════════════════════════════
# CONEXIÓN BIGQUERY
# ═══════════════════════════════════════════════════════════════════════════════

@st.cache_resource
def get_bigquery_client():
    """Establece conexión con BigQuery usando credenciales de secrets."""
    try:
        if "gcp_service_account" not in st.secrets:
            return None
        credentials = service_account.Credentials.from_service_account_info(
            dict(st.secrets["gcp_service_account"])
        )
        return bigquery.Client(credentials=credentials, project=credentials.project_id)
    except Exception as e:
        st.error(f"Error de conexión: {e}")
        return None

# ═══════════════════════════════════════════════════════════════════════════════
# EJECUCIÓN EN PARALELO
# ═══════════════════════════════════════════════════════════════════════════════

def run_parallel(tasks: dict, max_workers: int = 8) -> dict:
    """
    Ejecuta un dict {nombre: callable} en paralelo y devuelve {nombre: resultado}.

    Las queries del tablero son independientes entre sí, así que el tiempo total
    pasa a ser el de la más lenta en vez de la suma de todas. Cada callable se
    encarga de su propio manejo de errores (igual que cuando corrían en serie);
    si una excepción escapa, se propaga al hilo principal como antes.
    """
    if not tasks:
        return {}

    ctx = get_script_run_ctx()

    def with_ctx(fn):
        def runner():
            if add_script_run_ctx is not None:
                add_script_run_ctx(threading.current_thread(), ctx)
            return fn()
        return runner

    with ThreadPoolExecutor(max_workers=min(max_workers, len(tasks))) as pool:
        futures = {name: pool.submit(with_ctx(fn)) for name, fn in tasks.items()}
        return {name: future.result() for name, future in futures.items()}


# Opción especial del filtro de país: autores activos que NO están en la tabla
# de autores. Antes eran invisibles bajo cualquier filtro de país.
SIN_ASIGNAR = "— Sin asignar —"


# Filtro de área (vistas por firma y por creador). Viaja dentro del mismo
# argumento que el país, así todas las queries que ya filtran por país filtran
# también por área sin cambiar su firma: "PAIS<SEP>AREA" (país puede ir vacío).
SIN_AREA = "— Sin área —"
AREA_FIRMA_EXTERNA = "Firmas externas"
_SEP_AREA = "||area="


def combinar_filtro_autor(pais, area):
    """Une país y área en el valor que reciben las queries (None si no hay filtro)."""
    if not area:
        return pais
    return f"{pais or ''}{_SEP_AREA}{area}"


def separar_filtro_autor(filtro):
    """Inversa de combinar_filtro_autor: devuelve (pais, area)."""
    if filtro and _SEP_AREA in filtro:
        pais, area = filtro.split(_SEP_AREA, 1)
        return (pais or None), area
    return filtro, None


def pais_sql(pais_filter, email_col="e.email_editor", alias="a"):
    """
    Cláusula SQL del filtro de país (y de área, si viene). Con SIN_ASIGNAR
    devuelve los editores sin fila en la tabla de autores, excluyendo los
    usuarios de sistema (agencias, scribnews, middleware) para que las 6.700
    notas automáticas semanales no sepulten a las personas.

    El área se busca por email en la tabla de áreas (listado de RRHH), contra
    la persona a la que se atribuye la nota (`email_col`).
    """
    if not pais_filter:
        return ""
    pais, area = separar_filtro_autor(pais_filter)
    partes = []
    if pais == SIN_ASIGNAR:
        partes.append(f"AND {alias}.email IS NULL AND LOWER({email_col}) NOT IN "
                      "('infobae', 'scribnews', 'infobae middleware')")
    elif pais:
        partes.append(f"AND UPPER({alias}.country) = UPPER('{pais}')")
    if area == AREA_FIRMA_EXTERNA:
        partes.append(f"AND STARTS_WITH(LOWER({email_col}), '{FIRMA_EXTERNA}')")
    elif area == SIN_AREA:
        # Personas de la tabla de autores sin área cargada (ni externas ni
        # el pseudo-autor de Scribnews)
        partes.append(
            f"AND {alias}.email IS NOT NULL "
            f"AND NOT STARTS_WITH(LOWER({email_col}), '{FIRMA_EXTERNA}') "
            f"AND NOT STARTS_WITH(LOWER({email_col}), '{SCRIBNEWS_SIN_AUTOR}') "
            f"AND LOWER(TRIM({email_col})) NOT IN (SELECT email FROM `{TABLE_AREAS}`)")
    elif area:
        partes.append(f"AND LOWER(TRIM({email_col})) IN "
                      f"(SELECT email FROM `{TABLE_AREAS}` WHERE area = '{area}')")
    return " ".join(partes)


def creaciones_cte(start_date, end_date):
    """
    CTE `creaciones` (note_id, email_editor, segment): quién creó cada nota del
    período. Es el evento CREATE o, para las notas que nunca tuvieron CREATE
    (las de scribnews no lo generan), el PRIMER SAVE dentro del período.
    Misma definición que usan las consultas con filtro de autor.

    `notas_con_create` va sin filtro de fecha a propósito: pregunta si la nota
    tuvo un CREATE alguna vez. Con filtro de fecha, una nota creada antes del
    período pasaría a contarse como primer guardado.
    """
    return f"""
        primer_save AS (
            SELECT note_id, email_editor, segment,
                   ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
            FROM `{TABLE_EDITORIAL}`
            WHERE action_type = 'SAVE'
              AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
        ),
        notas_con_create AS (
            SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'
        ),
        creaciones AS (
            SELECT note_id, email_editor, segment
            FROM `{TABLE_EDITORIAL}`
            WHERE action_type = 'CREATE'
              AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            UNION ALL
            SELECT ps.note_id, ps.email_editor, ps.segment
            FROM primer_save ps
            WHERE ps.rn = 1
              AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
        )
    """


def pais_creador_sql(pais_filter, ev="e", alias="ac"):
    """
    Filtro de país por el CREADOR de la nota, para consultas que parten de un
    evento editorial (por ejemplo FIRST_PUBLISH, cuyo email es el del publicador).
    Devuelve (cte, join, clausula); los tres vacíos si no hay filtro de país.

    El creador es el del evento CREATE o, si la nota no tiene, el del primer
    SAVE: la misma definición que trae `creator_email` en la tabla de tráfico,
    así las notas y el tráfico quedan filtrados por el mismo país.
    """
    if not pais_filter:
        return "", "", ""
    cte = f"""
        creador_nota AS (
            SELECT note_id,
                   ARRAY_AGG(email_editor IGNORE NULLS
                             ORDER BY IF(action_type = 'CREATE', 0, 1), event_timestamp
                             LIMIT 1)[SAFE_OFFSET(0)] as creador_email
            FROM `{TABLE_EDITORIAL}`
            WHERE action_type IN ('CREATE', 'SAVE')
            GROUP BY note_id
        )"""
    join = (f"LEFT JOIN creador_nota cn ON {ev}.note_id = cn.note_id "
            f"LEFT JOIN `{TABLE_AUTHORS}` {alias} ON LOWER(cn.creador_email) = LOWER({alias}.email)")
    return cte, join, pais_sql(pais_filter, "cn.creador_email", alias=alias)


def sql_safe(valor):
    """
    Escapa un valor que va interpolado dentro de comillas simples en SQL.
    Los filtros vienen de dropdowns (valores que ya existen en las tablas),
    pero un apellido con apóstrofo -- O'Higgins -- rompería la query igual.
    """
    if valor is None:
        return None
    return valor.replace("\\", "\\\\").replace("'", "\\'")


# ═══════════════════════════════════════════════════════════════════════════════
# VISTA CREADORES
# ═══════════════════════════════════════════════════════════════════════════════
# El tablero tiene dos vistas que comparten todo el código:
#   - "completo": la vista original (creadores y publicadores).
#   - "creadores": la vista principal desde dic-2026. Cada nota cuenta solo
#     para quien la creó. En Scribnews, Arc no registra al autor: se toma de
#     las exportaciones de ScribNews a Arc (quien exportó el borrador). Las
#     notas sin ese registro (anteriores al 22/12/2025) van a una fila
#     "Autor Scribnews no identificado" por país, en vez de atribuírselas a
#     quien hizo el primer guardado.
#
# En vez de duplicar cada query, la vista creadores reescribe el SQL final
# (ver adaptar_sql_creadores): reemplaza las tablas de actividad editorial,
# autores y tráfico por versiones donde el creador de cada nota de Scribnews
# es un pseudo-autor, y anula la pata "notas que publicó el usuario" del
# filtro de persona. Así todas las secciones cambian juntas y no pueden
# quedar desalineadas entre sí.
#
# El modo viaja como argumento de cada función con caché: si se leyera de un
# global, las dos vistas se servirían los números cacheados de la otra.

VISTA_COMPLETA = "completo"
VISTA_CREADORES = "creadores"
# Vista por firma (principal desde dic-2026, pedido de Natalia): igual a la de
# creadores, pero cada nota va a nombre de quien la FIRMA (author_front) si la
# firma está en la tabla de equivalencias; si no, queda el creador de Arc.
VISTA_FIRMA = "firma"
# Vistas donde cada nota cuenta para una sola persona (sin publicadores)
VISTAS_POR_AUTOR = (VISTA_FIRMA, VISTA_CREADORES)

# Firmas que no son de ninguna persona de la tabla de autores (columnistas,
# medios, "Redacción X"): pseudo-email "firma|<firma normalizada>".
FIRMA_EXTERNA = "firma|"

# Creador de las notas de Scribnews: quien exportó el borrador a Arc (primera
# exportación de la nota). Si la nota no tiene exportación registrada, queda a
# nombre de un pseudo-autor: un email por país, para que el filtro de país
# siga funcionando. Ese país es el del equipo de quien hizo el primer guardado
# (la misma regla que ya usaban el tablero y el Brief).
SCRIBNEWS_SIN_AUTOR = "scribnews-sin-autor|"
NOMBRE_SCRIBNEWS_SIN_AUTOR = "Autor Scribnews no identificado"

# URL de cada nota: la de su publicación (o la última conocida). El filtro por
# persona cruza el tráfico por URL, y el evento con el que se identifica al
# creador muchas veces todavía no la tiene.
_URL_NOTA = f"""(
    SELECT note_id,
           ARRAY_AGG(story_url ORDER BY IF(action_type = 'FIRST_PUBLISH', 0, 1),
                                        event_timestamp DESC LIMIT 1)[SAFE_OFFSET(0)] AS story_url
    FROM `{TABLE_EDITORIAL}`
    WHERE story_url IS NOT NULL
    GROUP BY note_id
)"""

_EDITORIAL_SCRIBNEWS_SINTETICO = f"""
    SELECT s.* REPLACE (
        'CREATE' AS action_type,
        COALESCE(x.user_email,
                 CONCAT('{SCRIBNEWS_SIN_AUTOR}', LOWER(COALESCE(a.country, 'sin pais')))) AS email_editor,
        -- El primer guardado suele no tener URL todavía (13% de las notas).
        COALESCE(u.story_url, s.story_url) AS story_url
    )
    FROM (
        SELECT * FROM `{TABLE_EDITORIAL}`
        WHERE source = 'scribnews'
        -- Primer guardado; si la nota no tiene guardados, su primer evento
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY note_id
            ORDER BY IF(action_type = 'SAVE', 0, 1), event_timestamp) = 1
    ) s
    -- El país sale solo de un guardado: una nota sin guardados queda "sin país"
    -- (igual que en la vista completa y el Brief, donde no tiene creador).
    LEFT JOIN `{TABLE_AUTHORS}` a
      ON s.action_type = 'SAVE' AND LOWER(s.email_editor) = LOWER(a.email)
    LEFT JOIN (
        SELECT note_id,
               ARRAY_AGG(user_email IGNORE NULLS ORDER BY created_at LIMIT 1)[SAFE_OFFSET(0)] AS user_email
        FROM `{TABLE_SCRIBNEWS_EXPORTS}`
        WHERE note_id IS NOT NULL
        GROUP BY note_id
    ) x ON s.note_id = x.note_id
    LEFT JOIN {_URL_NOTA} u ON s.note_id = u.note_id
"""

# Actividad editorial: igual a la tabla, salvo que cada nota de Scribnews
# tiene un único CREATE a nombre de quien la exportó (o del pseudo-autor), y
# que a los CREATE sin URL (4% en Composer) se les completa la de la nota.
_EDITORIAL_CREADORES = f"""(
    SELECT e.* REPLACE (
        IF(e.action_type = 'CREATE', COALESCE(e.story_url, uc.story_url), e.story_url) AS story_url)
    FROM `{TABLE_EDITORIAL}` e
    LEFT JOIN {_URL_NOTA} uc ON e.action_type = 'CREATE' AND e.note_id = uc.note_id
    WHERE NOT (e.source = 'scribnews' AND e.action_type = 'CREATE')
    UNION ALL
    {_EDITORIAL_SCRIBNEWS_SINTETICO}
)"""

# Autores: la tabla más una fila por país para el pseudo-autor.
_AUTORES_CREADORES = f"""(
    SELECT complete_name, email, country FROM `{TABLE_AUTHORS}`
    UNION ALL
    SELECT CONCAT('{NOMBRE_SCRIBNEWS_SIN_AUTOR}', IF(pais IS NULL, ' (sin país)', '')),
           CONCAT('{SCRIBNEWS_SIN_AUTOR}', LOWER(COALESCE(pais, 'sin pais'))),
           pais
    FROM (
        SELECT DISTINCT UPPER(country) AS pais FROM `{TABLE_AUTHORS}`
        WHERE country IS NOT NULL AND country != ''
        UNION ALL SELECT CAST(NULL AS STRING)
    )
)"""

# Tráfico: el creator_email de las notas de Scribnews pasa a ser quien la exportó.
_TRAFICO_CREADORES = f"""(
    SELECT g.* REPLACE (
        IF(g.production_source = 'scribnews',
           COALESCE(sn.email_editor, '{SCRIBNEWS_SIN_AUTOR}sin pais'),
           g.creator_email) AS creator_email)
    FROM `{TABLE_PRODUCTIVITY}` g
    LEFT JOIN ({_EDITORIAL_SCRIBNEWS_SINTETICO}) sn ON g.id_unico_arc = sn.note_id
)"""

_REEMPLAZOS_CREADORES = {
    f"`{TABLE_EDITORIAL}`": _EDITORIAL_CREADORES,
    f"`{TABLE_AUTHORS}`": _AUTORES_CREADORES,
    f"`{TABLE_PRODUCTIVITY}`": _TRAFICO_CREADORES,
}
_PATRON_TABLAS = re.compile("|".join(re.escape(t) for t in _REEMPLAZOS_CREADORES))


# ── Vista por firma ───────────────────────────────────────────────────────────
# Parte de la vista creadores y cambia solo a quién se atribuye cada nota:
#   - Firma de la nota = el último author_front cargado (sin vacíos, "Null"
#     ni "Empty").
#   - Si la firma está en TABLE_FIRMAS con email, la nota va a esa persona;
#     si está como 'externa', va a un pseudo-autor por firma (FIRMA_EXTERNA).
#   - Si no hay firma, la firma no está en la tabla (las nuevas no entran
#     hasta regenerarla) o es ambigua sin resolver, queda el creador de Arc.
#   - Las notas de agencias (creador 'infobae') no cambian.
# La clave de cruce tiene que normalizarse igual que cuando se armó la tabla.
def _firma_norm_sql(col: str) -> str:
    """Firma en minúsculas, sin tildes, solo letras, palabras de 2+ letras."""
    return (
        "ARRAY_TO_STRING(ARRAY(SELECT t FROM UNNEST(SPLIT(TRIM(REGEXP_REPLACE("
        f"REGEXP_REPLACE(LOWER(NORMALIZE({col}, NFD)), r'\\pM', ''), r'[^a-z]+', ' ')), ' ')) t "
        "WITH OFFSET o WHERE LENGTH(t) > 1 ORDER BY o), ' ')")


_FIRMA_NOTA = f"""(
    SELECT f.note_id,
           IF(m.tipo = 'externa', CONCAT('{FIRMA_EXTERNA}', m.firma_norm),
              LOWER(TRIM(m.email))) AS email_firma
    FROM (
        SELECT note_id,
               ARRAY_AGG(author_front ORDER BY event_timestamp DESC LIMIT 1)[OFFSET(0)] AS firma
        FROM `{TABLE_EDITORIAL}`
        WHERE author_front IS NOT NULL
          AND TRIM(author_front) NOT IN ('', 'Null', 'null', 'Empty')
        GROUP BY note_id
    ) f
    JOIN `{TABLE_FIRMAS}` m ON m.firma_norm = {_firma_norm_sql('f.firma')}
    WHERE m.email IS NOT NULL OR m.tipo = 'externa'
)"""

# Actividad editorial: la de la vista creadores, con un único CREATE por nota
# firmada a nombre de la firma. Se arma desde el evento que define al creador
# (CREATE o, si no hay, primer guardado) para conservar su fecha y sección, y
# se sacan los CREATE originales de esa nota.
_EDITORIAL_FIRMA = f"""(
    WITH base AS {_EDITORIAL_CREADORES},
    firma AS {_FIRMA_NOTA},
    evento_creador AS (
        SELECT * FROM base
        WHERE action_type IN ('CREATE', 'SAVE')
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY note_id
            ORDER BY IF(action_type = 'CREATE', 0, 1), event_timestamp) = 1
    ),
    reasignadas AS (
        SELECT c.* REPLACE (
            'CREATE' AS action_type,
            f.email_firma AS email_editor,
            COALESCE(c.story_url, u.story_url) AS story_url)
        FROM evento_creador c
        JOIN firma f ON c.note_id = f.note_id
        LEFT JOIN {_URL_NOTA} u ON c.note_id = u.note_id
        WHERE LOWER(IFNULL(c.email_editor, '')) != 'infobae'
    )
    SELECT * FROM base
    WHERE NOT (action_type = 'CREATE' AND note_id IN (SELECT note_id FROM reasignadas))
    UNION ALL
    SELECT * FROM reasignadas
)"""

# Autores: los de la vista creadores más una fila por firma externa
_AUTORES_FIRMA = f"""(
    SELECT complete_name, email, country FROM {_AUTORES_CREADORES}
    UNION ALL
    SELECT CONCAT(ANY_VALUE(firma), ' (firma externa)'),
           CONCAT('{FIRMA_EXTERNA}', firma_norm),
           CAST(NULL AS STRING)
    FROM `{TABLE_FIRMAS}`
    WHERE tipo = 'externa'
    GROUP BY firma_norm
)"""

# Tráfico: el creator_email pasa a ser la firma (salvo agencias)
_TRAFICO_FIRMA = f"""(
    SELECT g.* REPLACE (
        IF(f.email_firma IS NOT NULL AND LOWER(IFNULL(g.creator_email, '')) != 'infobae',
           f.email_firma, g.creator_email) AS creator_email)
    FROM {_TRAFICO_CREADORES} g
    LEFT JOIN `{TABLE_FIRMA_NOTA}` f ON g.id_unico_arc = f.note_id
)"""

# Calcular la firma de cada nota sobre toda la historia en cada consulta
# duplicaba el tiempo de carga (~54 s el mes completo): el tablero lee las
# vistas materializadas, que tienen el mismo resultado ya calculado.
def ddl_vistas_firma() -> str:
    """DDL de las vistas materializadas de la vista por firma."""
    opciones = ("OPTIONS (enable_refresh = true, refresh_interval_minutes = 60, "
                "max_staleness = INTERVAL \"6\" HOUR, allow_non_incremental_definition = true)")
    return (
        f"CREATE OR REPLACE MATERIALIZED VIEW `{TABLE_FIRMA_NOTA}`\n"
        f"CLUSTER BY note_id\n{opciones}\nAS {_FIRMA_NOTA.strip()[1:-1]};\n\n"
        f"CREATE OR REPLACE MATERIALIZED VIEW `{TABLE_EDITORIAL_FIRMA}`\n"
        f"PARTITION BY DATE(event_timestamp)\nCLUSTER BY email_editor, note_id\n"
        f"{opciones}\nAS {_EDITORIAL_FIRMA.strip()[1:-1]};\n")


_REEMPLAZOS_FIRMA = {
    f"`{TABLE_EDITORIAL}`": f"`{TABLE_EDITORIAL_FIRMA}`",
    f"`{TABLE_AUTHORS}`": _AUTORES_FIRMA,
    f"`{TABLE_PRODUCTIVITY}`": _TRAFICO_FIRMA,
}
_REEMPLAZOS_POR_VISTA = {
    VISTA_CREADORES: _REEMPLAZOS_CREADORES,
    VISTA_FIRMA: _REEMPLAZOS_FIRMA,
}

# Filtro de persona: las queries arman las notas "del usuario" como
# creadas ∪ publicadas ∪ primer guardado. En la vista creadores la pata de
# publicadas se anula (una nota publicada por un editor no es suya). La de
# primer guardado queda vacía sola para Scribnews, porque todas sus notas
# pasan a tener CREATE.
_PATRON_NOTAS_PUBLISH = re.compile(r"(notas_publish AS \(\s*SELECT DISTINCT[^)]*?WHERE )")

# La pata de notas creadas pide que el CREATE caiga dentro del período. En la
# vista creadores se saca ese límite: cuentan las notas de la persona
# publicadas en el período aunque las haya creado antes (~2% en una semana),
# igual que la tabla de creadores. Todas las queries cruzan después esas
# notas con las publicadas en el período.
_PATRON_NOTAS_CREATE = re.compile(
    r"(notas_create AS \(\s*SELECT DISTINCT[^)]*?action_type = 'CREATE')"
    r"\s*AND DATE\(event_timestamp\) BETWEEN '[^']*' AND '[^']*'")


def adaptar_sql_creadores(sql: str, modo: str = VISTA_CREADORES) -> str:
    """Convierte una query de la vista completa en la de la vista por autor
    (creadores o firma): mismas reglas, distintas tablas de reemplazo."""
    esperadas = sql.count("notas_publish AS (")
    sql, hechas = _PATRON_NOTAS_PUBLISH.subn(r"\1FALSE AND ", sql)
    if hechas != esperadas:
        raise ValueError("vista creadores: un bloque notas_publish no se pudo anular")
    esperadas = sql.count("notas_create AS (")
    sql, hechas = _PATRON_NOTAS_CREATE.subn(r"\1", sql)
    if hechas != esperadas:
        raise ValueError("vista creadores: un bloque notas_create no se pudo adaptar")
    # Una sola pasada: el SQL insertado no se vuelve a reemplazar.
    reemplazos = _REEMPLAZOS_POR_VISTA[modo]
    return _PATRON_TABLAS.sub(lambda m: reemplazos[m.group(0)], sql)


class _ClienteCreadores:
    """Cliente de BigQuery que adapta cada query a la vista por autor."""

    def __init__(self, client, modo: str = VISTA_CREADORES):
        self._client = client
        self._modo = modo

    def query(self, sql, *args, **kwargs):
        return self._client.query(adaptar_sql_creadores(sql, self._modo), *args, **kwargs)

    def __getattr__(self, nombre):
        return getattr(self._client, nombre)


def cliente_para(client, modo: str):
    """Devuelve el cliente que corresponde a la vista (sin envolverlo dos veces)."""
    if modo not in VISTAS_POR_AUTOR or isinstance(client, _ClienteCreadores):
        return client
    return _ClienteCreadores(client, modo)


def nombre_autor(valor):
    """Nombre visible del pseudo-autor de Scribnews en tablas armadas con emails."""
    if isinstance(valor, str) and valor.startswith(SCRIBNEWS_SIN_AUTOR):
        return NOMBRE_SCRIBNEWS_SIN_AUTOR
    if isinstance(valor, str) and valor.startswith(FIRMA_EXTERNA):
        return valor[len(FIRMA_EXTERNA):].title() + " (firma externa)"
    return valor


def area_sql(email_col: str, alias: str = "ar") -> str:
    """Área para mostrar: la de RRHH (join `alias`), o "Firmas externas"."""
    return (f"IF(STARTS_WITH(LOWER({email_col}), '{FIRMA_EXTERNA}'), "
            f"'{AREA_FIRMA_EXTERNA}', {alias}.area)")


# st.fragment permite que un cambio de selectbox re-ejecute sólo ese bloque en
# vez de todo el script. Se degrada a no-op en versiones que no lo tengan.
_fragment = getattr(st, "fragment", None) or getattr(st, "experimental_fragment", None)
if _fragment is None:
    def _fragment(func):
        return func

# ═══════════════════════════════════════════════════════════════════════════════
# QUERIES OPTIMIZADAS - LÓGICA DUAL DE FECHAS
# ═══════════════════════════════════════════════════════════════════════════════

@st.cache_data(ttl=3600, show_spinner=False)
def load_production_metrics(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> dict:
    """
    Carga métricas de PRODUCCIÓN desde arc_editorial_activity.
    
    Definición de "creador":
    - Tiene evento CREATE, O
    - Fue el PRIMERO en hacer SAVE en notas que no tienen CREATE de nadie
    
    Definición de "publicador":
    - Tiene evento FIRST_PUBLISH
    
    Notas "del usuario" = CREATE + FIRST_PUBLISH + PRIMER_SAVE (si no hay CREATE)
    Notas "publicadas" = notas "del usuario" que tienen FIRST_PUBLISH
    """
    _client = cliente_para(_client, modo)
    seccion_clause = f"AND e.segment = '{seccion_filter}'" if seccion_filter else ""
    pais_clause = pais_sql(pais_filter, "e.email_editor")
    join_clause = f"LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(e.email_editor) = LOWER(a.email)" if pais_filter else ""
    
    # Publicadores y notas se filtran por el país del creador de la nota
    cte_creador, join_creador, pais_creador = pais_creador_sql(pais_filter, "e")
    with_creador = f"WITH {cte_creador}" if cte_creador else ""

    # En la vista creadores, el pseudo-autor de Scribnews no es una persona:
    # no suma como creador activo.
    # Las firmas externas tampoco: no son personas de la redacción.
    sin_pseudo = (f"AND NOT STARTS_WITH(e.email_editor, '{SCRIBNEWS_SIN_AUTOR}') "
                  f"AND NOT STARTS_WITH(e.email_editor, '{FIRMA_EXTERNA}')"
                  if modo in VISTAS_POR_AUTOR else "")

    creadores = 0
    publicadores = 0
    notas = 0
    tasks = {}

    if email_filter:
        # Query para contar creadores y publicadores de las notas del usuario
        query_counts = f"""
            WITH notas_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_publish AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            primer_save AS (
                SELECT note_id, email_editor,
                       ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_con_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'
            ),
            notas_primer_save AS (
                SELECT ps.note_id FROM primer_save ps
                WHERE ps.rn = 1 
                  AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id FROM notas_create UNION DISTINCT
                SELECT note_id FROM notas_publish UNION DISTINCT
                SELECT note_id FROM notas_primer_save
            ),
            -- Creadores reales: CREATE si existe, si no PRIMER_SAVE
            creadores_create AS (
                SELECT note_id, email_editor as creador_email FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'
            ),
            primer_save_all AS (
                SELECT note_id, email_editor, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
            ),
            creadores_primer_save AS (
                SELECT ps.note_id, ps.email_editor as creador_email FROM primer_save_all ps
                WHERE ps.rn = 1 AND NOT EXISTS (SELECT 1 FROM creadores_create cc WHERE cc.note_id = ps.note_id)
            ),
            creadores_reales AS (
                SELECT note_id, creador_email FROM creadores_create UNION ALL
                SELECT note_id, creador_email FROM creadores_primer_save
            ),
            -- Publicadores de las notas del usuario
            publicadores_notas AS (
                SELECT DISTINCT e.email_editor
                FROM `{TABLE_EDITORIAL}` e
                WHERE e.action_type = 'FIRST_PUBLISH'
                  AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND e.note_id IN (SELECT note_id FROM todas_notas_usuario)
            ),
            -- Creadores de las notas del usuario
            creadores_notas AS (
                SELECT DISTINCT cr.creador_email
                FROM creadores_reales cr
                WHERE cr.note_id IN (SELECT note_id FROM todas_notas_usuario)
                  {sin_pseudo.replace('e.email_editor', 'cr.creador_email')}
            )
            SELECT 
                (SELECT COUNT(*) FROM creadores_notas) as total_creadores,
                (SELECT COUNT(*) FROM publicadores_notas) as total_publicadores
        """
        
        def fetch_counts():
            try:
                df_counts = _client.query(query_counts).to_dataframe()
                if not df_counts.empty:
                    return (int(df_counts.iloc[0]['total_creadores'] or 0),
                            int(df_counts.iloc[0]['total_publicadores'] or 0))
            except:
                pass
            return None

        tasks['counts'] = fetch_counts

        # Query para notas publicadas del usuario
        query_notas = f"""
            WITH notas_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_publish AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            primer_save AS (
                SELECT note_id, email_editor,
                       ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_con_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'
            ),
            notas_primer_save AS (
                SELECT ps.note_id FROM primer_save ps
                WHERE ps.rn = 1 
                  AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id FROM notas_create UNION DISTINCT
                SELECT note_id FROM notas_publish UNION DISTINCT
                SELECT note_id FROM notas_primer_save
            ),
            notas_publicadas AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            )
            SELECT COUNT(DISTINCT t.note_id) as notas_publicadas
            FROM todas_notas_usuario t
            INNER JOIN notas_publicadas p ON t.note_id = p.note_id
            INNER JOIN `{TABLE_EDITORIAL}` e ON t.note_id = e.note_id AND e.action_type = 'FIRST_PUBLISH'
            {f"LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(e.email_editor) = LOWER(a.email)" if pais_filter else ""}
            WHERE 1=1 {seccion_clause} {pais_clause}
        """
    else:
        # Sin filtro de email: contar todos los creadores y publicadores únicos
        # Creador = CREATE o primer SAVE de una nota sin CREATE (ver creaciones_cte)
        query_creadores = f"""
            WITH {creaciones_cte(start_date, end_date)}
            SELECT COUNT(DISTINCT e.email_editor) as creadores_activos
            FROM creaciones e
            {join_clause}
            WHERE e.email_editor IS NOT NULL AND e.email_editor != ''
              {sin_pseudo}
              {seccion_clause} {pais_clause}
        """
        query_publicadores = f"""
            {with_creador}
            SELECT COUNT(DISTINCT e.email_editor) as publicadores_activos
            FROM `{TABLE_EDITORIAL}` e
            {join_creador}
            WHERE e.action_type = 'FIRST_PUBLISH'
              AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
              {seccion_clause} {pais_creador}
        """
        query_notas = f"""
            {with_creador}
            SELECT COUNT(DISTINCT e.note_id) as notas_publicadas
            FROM `{TABLE_EDITORIAL}` e
            {join_creador}
            WHERE e.action_type = 'FIRST_PUBLISH'
              AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
              {seccion_clause} {pais_creador}
        """
        
        def fetch_creadores():
            try:
                df_creadores = _client.query(query_creadores).to_dataframe()
                if not df_creadores.empty:
                    return int(df_creadores.iloc[0]['creadores_activos'] or 0)
            except Exception as e:
                st.error(f"Error cargando creadores activos: {e}")
            return 0

        def fetch_publicadores():
            try:
                df_publicadores = _client.query(query_publicadores).to_dataframe()
                if not df_publicadores.empty:
                    return int(df_publicadores.iloc[0]['publicadores_activos'] or 0)
            except Exception as e:
                st.error(f"Error cargando publicadores activos: {e}")
            return 0

        tasks['creadores'] = fetch_creadores
        tasks['publicadores'] = fetch_publicadores

    def fetch_notas():
        try:
            df_notas = _client.query(query_notas).to_dataframe()
            if not df_notas.empty:
                return int(df_notas.iloc[0]['notas_publicadas'] or 0)
        except Exception as e:
            st.error(f"Error cargando notas publicadas: {e}")
        return 0

    tasks['notas'] = fetch_notas

    # Las queries de este bloque son independientes: se lanzan juntas.
    results = run_parallel(tasks)

    if 'counts' in results and results['counts'] is not None:
        creadores, publicadores = results['counts']
    if 'creadores' in results:
        creadores = results['creadores']
    if 'publicadores' in results:
        publicadores = results['publicadores']
    notas = results['notas']

    return {'creadores_activos': creadores, 'publicadores_activos': publicadores, 'notas_publicadas': notas}


@st.cache_data(ttl=3600, show_spinner=False)
def load_traffic_metrics(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> dict:
    """
    Carga métricas de TRÁFICO desde GA4_ARC_author_productivity_daily.
    
    Con filtro de email:
    - Busca notas "del usuario" (CREATE + FIRST_PUBLISH + PRIMER_SAVE sin CREATE)
    - Solo las que están publicadas
    - Calcula tráfico sobre esas notas
    """
    _client = cliente_para(_client, modo)
    TABLE_SILVER = "data-prod-454014.Silver.GA4_productivity_cleaned"
    
    seccion_clause = f"AND g.section = '{seccion_filter}'" if seccion_filter else ""
    pais_clause = pais_sql(pais_filter, "g.creator_email")
    join_clause = f"LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(g.creator_email) = LOWER(a.email)" if pais_filter else ""
    
    result = {
        'visitas_totales': 0, 'pageviews_totales': 0,
        'tiempo_promedio_min': 0, 'scroll_promedio': 0, 'scrolls_totales': 0,
        'usuarios_unicos': 0, 'sesiones_unicas': 0,
        # 'hll' = unicos reales via sketches; 'suma' = metodo historico
        # (suma de unicos por nota-dia, infla ~31%; medido 19/08/2026)
        'metodo_unicos': 'suma'
    }

    if email_filter:
        # Con filtro de email: usar CTEs para identificar notas del usuario
        query = f"""
            WITH notas_create AS (
                SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND story_url IS NOT NULL
            ),
            notas_publish AS (
                SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND story_url IS NOT NULL
            ),
            primer_save AS (
                SELECT note_id, email_editor, story_url,
                       ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND story_url IS NOT NULL
            ),
            notas_con_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'
            ),
            notas_primer_save AS (
                SELECT ps.note_id, ps.story_url FROM primer_save ps
                WHERE ps.rn = 1 
                  AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id, story_url FROM notas_create UNION DISTINCT
                SELECT note_id, story_url FROM notas_publish UNION DISTINCT
                SELECT note_id, story_url FROM notas_primer_save
            ),
            notas_publicadas AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            urls_del_usuario AS (
                SELECT DISTINCT t.story_url
                FROM todas_notas_usuario t
                INNER JOIN notas_publicadas p ON t.note_id = p.note_id
            )
            SELECT
                SUM(g.visits) as visitas_totales,
                SUM(g.pageviews) as pageviews_totales,
                SAFE_DIVIDE(SUM(g.total_time_seconds), SUM(g.visits)) as tiempo_promedio_segundos,
                SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio,
                SUM(g.scrolls) as scrolls_totales
            FROM `{TABLE_PRODUCTIVITY}` g
            {join_clause}
            WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
              AND g.article_url IN (SELECT story_url FROM urls_del_usuario)
              {seccion_clause} {pais_clause}
        """
        
        query_users = f"""
            WITH notas_create AS (
                SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
            ),
            notas_publish AS (
                SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
            ),
            primer_save AS (
                SELECT note_id, email_editor, story_url,
                       ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
            ),
            notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
            notas_primer_save AS (
                SELECT ps.note_id, ps.story_url FROM primer_save ps
                WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id, story_url FROM notas_create UNION DISTINCT
                SELECT note_id, story_url FROM notas_publish UNION DISTINCT
                SELECT note_id, story_url FROM notas_primer_save
            ),
            notas_publicadas AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH' AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            urls_del_usuario AS (
                SELECT DISTINCT t.story_url FROM todas_notas_usuario t
                INNER JOIN notas_publicadas p ON t.note_id = p.note_id
            )
            SELECT SUM(s.daily_users) as usuarios_unicos
            FROM `{TABLE_SILVER}` s
            WHERE s.event_date BETWEEN '{start_date}' AND '{end_date}'
              AND s.article_url IN (SELECT story_url FROM urls_del_usuario)
        """

        # Únicos reales via sketches HLL, mismo alcance que la query de tráfico.
        # Si el rango tiene filas sin sketch (anteriores al backfill) o las
        # columnas todavía no existen, fetch_unicos cae al método histórico.
        query_hll = query.replace(
            """SELECT
                SUM(g.visits) as visitas_totales,
                SUM(g.pageviews) as pageviews_totales,
                SAFE_DIVIDE(SUM(g.total_time_seconds), SUM(g.visits)) as tiempo_promedio_segundos,
                SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio,
                SUM(g.scrolls) as scrolls_totales""",
            """SELECT
                HLL_COUNT.MERGE(g.users_sketch) as usuarios_reales,
                HLL_COUNT.MERGE(g.sessions_sketch) as sesiones_reales,
                COUNTIF(g.users_sketch IS NULL) as filas_sin_sketch""")
    else:
        # Sin filtro de email: query simple
        query = f"""
            SELECT
                SUM(g.visits) as visitas_totales,
                SUM(g.pageviews) as pageviews_totales,
                SAFE_DIVIDE(SUM(g.total_time_seconds), SUM(g.visits)) as tiempo_promedio_segundos,
                SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio,
                SUM(g.scrolls) as scrolls_totales
            FROM `{TABLE_PRODUCTIVITY}` g
            {join_clause}
            WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
              AND DATE(g.publish_date) BETWEEN '{start_date}' AND '{end_date}'
              {seccion_clause} {pais_clause}
        """
        
        query_users = f"""
            SELECT SUM(s.daily_users) as usuarios_unicos
            FROM `{TABLE_SILVER}` s
            INNER JOIN `{TABLE_PRODUCTIVITY}` g ON s.article_url = g.article_url AND s.event_date = g.date
            {join_clause}
            WHERE s.event_date BETWEEN '{start_date}' AND '{end_date}'
              AND DATE(g.publish_date) BETWEEN '{start_date}' AND '{end_date}'
              {seccion_clause} {pais_clause}
        """

        # Únicos reales via sketches HLL, directo sobre Gold (sin el join a la
        # Silver de 18 GB que necesita el método histórico).
        query_hll = f"""
            SELECT
                HLL_COUNT.MERGE(g.users_sketch) as usuarios_reales,
                HLL_COUNT.MERGE(g.sessions_sketch) as sesiones_reales,
                COUNTIF(g.users_sketch IS NULL) as filas_sin_sketch
            FROM `{TABLE_PRODUCTIVITY}` g
            {join_clause}
            WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
              AND DATE(g.publish_date) BETWEEN '{start_date}' AND '{end_date}'
              {seccion_clause} {pais_clause}
        """

    def fetch_trafico():
        parcial = {}
        try:
            df = _client.query(query).to_dataframe()
            if not df.empty:
                row = df.iloc[0]
                parcial['visitas_totales'] = int(row['visitas_totales']) if pd.notna(row['visitas_totales']) else 0
                parcial['pageviews_totales'] = int(row['pageviews_totales']) if pd.notna(row['pageviews_totales']) else 0
                parcial['tiempo_promedio_min'] = (float(row['tiempo_promedio_segundos']) if pd.notna(row['tiempo_promedio_segundos']) else 0) / 60
                parcial['scroll_promedio'] = float(row['scroll_promedio']) if pd.notna(row['scroll_promedio']) else 0
                parcial['scrolls_totales'] = int(row['scrolls_totales']) if pd.notna(row['scrolls_totales']) else 0
        except Exception as e:
            st.error(f"Error cargando métricas de tráfico: {e}")
        return parcial

    def fetch_usuarios():
        try:
            df_users = _client.query(query_users).to_dataframe()
            if not df_users.empty:
                return int(df_users.iloc[0]['usuarios_unicos']) if pd.notna(df_users.iloc[0]['usuarios_unicos']) else 0
        except:
            pass
        return None

    def fetch_unicos_hll():
        """
        Únicos reales via sketches. Devuelve None si no se puede (columnas
        inexistentes, error) o si el rango pisa filas sin sketch — en ambos
        casos se cae al método histórico con etiqueta honesta. El chequeo de
        cobertura es obligatorio: HLL_COUNT.MERGE ignora los NULL en silencio,
        y un rango a medio backfillear daría un número plausible pero
        incompleto.
        """
        try:
            df = _client.query(query_hll).to_dataframe()
            if df.empty:
                return None
            row = df.iloc[0]
            if int(row['filas_sin_sketch'] or 0) > 0:
                return None
            return {
                'usuarios': int(row['usuarios_reales']) if pd.notna(row['usuarios_reales']) else 0,
                'sesiones': int(row['sesiones_reales']) if pd.notna(row['sesiones_reales']) else 0,
            }
        except:
            return None

    # Tráfico y únicos-HLL en paralelo; el método histórico de usuarios solo
    # se ejecuta si el HLL no está disponible para este rango.
    results = run_parallel({'trafico': fetch_trafico, 'unicos': fetch_unicos_hll})

    result.update(results['trafico'])

    if results['unicos'] is not None:
        result['usuarios_unicos'] = results['unicos']['usuarios']
        result['sesiones_unicas'] = results['unicos']['sesiones']
        result['metodo_unicos'] = 'hll'
    else:
        usuarios_suma = fetch_usuarios()
        if usuarios_suma is not None:
            result['usuarios_unicos'] = usuarios_suma
        result['sesiones_unicas'] = result['visitas_totales']
        result['metodo_unicos'] = 'suma'

    return result


@st.cache_data(ttl=3600, show_spinner=False)
def load_kpis(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> dict:
    """
    Combina métricas de producción (arc_editorial_activity) y tráfico (GA4).
    """
    _client = cliente_para(_client, modo)
    # Producción (arc_editorial_activity) y tráfico (GA4) no dependen entre sí:
    # se cargan en paralelo.
    bloques = run_parallel({
        'production': lambda: load_production_metrics(_client, start_date, end_date, email_filter, seccion_filter, pais_filter, modo),
        'traffic': lambda: load_traffic_metrics(_client, start_date, end_date, email_filter, seccion_filter, pais_filter, modo),
    })
    production = bloques['production']
    traffic = bloques['traffic']

    # Calcular productividad
    notas = production['notas_publicadas']
    visitas = traffic['visitas_totales']
    productividad = visitas / max(notas, 1)
    
    return {
        'creadores_activos': production['creadores_activos'],
        'publicadores_activos': production['publicadores_activos'],
        'notas_publicadas': production['notas_publicadas'],
        'visitas_totales': traffic['visitas_totales'],
        'sesiones_unicas': traffic.get('sesiones_unicas', traffic['visitas_totales']),
        'metodo_unicos': traffic.get('metodo_unicos', 'suma'),
        'usuarios_unicos': traffic['usuarios_unicos'],
        'pageviews_totales': traffic['pageviews_totales'],
        'tiempo_promedio_min': traffic['tiempo_promedio_min'],
        'scroll_promedio': traffic['scroll_promedio'],
        'scrolls_totales': traffic['scrolls_totales'],
        'productividad': productividad
    }


@st.cache_data(ttl=3600, show_spinner=False)
def load_previous_kpis(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> dict:
    """Carga KPIs del período anterior para comparación."""
    _client = cliente_para(_client, modo)
    start_dt = datetime.strptime(start_date, '%Y-%m-%d')
    end_dt = datetime.strptime(end_date, '%Y-%m-%d')
    period_days = (end_dt - start_dt).days + 1
    
    prev_end = start_dt - timedelta(days=1)
    prev_start = prev_end - timedelta(days=period_days - 1)
    
    prev_start_str = prev_start.strftime('%Y-%m-%d')
    prev_end_str = prev_end.strftime('%Y-%m-%d')
    
    return load_kpis(_client, prev_start_str, prev_end_str, email_filter, seccion_filter, pais_filter, modo)


@st.cache_data(ttl=3600, show_spinner=False)
def load_top_publishers(_client, start_date: str, end_date: str, limit: int = 10, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> pd.DataFrame:
    """
    Top 10 Publicadores:
    - Con filtro de email: muestra QUIÉN PUBLICÓ las notas del usuario
    - Sin filtro: muestra los publicadores con más FIRST_PUBLISH
    """
    _client = cliente_para(_client, modo)
    seccion_clause = f"AND e.segment = '{seccion_filter}'" if seccion_filter else ""
    pais_clause = pais_sql(pais_filter, "e.email_editor")
    
    if email_filter:
        # Mostrar QUIÉN PUBLICÓ las notas del usuario (no necesariamente el usuario)
        query = f"""
            WITH notas_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_publish AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            primer_save AS (
                SELECT note_id, email_editor,
                       ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_con_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'
            ),
            notas_primer_save AS (
                SELECT ps.note_id FROM primer_save ps
                WHERE ps.rn = 1 
                  AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id FROM notas_create UNION DISTINCT
                SELECT note_id FROM notas_publish UNION DISTINCT
                SELECT note_id FROM notas_primer_save
            )
            -- Buscar QUIÉN hizo FIRST_PUBLISH en las notas del usuario
            SELECT 
                CASE 
                    WHEN LOWER(e.email_editor) = 'infobae' THEN 'Infobae (agencias)'
                    ELSE COALESCE(a.complete_name, e.email_editor) 
                END as Publicador,
                a.country as Pais,
                COUNT(DISTINCT e.note_id) as notas_publicadas
            FROM `{TABLE_EDITORIAL}` e
            LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(e.email_editor) = LOWER(a.email)
            WHERE e.action_type = 'FIRST_PUBLISH'
              AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
              AND e.note_id IN (SELECT note_id FROM todas_notas_usuario)
              AND e.email_editor IS NOT NULL AND e.email_editor != ''
            GROUP BY Publicador, Pais
            ORDER BY notas_publicadas DESC
            LIMIT {limit}
        """
    else:
        # Con país elegido: quiénes publicaron las notas creadas en ese país
        cte_creador, join_creador, pais_clause = pais_creador_sql(pais_filter, "e")
        with_creador = f"WITH {cte_creador}" if cte_creador else ""
        query = f"""
            {with_creador}
            SELECT 
                CASE 
                    WHEN LOWER(e.email_editor) = 'infobae' THEN 'Infobae (agencias)'
                    ELSE COALESCE(a.complete_name, e.email_editor) 
                END as Publicador,
                a.country as Pais,
                -- DISTINCT note_id: hay eventos FIRST_PUBLISH duplicados por nota
                -- (medido: 15.229 eventos vs 14.035 notas en una semana)
                COUNT(DISTINCT e.note_id) as notas_publicadas
            FROM `{TABLE_EDITORIAL}` e
            LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(e.email_editor) = LOWER(a.email)
            {join_creador}
            WHERE e.action_type = 'FIRST_PUBLISH'
              AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
              AND e.email_editor IS NOT NULL AND e.email_editor != ''
              {seccion_clause} {pais_clause}
            GROUP BY Publicador, Pais
            ORDER BY notas_publicadas DESC
        LIMIT {limit}
    """
    try:
        return _client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error cargando top publicadores: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_top_creators(_client, start_date: str, end_date: str, limit: int = 10, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> pd.DataFrame:
    """
    Top 10 Creadores:
    - Con filtro de email: muestra QUIÉN CREÓ las notas del usuario
    - Sin filtro: muestra los creadores con más notas
    """
    _client = cliente_para(_client, modo)

    if modo in VISTAS_POR_AUTOR:
        return _top_creadores_vista_creadores(_client, start_date, end_date, limit, email_filter, seccion_filter, pais_filter)
    seccion_clause = f"AND e.segment = '{seccion_filter}'" if seccion_filter else ""
    pais_clause = pais_sql(pais_filter, "e.email_editor")
    
    if email_filter:
        # Mostrar QUIÉN CREÓ las notas del usuario (CREATE o PRIMER_SAVE sin CREATE)
        query = f"""
            WITH notas_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_publish AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}'
                  AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            primer_save AS (
                SELECT note_id, email_editor,
                       ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_con_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'
            ),
            notas_primer_save AS (
                SELECT ps.note_id FROM primer_save ps
                WHERE ps.rn = 1 
                  AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id FROM notas_create UNION DISTINCT
                SELECT note_id FROM notas_publish UNION DISTINCT
                SELECT note_id FROM notas_primer_save
            ),
            -- Creadores: CREATE si existe, si no PRIMER_SAVE
            creadores_create AS (
                SELECT note_id, email_editor as creador_email
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'CREATE'
            ),
            primer_save_all AS (
                SELECT note_id, email_editor, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
            ),
            creadores_primer_save AS (
                SELECT ps.note_id, ps.email_editor as creador_email
                FROM primer_save_all ps
                WHERE ps.rn = 1 AND NOT EXISTS (SELECT 1 FROM creadores_create cc WHERE cc.note_id = ps.note_id)
            ),
            creadores_reales AS (
                SELECT note_id, creador_email FROM creadores_create
                UNION ALL
                SELECT note_id, creador_email FROM creadores_primer_save
            )
            -- Buscar QUIÉN CREÓ las notas del usuario
            SELECT 
                CASE 
                    WHEN LOWER(cr.creador_email) = 'infobae' THEN 'Infobae (agencias)'
                    ELSE COALESCE(a.complete_name, cr.creador_email) 
                END as Creador,
                a.country as Pais,
                COUNT(DISTINCT cr.note_id) as notas_creadas
            FROM creadores_reales cr
            LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(cr.creador_email) = LOWER(a.email)
            WHERE cr.note_id IN (SELECT note_id FROM todas_notas_usuario)
              AND cr.creador_email IS NOT NULL AND cr.creador_email != ''
            GROUP BY Creador, Pais
            ORDER BY notas_creadas DESC
            LIMIT {limit}
        """
    else:
        # Sin filtro: todos los creadores (CREATE o primer SAVE de una nota sin CREATE)
        query = f"""
            WITH {creaciones_cte(start_date, end_date)}
            SELECT 
                CASE 
                    WHEN LOWER(e.email_editor) = 'infobae' THEN 'Infobae (agencias)'
                    ELSE COALESCE(a.complete_name, e.email_editor) 
                END as Creador,
                a.country as Pais,
                -- DISTINCT note_id: puede haber eventos CREATE duplicados por nota
                COUNT(DISTINCT e.note_id) as notas_creadas
            FROM creaciones e
            LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(e.email_editor) = LOWER(a.email)
            WHERE e.email_editor IS NOT NULL AND e.email_editor != ''
              {seccion_clause} {pais_clause}
            GROUP BY Creador, Pais
            ORDER BY notas_creadas DESC
            LIMIT {limit}
        """
    
    try:
        return _client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error cargando top creadores: {e}")
        return pd.DataFrame()

def creador_nota_cte() -> str:
    """
    CTE `creador_nota` (note_id, creador_email) de la vista creadores: el
    CREATE de la nota (en Scribnews, el pseudo-autor) o, si no tiene, el
    primer guardado. Lo usan el ranking, el desplegable y el detalle de notas
    para que los tres cuenten igual.
    """
    return f"""
        creador_nota AS (
            SELECT note_id,
                   ARRAY_AGG(email_editor IGNORE NULLS
                             ORDER BY IF(action_type = 'CREATE', 0, 1), event_timestamp
                             LIMIT 1)[SAFE_OFFSET(0)] as creador_email
            FROM `{TABLE_EDITORIAL}`
            WHERE action_type IN ('CREATE', 'SAVE')
            GROUP BY note_id
        )
    """


def _top_creadores_vista_creadores(_client, start_date, end_date, limit, email_filter, seccion_filter, pais_filter) -> pd.DataFrame:
    """
    Ranking de la vista creadores: notas PUBLICADAS en el período, cada una
    contada una sola vez y a nombre de su creador (CREATE, o el pseudo-autor
    de Scribnews). La suma de la tabla da el indicador "Notas Publicadas".
    `_client` ya viene adaptado a la vista creadores.
    """
    seccion_clause = f"AND e.segment = '{seccion_filter}'" if seccion_filter else ""
    pais_clause = pais_sql(pais_filter, "cn.creador_email", alias="a")
    email_clause = f"AND cn.creador_email = '{email_filter}'" if email_filter else ""
    limit_clause = f"LIMIT {int(limit)}" if limit else ""
    query = f"""
        WITH {creador_nota_cte()}
        SELECT
            CASE
                WHEN LOWER(cn.creador_email) = 'infobae' THEN 'Infobae (agencias)'
                ELSE COALESCE(a.complete_name, cn.creador_email, 'Sin creador registrado')
            END as Creador,
            a.country as Pais,
            {area_sql('cn.creador_email')} as Area,
            COUNT(DISTINCT e.note_id) as notas_publicadas
        FROM `{TABLE_EDITORIAL}` e
        LEFT JOIN creador_nota cn ON e.note_id = cn.note_id
        LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(cn.creador_email) = LOWER(a.email)
        LEFT JOIN `{TABLE_AREAS}` ar ON LOWER(TRIM(cn.creador_email)) = ar.email
        WHERE e.action_type = 'FIRST_PUBLISH'
          AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
          {seccion_clause} {pais_clause} {email_clause}
        GROUP BY Creador, Pais, Area
        ORDER BY notas_publicadas DESC
        {limit_clause}
    """
    try:
        return _client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error cargando creadores: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_daily_evolution(_client, start_date: str, end_date: str, metric: str = 'visits', email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> pd.DataFrame:
    """Carga evolución diaria agregada en BigQuery. Usa lógica de PRIMER_SAVE como creador."""
    _client = cliente_para(_client, modo)
    TABLE_SILVER = "data-prod-454014.Silver.GA4_productivity_cleaned"
    seccion_clause = f"AND e.segment = '{seccion_filter}'" if seccion_filter else ""
    seccion_clause_gold = f"AND g.section = '{seccion_filter}'" if seccion_filter else ""
    # Tráfico: país del creador según la tabla de tráfico. Notas: país del
    # creador según la actividad editorial (misma definición).
    pais_clause = pais_sql(pais_filter, "g.creator_email")
    cte_creador, join_creador, pais_creador = pais_creador_sql(pais_filter, "e")
    with_creador = f"WITH {cte_creador}" if cte_creador else ""
    
    if metric == 'notas':
        if email_filter:
            # Usar CTEs con PRIMER_SAVE
            query = f"""
                WITH notas_create AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                notas_publish AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                primer_save AS (
                    SELECT note_id, email_editor, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                    FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
                notas_primer_save AS (
                    SELECT ps.note_id FROM primer_save ps
                    WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                      AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
                ),
                todas_notas_usuario AS (
                    SELECT note_id FROM notas_create UNION DISTINCT
                    SELECT note_id FROM notas_publish UNION DISTINCT
                    SELECT note_id FROM notas_primer_save
                )
                SELECT DATE(e.event_timestamp) as fecha, COUNT(DISTINCT e.note_id) as valor
                FROM `{TABLE_EDITORIAL}` e
                WHERE e.action_type = 'FIRST_PUBLISH'
                  AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND e.note_id IN (SELECT note_id FROM todas_notas_usuario)
                  {seccion_clause}
                GROUP BY fecha ORDER BY fecha
            """
        else:
            query = f"""
                {with_creador}
                SELECT DATE(e.event_timestamp) as fecha, COUNT(DISTINCT e.note_id) as valor
                FROM `{TABLE_EDITORIAL}` e {join_creador}
                WHERE e.action_type = 'FIRST_PUBLISH'
                  AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  {seccion_clause} {pais_creador}
                GROUP BY fecha ORDER BY fecha
            """
    elif metric == 'users':
        if email_filter:
            query = f"""
                WITH notas_create AS (
                    SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
                ),
                notas_publish AS (
                    SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
                ),
                primer_save AS (
                    SELECT note_id, email_editor, story_url, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                    FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
                ),
                notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
                notas_primer_save AS (
                    SELECT ps.note_id, ps.story_url FROM primer_save ps
                    WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                      AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
                ),
                todas_notas_usuario AS (
                    SELECT note_id, story_url FROM notas_create UNION DISTINCT
                    SELECT note_id, story_url FROM notas_publish UNION DISTINCT
                    SELECT note_id, story_url FROM notas_primer_save
                ),
                notas_publicadas AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE action_type = 'FIRST_PUBLISH' AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                urls_usuario AS (
                    SELECT DISTINCT t.story_url FROM todas_notas_usuario t
                    INNER JOIN notas_publicadas p ON t.note_id = p.note_id
                )
                SELECT s.event_date as fecha, SUM(s.daily_users) as valor
                FROM `{TABLE_SILVER}` s
                WHERE s.event_date BETWEEN '{start_date}' AND '{end_date}'
                  AND s.article_url IN (SELECT story_url FROM urls_usuario)
                GROUP BY s.event_date ORDER BY s.event_date
            """
        else:
            join_gold = f"LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(g.creator_email) = LOWER(a.email)" if pais_filter else ""
            query = f"""
                SELECT s.event_date as fecha, SUM(s.daily_users) as valor
                FROM `{TABLE_SILVER}` s
                INNER JOIN `{TABLE_PRODUCTIVITY}` g ON s.article_url = g.article_url AND s.event_date = g.date
                {join_gold}
                WHERE s.event_date BETWEEN '{start_date}' AND '{end_date}'
                  AND DATE(g.publish_date) BETWEEN '{start_date}' AND '{end_date}'
                  {seccion_clause_gold} {pais_clause}
                GROUP BY s.event_date ORDER BY s.event_date
            """
    else:
        if email_filter:
            query = f"""
                WITH notas_create AS (
                    SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
                ),
                notas_publish AS (
                    SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
                ),
                primer_save AS (
                    SELECT note_id, email_editor, story_url, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                    FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
                ),
                notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
                notas_primer_save AS (
                    SELECT ps.note_id, ps.story_url FROM primer_save ps
                    WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                      AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
                ),
                todas_notas_usuario AS (
                    SELECT note_id, story_url FROM notas_create UNION DISTINCT
                    SELECT note_id, story_url FROM notas_publish UNION DISTINCT
                    SELECT note_id, story_url FROM notas_primer_save
                ),
                notas_publicadas AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE action_type = 'FIRST_PUBLISH' AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                urls_usuario AS (
                    SELECT DISTINCT t.story_url FROM todas_notas_usuario t
                    INNER JOIN notas_publicadas p ON t.note_id = p.note_id
                )
                SELECT g.date as fecha, SUM(g.{metric}) as valor
                FROM `{TABLE_PRODUCTIVITY}` g
                WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
                  AND g.article_url IN (SELECT story_url FROM urls_usuario)
                  {seccion_clause_gold}
                GROUP BY g.date ORDER BY g.date
            """
        else:
            join_gold = f"LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(g.creator_email) = LOWER(a.email)" if pais_filter else ""
            query = f"""
                SELECT g.date as fecha, SUM(g.{metric}) as valor
                FROM `{TABLE_PRODUCTIVITY}` g {join_gold}
                WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
                  AND DATE(g.publish_date) BETWEEN '{start_date}' AND '{end_date}'
                  {seccion_clause_gold} {pais_clause}
                GROUP BY g.date ORDER BY g.date
            """
    
    try:
        df = _client.query(query).to_dataframe()
        df['fecha'] = pd.to_datetime(df['fecha'])
        return df
    except:
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_section_stats(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> pd.DataFrame:
    """
    Carga estadísticas completas por sección.
    Usa lógica de PRIMER_SAVE como creador cuando hay filtro de email.
    """
    _client = cliente_para(_client, modo)
    seccion_clause_editorial = f"AND ed.segment = '{seccion_filter}'" if seccion_filter else ""
    seccion_clause_gold = f"AND g.section = '{seccion_filter}'" if seccion_filter else ""
    # pais_sql resuelve también la opción "Sin asignar" (autores que no están
    # en la tabla de autores); armando la cláusula a mano la tabla quedaba vacía.
    # Notas y tráfico por el país del CREADOR de la nota.
    cte_creador, join_editorial, pais_clause_editorial = pais_creador_sql(pais_filter, "ed", alias="a1")
    cte_creador = f"{cte_creador}," if cte_creador else ""
    pais_clause_gold = pais_sql(pais_filter, "g.creator_email", alias="a2")
    join_gold = f"LEFT JOIN `{TABLE_AUTHORS}` a2 ON LOWER(g.creator_email) = LOWER(a2.email)" if pais_filter else ""
    
    if email_filter:
        # CTEs con PRIMER_SAVE
        notas_usuario_cte = f"""
            notas_create AS (
                SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_publish AS (
                SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            primer_save AS (
                SELECT note_id, email_editor, story_url, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
            notas_primer_save AS (
                SELECT ps.note_id, ps.story_url FROM primer_save ps
                WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id, story_url FROM notas_create UNION DISTINCT
                SELECT note_id, story_url FROM notas_publish UNION DISTINCT
                SELECT note_id, story_url FROM notas_primer_save
            ),
            notas_publicadas AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH' AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_usuario_publicadas AS (
                SELECT t.note_id, t.story_url FROM todas_notas_usuario t
                INNER JOIN notas_publicadas p ON t.note_id = p.note_id
            ),
        """
        note_filter_editorial = "AND ed.note_id IN (SELECT note_id FROM notas_usuario_publicadas)"
        note_filter_gold = "AND g.article_url IN (SELECT story_url FROM notas_usuario_publicadas WHERE story_url IS NOT NULL)"
        pais_clause_editorial = ""
        pais_clause_gold = ""
    else:
        notas_usuario_cte = ""
        note_filter_editorial = ""
        note_filter_gold = ""
    
    # Cuando hay email_filter, usar Silver (GA4_productivity_cleaned) directamente para el tráfico
    if email_filter:
        query = f"""
            WITH {notas_usuario_cte}
            editorial_stats AS (
                SELECT 
                    ed.segment as seccion,
                    COUNT(DISTINCT ed.note_id) as notas,
                    COUNT(DISTINCT CASE WHEN LOWER(ed.source) LIKE '%composer%' THEN ed.note_id END) as composer,
                    COUNT(DISTINCT CASE WHEN LOWER(ed.source) LIKE '%scribnews%' THEN ed.note_id END) as scribnews
                FROM `{TABLE_EDITORIAL}` ed
                WHERE ed.action_type = 'FIRST_PUBLISH'
                  AND DATE(ed.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND ed.segment IS NOT NULL AND ed.segment != ''
                  {note_filter_editorial} {seccion_clause_editorial}
                GROUP BY ed.segment
            ),
            urls_por_seccion AS (
                SELECT DISTINCT ed.segment as seccion, ed.story_url
                FROM `{TABLE_EDITORIAL}` ed
                WHERE ed.action_type = 'FIRST_PUBLISH'
                  AND DATE(ed.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND ed.segment IS NOT NULL AND ed.segment != ''
                  AND ed.story_url IS NOT NULL
                  {note_filter_editorial} {seccion_clause_editorial}
            ),
            traffic_stats AS (
                SELECT 
                    u.seccion,
                    SUM(g.daily_sessions) as sesiones,
                    SUM(g.daily_pageviews) as pageviews,
                    SAFE_DIVIDE(SUM(g.sessions_with_scroll), SUM(g.daily_sessions)) as scroll_promedio
                FROM urls_por_seccion u
                INNER JOIN `{TABLE_PRODUCTIVITY_SILVER}` g ON u.story_url = g.article_url
                WHERE g.event_date BETWEEN '{start_date}' AND '{end_date}'
                GROUP BY u.seccion
            )
            SELECT 
                e.seccion,
                e.notas,
                e.composer,
                e.scribnews,
                COALESCE(t.sesiones, 0) as sesiones,
                COALESCE(t.pageviews, 0) as pageviews,
                COALESCE(t.scroll_promedio, 0) as scroll_promedio,
                SAFE_DIVIDE(COALESCE(t.sesiones, 0), e.notas) as productividad
            FROM editorial_stats e
            LEFT JOIN traffic_stats t ON e.seccion = t.seccion
            ORDER BY e.notas DESC
        """
    else:
        query = f"""
            WITH {cte_creador}
            editorial_stats AS (
                SELECT 
                    ed.segment as seccion,
                    COUNT(DISTINCT ed.note_id) as notas,
                    COUNT(DISTINCT CASE WHEN LOWER(ed.source) LIKE '%composer%' THEN ed.note_id END) as composer,
                    COUNT(DISTINCT CASE WHEN LOWER(ed.source) LIKE '%scribnews%' THEN ed.note_id END) as scribnews
                FROM `{TABLE_EDITORIAL}` ed
                {join_editorial}
                WHERE ed.action_type = 'FIRST_PUBLISH'
                  AND DATE(ed.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND ed.segment IS NOT NULL AND ed.segment != ''
                  {seccion_clause_editorial} {pais_clause_editorial}
                GROUP BY ed.segment
            ),
            traffic_stats AS (
                SELECT 
                    g.section as seccion,
                    SUM(g.visits) as sesiones,
                    SUM(g.pageviews) as pageviews,
                    SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio
                FROM `{TABLE_PRODUCTIVITY}` g
                {join_gold}
                WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
                  AND DATE(g.publish_date) BETWEEN '{start_date}' AND '{end_date}'
                  AND g.section IS NOT NULL AND g.section != ''
                  {seccion_clause_gold} {pais_clause_gold}
                GROUP BY g.section
            )
            SELECT 
                e.seccion,
                e.notas,
                e.composer,
                e.scribnews,
                COALESCE(t.sesiones, 0) as sesiones,
                COALESCE(t.pageviews, 0) as pageviews,
                COALESCE(t.scroll_promedio, 0) as scroll_promedio,
                SAFE_DIVIDE(COALESCE(t.sesiones, 0), e.notas) as productividad
            FROM editorial_stats e
            LEFT JOIN traffic_stats t ON e.seccion = t.seccion
            ORDER BY e.notas DESC
        """
    try:
        return _client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error cargando secciones: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_geo_data(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> pd.DataFrame:
    """
    Carga datos geográficos. Usa lógica de PRIMER_SAVE como creador.

    Siempre restringe a las notas publicadas dentro del período (mismo alcance
    que los KPIs). Antes, la vista sin filtros mostraba el tráfico de TODO el
    sitio -- portadas y notas viejas incluidas -- y convivía en pantalla con
    KPIs 30 veces más chicos.
    """
    _client = cliente_para(_client, modo)
    seccion_clause = f"AND e.segment = '{seccion_filter}'" if seccion_filter else ""
    # País del CREADOR de la nota (con filtro de autor el país no aplica)
    cte_creador, join_authors, pais_clause = pais_creador_sql(None if email_filter else pais_filter, "e")
    cte_creador = f"{cte_creador}," if cte_creador else ""

    if email_filter:
        notas_usuario_cte = f"""
            notas_create AS (
                SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
            ),
            notas_publish AS (
                SELECT DISTINCT note_id, story_url FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
            ),
            primer_save AS (
                SELECT note_id, email_editor, story_url, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}' AND story_url IS NOT NULL
            ),
            notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
            notas_primer_save AS (
                SELECT ps.note_id, ps.story_url FROM primer_save ps
                WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id, story_url FROM notas_create UNION DISTINCT
                SELECT note_id, story_url FROM notas_publish UNION DISTINCT
                SELECT note_id, story_url FROM notas_primer_save
            ),
            notas_publicadas AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH' AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            urls_usuario AS (
                SELECT DISTINCT t.story_url FROM todas_notas_usuario t
                INNER JOIN notas_publicadas p ON t.note_id = p.note_id
                WHERE t.story_url IS NOT NULL
            ),
        """
        note_filter = "AND e.story_url IN (SELECT story_url FROM urls_usuario)"
        pais_clause = ""
    else:
        notas_usuario_cte = ""
        note_filter = ""
    
    query = f"""
        WITH {notas_usuario_cte} {cte_creador}
        urls_filtradas AS (
            SELECT DISTINCT e.story_url
            FROM `{TABLE_EDITORIAL}` e
            {join_authors}
            WHERE e.action_type = 'FIRST_PUBLISH'
              AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
              AND e.story_url IS NOT NULL AND e.story_url != ''
              {note_filter} {seccion_clause} {pais_clause}
        )
        SELECT
            g.dimension_type,
            g.dimension_value,
            SUM(g.visits) as total_visits
        FROM `{TABLE_GEO_SOURCES}` g
        INNER JOIN urls_filtradas u ON g.article_url = u.story_url
        WHERE g.event_date BETWEEN '{start_date}' AND '{end_date}'
        GROUP BY g.dimension_type, g.dimension_value
        HAVING total_visits > 0
        ORDER BY total_visits DESC
        LIMIT 100
    """
    
    try:
        return _client.query(query).to_dataframe()
    except:
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_top_articles(_client, start_date: str, end_date: str, limit: int = 100, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> pd.DataFrame:
    """
    Carga top artículos. Usa lógica de PRIMER_SAVE como creador.
    """
    _client = cliente_para(_client, modo)
    if modo in VISTAS_POR_AUTOR:
        return _detalle_notas_vista_creadores(_client, start_date, end_date, email_filter, seccion_filter, pais_filter)
    seccion_clause = f"AND g.section = '{seccion_filter}'" if seccion_filter else ""
    pais_clause = pais_sql(pais_filter, "g.creator_email")
    join_authors = f"LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(g.creator_email) = LOWER(a.email)" if pais_filter else ""
    
    if email_filter:
        # Query especial para email_filter: muestra TODAS las notas del usuario (incluso sin tráfico)
        query = f"""
            WITH notas_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_publish AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            primer_save AS (
                SELECT note_id, email_editor, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
            notas_primer_save AS (
                SELECT ps.note_id FROM primer_save ps
                WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id FROM notas_create UNION DISTINCT
                SELECT note_id FROM notas_publish UNION DISTINCT
                SELECT note_id FROM notas_primer_save
            ),
            notas_publicadas AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH' AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_usuario_pub AS (
                SELECT DISTINCT t.note_id FROM todas_notas_usuario t
                INNER JOIN notas_publicadas p ON t.note_id = p.note_id
            ),
            urls_notas AS (
                SELECT DISTINCT e.note_id, e.story_url FROM `{TABLE_EDITORIAL}` e
                WHERE e.note_id IN (SELECT note_id FROM notas_usuario_pub)
                  AND e.story_url IS NOT NULL
            ),
            -- Calcular el creador real: CREATE si existe, si no PRIMER_SAVE
            creadores_create AS (
                SELECT note_id, email_editor as creador_email
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'CREATE'
            ),
            primer_save_all AS (
                SELECT note_id, email_editor, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
            ),
            creadores_primer_save AS (
                SELECT ps.note_id, ps.email_editor as creador_email
                FROM primer_save_all ps
                WHERE ps.rn = 1 AND NOT EXISTS (SELECT 1 FROM creadores_create cc WHERE cc.note_id = ps.note_id)
            ),
            creadores_reales AS (
                SELECT note_id, creador_email FROM creadores_create
                UNION ALL
                SELECT note_id, creador_email FROM creadores_primer_save
            ),
            metadata_notas AS (
                SELECT 
                    u.note_id,
                    u.story_url as url,
                    ANY_VALUE(e.title) as titulo,
                    ANY_VALUE(e.segment) as seccion,
                    ANY_VALUE(cr.creador_email) as creador,
                    ANY_VALUE(CASE WHEN e.action_type = 'FIRST_PUBLISH' THEN e.email_editor END) as publicador,
                    ANY_VALUE(e.source) as fuente_produccion,
                    ANY_VALUE(e.title_word_count) as palabras_titulo,
                    ANY_VALUE(e.body_word_count) as palabras_body
                FROM urls_notas u
                LEFT JOIN `{TABLE_EDITORIAL}` e ON u.note_id = e.note_id
                LEFT JOIN creadores_reales cr ON u.note_id = cr.note_id
                GROUP BY u.note_id, u.story_url
            ),
            trafico AS (
                SELECT
                    g.article_url as url,
                    SUM(g.visits) as visitas,
                    SUM(g.pageviews) as pageviews,
                    SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio
                FROM `{TABLE_PRODUCTIVITY}` g
                WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
                  AND g.article_url IN (SELECT story_url FROM urls_notas)
                GROUP BY g.article_url
            )
            SELECT
                m.url,
                m.titulo,
                m.seccion,
                COALESCE(m.creador, '-') as creador,
                COALESCE(m.publicador, '-') as publicador,
                CASE 
                    WHEN LOWER(COALESCE(m.fuente_produccion, '')) LIKE '%scribnews%' THEN 'Scribnews'
                    WHEN LOWER(COALESCE(m.fuente_produccion, '')) LIKE '%composer%' THEN 'Composer'
                    ELSE COALESCE(m.fuente_produccion, '-')
                END as fuente,
                COALESCE(t.visitas, 0) as visitas,
                COALESCE(t.pageviews, 0) as pageviews,
                ROUND(COALESCE(t.scroll_promedio, 0), 2) as scroll_promedio,
                COALESCE(m.palabras_titulo, 0) as palabras_titulo,
                COALESCE(m.palabras_body, 0) as palabras_body
            FROM metadata_notas m
            LEFT JOIN trafico t ON m.url = t.url
            WHERE m.titulo IS NOT NULL AND m.titulo != ''
            ORDER BY COALESCE(t.visitas, 0) DESC
            LIMIT {limit}
        """
    else:
        query = f"""
            WITH trafico AS (
                SELECT
                    g.article_url as url,
                    MAX(g.article_title) as titulo,
                    MAX(g.section) as seccion,
                    MAX(g.creator_email) as creador,
                    MAX(g.production_source) as fuente_produccion,
                    SUM(g.visits) as visitas,
                    SUM(g.pageviews) as pageviews,
                    SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio
                FROM `{TABLE_PRODUCTIVITY}` g
                {join_authors}
                WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
                  AND DATE(g.publish_date) BETWEEN '{start_date}' AND '{end_date}'
                  {seccion_clause} {pais_clause}
                GROUP BY g.article_url
            ),
            publicadores AS (
                SELECT 
                    story_url as url,
                    ANY_VALUE(email_editor) as publicador,
                    ANY_VALUE(title_word_count) as palabras_titulo,
                    ANY_VALUE(body_word_count) as palabras_body
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                GROUP BY story_url
            )
            SELECT
                t.url,
                t.titulo,
                t.seccion,
                COALESCE(t.creador, '-') as creador,
                COALESCE(p.publicador, '-') as publicador,
                CASE 
                    WHEN LOWER(t.fuente_produccion) LIKE '%scribnews%' THEN 'Scribnews'
                    WHEN LOWER(t.fuente_produccion) LIKE '%composer%' THEN 'Composer'
                    ELSE COALESCE(t.fuente_produccion, '-')
                END as fuente,
                t.visitas,
                t.pageviews,
                ROUND(COALESCE(t.scroll_promedio, 0), 2) as scroll_promedio,
                COALESCE(p.palabras_titulo, 0) as palabras_titulo,
                COALESCE(p.palabras_body, 0) as palabras_body
            FROM trafico t
            LEFT JOIN publicadores p ON t.url = p.url
            WHERE t.titulo IS NOT NULL 
              AND t.titulo != ''
              AND LOWER(t.titulo) NOT LIKE '%hacemos periodismo%'
              AND LOWER(t.titulo) NOT LIKE '%infobae américa - infobae%'
              AND LOWER(t.titulo) NOT LIKE '%infobae america - infobae%'
              AND LOWER(t.url) NOT LIKE '%/homepage%'
              AND t.seccion IS NOT NULL
            ORDER BY t.visitas DESC
            LIMIT {limit}
        """
    try:
        return _client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error cargando artículos: {e}")
        return pd.DataFrame()


def _detalle_notas_vista_creadores(_client, start_date, end_date, email_filter, seccion_filter, pais_filter) -> pd.DataFrame:
    """
    Detalle de la vista creadores: TODAS las notas publicadas en el período
    (no solo las 100 con más tráfico), con su creador y el tráfico del
    período. Son las mismas notas que cuenta la tabla de creadores, también
    las que no tuvieron tráfico. `_client` ya viene adaptado.
    """
    seccion_clause = f"AND segment = '{seccion_filter}'" if seccion_filter else ""
    pais_clause = pais_sql(pais_filter, "cn.creador_email", alias="a")
    email_clause = f"AND cn.creador_email = '{email_filter}'" if email_filter else ""
    query = f"""
        WITH {creador_nota_cte()},
        publicadas AS (
            SELECT note_id,
                   ANY_VALUE(story_url) as url,
                   ANY_VALUE(title) as titulo,
                   ANY_VALUE(segment) as seccion,
                   ANY_VALUE(source) as fuente_produccion,
                   ANY_VALUE(title_word_count) as palabras_titulo,
                   ANY_VALUE(body_word_count) as palabras_body
            FROM `{TABLE_EDITORIAL}`
            WHERE action_type = 'FIRST_PUBLISH'
              AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
              {seccion_clause}
            GROUP BY note_id
        ),
        trafico AS (
            SELECT g.id_unico_arc as note_id,
                   SUM(g.visits) as visitas,
                   SUM(g.pageviews) as pageviews,
                   SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio
            FROM `{TABLE_PRODUCTIVITY}` g
            WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
              AND g.id_unico_arc IN (SELECT note_id FROM publicadas)
            GROUP BY g.id_unico_arc
        )
        SELECT
            p.url,
            COALESCE(NULLIF(p.titulo, ''), '-') as titulo,
            p.seccion,
            -- Firmas externas: el nombre de la firma (no tienen email)
            COALESCE(IF(STARTS_WITH(cn.creador_email, '{FIRMA_EXTERNA}'), a.complete_name,
                        cn.creador_email), '-') as creador,
            {area_sql('cn.creador_email')} as area,
            CASE
                WHEN LOWER(COALESCE(p.fuente_produccion, '')) LIKE '%scribnews%' THEN 'Scribnews'
                WHEN LOWER(COALESCE(p.fuente_produccion, '')) LIKE '%composer%' THEN 'Composer'
                ELSE COALESCE(p.fuente_produccion, '-')
            END as fuente,
            COALESCE(t.visitas, 0) as visitas,
            COALESCE(t.pageviews, 0) as pageviews,
            ROUND(COALESCE(t.scroll_promedio, 0), 2) as scroll_promedio,
            COALESCE(p.palabras_titulo, 0) as palabras_titulo,
            COALESCE(p.palabras_body, 0) as palabras_body
        FROM publicadas p
        LEFT JOIN creador_nota cn ON p.note_id = cn.note_id
        LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(cn.creador_email) = LOWER(a.email)
        LEFT JOIN `{TABLE_AREAS}` ar ON LOWER(TRIM(cn.creador_email)) = ar.email
        LEFT JOIN trafico t ON p.note_id = t.note_id
        WHERE TRUE {pais_clause} {email_clause}
        ORDER BY visitas DESC
    """
    try:
        return _client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error cargando artículos: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def get_last_data_date(_client) -> tuple:
    """
    Obtiene la última fecha con datos disponibles en la tabla Gold.
    Retorna (fecha_formateada, objeto_date) o (None, None) si no hay datos.

    Primero pregunta al catálogo de particiones (metadata: no escanea la tabla).
    Si la service account no tiene permiso sobre INFORMATION_SCHEMA, cae al
    MAX(date) de siempre, que da el mismo resultado escaneando la columna entera.
    """
    proyecto, dataset, tabla = TABLE_PRODUCTIVITY.split('.')

    query_particiones = f"""
        SELECT MAX(PARSE_DATE('%Y%m%d', partition_id)) as ultima_fecha
        FROM `{proyecto}.{dataset}.INFORMATION_SCHEMA.PARTITIONS`
        WHERE table_name = '{tabla}'
          AND partition_id != '__NULL__'
          AND total_rows > 0
    """
    query_fallback = f"""
        SELECT MAX(date) as ultima_fecha
        FROM `{TABLE_PRODUCTIVITY}`
    """

    for query in (query_particiones, query_fallback):
        try:
            df = _client.query(query).to_dataframe()
            if not df.empty and df.iloc[0]['ultima_fecha'] is not None:
                fecha = df.iloc[0]['ultima_fecha']
                # Convertir a date si es datetime
                if hasattr(fecha, 'date'):
                    fecha_date = fecha.date()
                else:
                    fecha_date = fecha
                return (fecha_date.strftime('%d/%m/%Y'), fecha_date)
        except:
            continue
    return (None, None)


@st.cache_data(ttl=3600, show_spinner=False)
def load_filter_options(_client, start_date: str, end_date: str, modo: str = VISTA_COMPLETA) -> dict:
    """Carga opciones para filtros (emails de creadores/publicadores y secciones)."""
    _client = cliente_para(_client, modo)
    # Autores activos del período: quien creó (CREATE), quien publicó
    # (FIRST_PUBLISH) y quien hizo el PRIMER SAVE de una nota sin CREATE.
    # Las notas de scribnews no generan evento CREATE, así que sin esta última
    # pata un autor que solo escribe en scribnews y no publica no aparecía en
    # el desplegable (nov-2026: 24 autores, 1.056 notas). Es la misma regla de
    # "creador" que usan las queries con filtro de autor.
    autores_activos_cte = f"""
        primer_save AS (
            SELECT note_id, email_editor,
                   ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
            FROM `{TABLE_EDITORIAL}`
            WHERE action_type = 'SAVE'
              AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
        ),
        notas_con_create AS (
            SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'
        ),
        autores_activos AS (
            SELECT DISTINCT email_editor
            FROM `{TABLE_EDITORIAL}`
            WHERE action_type IN ('CREATE', 'FIRST_PUBLISH')
              AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
              AND email_editor IS NOT NULL AND email_editor != ''
            UNION DISTINCT
            SELECT DISTINCT ps.email_editor
            FROM primer_save ps
            WHERE ps.rn = 1
              AND ps.email_editor IS NOT NULL AND ps.email_editor != ''
              AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
        )
    """

    if modo in VISTAS_POR_AUTOR:
        # Solo creadores de notas publicadas en el período, con la misma regla
        # que la tabla de creadores: quien solo publica no aparece.
        autores_activos_cte = f"""
            {creador_nota_cte()},
            autores_activos AS (
                SELECT DISTINCT cn.creador_email as email_editor
                FROM `{TABLE_EDITORIAL}` e
                JOIN creador_nota cn ON e.note_id = cn.note_id
                WHERE e.action_type = 'FIRST_PUBLISH'
                  AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  AND cn.creador_email IS NOT NULL AND cn.creador_email != ''
            )
        """

    # Emails de creadores y publicadores con nombres (LEFT JOIN con autores)
    query_emails = f"""
        WITH {autores_activos_cte}
        SELECT DISTINCT
            e.email_editor,
            COALESCE(a.complete_name, e.email_editor) as display_name,
            a.country
        FROM autores_activos e
        LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(e.email_editor) = LOWER(a.email)
        ORDER BY display_name
    """
    
    # Secciones desde arc_editorial_activity
    query_secciones = f"""
        SELECT DISTINCT segment
        FROM `{TABLE_EDITORIAL}`
        WHERE action_type = 'FIRST_PUBLISH'
          AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
          AND segment IS NOT NULL AND segment != ''
        ORDER BY segment
    """
    
    # Países únicos desde la tabla de autores
    query_paises = f"""
        WITH {autores_activos_cte}
        SELECT DISTINCT a.country
        FROM `{TABLE_AUTHORS}` a
        INNER JOIN autores_activos e ON LOWER(a.email) = LOWER(e.email_editor)
        WHERE a.country IS NOT NULL AND a.country != ''
        ORDER BY a.country
    """
    
    def fetch_emails():
        try:
            df_emails = _client.query(query_emails).to_dataframe()
            # Crear diccionario {display_name: email} para el dropdown
            email_options = {}
            for _, row in df_emails.iterrows():
                email = row['email_editor']
                display = row['display_name']
                # El pseudo-autor de Scribnews (vista creadores) no es una
                # persona: se ve en la tabla de creadores, no en el desplegable.
                if email and email.startswith(SCRIBNEWS_SIN_AUTOR):
                    continue
                if email and display:
                    email_options[display] = email
            # Ordenar por nombre
            return dict(sorted(email_options.items()))
        except:
            return {}

    def fetch_secciones():
        try:
            df_secciones = _client.query(query_secciones).to_dataframe()
            return sorted([s for s in df_secciones['segment'].dropna().unique() if s.strip()])
        except:
            return []

    def fetch_paises():
        try:
            df_paises = _client.query(query_paises).to_dataframe()
            return sorted([p for p in df_paises['country'].dropna().unique() if p.strip()])
        except:
            return []

    # Áreas de RRHH de quienes tienen notas en el período (solo vistas por autor)
    query_areas = f"""
        WITH {autores_activos_cte}
        SELECT DISTINCT ar.area
        FROM `{TABLE_AREAS}` ar
        INNER JOIN autores_activos e ON ar.email = LOWER(TRIM(e.email_editor))
        WHERE ar.area IS NOT NULL
    """

    def fetch_areas():
        if modo not in VISTAS_POR_AUTOR:
            return []
        try:
            df_areas = _client.query(query_areas).to_dataframe()
            return sorted([a for a in df_areas['area'].dropna().unique() if a.strip()])
        except:
            return []

    # Las queries son independientes: se lanzan juntas.
    results = run_parallel({
        'email_options': fetch_emails,
        'secciones': fetch_secciones,
        'paises': fetch_paises,
        'areas': fetch_areas,
    })

    return {
        'email_options': results['email_options'],
        'secciones': results['secciones'],
        'paises': results['paises'],
        'areas': results['areas'],
    }


@st.cache_data(ttl=3600, show_spinner=False)
def load_source_efficiency(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA) -> pd.DataFrame:
    """
    Carga métricas de eficiencia por fuente de producción.
    Usa lógica de PRIMER_SAVE como creador.
    """
    _client = cliente_para(_client, modo)
    seccion_clause = f"AND e.segment = '{seccion_filter}'" if seccion_filter else ""
    # País del CREADOR de la nota
    cte_creador, join_authors, pais_clause = pais_creador_sql(pais_filter, "e")
    cte_creador = f"{cte_creador}," if cte_creador else ""
    
    if email_filter:
        email_cte = f"""
            notas_create AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_publish AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            primer_save AS (
                SELECT note_id, email_editor, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
            notas_primer_save AS (
                SELECT ps.note_id FROM primer_save ps
                WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                  AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
            ),
            todas_notas_usuario AS (
                SELECT note_id FROM notas_create UNION DISTINCT
                SELECT note_id FROM notas_publish UNION DISTINCT
                SELECT note_id FROM notas_primer_save
            ),
            notas_publicadas AS (
                SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH' AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
            ),
            notas_usuario_publicadas AS (
                SELECT t.note_id FROM todas_notas_usuario t
                INNER JOIN notas_publicadas p ON t.note_id = p.note_id
            ),
        """
        email_filter_clause = "AND e.note_id IN (SELECT note_id FROM notas_usuario_publicadas)"
    else:
        email_cte = ""
        email_filter_clause = ""
    
    # Cuando hay email_filter, usar Silver directamente para mejor coincidencia de URLs
    if email_filter:
        query = f"""
            WITH {email_cte}
            notas_por_fuente AS (
                -- DISTINCT: hay eventos FIRST_PUBLISH repetidos por nota y cada
                -- repeticion sumaba otra vez el trafico de la nota
                SELECT DISTINCT 
                    e.note_id,
                    e.story_url,
                    CASE 
                        WHEN LOWER(e.email_editor) = 'infobae' THEN 'Agencias'
                        WHEN LOWER(COALESCE(e.source, '')) LIKE '%scribnews%' THEN 'Scribnews'
                        WHEN LOWER(COALESCE(e.source, '')) LIKE '%composer%' THEN 'Composer'
                        ELSE 'Otros'
                    END as fuente
                FROM `{TABLE_EDITORIAL}` e
                WHERE e.action_type = 'FIRST_PUBLISH'
                  AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  {email_filter_clause} {seccion_clause}
            ),
            metricas AS (
                SELECT 
                    n.fuente,
                    COUNT(DISTINCT n.note_id) as notas,
                    SUM(g.daily_sessions) as sesiones,
                    SUM(g.daily_pageviews) as pageviews,
                    SAFE_DIVIDE(SUM(g.sessions_with_scroll), SUM(g.daily_sessions)) as scroll_promedio,
                    SAFE_DIVIDE(SUM(g.total_engagement_seconds), SUM(g.daily_sessions)) / 60 as tiempo_promedio_min
                FROM notas_por_fuente n
                LEFT JOIN `{TABLE_PRODUCTIVITY_SILVER}` g ON n.story_url = g.article_url
                    AND g.event_date BETWEEN '{start_date}' AND '{end_date}'
                GROUP BY n.fuente
            )
            SELECT 
                fuente,
                notas,
                COALESCE(sesiones, 0) as sesiones,
                COALESCE(pageviews, 0) as pageviews,
                SAFE_DIVIDE(COALESCE(sesiones, 0), notas) as sesiones_por_nota,
                COALESCE(scroll_promedio, 0) as scroll_promedio,
                COALESCE(tiempo_promedio_min, 0) as tiempo_promedio_min
            FROM metricas
            WHERE fuente != 'Otros'
            ORDER BY sesiones DESC
        """
    else:
        query = f"""
            WITH {cte_creador}
            notas_por_fuente AS (
                -- DISTINCT: hay eventos FIRST_PUBLISH repetidos por nota y cada
                -- repeticion sumaba otra vez el trafico de la nota
                SELECT DISTINCT 
                    e.note_id,
                    e.story_url,
                    CASE 
                        WHEN LOWER(e.email_editor) = 'infobae' THEN 'Agencias'
                        WHEN LOWER(COALESCE(e.source, '')) LIKE '%scribnews%' THEN 'Scribnews'
                        WHEN LOWER(COALESCE(e.source, '')) LIKE '%composer%' THEN 'Composer'
                        ELSE 'Otros'
                    END as fuente
                FROM `{TABLE_EDITORIAL}` e
                {join_authors}
                WHERE e.action_type = 'FIRST_PUBLISH'
                  AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                  {seccion_clause} {pais_clause}
            ),
            metricas AS (
                SELECT 
                    n.fuente,
                    COUNT(DISTINCT n.note_id) as notas,
                    SUM(g.visits) as sesiones,
                    SUM(g.pageviews) as pageviews,
                    SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio,
                    SAFE_DIVIDE(SUM(g.total_time_seconds), SUM(g.visits)) / 60 as tiempo_promedio_min
                FROM notas_por_fuente n
                LEFT JOIN `{TABLE_PRODUCTIVITY}` g ON n.story_url = g.article_url
                    AND g.date BETWEEN '{start_date}' AND '{end_date}'
                GROUP BY n.fuente
            )
            SELECT 
                fuente,
                notas,
                COALESCE(sesiones, 0) as sesiones,
                COALESCE(pageviews, 0) as pageviews,
                SAFE_DIVIDE(COALESCE(sesiones, 0), notas) as sesiones_por_nota,
                COALESCE(scroll_promedio, 0) as scroll_promedio,
                COALESCE(tiempo_promedio_min, 0) as tiempo_promedio_min
            FROM metricas
            WHERE fuente != 'Otros'
            ORDER BY sesiones DESC
        """
    try:
        return _client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error cargando eficiencia por fuente: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_author_productivity(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, metric_type: str = "created", modo: str = VISTA_COMPLETA) -> pd.DataFrame:
    """
    Carga datos de productividad por autor para scatter plot.
    
    Con filtro de email:
    - created: muestra al usuario con sus notas creadas (CREATE + PRIMER_SAVE)
    - published: muestra QUIÉN PUBLICÓ las notas del usuario
    - participated: muestra al usuario con todas sus notas
    """
    _client = cliente_para(_client, modo)
    seccion_clause = f"AND e.segment = '{seccion_filter}'" if seccion_filter else ""
    pais_clause = pais_sql(pais_filter, "e.email_editor")
    min_notas = 1 if email_filter else 3
    
    # Notas de cada autor según la vista elegida (sin filtro de autor).
    # Creadas = CREATE o primer SAVE de una nota sin CREATE (ver creaciones_cte).
    publicaciones_sql = f"""
                SELECT note_id, email_editor, segment
                FROM `{TABLE_EDITORIAL}`
                WHERE action_type = 'FIRST_PUBLISH'
                  AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'"""
    if metric_type == "created":
        base_ctes = creaciones_cte(start_date, end_date) + """,
            base AS (SELECT note_id, email_editor, segment FROM creaciones)"""
    elif metric_type == "published":
        base_ctes = f"""
            base AS ({publicaciones_sql}
            )"""
    else:
        base_ctes = creaciones_cte(start_date, end_date) + f""",
            base AS (
                SELECT note_id, email_editor, segment FROM creaciones
                UNION ALL{publicaciones_sql}
            )"""
    
    if email_filter:
        if metric_type == "published":
            # Mostrar QUIÉN PUBLICÓ las notas del usuario
            query = f"""
                WITH notas_create AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                notas_publish AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                primer_save AS (
                    SELECT note_id, email_editor, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                    FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
                notas_primer_save AS (
                    SELECT ps.note_id FROM primer_save ps
                    WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                      AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
                ),
                todas_notas_usuario AS (
                    SELECT note_id FROM notas_create UNION DISTINCT
                    SELECT note_id FROM notas_publish UNION DISTINCT
                    SELECT note_id FROM notas_primer_save
                ),
                -- Publicadores de las notas del usuario con sus métricas
                publicadores AS (
                    SELECT 
                        e.email_editor,
                        COALESCE(a.complete_name, e.email_editor) as autor,
                        COALESCE(a.country, 'Desconocido') as pais,
                        COUNT(DISTINCT e.note_id) as notas
                    FROM `{TABLE_EDITORIAL}` e
                    LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(e.email_editor) = LOWER(a.email)
                    WHERE e.action_type = 'FIRST_PUBLISH'
                      AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                      AND e.note_id IN (SELECT note_id FROM todas_notas_usuario)
                      AND e.email_editor IS NOT NULL AND e.email_editor != ''
                      AND LOWER(e.email_editor) != 'infobae'
                    GROUP BY e.email_editor, autor, pais
                ),
                notas_publicador AS (
                    SELECT DISTINCT e.email_editor, e.story_url
                    FROM `{TABLE_EDITORIAL}` e
                    WHERE e.action_type = 'FIRST_PUBLISH'
                      AND DATE(e.event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                      AND e.note_id IN (SELECT note_id FROM todas_notas_usuario)
                      AND e.story_url IS NOT NULL
                ),
                trafico_por_publicador AS (
                    SELECT 
                        np.email_editor,
                        SUM(g.daily_sessions) as sesiones_totales,
                        SAFE_DIVIDE(SUM(g.sessions_with_scroll), SUM(g.daily_sessions)) as scroll_promedio
                    FROM notas_publicador np
                    INNER JOIN `{TABLE_PRODUCTIVITY_SILVER}` g ON np.story_url = g.article_url
                    WHERE g.event_date BETWEEN '{start_date}' AND '{end_date}'
                    GROUP BY np.email_editor
                )
                SELECT 
                    p.autor,
                    p.pais,
                    p.notas as notas_creadas,
                    COALESCE(t.sesiones_totales, 0) as sesiones_totales,
                    COALESCE(t.scroll_promedio, 0) as scroll_promedio,
                    SAFE_DIVIDE(COALESCE(t.sesiones_totales, 0), p.notas) as eficiencia
                FROM publicadores p
                LEFT JOIN trafico_por_publicador t ON p.email_editor = t.email_editor
                ORDER BY sesiones_totales DESC
                LIMIT 100
            """
        else:
            # created o participated: mostrar al usuario con sus notas
            query = f"""
                WITH notas_create AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'CREATE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                notas_publish AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE email_editor = '{email_filter}' AND action_type = 'FIRST_PUBLISH'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                primer_save AS (
                    SELECT note_id, email_editor, ROW_NUMBER() OVER (PARTITION BY note_id ORDER BY event_timestamp) as rn
                    FROM `{TABLE_EDITORIAL}` WHERE action_type = 'SAVE'
                      AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                notas_con_create AS (SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}` WHERE action_type = 'CREATE'),
                notas_primer_save AS (
                    SELECT ps.note_id FROM primer_save ps
                    WHERE ps.rn = 1 AND ps.email_editor = '{email_filter}'
                      AND NOT EXISTS (SELECT 1 FROM notas_con_create nc WHERE nc.note_id = ps.note_id)
                ),
                todas_notas_usuario AS (
                    SELECT note_id FROM notas_create UNION DISTINCT
                    SELECT note_id FROM notas_publish UNION DISTINCT
                    SELECT note_id FROM notas_primer_save
                ),
                notas_publicadas AS (
                    SELECT DISTINCT note_id FROM `{TABLE_EDITORIAL}`
                    WHERE action_type = 'FIRST_PUBLISH' AND DATE(event_timestamp) BETWEEN '{start_date}' AND '{end_date}'
                ),
                notas_usuario_pub AS (
                    SELECT DISTINCT t.note_id FROM todas_notas_usuario t
                    INNER JOIN notas_publicadas p ON t.note_id = p.note_id
                ),
                urls_usuario AS (
                    SELECT DISTINCT e.story_url FROM `{TABLE_EDITORIAL}` e
                    WHERE e.note_id IN (SELECT note_id FROM notas_usuario_pub)
                      AND e.story_url IS NOT NULL
                ),
                info_autor AS (
                    SELECT 
                        COALESCE(a.complete_name, '{email_filter}') as autor,
                        COALESCE(a.country, 'Desconocido') as pais
                    FROM `{TABLE_AUTHORS}` a
                    WHERE LOWER(a.email) = LOWER('{email_filter}')
                ),
                trafico AS (
                    SELECT 
                        SUM(g.daily_sessions) as sesiones_totales,
                        SAFE_DIVIDE(SUM(g.sessions_with_scroll), SUM(g.daily_sessions)) as scroll_promedio
                    FROM `{TABLE_PRODUCTIVITY_SILVER}` g
                    WHERE g.article_url IN (SELECT story_url FROM urls_usuario)
                      AND g.event_date BETWEEN '{start_date}' AND '{end_date}'
                )
                SELECT 
                    COALESCE((SELECT autor FROM info_autor LIMIT 1), '{email_filter}') as autor,
                    COALESCE((SELECT pais FROM info_autor LIMIT 1), 'Desconocido') as pais,
                    (SELECT COUNT(*) FROM notas_usuario_pub) as notas_creadas,
                    COALESCE((SELECT sesiones_totales FROM trafico), 0) as sesiones_totales,
                    COALESCE((SELECT scroll_promedio FROM trafico), 0) as scroll_promedio,
                    SAFE_DIVIDE(COALESCE((SELECT sesiones_totales FROM trafico), 0), (SELECT COUNT(*) FROM notas_usuario_pub)) as eficiencia
            """
    else:
        query = f"""
            WITH {base_ctes},
            -- Notas del autor que pasan los filtros de sección y país. De acá
            -- salen tanto el conteo de notas como el tráfico, para que los dos
            -- ejes del gráfico hablen de las mismas notas.
            notas_filtradas AS (
                SELECT DISTINCT
                    e.email_editor,
                    COALESCE(a.complete_name, e.email_editor) as autor,
                    COALESCE(a.country, 'Desconocido') as pais,
                    e.note_id
                FROM base e
                LEFT JOIN `{TABLE_AUTHORS}` a ON LOWER(e.email_editor) = LOWER(a.email)
                WHERE e.email_editor IS NOT NULL 
                  AND e.email_editor != ''
                  AND LOWER(e.email_editor) != 'infobae'
                  {seccion_clause} {pais_clause}
            ),
            autores AS (
                SELECT email_editor, autor, pais, COUNT(DISTINCT note_id) as notas
                FROM notas_filtradas
                GROUP BY email_editor, autor, pais
                HAVING notas >= {min_notas}
            ),
            -- La URL se busca en cualquier evento de la nota: el evento de
            -- creación o primer guardado muchas veces todavía no la tiene.
            urls_nota AS (
                SELECT DISTINCT note_id, story_url
                FROM `{TABLE_EDITORIAL}`
                WHERE story_url IS NOT NULL AND story_url != ''
            ),
            notas_autor AS (
                SELECT DISTINCT nf.email_editor, u.story_url
                FROM notas_filtradas nf
                INNER JOIN urls_nota u ON nf.note_id = u.note_id
            ),
            trafico_por_autor AS (
                SELECT 
                    na.email_editor,
                    SUM(g.visits) as sesiones_totales,
                    SAFE_DIVIDE(SUM(g.scrolls), SUM(g.visits)) as scroll_promedio
                FROM notas_autor na
                INNER JOIN `{TABLE_PRODUCTIVITY}` g ON na.story_url = g.article_url
                WHERE g.date BETWEEN '{start_date}' AND '{end_date}'
                GROUP BY na.email_editor
            )
            SELECT 
                a.autor,
                a.pais,
                a.notas as notas_creadas,
                COALESCE(t.sesiones_totales, 0) as sesiones_totales,
                COALESCE(t.scroll_promedio, 0) as scroll_promedio,
                SAFE_DIVIDE(COALESCE(t.sesiones_totales, 0), a.notas) as eficiencia
            FROM autores a
            LEFT JOIN trafico_por_autor t ON a.email_editor = t.email_editor
            WHERE COALESCE(t.sesiones_totales, 0) > 0
            ORDER BY sesiones_totales DESC
            LIMIT 100
        """
    try:
        return _client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error cargando productividad por autor: {e}")
        return pd.DataFrame()


# ═══════════════════════════════════════════════════════════════════════════════
# FUNCIONES DE RENDERIZADO
# ═══════════════════════════════════════════════════════════════════════════════

def csv_para_descarga(df: pd.DataFrame) -> bytes:
    """
    CSV de las descargas. Va con BOM (utf-8-sig) para que Excel lea bien los
    acentos, y recibe los números sin formato para que se puedan sumar.
    """
    return df.to_csv(index=False).encode("utf-8-sig")


def format_number(num: float) -> str:
    """Formatea números grandes de forma legible."""
    if pd.isna(num) or num is None:
        return "0"
    if num >= 1_000_000:
        return f"{num/1_000_000:.1f}M"
    elif num >= 1_000:
        return f"{num/1_000:.1f}K"
    else:
        return f"{num:,.0f}"


def calculate_delta(current: float, previous: float) -> tuple:
    """Calcula el delta porcentual entre dos valores."""
    if previous == 0 or pd.isna(previous):
        return (0, "neutral")
    delta = ((current - previous) / previous) * 100
    direction = "positive" if delta >= 0 else "negative"
    return (delta, direction)


def render_kpi_card(label: str, value: str, delta: float = None, delta_dir: str = None, highlight: bool = False) -> str:
    """Genera HTML para una tarjeta KPI."""
    highlight_class = "highlight" if highlight else ""
    delta_html = ""
    if delta is not None and delta != 0:
        arrow = "↑" if delta_dir == "positive" else "↓" if delta_dir == "negative" else "→"
        delta_html = f'<div class="kpi-delta {delta_dir}">{arrow} {abs(delta):.1f}%</div>'
    
    return f"""
        <div class="kpi-card {highlight_class}">
            <div class="kpi-label">{label}</div>
            <div class="kpi-value">{value}</div>
            {delta_html}
        </div>
    """


def render_kpis(kpis: dict, prev_kpis: dict, modo: str = VISTA_COMPLETA):
    """Renderiza la sección de KPIs principales."""
    
    # Fila superior - Volumen
    st.markdown("##### 📊 Volumen de Producción")
    if modo in VISTAS_POR_AUTOR:
        # Sin tarjeta de publicadores
        col1, col3, col4, col5, col6 = st.columns(5)
    else:
        col1, col2, col3, col4, col5, col6 = st.columns(6)
    
    with col1:
        st.markdown(render_kpi_card(
            "Creadores", 
            f"{kpis['creadores_activos']:,}"
        ), unsafe_allow_html=True)
    
    if modo not in VISTAS_POR_AUTOR:
        with col2:
            st.markdown(render_kpi_card(
                "Publicadores", 
                f"{kpis['publicadores_activos']:,}"
            ), unsafe_allow_html=True)
    
    with col3:
        st.markdown(render_kpi_card(
            "Notas Publicadas", 
            f"{kpis['notas_publicadas']:,}"
        ), unsafe_allow_html=True)
    
    # Con sketches disponibles para todo el rango, los KPI muestran únicos
    # reales. Si el rango pisa fechas sin la medición nueva, se cae a la suma
    # histórica con etiqueta honesta (infla: cada lector cuenta una vez por
    # nota y por día).
    hll = kpis.get('metodo_unicos') == 'hll'

    with col4:
        st.markdown(render_kpi_card(
            "Sesiones Únicas" if hll else "Sesiones (suma diaria)",
            format_number(kpis.get('sesiones_unicas', kpis['visitas_totales']))
        ), unsafe_allow_html=True)

    with col5:
        st.markdown(render_kpi_card(
            "Usuarios Únicos" if hll else "Alcance (suma diaria)",
            format_number(kpis.get('usuarios_unicos', 0))
        ), unsafe_allow_html=True)
    
    with col6:
        st.markdown(render_kpi_card(
            "Tiempo Promedio", 
            f"{kpis['tiempo_promedio_min']:.1f} min"
        ), unsafe_allow_html=True)
    
    st.markdown("<br>", unsafe_allow_html=True)
    
    # Fila inferior - Eficiencia
    st.markdown("##### ⚡ Indicadores de Eficiencia")
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.markdown(render_kpi_card(
            "Sesiones/Nota", 
            format_number(kpis['productividad']),
            highlight=True
        ), unsafe_allow_html=True)
    
    with col2:
        st.markdown(render_kpi_card(
            "Tasa de Scroll", 
            f"{kpis['scroll_promedio']:.2%}"
        ), unsafe_allow_html=True)
    
    with col3:
        st.markdown(render_kpi_card(
            "Pageviews", 
            format_number(kpis['pageviews_totales'])
        ), unsafe_allow_html=True)
    
    with col4:
        st.markdown(render_kpi_card(
            "Sesiones c/ Scroll", 
            format_number(kpis['scrolls_totales'])
        ), unsafe_allow_html=True)
    
    # Leyenda explicativa
    if modo in VISTAS_POR_AUTOR:
        texto_produccion = """
        **Volumen de Producción:**
        - **Creadores**: Personas distintas que crearon notas en el período, publicadas o no. En las notas de Scribnews el creador es quien exportó la nota a Arc. La tabla "Top Creadores" lista solo a quienes tienen notas publicadas en el período, por eso puede no coincidir con esta tarjeta
        - **Notas Publicadas**"""
    else:
        texto_produccion = """
        **Volumen de Producción:**
        - **Creadores**: Emails únicos que crearon notas en el período. Si la nota no tiene evento de creación (las de Scribnews), cuenta quien hizo el primer guardado (si hay filtro de autor, muestra solo ese creador)
        - **Publicadores**: Emails únicos que publicaron notas (si hay filtro de autor, muestra quiénes publicaron las notas de ese creador; si hay filtro de país, quiénes publicaron las notas creadas en ese país)
        - **Notas Publicadas**"""
    with st.expander("ℹ️ ¿Qué significa cada métrica?", expanded=False):
        st.markdown(texto_produccion + """: Notas distintas publicadas por primera vez en el período
        - **Sesiones Únicas**: Sesiones distintas que visitaron las notas del período (una visita que recorre varias notas cuenta una sola vez)
        - **Usuarios Únicos**: Personas distintas que visitaron las notas del período
        - Si el rango elegido incluye fechas anteriores a la medición precisa, estas dos tarjetas pasan a llamarse **"Sesiones (suma diaria)"** y **"Alcance (suma diaria)"**: suman los únicos de cada nota y día, por lo que un mismo lector puede contarse más de una vez
        - **Tiempo Promedio**: Tiempo de interacción activa por sesión, según lo mide GA4 (no incluye el tiempo con la pestaña inactiva)

        **Indicadores de Eficiencia:**
        - **Sesiones/Nota**: Promedio de sesiones generadas por cada nota publicada
        - **Tasa de Scroll**: % de sesiones que llegaron al final del artículo
        - **Pageviews**: Total de páginas vistas (incluye recargas y navegación interna)
        - **Sesiones c/ Scroll**: Cantidad de sesiones que llegaron al final del artículo

        💡 *El scroll se mide cuando el usuario alcanza el 90% del largo del artículo, según el estándar de GA4.*

        📌 *Las métricas de tráfico corresponden a las notas publicadas dentro del período seleccionado; el tráfico a notas anteriores no se incluye.*
        """)


def render_creadores_completo(top_creators: pd.DataFrame, modo: str = VISTA_CREADORES):
    """
    Vistas por autor: todos los autores del período (no solo el top 10), con
    scroll y descarga completa. Incluye la fila del pseudo-autor de Scribnews.
    """
    if modo == VISTA_FIRMA:
        st.markdown('<div class="section-title">✍️ Autores por firma</div>', unsafe_allow_html=True)
        st.markdown(f"""
        <p style='color: {GRIS_TEXTO}; font-size: 0.8rem;'>
            Notas publicadas en el período, a nombre de quien las firma. Cada nota cuenta
            una sola vez, así que la suma de la tabla da el total de notas publicadas.
            Si la nota no tiene firma, o la firma no está en la tabla de equivalencias,
            va a nombre de quien la creó en Arc. Las firmas que no son de la redacción
            (columnistas, medios) aparecen como <b>firma externa</b>.
        </p>
        """, unsafe_allow_html=True)
    else:
        st.markdown('<div class="section-title">✍️ Top Creadores</div>', unsafe_allow_html=True)
    if modo != VISTA_FIRMA:
        st.markdown(f"""
        <p style='color: {GRIS_TEXTO}; font-size: 0.8rem;'>
            Notas publicadas en el período, a nombre de quien las creó. Cada nota cuenta
            una sola vez, así que la suma de la tabla da el total de notas publicadas.
            Las notas de Scribnews van a nombre de quien las exportó a Arc. Ese registro
            existe desde el 22/12/2025: las anteriores aparecen como
            <b>{NOMBRE_SCRIBNEWS_SIN_AUTOR}</b>, con el país del equipo de quien las
            guardó primero en Arc.
        </p>
        """, unsafe_allow_html=True)

    if top_creators.empty:
        st.info("No hay datos de creadores")
        return

    display_df = top_creators.copy()
    display_df.columns = ['Autor' if modo == VISTA_FIRMA else 'Creador', 'País', 'Área', 'Notas']
    display_df['País'] = display_df['País'].fillna('').str.title()
    display_df['Área'] = display_df['Área'].fillna('')
    st.dataframe(display_df, hide_index=True, use_container_width=True, height=350)
    st.download_button("📥 Descargar la tabla completa (CSV)",
                       csv_para_descarga(display_df),
                       "infobae_autores_firma.csv" if modo == VISTA_FIRMA else "infobae_creadores.csv",
                       "text/csv", key="download-creadores")


@_fragment
def render_impact_zone(top_publishers: pd.DataFrame, top_creators: pd.DataFrame, geo_df: pd.DataFrame, modo: str = VISTA_COMPLETA):
    """Renderiza la Zona de Impacto: Top Publicadores, Top Creadores y Datos geográficos."""
    
    if modo in VISTAS_POR_AUTOR:
        render_creadores_completo(top_creators, modo)
        render_geo_zone(geo_df)
        return

    # Primera fila: Top Publicadores y Top Creadores
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown('<div class="section-title">📰 Top 10 Publicadores</div>', unsafe_allow_html=True)
        
        if not top_publishers.empty:
            display_df = top_publishers.copy()
            # Renombrar columnas (ahora incluye País)
            display_df.columns = ['Publicador', 'País', 'Notas']
            # Formatear país para mostrar bandera
            pais_flags = {'ARGENTINA': '🇦🇷', 'COLOMBIA': '🇨🇴', 'PERU': '🇵🇪', 'ESPAÑA': '🇪🇸',
                          'MEXICO': '🇲🇽', 'AMERICA': 'AM', 'CENTROAMERICA': 'CA',
                          'COLABORADOR': '✍️'}
            display_df['País'] = display_df['País'].apply(lambda x: pais_flags.get(str(x).upper(), '') if pd.notna(x) else '')
            st.dataframe(display_df, hide_index=True, use_container_width=True, height=350)
        else:
            st.info("No hay datos de publicadores")
    
    with col2:
        st.markdown('<div class="section-title">✍️ Top 10 Creadores</div>', unsafe_allow_html=True)
        
        if not top_creators.empty:
            display_df = top_creators.copy()
            # Renombrar columnas (ahora incluye País)
            display_df.columns = ['Creador', 'País', 'Notas']
            # Formatear país para mostrar bandera
            pais_flags = {'ARGENTINA': '🇦🇷', 'COLOMBIA': '🇨🇴', 'PERU': '🇵🇪', 'ESPAÑA': '🇪🇸',
                          'MEXICO': '🇲🇽', 'AMERICA': 'AM', 'CENTROAMERICA': 'CA',
                          'COLABORADOR': '✍️'}
            display_df['País'] = display_df['País'].apply(lambda x: pais_flags.get(str(x).upper(), '') if pd.notna(x) else '')
            st.dataframe(display_df, hide_index=True, use_container_width=True, height=350)
        else:
            st.info("No hay datos de creadores")
    
    # Segunda fila: Datos geográficos
    render_geo_zone(geo_df)


def render_geo_zone(geo_df: pd.DataFrame):
    """Renderiza "¿Desde dónde nos leen?" (compartido por las dos vistas)."""
    st.markdown('<div class="section-title">🌍 ¿Desde dónde nos leen?</div>', unsafe_allow_html=True)
    
    # Traducción de países al español
    country_translations = {
        'Argentina': 'Argentina', 'Mexico': 'México', 'Colombia': 'Colombia', 'Spain': 'España',
        'United States': 'Estados Unidos', 'Peru': 'Perú', 'Chile': 'Chile', 'Ecuador': 'Ecuador',
        'Venezuela': 'Venezuela', 'Bolivia': 'Bolivia', 'Uruguay': 'Uruguay', 'Paraguay': 'Paraguay',
        'Guatemala': 'Guatemala', 'Cuba': 'Cuba', 'Dominican Republic': 'República Dominicana',
        'Honduras': 'Honduras', 'El Salvador': 'El Salvador', 'Nicaragua': 'Nicaragua',
        'Costa Rica': 'Costa Rica', 'Panama': 'Panamá', 'Puerto Rico': 'Puerto Rico',
        'Brazil': 'Brasil', 'Germany': 'Alemania', 'France': 'Francia', 'Italy': 'Italia',
        'United Kingdom': 'Reino Unido', 'Canada': 'Canadá', 'Australia': 'Australia',
        'Japan': 'Japón', 'China': 'China', 'India': 'India', 'Russia': 'Rusia',
        'Portugal': 'Portugal', 'Netherlands': 'Países Bajos', 'Belgium': 'Bélgica',
        'Switzerland': 'Suiza', 'Sweden': 'Suecia', 'Norway': 'Noruega', 'Denmark': 'Dinamarca',
        'Poland': 'Polonia', 'Austria': 'Austria', 'Ireland': 'Irlanda', 'Israel': 'Israel',
        '(not set)': 'No especificado'
    }
    
    if not geo_df.empty and 'dimension_type' in geo_df.columns:
        available_dims = sorted(geo_df['dimension_type'].dropna().unique().tolist())
        
        dim_labels = {
            'geo': '🌍 País', 'source': '🔗 Fuente', 'source_medium': '🔗 Fuente/Medio',
            'medium': '📱 Medio', 'device': '💻 Dispositivo', 'city': '🏙️ Ciudad', 'region': '📍 Región'
        }
        
        if available_dims:
            dim_type = st.selectbox(
                "Ver por:",
                options=available_dims,
                format_func=lambda x: dim_labels.get(x.lower(), x.capitalize()),
                key='geo_dimension'
            )
            
            filtered_geo = geo_df[geo_df['dimension_type'] == dim_type].nlargest(15, 'total_visits').copy()
            
            # Traducir países si es dimensión geográfica
            if dim_type == 'geo':
                filtered_geo['dimension_value'] = filtered_geo['dimension_value'].apply(
                    lambda x: country_translations.get(x, x)
                )
            
            if not filtered_geo.empty:
                # Determinar label según dimensión
                dim_hover_label = dim_labels.get(dim_type.lower(), dim_type.capitalize()).replace('🌍 ', '').replace('🔗 ', '').replace('📱 ', '').replace('💻 ', '').replace('🏙️ ', '').replace('📍 ', '')
                
                fig = px.bar(
                    filtered_geo.sort_values('total_visits', ascending=True),
                    x='total_visits', y='dimension_value', orientation='h',
                    color='total_visits', color_continuous_scale=['#FFE5D4', NARANJA_INFOBAE]
                )
                
                # Hover mejorado con formato claro
                fig.update_traces(
                    hovertemplate='<b>%{y}</b><br><br>' +
                                  '📊 Sesiones: <b>%{x:,.0f}</b><extra></extra>'
                )
                
                fig.update_layout(
                    height=350, plot_bgcolor='rgba(0,0,0,0)', paper_bgcolor='rgba(0,0,0,0)',
                    showlegend=False, coloraxis_showscale=False,
                    xaxis=dict(gridcolor='#E5E7EB', title='Sesiones', tickformat=',.0f'),
                    yaxis=dict(gridcolor='#E5E7EB', title=''),
                    margin=dict(l=0, r=20, t=20, b=40),
                    hoverlabel=dict(
                        bgcolor="white",
                        font_size=13,
                        font_family="Arial",
                        bordercolor="#E5E7EB"
                    )
                )
                st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Datos geográficos no disponibles")


def fill_missing_days(daily_data: pd.DataFrame, start_date: str, end_date: str, ultima_fecha=None) -> pd.DataFrame:
    """
    Completa con valor 0 los días del rango que no vinieron en la consulta.
    El relleno llega hasta el último día con datos cargados (o hasta el último
    día que trajo la consulta, si ese es posterior), nunca más allá del rango.
    """
    inicio = pd.Timestamp(start_date)
    fin = pd.Timestamp(end_date)
    ultimo_con_valor = pd.Timestamp(daily_data['fecha'].max())
    if ultima_fecha is not None:
        fin = min(fin, max(pd.Timestamp(ultima_fecha), ultimo_con_valor))
    else:
        fin = min(fin, ultimo_con_valor)
    if fin < inicio:
        return daily_data
    dias = pd.date_range(inicio, fin, freq='D')
    serie = daily_data.assign(fecha=pd.to_datetime(daily_data['fecha']).dt.tz_localize(None)).set_index('fecha')['valor']
    serie = serie[~serie.index.duplicated()].reindex(dias, fill_value=0)
    return pd.DataFrame({'fecha': serie.index, 'valor': serie.astype(float).values})


@_fragment
def render_temporal_zone(client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, ultima_fecha=None, modo: str = VISTA_COMPLETA):
    """Renderiza la Zona Temporal con línea de tendencia."""
    
    st.markdown('<div class="section-title">📈 Evolución Temporal</div>', unsafe_allow_html=True)
    
    # Descripción del gráfico
    st.markdown("""
        <p style="font-size: 0.85rem; color: #6B7280; margin-bottom: 15px;">
            Visualiza cómo evolucionan las métricas día a día. La <b>línea naranja</b> muestra los valores diarios 
            y la <b>línea punteada gris</b> indica la tendencia general del período.
        </p>
    """, unsafe_allow_html=True)
    
    # Opciones con descripciones más claras
    metric_options = {
        'Sesiones Únicas': 'visits', 
        'Usuarios Únicos': 'users',
        'Notas Publicadas': 'notas', 
        'Pageviews': 'pageviews', 
        'Scrolls Completos': 'scrolls'
    }
    
    # En la vista creadores arranca en "Notas Publicadas" (pedido de dic-2026)
    opciones = list(metric_options.keys())
    indice = opciones.index('Notas Publicadas') if modo in VISTAS_POR_AUTOR else 0
    selected_metric = st.selectbox("Ver evolución de:", options=opciones, index=indice, key="temporal_metric")
    
    daily_data = load_daily_evolution(client, start_date, end_date, metric_options[selected_metric], email_filter, seccion_filter, pais_filter, modo)
    
    if daily_data.empty:
        st.warning("No hay suficientes datos temporales")
        return

    # Notas publicadas: los días sin notas se dibujan en cero, así la línea y
    # la tendencia reflejan el período completo y no solo los días con notas.
    # Se rellena hasta el último día con datos cargados (no hasta el final del
    # rango) para no inventar ceros en días que todavía no se procesaron.
    if metric_options[selected_metric] == 'notas':
        daily_data = fill_missing_days(daily_data, start_date, end_date, ultima_fecha)

    if len(daily_data) < 2:
        st.warning("No hay suficientes datos temporales")
        return
    
    # Gráfico con trendline
    fig = px.scatter(daily_data, x='fecha', y='valor', trendline='ols', trendline_color_override='#999999')
    
    # Hover mejorado con formato más claro en español
    hover_label = selected_metric
    fig.add_trace(go.Scatter(
        x=daily_data['fecha'], y=daily_data['valor'],
        mode='lines+markers', name=selected_metric,
        line=dict(color=NARANJA_INFOBAE, width=3),
        marker=dict(size=10, color=NARANJA_INFOBAE, line=dict(width=2, color='white')),
        hovertemplate='<b>%{x|%d %b %Y}</b><br>' + 
                      '📊 ' + hover_label + ': <b>%{y:,.0f}</b><extra></extra>'
    ))
    
    # Ocultar el scatter original y configurar trendline
    fig.data[0].visible = False
    fig.data[1].line.dash = 'dot'
    fig.data[1].name = 'Tendencia'
    fig.data[1].hovertemplate = '<b>Tendencia</b><extra></extra>'  # Simplificar hover de tendencia
    
    fig.update_layout(
        height=380, 
        plot_bgcolor='rgba(0,0,0,0)', 
        paper_bgcolor='rgba(0,0,0,0)',
        showlegend=True, 
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        xaxis=dict(gridcolor='#E5E7EB', title='', tickformat='%d %b'),
        yaxis=dict(gridcolor='#E5E7EB', title='', tickformat=',.0f'),
        margin=dict(l=60, r=20, t=40, b=40),
        hovermode='x',
        hoverlabel=dict(
            bgcolor="white",
            font_size=13,
            font_family="Arial",
            bordercolor="#E5E7EB"
        )
    )
    
    # Con pocos valores (un autor, pocas notas por día) Plotly pone marcas en
    # 0,5 / 1,5 / 2,5 que, sin decimales, se leen como números repetidos.
    # Si el máximo es chico, el eje va de a enteros.
    if daily_data['valor'].max() <= 10:
        fig.update_yaxes(dtick=1, rangemode='tozero')

    st.plotly_chart(fig, use_container_width=True)
    
    # Indicador de tendencia con explicación
    try:
        results = px.get_trendline_results(fig)
        if not results.empty:
            slope = results.iloc[0]["px_fit_results"].params[1]
            if slope > 0:
                trend_text = "📈 Tendencia al ALZA"
                trend_explanation = "Los valores están creciendo en promedio día a día"
                color = "#10B981"
            else:
                trend_text = "📉 Tendencia a la BAJA"
                trend_explanation = "Los valores están decreciendo en promedio día a día"
                color = "#EF4444"
            
            st.markdown(f"""
                <div style='text-align:center; margin-top: 5px;'>
                    <span style='color:{color}; font-weight:600; font-size: 1rem;'>{trend_text}</span>
                    <span style='color: #9CA3AF; font-size: 0.8rem; margin-left: 10px;'>— {trend_explanation}</span>
                </div>
            """, unsafe_allow_html=True)
    except:
        pass


def render_section_analysis(section_stats: pd.DataFrame):
    """Renderiza el Análisis Seccional con métricas completas por sección."""
    
    st.markdown('<div class="section-title">📂 Rendimiento por Sección</div>', unsafe_allow_html=True)
    
    if section_stats.empty:
        st.warning("No hay datos de secciones disponibles")
        return
    
    # Preparar DataFrame para mostrar
    display_df = section_stats.copy()
    
    # Renombrar columnas
    display_df = display_df.rename(columns={
        'seccion': 'Sección',
        'notas': 'Notas',
        'composer': 'Composer',
        'scribnews': 'Scribnews',
        'sesiones': 'Sesiones',
        'pageviews': 'Pageviews',
        'scroll_promedio': 'Scroll',
        'productividad': 'Sesiones/Nota'
    })
    
    # Formatear números
    display_df['Notas'] = display_df['Notas'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) else "0")
    display_df['Composer'] = display_df['Composer'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) else "0")
    display_df['Scribnews'] = display_df['Scribnews'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) else "0")
    display_df['Sesiones'] = display_df['Sesiones'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) else "0")
    display_df['Pageviews'] = display_df['Pageviews'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) else "0")
    display_df['Scroll'] = display_df['Scroll'].apply(lambda x: f"{x:.2%}" if pd.notna(x) else "0.00%")
    display_df['Sesiones/Nota'] = display_df['Sesiones/Nota'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) and x > 0 else "-")
    
    st.dataframe(
        display_df, 
        hide_index=True, 
        use_container_width=True, 
        height=450,
        column_config={
            "Sección": st.column_config.TextColumn("Sección", width="medium"),
            "Notas": st.column_config.TextColumn("Notas", help="Total de notas publicadas"),
            "Composer": st.column_config.TextColumn("Composer", help="Notas creadas en Composer"),
            "Scribnews": st.column_config.TextColumn("Scribnews", help="Notas creadas en Scribnews"),
            "Sesiones": st.column_config.TextColumn("Sesiones", help="Visitas únicas totales"),
            "Pageviews": st.column_config.TextColumn("Pageviews", help="Páginas vistas totales"),
            "Scroll": st.column_config.TextColumn("Scroll", help="% promedio de scroll (90% del artículo)"),
            "Sesiones/Nota": st.column_config.TextColumn("Sesiones/Nota", help="Promedio de sesiones por nota publicada")
        }
    )


def render_source_efficiency(source_stats: pd.DataFrame):
    """Renderiza el análisis de eficiencia por fuente de producción."""
    
    st.markdown('<div class="section-title">🏭 Eficiencia por Fuente de Producción</div>', unsafe_allow_html=True)
    
    if source_stats.empty:
        st.warning("No hay datos de fuentes disponibles")
        return
    
    # Configuración de colores e iconos por fuente
    source_config = {
        'Composer': {'color': '#F26522', 'bg': '#FFF7ED', 'icon': '✍️'},
        'Scribnews': {'color': '#3B82F6', 'bg': '#EFF6FF', 'icon': '🤖'},
        'Agencias': {'color': '#10B981', 'bg': '#ECFDF5', 'icon': '📰'}
    }
    
    # Crear tarjetas para cada fuente
    cols = st.columns(len(source_stats))
    
    for idx, (_, row) in enumerate(source_stats.iterrows()):
        fuente = row['fuente']
        config = source_config.get(fuente, {'color': '#6B7280', 'bg': '#F3F4F6', 'icon': '📄'})
        
        notas_fmt = f"{int(row['notas']):,}".replace(",", ".")
        sesiones_fmt = format_number(row['sesiones'])
        eficiencia_fmt = f"{int(row['sesiones_por_nota']):,}".replace(",", ".")
        scroll_fmt = f"{row['scroll_promedio']:.1%}"
        tiempo_fmt = f"{row['tiempo_promedio_min']:.1f}"
        
        with cols[idx]:
            st.markdown(f"""
<div style="background:{config['bg']};padding:20px;border-radius:12px;border-top:4px solid {config['color']};text-align:center;">
<div style="font-size:2.5rem;margin-bottom:8px;">{config['icon']}</div>
<div style="font-size:1.2rem;font-weight:700;color:{config['color']};margin-bottom:15px;">{fuente}</div>
<table style="width:100%;border-collapse:collapse;">
<tr>
<td style="background:white;padding:10px;border-radius:8px;text-align:center;width:50%;">
<div style="font-size:0.7rem;color:#9CA3AF;text-transform:uppercase;">Notas</div>
<div style="font-size:1.3rem;font-weight:700;color:#1F2937;">{notas_fmt}</div>
</td>
<td style="width:8px;"></td>
<td style="background:white;padding:10px;border-radius:8px;text-align:center;width:50%;">
<div style="font-size:0.7rem;color:#9CA3AF;text-transform:uppercase;">Sesiones</div>
<div style="font-size:1.3rem;font-weight:700;color:#1F2937;">{sesiones_fmt}</div>
</td>
</tr>
</table>
<div style="background:white;padding:12px;border-radius:8px;margin-top:10px;">
<div style="font-size:0.7rem;color:#9CA3AF;text-transform:uppercase;">Sesiones/Nota</div>
<div style="font-size:1.8rem;font-weight:800;color:{config['color']};">{eficiencia_fmt}</div>
</div>
<table style="width:100%;border-collapse:collapse;margin-top:10px;">
<tr>
<td style="background:white;padding:8px;border-radius:8px;text-align:center;width:50%;">
<div style="font-size:0.65rem;color:#9CA3AF;text-transform:uppercase;">Scroll</div>
<div style="font-size:1rem;font-weight:600;color:#374151;">{scroll_fmt}</div>
</td>
<td style="width:8px;"></td>
<td style="background:white;padding:8px;border-radius:8px;text-align:center;width:50%;">
<div style="font-size:0.65rem;color:#9CA3AF;text-transform:uppercase;">Tiempo</div>
<div style="font-size:1rem;font-weight:600;color:#374151;">{tiempo_fmt} min</div>
</td>
</tr>
</table>
</div>
            """, unsafe_allow_html=True)
    
    # Gráfico comparativo de barras horizontales
    st.markdown("", unsafe_allow_html=True)
    
    fig = go.Figure()
    
    # Ordenar por eficiencia
    source_stats_sorted = source_stats.sort_values('sesiones_por_nota', ascending=True)
    
    for _, row in source_stats_sorted.iterrows():
        config = source_config.get(row['fuente'], {'color': '#6B7280'})
        fig.add_trace(go.Bar(
            y=[row['fuente']],
            x=[row['sesiones_por_nota']],
            orientation='h',
            marker_color=config['color'],
            text=f"{int(row['sesiones_por_nota']):,} ses/nota",
            textposition='outside',
            name=row['fuente'],
            hovertemplate=f"<b>{row['fuente']}</b><br>Eficiencia: %{{x:,.0f}} ses/nota<extra></extra>"
        ))
    
    fig.update_layout(
        title=dict(text='📊 Comparativa de Eficiencia', font=dict(size=14)),
        showlegend=False,
        height=150,
        margin=dict(l=20, r=100, t=40, b=20),
        plot_bgcolor='rgba(0,0,0,0)',
        paper_bgcolor='rgba(0,0,0,0)',
        font=dict(family="Arial", size=11),
        xaxis=dict(showgrid=True, gridcolor='#E5E7EB', title=''),
        yaxis=dict(showgrid=False, title=''),
        bargap=0.4
    )
    
    st.plotly_chart(fig, use_container_width=True)


@_fragment
def render_author_scatter(_client, start_date: str, end_date: str, email_filter: str = None, seccion_filter: str = None, pais_filter: str = None, modo: str = VISTA_COMPLETA):
    """Renderiza el scatter plot de productividad por autor con selector de métrica."""
    
    st.markdown('<div class="section-title">👤 Productividad por Autor</div>', unsafe_allow_html=True)
    
    # Selector de tipo de métrica
    col_selector, col_info = st.columns([2, 3])
    with col_selector:
        metric_options = {
            "Notas Creadas": "created",
            "Notas Publicadas": "published", 
            "Total Participación": "participated"
        }
        if modo in VISTAS_POR_AUTOR:
            # La vista creadores no muestra publicadores
            metric_options = {"Notas Creadas": "created"}
        selected_metric = st.selectbox(
            "Ver por:",
            options=list(metric_options.keys()),
            index=0,
            key="author_metric_selector"
        )
        metric_type = metric_options[selected_metric]
    
    with col_info:
        # Descripciones dinámicas según si hay filtro de email
        if email_filter and metric_type == "published":
            description = "Muestra <b>quién publicó</b> las notas del usuario seleccionado"
        elif metric_type == "created":
            description = "Muestra autores según las notas que <b>crearon</b>"
        elif metric_type == "published":
            description = "Muestra autores según las notas que <b>publicaron</b>"
        else:
            description = "Muestra autores según las notas en las que <b>crearon o publicaron</b>"
        
        st.markdown(f"""
            <p style='color: #6B7280; font-size: 0.8rem; margin-top: 25px;'>
                ℹ️ {description}
            </p>
        """, unsafe_allow_html=True)
    
    # Cargar datos con el tipo seleccionado
    author_stats = load_author_productivity(_client, start_date, end_date, email_filter, seccion_filter, pais_filter, metric_type, modo)
    if modo in VISTAS_POR_AUTOR and 'autor' in author_stats.columns:
        # El pseudo-autor de Scribnews no es una persona: fuera del gráfico
        author_stats = author_stats[~author_stats['autor'].astype(str).str.startswith(NOMBRE_SCRIBNEWS_SIN_AUTOR)]
        # Las firmas externas tampoco: no son personas de la redacción
        author_stats = author_stats[~author_stats['autor'].astype(str).str.endswith('(firma externa)')]
    
    if author_stats.empty:
        if email_filter and str(email_filter).startswith(FIRMA_EXTERNA):
            st.info("Las firmas externas no tienen gráfico de productividad: "
                    "no son personas de la redacción.")
        else:
            st.warning("No hay datos de autores disponibles para esta selección")
        return
    
    # Labels dinámicos según la métrica y si hay filtro
    if email_filter and metric_type == "published":
        x_label = "Notas Publicadas (del usuario)"
        point_description = "Cada punto representa un <b>publicador</b> de las notas del usuario seleccionado."
    else:
        x_label_map = {
            "created": "Notas Creadas",
            "published": "Notas Publicadas",
            "participated": "Notas (Creadas + Publicadas)"
        }
        x_label = x_label_map[metric_type]
        point_description = "Cada punto representa un autor."
    
    st.markdown(f"""
        <p style='color: #6B7280; font-size: 0.85rem; margin-bottom: 15px;'>
            {point_description} <b>Eje X:</b> {x_label} | <b>Eje Y:</b> Sesiones generadas | 
            <b>Tamaño:</b> Tasa de scroll | <b>Color:</b> País
        </p>
    """, unsafe_allow_html=True)
    
    # Crear scatter plot
    fig = px.scatter(
        author_stats,
        x='notas_creadas',
        y='sesiones_totales',
        size='scroll_promedio',
        color='pais',
        hover_name='autor',
        hover_data={
            'notas_creadas': True,
            'sesiones_totales': ':,.0f',
            'scroll_promedio': ':.2%',
            'eficiencia': ':,.0f',
            'pais': True
        },
        labels={
            'notas_creadas': x_label,
            'sesiones_totales': 'Sesiones Totales',
            'scroll_promedio': 'Scroll',
            'eficiencia': 'Ses/Nota',
            'pais': 'País'
        },
        title=''
    )
    
    # Agregar línea de tendencia
    fig.update_layout(
        height=450,
        margin=dict(l=20, r=20, t=20, b=20),
        plot_bgcolor='rgba(0,0,0,0)',
        paper_bgcolor='rgba(0,0,0,0)',
        font=dict(family="Arial", size=11),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="right",
            x=1,
            title=""
        ),
        xaxis=dict(
            title=x_label,
            gridcolor='#E5E7EB',
            zeroline=False
        ),
        yaxis=dict(
            title="Sesiones Totales",
            gridcolor='#E5E7EB',
            zeroline=False
        )
    )
    
    # Ajustar tamaño de burbujas
    fig.update_traces(
        marker=dict(
            sizemin=5,
            sizeref=2.*max(author_stats['scroll_promedio'].fillna(0))/(40.**2) if not author_stats.empty else 1,
            line=dict(width=1, color='white')
        )
    )
    
    st.plotly_chart(fig, use_container_width=True)
    
    # Insights automáticos
    if not author_stats.empty and len(author_stats) >= 3:
        col1, col2, col3 = st.columns(3)
        
        # Etiqueta dinámica para "más productivo"
        productive_label_map = {
            "created": "notas creadas",
            "published": "notas publicadas",
            "participated": "notas"
        }
        productive_label = productive_label_map[metric_type]
        
        # Autor más eficiente (mayor sesiones/nota)
        top_efficient = author_stats.nlargest(1, 'eficiencia').iloc[0]
        with col1:
            st.markdown(f"""
                <div style='background: #FEF3C7; padding: 12px 15px; border-radius: 8px; border-left: 4px solid #F59E0B;'>
                    <div style='font-size: 0.7rem; color: #92400E; text-transform: uppercase; font-weight: 600;'>🏆 Más Eficiente</div>
                    <div style='font-weight: 700; color: #78350F; font-size: 0.95rem; margin: 5px 0;'>{top_efficient['autor']}</div>
                    <div style='font-size: 0.9rem; color: #92400E; font-weight: 600;'>{int(top_efficient['eficiencia']):,} ses/nota</div>
                </div>
            """, unsafe_allow_html=True)
        
        # Autor más productivo (más notas)
        top_productive = author_stats.nlargest(1, 'notas_creadas').iloc[0]
        with col2:
            st.markdown(f"""
                <div style='background: #DBEAFE; padding: 12px 15px; border-radius: 8px; border-left: 4px solid #3B82F6;'>
                    <div style='font-size: 0.7rem; color: #1E40AF; text-transform: uppercase; font-weight: 600;'>📝 Más Productivo</div>
                    <div style='font-weight: 700; color: #1E3A8A; font-size: 0.95rem; margin: 5px 0;'>{top_productive['autor']}</div>
                    <div style='font-size: 0.9rem; color: #1E40AF; font-weight: 600;'>{int(top_productive['notas_creadas'])} {productive_label}</div>
                </div>
            """, unsafe_allow_html=True)
        
        # Autor con más alcance (más sesiones)
        top_reach = author_stats.nlargest(1, 'sesiones_totales').iloc[0]
        with col3:
            st.markdown(f"""
                <div style='background: #D1FAE5; padding: 12px 15px; border-radius: 8px; border-left: 4px solid #10B981;'>
                    <div style='font-size: 0.7rem; color: #065F46; text-transform: uppercase; font-weight: 600;'>🌍 Mayor Alcance</div>
                    <div style='font-weight: 700; color: #064E3B; font-size: 0.95rem; margin: 5px 0;'>{top_reach['autor']}</div>
                    <div style='font-size: 0.9rem; color: #065F46; font-weight: 600;'>{format_number(top_reach['sesiones_totales'])} sesiones</div>
                </div>
            """, unsafe_allow_html=True)


def render_data_grid(top_articles: pd.DataFrame, modo: str = VISTA_COMPLETA):
    """Renderiza el Data Grid de auditoría con todas las métricas y links clickeables."""
    
    st.markdown('<div class="section-title">📋 Detalle de Notas</div>', unsafe_allow_html=True)
    
    if top_articles.empty:
        st.warning("No hay datos para mostrar")
        return
    
    if modo in VISTAS_POR_AUTOR:
        st.caption(f"Todas las notas publicadas en el período ({len(top_articles):,}".replace(",", ".")
                   + "), ordenadas por sesiones. La descarga trae la lista completa.")

    # Preparar DataFrame para mostrar
    display_df = top_articles.copy()
    if modo in VISTAS_POR_AUTOR:
        display_df = display_df.drop(columns=['publicador'], errors='ignore')
        if 'creador' in display_df.columns:
            display_df['creador'] = display_df['creador'].map(nombre_autor)
    
    # Renombrar columnas
    display_df = display_df.rename(columns={
        'url': 'URL',
        'titulo': 'Título',
        'seccion': 'Sección',
        'creador': 'Creador',
        'area': 'Área',
        'publicador': 'Publicador',
        'fuente': 'Fuente',
        'visitas': 'Sesiones',
        'pageviews': 'Pageviews',
        'scroll_promedio': 'Scroll',
        'palabras_titulo': 'Pal. Título',
        'palabras_body': 'Pal. Body'
    })
    
    # Reordenar columnas
    cols_order = ['Título', 'Sección', 'Creador', 'Área', 'Publicador', 'Fuente', 'Pal. Título', 'Pal. Body', 'Sesiones', 'Pageviews', 'Scroll', 'URL']
    display_df = display_df[[c for c in cols_order if c in display_df.columns]]

    # La descarga lleva los números sin formato (el scroll, en porcentaje)
    csv_df = display_df.copy()
    csv_df['Scroll'] = (csv_df['Scroll'].astype(float) * 100).round(2)
    csv_df = csv_df.rename(columns={'Scroll': 'Scroll (%)'})
    
    # Formatear números con separador de miles
    display_df['Sesiones'] = display_df['Sesiones'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) else "0")
    display_df['Pageviews'] = display_df['Pageviews'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) else "0")
    display_df['Scroll'] = display_df['Scroll'].apply(lambda x: f"{x:.2%}" if pd.notna(x) else "0.00%")
    display_df['Pal. Título'] = display_df['Pal. Título'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) and x > 0 else "-")
    display_df['Pal. Body'] = display_df['Pal. Body'].apply(lambda x: f"{int(x):,}".replace(",", ".") if pd.notna(x) and x > 0 else "-")
    
    # Configuración de columnas
    column_config = {
        "Título": st.column_config.TextColumn(
            "Título",
            width="large",
            help="Título del artículo"
        ),
        "URL": st.column_config.LinkColumn(
            "🔗 Ver",
            help="Abrir artículo",
            display_text="Abrir"
        ),
        "Sesiones": st.column_config.TextColumn(
            "Sesiones",
            help="Visitas únicas (una sesión = un usuario en un dispositivo)"
        ),
        "Pageviews": st.column_config.TextColumn(
            "Pageviews",
            help="Total de páginas vistas (incluye recargas)"
        ),
        "Scroll": st.column_config.TextColumn(
            "Scroll",
            help="% de sesiones que llegaron al 90% del artículo (estándar GA4)"
        ),
        "Sección": st.column_config.TextColumn("Sección", width="small"),
        "Creador": st.column_config.TextColumn("Creador", width="medium", help="Email del creador del artículo"),
        "Área": st.column_config.TextColumn("Área", width="small", help="Área según el listado de RRHH"),
        "Publicador": st.column_config.TextColumn("Publicador", width="medium", help="Email de quien publicó el artículo"),
        "Fuente": st.column_config.TextColumn("Fuente", width="small", help="Sistema de producción (Composer/Scribnews)"),
        "Pal. Título": st.column_config.TextColumn("Pal. Título", width="small", help="Cantidad de palabras en el título"),
        "Pal. Body": st.column_config.TextColumn("Pal. Body", width="small", help="Cantidad de palabras en el cuerpo del artículo")
    }
    
    st.dataframe(
        display_df, 
        hide_index=True, 
        use_container_width=True, 
        height=500, 
        column_config=column_config
    )
    
    # Botón de descarga
    st.download_button("📥 Descargar CSV", csv_para_descarga(csv_df), "infobae_editorial_data.csv", "text/csv", key='download-csv')

# ═══════════════════════════════════════════════════════════════════════════════
# APLICACIÓN PRINCIPAL
# ═══════════════════════════════════════════════════════════════════════════════

def main():
    # Vista: la de firma es la principal (dic-2026, pedido de Natalia: cuenta
    # quien firma la nota). La de creadores (quien la creó en Arc) queda como
    # segunda pestaña. La original (creadores y publicadores) sigue accesible
    # con ?vista=completa.
    vista_param = st.query_params.get("vista")
    if vista_param == "completa":
        modo = VISTA_COMPLETA
    elif vista_param == "creadores":
        modo = VISTA_CREADORES
    else:
        modo = VISTA_FIRMA
    subtitulo = {
        VISTA_FIRMA: "Productividad por firma",
        VISTA_CREADORES: "Productividad por creador en Arc",
    }.get(modo, "Dashboard de Productividad e Impacto Editorial")

    # Header
    st.markdown(f'''
        <h1 class="main-header">📰 <span class="orange">INFOBAE</span> Centro de Control Editorial</h1>
        <p class="subtitle">{subtitulo}</p>
    ''', unsafe_allow_html=True)

    if modo in VISTAS_POR_AUTOR:
        etiquetas = {VISTA_FIRMA: "✍️ Por firma", VISTA_CREADORES: "🛠️ Por creador en Arc"}
        elegida = st.radio(
            "Vista", options=list(etiquetas), index=list(etiquetas).index(modo),
            format_func=etiquetas.get, horizontal=True, label_visibility="collapsed",
            key="selector_vista",
            help=("Por firma: cada nota cuenta para quien la firma. Si la firma no "
                  "está en la tabla de equivalencias, para quien la creó en Arc. "
                  "Por creador en Arc: cada nota cuenta para quien la creó."))
        if elegida != modo:
            if elegida == VISTA_FIRMA:
                st.query_params.clear()
            else:
                st.query_params["vista"] = "creadores"
            st.rerun()
    
    # Sidebar
    with st.sidebar:
        st.markdown("### 🔌 Conexión")
        client = get_bigquery_client()
        
        if client:
            st.markdown('<span class="status-badge status-connected">✓ Conectado a BigQuery</span>', unsafe_allow_html=True)
            
            # Obtener última fecha de datos disponibles
            ultima_fecha_str, ultima_fecha_date = get_last_data_date(client)
            if ultima_fecha_str:
                st.markdown(f"""
                    <div style="background: #FFF7ED; border-left: 3px solid #F26522; padding: 8px 12px; margin-top: 10px; border-radius: 4px;">
                        <span style="font-size: 0.75rem; color: #9A3412;">📅 <b>Datos hasta:</b> {ultima_fecha_str}</span><br>
                        <span style="font-size: 0.65rem; color: #78716C;">Actualización diaria ~13hs (AR)</span>
                    </div>
                """, unsafe_allow_html=True)
            
            # Botón para refrescar caché
            if st.button("🔄 Refrescar datos", help="Limpia el caché y recarga los datos desde BigQuery"):
                st.cache_data.clear()
                st.rerun()

            # Brief mensual (informe fijo por mes cerrado, estética informe de audiencias).
            # En try/except: si Streamlit no registró la página (deploy a medio
            # reiniciar), el tablero tiene que seguir andando igual.
            # En la vista creadores el link al Brief queda oculto (pedido de
            # dic-2026); la página sigue andando en /Brief_mensual.
            if modo == VISTA_COMPLETA and hasattr(st, "page_link"):
                try:
                    st.page_link("pages/1_Brief_mensual.py", label="📋 Brief mensual",
                                 help="Informe del mes cerrado, listo para compartir")
                except Exception:
                    pass
            if modo == VISTA_COMPLETA and st.button("⬅️ Volver a la vista principal"):
                st.query_params.clear()
                st.rerun()
        else:
            st.markdown('<span class="status-badge status-error">✗ Sin conexión</span>', unsafe_allow_html=True)
            st.info("⚙️ Configura las credenciales en Settings → Secrets")
            return
        
        st.markdown("---")
        st.markdown("### 📅 Período de Análisis")
        
        # Por defecto: últimos 7 días según datos disponibles
        if ultima_fecha_date:
            end_date = ultima_fecha_date
        else:
            end_date = datetime.now().date()
        start_date = end_date - timedelta(days=6)  # 6 días atrás = 7 días totales
        
        col1, col2 = st.columns(2)
        with col1:
            start = st.date_input("Desde", start_date, key="start_date")
        with col2:
            end = st.date_input("Hasta", end_date, key="end_date")
        
        if start > end:
            st.error("⚠️ La fecha inicial debe ser anterior a la final")
            return
        
        start_str = str(start)
        end_str = str(end)
        
        st.markdown("---")
        st.markdown("### 🎯 Filtros")
        st.caption("💡 Escribí en el dropdown para buscar")
        
        # Cargar opciones de filtros (query ligera)
        filter_options = load_filter_options(client, start_str, end_str, modo)
        
        # Dropdown de Creador/Publicador (muestra nombre, filtra por email)
        email_display_options = ["Todos"] + list(filter_options['email_options'].keys())
        selected_display_name = st.selectbox(
            {VISTA_FIRMA: "Autor (firma)", VISTA_CREADORES: "Creador"}.get(modo, "Creador/Publicador"),
            options=email_display_options,
            index=0, 
            key="email_filter"
        )
        
        # Filtro por país
        # "Sin asignar" al final: autores activos que no estan en la tabla
        pais_options = ["Todos"] + filter_options['paises'] + [SIN_ASIGNAR]
        selected_pais = st.selectbox(
            "País del autor",
            options=pais_options,
            index=0,
            key="pais_filter",
            help=("Filtra por el país de quien firma la nota (si la firma no está "
                  "en la tabla de equivalencias, de quien la creó en Arc). Las firmas "
                  "externas no tienen país."
                  if modo == VISTA_FIRMA else
                  "Filtra por el país de quien creó la nota (en Scribnews, de quien "
                  "la exportó a Arc). Una nota creada en México y publicada por un "
                  "editor de Argentina cuenta para México."
                  if modo in VISTAS_POR_AUTOR else
                  "Filtra por el país de quien creó la nota (o de quien hizo el "
                  "primer guardado, si la nota viene de Scribnews). Una nota creada "
                  "en México y publicada por un editor de Argentina cuenta para México.")
        )
        
        # Filtro por área (listado de RRHH), solo en las vistas por autor
        selected_area = "Todas"
        if modo in VISTAS_POR_AUTOR:
            area_options = (["Todas"] + filter_options.get('areas', [])
                            + ([AREA_FIRMA_EXTERNA] if modo == VISTA_FIRMA else []) + [SIN_AREA])
            selected_area = st.selectbox(
                "Área del autor",
                options=area_options,
                index=0,
                key="area_filter",
                help=("Área según el listado de RRHH, de la persona a la que se "
                      "atribuye la nota. \"Sin área\": personas de la tabla de "
                      "autores que no están en ese listado."))

        selected_section = st.selectbox(
            "Sección", 
            options=["Todas"] + filter_options['secciones'],
            index=0, 
            key="section_filter"
        )
        
        st.markdown("---")
        st.markdown(f"**Período:** {(end - start).days + 1} días")
    
    # Preparar filtros para queries
    # Convertir display_name de vuelta a email para el filtro.
    # sql_safe: estos valores se interpolan dentro de las queries.
    if selected_display_name != "Todos":
        email_filter = sql_safe(filter_options['email_options'].get(selected_display_name))
    else:
        email_filter = None
    seccion_filter = sql_safe(selected_section) if selected_section != "Todas" else None
    pais_filter = combinar_filtro_autor(
        sql_safe(selected_pais) if selected_pais != "Todos" else None,
        sql_safe(selected_area) if selected_area != "Todas" else None)
    
    # Cargar datos optimizados (con filtros aplicados).
    # Ninguno de estos bloques depende del resultado de otro, así que se lanzan
    # todos juntos: el tiempo total pasa a ser el de la query más lenta.
    with st.spinner("🔄 Cargando datos..."):
        datos = run_parallel({
            'kpis': lambda: load_kpis(client, start_str, end_str, email_filter, seccion_filter, pais_filter, modo),
            'prev_kpis': lambda: load_previous_kpis(client, start_str, end_str, email_filter, seccion_filter, pais_filter, modo),
            # La vista creadores no muestra publicadores
            'top_publishers': ((lambda: pd.DataFrame()) if modo in VISTAS_POR_AUTOR else
                               (lambda: load_top_publishers(client, start_str, end_str, 10, email_filter, seccion_filter, pais_filter, modo))),
            # Vista creadores: todos los creadores (limit None), con scroll y descarga
            'top_creators': lambda: load_top_creators(client, start_str, end_str,
                                                      None if modo in VISTAS_POR_AUTOR else 10,
                                                      email_filter, seccion_filter, pais_filter, modo),
            'geo_df': lambda: load_geo_data(client, start_str, end_str, email_filter, seccion_filter, pais_filter, modo),
            'section_stats': lambda: load_section_stats(client, start_str, end_str, email_filter, seccion_filter, pais_filter, modo),
            'top_articles': lambda: load_top_articles(client, start_str, end_str, 100, email_filter, seccion_filter, pais_filter, modo),
            # Nuevas métricas de análisis
            'source_efficiency': lambda: load_source_efficiency(client, start_str, end_str, email_filter, seccion_filter, pais_filter, modo),
        })
        kpis = datos['kpis']
        prev_kpis = datos['prev_kpis']
        top_publishers = datos['top_publishers']
        top_creators = datos['top_creators']
        geo_df = datos['geo_df']
        section_stats = datos['section_stats']
        top_articles = datos['top_articles']
        source_efficiency = datos['source_efficiency']

    # Renderizar dashboard
    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
    # Alcance visible: todas las métricas refieren a la producción del período
    # elegido (decisión de producto: el tablero mide lo que se publicó, no el
    # tráfico total del sitio).
    st.markdown(
        f'<p style="color:{GRIS_TEXTO}; font-size:0.85rem; margin-bottom:8px;">'
        f'Métricas sobre las notas publicadas entre el {start.strftime("%d/%m/%Y")} '
        f'y el {end.strftime("%d/%m/%Y")}. El tráfico a notas anteriores no se incluye.</p>',
        unsafe_allow_html=True)
    render_kpis(kpis, prev_kpis, modo)
    
    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
    render_impact_zone(top_publishers, top_creators, geo_df, modo)
    
    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
    render_temporal_zone(client, start_str, end_str, email_filter, seccion_filter, pais_filter, ultima_fecha=ultima_fecha_date, modo=modo)
    
    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
    render_section_analysis(section_stats)
    
    # Nuevas secciones de análisis estratégico
    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
    render_source_efficiency(source_efficiency)
    
    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
    render_author_scatter(client, start_str, end_str, email_filter, seccion_filter, pais_filter, modo)
    
    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
    render_data_grid(top_articles, modo)
    
    # Footer
    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
    st.markdown(f"""
        <p style="text-align: center; color: {GRIS_TEXTO}; font-size: 0.8rem;">
            📰 Infobae Centro de Control Editorial | {datetime.now().strftime('%d/%m/%Y %H:%M')}
        </p>
    """, unsafe_allow_html=True)


if __name__ == "__main__":
    main()
