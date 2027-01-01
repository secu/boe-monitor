#!/usr/bin/env python3
"""
InvestorMAP — Granja de Oportunidades: sync_aliseda.py
Sincronización directa (coste 0 € de Apify) de activos REO y Compra de Deuda (NPL)
desde www.alisedainmobiliaria.com hacia Supabase (`public.granja_ocupadas`) con
caché en `public.aliseda_seen`.

Características:
  - 100 % HTTP puro (requests), respeta robots.txt, pausa respetuosa (3,5 s), sin proxies
    y parada limpia ante cualquier bloqueo HTTP 401/403/429 o WAF.
  - Sitemaps oficiales:
      * REOs: `sitemap-inmuebles-aliseda-es-0.xml` (~5.087 activos)
      * NPLs: `sitemap-loans.xml` (~5.901 préstamos hipotecarios / compra de deuda)
  - Extracción del JSON SSR embebido (`<script id="serverApp-state">`):
      * REOs: 102 campos (posesion, situacionEspecial, estadoAlquiler + renta + vencimiento,
        Proindiviso + % titularidad, RefCatastral, GPS exacto, Precio + PrecioAnterior,
        perimetro/servicer, hasta 25 fotos HD y descripción).
      * NPLs: deuda aproximada, valor de tasación, precio de oferta (si existe), cartera,
        GPS exacto, calle, municipio, m², año construcción y mapa satélite.
  - Deduplicación 1-a-1 con los activos previos de Aliseda (`aliseda-{id}`) + Casafari cross-portal.
  - Retirada automática de vendidos cuando desaparecen de su sitemap oficial (con guarda 35 %).
  - Registro en `public.granja_ocupadas_runs` con coste $0.00.
"""

from __future__ import annotations

import argparse
import datetime as dt
import html
import json
import os
import random
import re
import sys
import time
import unicodedata
import xml.etree.ElementTree as ET
from typing import Any

import requests

# ── Configuración ────────────────────────────────────────────────────────────
BASE = os.getenv("ALISEDA_BASE", "https://www.alisedainmobiliaria.com").rstrip("/")
PAUSA = float(os.getenv("ALISEDA_PAUSA", "3.5"))
CONTACTO = os.getenv("ALISEDA_CONTACTO", "").strip()
SUPABASE_URL = os.getenv("SUPABASE_URL", "https://grjbvzrscxljxzjoqyky.supabase.co").rstrip("/")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_KEY", "").strip()

BATCH_SIZE = 100
CHECKPOINT_EVERY = 30

RE_STATE = re.compile(r'<script[^>]*\bid="serverApp-state"[^>]*>(.*?)</script>', re.S)
RE_H1 = re.compile(r"<h1[^>]*>(.*?)</h1>", re.S | re.I)
RE_CATASTRO = re.compile(r"^[0-9A-Z]{14}(?:[0-9A-Z]{6})?$")
RE_CDR = re.compile(r"cesi[oó]n(?:es)?\s+(?:del?\s+)?remate|cesi[oó]n de(?:l| la) adjudicaci[oó]n", re.I)
RE_VPO = re.compile(r"protecci[oó]n (?:oficial|p[uú]blica)|\bv\.?p\.?[op]\b", re.I)
RE_PROINDIVISO = re.compile(
    r"(?<!sin )proindivis|(?:participaci[oó]n(?:es)?|cuotas?|partes?|mitad) ind[ie]?v[ie]?sas?|nuda propiedad|"
    r"copropiedad|\b(?!100\b)\d{1,2}(?:[.,]\d+)?\s*%\s*(?:de la propiedad|del? (?:pleno )?dominio|del inmueble|del solar)",
    re.I,
)
RE_CUOTA = re.compile(r"(?<![\d.,/])(\d{1,2}(?:[.,]\d+)?)\s*%|(?<![\d/])(\d+\s*/\s*\d+)(?![\d/])|([¼½¾])")
RE_DISCARD_TYPE = re.compile(
    r"\b(?:garaje|plaza\s+de\s+garaje|aparcamiento|parking|trastero|amarre|bodega|cuarto\s+trastero)\b",
    re.I,
)

# Códigos INE oficiales de provincia (01..52) -> nombre canónico InvestorMAP
INE_PROVINCE_MAP: dict[int, str] = {
    1: "Álava",
    2: "Albacete",
    3: "Alicante",
    4: "Almería",
    5: "Ávila",
    6: "Badajoz",
    7: "Balears (Illes)",
    8: "Barcelona",
    9: "Burgos",
    10: "Cáceres",
    11: "Cádiz",
    12: "Castellón",
    13: "Ciudad Real",
    14: "Córdoba",
    15: "A Coruña",
    16: "Cuenca",
    17: "Girona",
    18: "Granada",
    19: "Guadalajara",
    20: "Gipuzkoa",
    21: "Huelva",
    22: "Huesca",
    23: "Jaén",
    24: "León",
    25: "Lleida",
    26: "La Rioja",
    27: "Lugo",
    28: "Madrid",
    29: "Málaga",
    30: "Murcia",
    31: "Navarra",
    32: "Ourense",
    33: "Asturias",
    34: "Palencia",
    35: "Las Palmas",
    36: "Pontevedra",
    37: "Salamanca",
    38: "Santa Cruz de Tenerife",
    39: "Cantabria",
    40: "Segovia",
    41: "Sevilla",
    42: "Soria",
    43: "Tarragona",
    44: "Teruel",
    45: "Toledo",
    46: "València",
    47: "Valladolid",
    48: "Bizkaia",
    49: "Zamora",
    50: "Zaragoza",
    51: "Ceuta",
    52: "Melilla",
}

PROVINCE_ALIASES: dict[str, str] = {
    "alicante": "Alicante",
    "alacant": "Alicante",
    "alicante alacant": "Alicante",
    "valencia": "València",
    "valencia valencia": "València",
    "castellon": "Castellón",
    "castello": "Castellón",
    "castellon castello": "Castellón",
    "illes balears": "Balears (Illes)",
    "balears illes": "Balears (Illes)",
    "baleares": "Balears (Illes)",
    "islas baleares": "Balears (Illes)",
    "a coruna": "A Coruña",
    "coruna a": "A Coruña",
    "la coruna": "A Coruña",
    "alava": "Álava",
    "araba": "Álava",
    "araba alava": "Álava",
    "bizkaia": "Bizkaia",
    "vizcaya": "Bizkaia",
    "gipuzkoa": "Gipuzkoa",
    "guipuzcoa": "Gipuzkoa",
    "la rioja": "La Rioja",
    "rioja la": "La Rioja",
    "las palmas": "Las Palmas",
    "palmas las": "Las Palmas",
    "santa cruz de tenerife": "Santa Cruz de Tenerife",
    "ourense": "Ourense",
    "orense": "Ourense",
    "girona": "Girona",
    "gerona": "Girona",
    "lleida": "Lleida",
    "lerida": "Lleida",
    "almeria": "Almería",
    "avila": "Ávila",
    "caceres": "Cáceres",
    "cadiz": "Cádiz",
    "cordoba": "Córdoba",
    "jaen": "Jaén",
    "leon": "León",
    "malaga": "Málaga",
    "asturias": "Asturias",
    "cantabria": "Cantabria",
    "madrid": "Madrid",
    "barcelona": "Barcelona",
    "sevilla": "Sevilla",
    "murcia": "Murcia",
    "zaragoza": "Zaragoza",
    "granada": "Granada",
    "tarragona": "Tarragona",
    "toledo": "Toledo",
    "pontevedra": "Pontevedra",
    "navarra": "Navarra",
    "huelva": "Huelva",
    "badajoz": "Badajoz",
    "ciudad real": "Ciudad Real",
    "valladolid": "Valladolid",
    "burgos": "Burgos",
    "salamanca": "Salamanca",
    "lugo": "Lugo",
    "albacete": "Albacete",
    "guadalajara": "Guadalajara",
    "huesca": "Huesca",
    "cuenca": "Cuenca",
    "segovia": "Segovia",
    "palencia": "Palencia",
    "teruel": "Teruel",
    "zamora": "Zamora",
    "soria": "Soria",
    "ceuta": "Ceuta",
    "melilla": "Melilla",
}


class Bloqueo(Exception):
    """Bloqueo HTTP 401/403/429 o WAF."""


class FalloRed(Exception):
    """Error de red pasajero."""


# ── Utilidades ───────────────────────────────────────────────────────────────

def now_utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def today_str() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")


def sin_tildes(t: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", t or "") if not unicodedata.combining(c)).lower()


def _norm_key(val: str | None) -> str:
    return re.sub(r"[^a-z0-9]+", " ", sin_tildes(val or "")).strip()


def normalize_province(raw: str | None, ine_code: Any = None) -> str:
    if ine_code is not None and str(ine_code).strip().isdigit():
        c = int(str(ine_code).strip())
        if c in INE_PROVINCE_MAP:
            return INE_PROVINCE_MAP[c]
    cleaned = (raw or "").strip()
    if not cleaned:
        return "España"
    key = _norm_key(cleaned)
    if key in PROVINCE_ALIASES:
        return PROVINCE_ALIASES[key]
    if "/" in cleaned:
        first_key = _norm_key(cleaned.split("/", 1)[0])
        if first_key in PROVINCE_ALIASES:
            return PROVINCE_ALIASES[first_key]
    return cleaned


def fmt_coma(v: float) -> str:
    return f"{v:.2f}".rstrip("0").rstrip(".").replace(".", ",")


def fmt_eur(n: int | float) -> str:
    return f"{int(round(float(n))):,}".replace(",", ".") + " €"


def safe_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        fv = float(str(val).replace(",", ".").strip())
        return int(round(fv))
    except (ValueError, TypeError):
        return None


def safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(str(val).replace(",", ".").strip())
    except (ValueError, TypeError):
        return None


def valid_spain_coords(lat: float | None, lng: float | None) -> tuple[float | None, float | None]:
    if lat is None or lng is None:
        return None, None
    if 27.0 <= lat <= 44.5 and -19.0 <= lng <= 5.0:
        return round(lat, 6), round(lng, 6)
    return None, None


def clean_summary(desc: str | None, fallback_parts: list[str], max_len: int = 260) -> str | None:
    if desc:
        txt = re.sub(r"\s+", " ", desc).strip()
        if len(txt) > max_len:
            return txt[: max_len - 1].rsplit(" ", 1)[0] + "…"
        return txt
    fb = " · ".join(p for p in fallback_parts if p)
    return fb[:max_len] if fb else None


def format_aliseda_agency(servicer: str | None, perimetro: str | None) -> str:
    s_low = sin_tildes(servicer or "")
    p_raw = (perimetro or "").strip()
    p_low = sin_tildes(p_raw)
    if "holapisos" in s_low or "anticipa" in s_low or "anticipa" in p_low:
        return "Aliseda · Anticipa"
    if "santander" in p_low:
        return "Aliseda · Santander"
    if "aliseda" in p_low or not p_raw:
        return "Aliseda"
    clean = re.sub(r",?\s*(?:S\.?A\.?U?\.?|S\.?L\.?U?\.?)\s*$", "", p_raw, flags=re.I).strip()
    if len(clean) > 26:
        clean = clean[:25].rsplit(" ", 1)[0].strip()
    return f"Aliseda · {clean}" if clean else "Aliseda"


# ── Cliente HTTP respetuoso con robots.txt ───────────────────────────────────

def reglas_robots(texto: str) -> list[tuple[str, bool]]:
    reglas: list[tuple[str, bool]] = []
    agentes: list[str] = []
    en_reglas = False
    for linea in texto.splitlines():
        linea = linea.split("#")[0].strip()
        if ":" not in linea:
            continue
        clave, valor = (x.strip() for x in linea.split(":", 1))
        clave = clave.lower()
        if clave == "user-agent":
            if en_reglas:
                agentes, en_reglas = [], False
            agentes.append(valor.lower())
        elif clave in ("allow", "disallow"):
            en_reglas = True
            if valor and any(a == "*" or a in "vigiareo" for a in agentes):
                reglas.append((valor, clave == "allow"))
    return reglas


def permitido(reglas: list[tuple[str, bool]], ruta: str) -> bool:
    mejor, ok = -1, True
    for patron, permite in reglas:
        fin = patron.endswith("$")
        cuerpo = patron.rstrip("$")
        rx = ".*".join(re.escape(x) for x in cuerpo.split("*")) + ("$" if fin else "")
        casa = re.match(rx, ruta) if patron.startswith(("/", "*")) else re.search(rx, ruta)
        if casa and (len(cuerpo) > mejor or (len(cuerpo) == mejor and permite)):
            mejor, ok = len(cuerpo), permite
    return ok


def decode_angular_state(html_txt: str) -> dict[str, Any] | None:
    m = RE_STATE.search(html_txt)
    if not m:
        return None
    raw = (
        m.group(1)
        .replace("&q;", '"')
        .replace("&a;", "&")
        .replace("&s;", "'")
        .replace("&l;", "<")
        .replace("&g;", ">")
    )
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else None
    except ValueError:
        return None


def parse_xml_locs(content: bytes) -> list[str]:
    root = ET.fromstring(content)
    out: list[str] = []
    for el in root:
        loc = next((c.text.strip() for c in el if c.tag.endswith("loc") and c.text), "")
        if loc:
            out.append(loc)
    return out


class Web:
    def __init__(self) -> None:
        self.s = requests.Session()
        contacto = f"; contacto: {CONTACTO}" if CONTACTO else ""
        self.s.headers.update(
            {
                "User-Agent": f"VigiaREO/1.0 (uso interno{contacto})",
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "es-ES,es;q=0.9",
            }
        )
        self.ultima = 0.0
        self.reglas: list[tuple[str, bool]] | None = None

    def _get(self, url: str) -> requests.Response:
        espera = self.ultima + PAUSA + random.uniform(0, PAUSA * 0.25) - time.monotonic()
        if espera > 0:
            time.sleep(espera)
        try:
            return self.s.get(url, timeout=40)
        finally:
            self.ultima = time.monotonic()

    def cargar_robots(self) -> str:
        last_err: Exception | None = None
        for intento in (1, 2, 3):
            try:
                r = self._get(BASE + "/robots.txt")
            except requests.RequestException as e:
                last_err = e
                if intento < 3:
                    wait_s = 6 * intento
                    print(f"[WEB][RETRY] robots.txt fallo red (intento {intento}/3), esperando {wait_s}s: {e}", flush=True)
                    time.sleep(wait_s)
                    continue
                raise FalloRed(f"No se pudo leer robots.txt tras 3 intentos: {e}") from e
            if r.status_code in (401, 403, 429):
                raise Bloqueo(f"robots.txt devolvió HTTP {r.status_code}")
            if r.status_code >= 500:
                if intento < 3:
                    wait_s = 6 * intento
                    print(f"[WEB][RETRY] robots.txt HTTP {r.status_code} (intento {intento}/3), esperando {wait_s}s", flush=True)
                    time.sleep(wait_s)
                    continue
                raise FalloRed(f"robots.txt devolvió HTTP {r.status_code}")
            self.reglas = reglas_robots(r.text if r.status_code == 200 else "")
            return r.text
        raise FalloRed(f"No se pudo leer robots.txt: {last_err}")

    def get(self, url_or_ruta: str) -> tuple[int, bytes, str]:
        if self.reglas is None:
            self.cargar_robots()
        if url_or_ruta.startswith("http"):
            url = url_or_ruta
            ruta = "/" + url.split("://", 1)[1].split("/", 1)[1] if "/" in url.split("://", 1)[1] else "/"
        else:
            ruta = url_or_ruta
            url = BASE + ruta
        if not permitido(self.reglas or [], ruta):
            raise Bloqueo(f"robots.txt prohíbe leer {ruta}")
        for intento in (1, 2, 3):
            try:
                r = self._get(url)
            except requests.RequestException as e:
                if intento == 3:
                    raise FalloRed(str(e)) from e
                time.sleep(PAUSA * (intento * 2))
                continue
            if r.status_code in (401, 403, 429):
                raise Bloqueo(f"HTTP {r.status_code} en {ruta}")
            if r.status_code == 404:
                return 404, b"", ""
            if r.status_code >= 500:
                if intento == 3:
                    raise FalloRed(f"HTTP {r.status_code} en {ruta}")
                time.sleep(PAUSA * (intento * 2))
                continue
            r.encoding = "utf-8"
            low = r.text[:4000].lower()
            if any(sig in low for sig in ("incapsula incident", "request unsuccessful", "attention required! | cloudflare", "access denied")):
                raise Bloqueo(f"WAF bloqueó el acceso en {ruta}")
            return r.status_code, r.content, r.text
        return 0, b"", ""


# ── Parsers de fichas REO y NPL ──────────────────────────────────────────────

def classify_reo_type(fk_tipo: int | None, fk_subtipo: int | None, h1_text: str, desc: str) -> tuple[str | None, str]:
    """Devuelve (categoria_bien | None si descartar, tipologia)."""
    h_low = sin_tildes(h1_text)
    if RE_DISCARD_TYPE.search(h_low):
        return None, "garaje"
    # Códigos de garaje/trastero frecuentes en Aliseda
    if fk_tipo in (2, 3, 12, 13) and any(k in h_low for k in ("garaje", "trastero", "aparcamiento", "parking")):
        return None, "garaje"

    if fk_tipo == 4 or any(k in h_low for k in ("nave ", "naves ", "industrial", "almacen")):
        return "nave", "nave"
    if any(k in h_low for k in ("suelo", "terreno", "parcela", "solar", "finca", "rustic", "urbano")):
        return "finca", "finca"
    if any(k in h_low for k in ("local", "oficina", "comercial", "edificio", "hotel", "restaurante", "bar ")):
        return "local", ("oficina" if "oficina" in h_low else "edificio" if "edificio" in h_low else "local")
    if fk_tipo == 10 or any(k in h_low for k in ("vivienda", "piso", "casa", "chalet", "atico", "duplex", "estudio", "apartamento", "adosad", "paread")):
        if "atico" in h_low or fk_subtipo == 35:
            return "vivienda", "penthouse"
        if "duplex" in h_low or fk_subtipo == 34:
            return "vivienda", "duplex"
        if "estudio" in h_low or fk_subtipo == 33:
            return "vivienda", "studio"
        if any(k in h_low for k in ("casa", "chalet", "adosad", "paread", "unifamiliar", "villa", "masia")) or fk_subtipo in (31, 32):
            return "vivienda", "chalet"
        return "vivienda", "flat"

    # Fallback por códigos si el H1 es genérico
    if fk_tipo == 6:
        return "finca", "finca"
    if fk_tipo in (5, 7, 8, 9):
        return "local", "local"
    if RE_DISCARD_TYPE.search(sin_tildes(desc[:140])):
        return None, "garaje"
    return "vivienda", "flat"


def parse_reo_page(html_txt: str, raw_id: str, url: str) -> tuple[dict[str, Any] | None, str]:
    """Parsea una ficha `/inmueble/{raw_id}`. Devuelve (payload_dict | None, status_reason)."""
    state = decode_angular_state(html_txt)
    if not state:
        return None, "ignored"

    prop_key = next((k for k in state.keys() if "get-property" in k), None)
    p = state.get(prop_key) if prop_key else None
    if not isinstance(p, dict):
        return None, "ignored"

    # Descartar particulares o inactivos
    if str(p.get("Particular") or "0") == "1" or str(p.get("Activo") or "1") == "0":
        return None, "ignored"

    h1_m = RE_H1.search(html_txt)
    h1_text = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h1_m.group(1)))).strip() if h1_m else ""

    desc_raw = p.get("Description") or ""
    if not desc_raw and isinstance(p.get("description"), dict):
        desc_raw = p["description"].get("Description") or ""
    desc = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", str(desc_raw)))).strip()

    fk_tipo = safe_int(p.get("FkTipo"))
    fk_subtipo = safe_int(p.get("FkSubtipo"))
    categoria_bien, tipologia = classify_reo_type(fk_tipo, fk_subtipo, h1_text, desc)
    if categoria_bien is None:
        return None, "ignored"

    op = p.get("operacion") if isinstance(p.get("operacion"), dict) else {}
    precio = safe_int(op.get("Precio"))
    if not precio or precio <= 0:
        return None, "no_price"
    precio_ant = safe_int(op.get("PrecioAnterior"))
    if precio_ant is not None and precio_ant <= precio:
        precio_ant = None

    addr = p.get("address") if isinstance(p.get("address"), dict) else {}
    provincia = normalize_province(None, addr.get("FkProvincia"))
    municipio = (str(addr.get("Ciudad") or "").strip() or "Sin municipio")[:120]
    tipo_via = str(addr.get("TipoVia") or "").strip()
    street = str(addr.get("StreetName") or "").strip()
    num = str(addr.get("StreetNumber") or "").strip()
    if num == "0":
        num = ""
    direccion = " ".join(x for x in (tipo_via, street, num) if x).strip()
    planta = str(addr.get("Planta") or addr.get("Piso") or "").strip() or None
    if planta and not re.search(r"[0-9A-Za-z]", planta):
        planta = None

    lat, lng = valid_spain_coords(safe_float(addr.get("Latitude")), safe_float(addr.get("Longitude")))

    # Superficie (construida, total o parcela para suelos)
    m2_raw = (
        safe_int(p.get("ConstructedArea"))
        or safe_int(p.get("SuperficieTotal"))
        or safe_int(p.get("UsableArea"))
        or safe_int(p.get("SupParcela"))
    )
    if not m2_raw and isinstance(p.get("suelonave"), dict):
        sn = p["suelonave"]
        m2_raw = safe_int(sn.get("SuperficieTerciario")) or safe_int(sn.get("SupParcelaTerc"))
    if not m2_raw and isinstance(p.get("comercial"), dict):
        cm = p["comercial"]
        m2_raw = safe_int(cm.get("SuperficieTerciario")) or safe_int(cm.get("SuperficieParcela"))
    m2 = m2_raw if (m2_raw and m2_raw > 0) else None

    viv = p.get("vivienda") if isinstance(p.get("vivienda"), dict) else {}
    hab = safe_int(viv.get("Bedrooms") if viv.get("Bedrooms") is not None else p.get("Bedrooms"))
    banos = safe_int(viv.get("Bathrooms") if viv.get("Bathrooms") is not None else p.get("Bathrooms"))
    if categoria_bien != "vivienda":
        hab = None
        banos = None
    ascensor_raw = viv.get("Ascensor") if viv.get("Ascensor") is not None else p.get("Ascensor")
    ascensor = True if str(ascensor_raw) == "1" else (False if str(ascensor_raw) == "0" and categoria_bien == "vivienda" else None)

    # Posesión / ocupación / alquiler
    posesion_raw = str(p.get("posesion") or "").strip()
    sit_esp = str(p.get("situacionEspecial") or "").strip()
    est_alq = str(p.get("estadoAlquiler") or "").strip()
    precio_alq = str(p.get("PrecioAlquiler") or "").strip()
    fin_alq = str(p.get("FechaFinContratoAlquiler") or "").strip()

    pos_low = sin_tildes(f"{posesion_raw} {sit_esp}")
    alq_low = sin_tildes(est_alq)
    is_cdr = bool(RE_CDR.search(f"{sit_esp} {desc}"))
    is_alquilado = (
        ("alquilad" in alq_low or "arrendad" in alq_low or "alquilad" in pos_low)
        and "solo venta" not in alq_low
    ) or bool(precio_alq and precio_alq != "0")
    is_ocupado = any(k in pos_low for k in ("okupad", "ocupad", "sin posesi", "ilegal")) or (
        "situacion" in pos_low and not is_alquilado
    )

    if is_cdr:
        subtipo = "cesion_remate"
        ocupacion_det = "cesión de remate"
    elif is_alquilado:
        subtipo = "reo_libre"
        ocupacion_det = (
            "alquilado"
            + (f" por {precio_alq} €/mes" if precio_alq and precio_alq != "0" else "")
            + (f", contrato hasta {fin_alq}" if fin_alq else "")
        )
    elif is_ocupado:
        subtipo = "ocupada"
        ocupacion_det = "ocupado sin posesión" if any(k in pos_low for k in ("okupad", "ocupad", "sin posesi")) else (sit_esp or "en situación especial")
    else:
        subtipo = "reo_libre"
        ocupacion_det = None

    # Proindiviso + cuota %
    suelonave = p.get("suelonave") if isinstance(p.get("suelonave"), dict) else {}
    pct_tit = safe_float(suelonave.get("PorcentajeTitularidad"))
    es_proindiviso = (
        str(p.get("Proindiviso") or "0") == "1"
        or (pct_tit is not None and 0 < pct_tit < 100)
        or bool(RE_PROINDIVISO.search(desc))
    )
    proindiviso_cuota: str | None = None
    if es_proindiviso:
        if pct_tit is not None and 0 < pct_tit < 100:
            proindiviso_cuota = f"{fmt_coma(pct_tit)} %"
        else:
            m_part = RE_PROINDIVISO.search(desc)
            if m_part:
                mc = RE_CUOTA.search(desc[max(0, m_part.start() - 15) : m_part.end() + 45])
                if mc:
                    if mc.group(1):
                        proindiviso_cuota = f"{fmt_coma(float(mc.group(1).replace(',', '.')))} %"
                    else:
                        proindiviso_cuota = re.sub(r"\s", "", mc.group(2) or mc.group(3) or "") or None

    es_vpo = bool(RE_VPO.search(desc))

    cat = re.sub(r"\s", "", str(p.get("RefCatastral") or "")).upper()
    ref_catastral = cat if RE_CATASTRO.fullmatch(cat) else None

    # Fotos HD
    fotos: list[str] = []
    if isinstance(p.get("imagenes"), list):
        for img in p["imagenes"]:
            u = img.get("Uri") if isinstance(img, dict) else None
            if isinstance(u, str) and u.startswith("https://") and u not in fotos:
                fotos.append(u)
    main_img = p.get("Imagen")
    if isinstance(main_img, str) and main_img.startswith("https://") and main_img not in fotos:
        fotos.insert(0, main_img)

    agencia = format_aliseda_agency(p.get("servicer"), p.get("perimetro"))
    titulo = (h1_text or f"{categoria_bien.capitalize()} en {municipio}")[:300]

    # Descripción enriquecida
    desc_parts = [desc] if desc else []
    meta_bits: list[str] = []
    if p.get("perimetro"):
        meta_bits.append(f"Cartera: {p['perimetro']}")
    if posesion_raw:
        meta_bits.append(f"Posesión: {posesion_raw}")
    if op.get("PorcentajeOferta"):
        meta_bits.append(f"Margen oferta orientativo: {op['PorcentajeOferta']}")
    if p.get("EnergyRating"):
        meta_bits.append(f"CEE: {p['EnergyRating']}")
    if p.get("UrlTourVirtual"):
        meta_bits.append(f"Tour virtual: {p['UrlTourVirtual']}")
    meta_bits.append(f"Ref. Aliseda: {raw_id}")
    desc_parts.append(" | ".join(meta_bits))
    descripcion_completa = "\n\n".join(desc_parts)[:6000]

    return {
        "idealista_id": f"aliseda-{raw_id.lower()}",
        "referencia_externa": raw_id,
        "url_anuncio": url,
        "titulo": titulo,
        "subtipo_operacion": subtipo,
        "categoria_bien": categoria_bien,
        "tipologia": tipologia,
        "provincia": provincia,
        "municipio": municipio,
        "direccion_aprox": (direccion or titulo)[:220],
        "lat": lat,
        "lng": lng,
        "precio_actual": precio,
        "precio_ant_portal": precio_ant,
        "m2": m2,
        "habitaciones": hab,
        "banos": banos,
        "planta": planta,
        "ascensor": ascensor,
        "nombre_agencia": agencia,
        "nombre_contacto": str(p.get("nombreGestorVentaDigital") or "").strip()[:120] or None,
        "referencia_catastral": ref_catastral,
        "fotos": fotos[:25],
        "descripcion_completa": descripcion_completa,
        "resumen_base": desc,
        "es_proindiviso": es_proindiviso,
        "proindiviso_cuota": proindiviso_cuota,
        "es_vpo": es_vpo,
        "estado_ocupacion_detalle": ocupacion_det,
    }, "imported"


def classify_npl_type(typ_es: str, sub_es: str) -> tuple[str | None, str]:
    txt = sin_tildes(f"{typ_es} {sub_es}")
    if RE_DISCARD_TYPE.search(txt):
        return None, "garaje"
    if any(k in txt for k in ("nave", "industrial", "almacen")):
        return "nave", "nave"
    if any(k in txt for k in ("suelo", "terreno", "parcela", "solar", "finca", "rustic")):
        return "finca", "finca"
    if any(k in txt for k in ("local", "oficina", "terciario", "comercial", "edificio", "hotel")):
        return "local", ("oficina" if "oficina" in txt else "local")
    if "atico" in txt:
        return "vivienda", "penthouse"
    if "duplex" in txt:
        return "vivienda", "duplex"
    if any(k in txt for k in ("casa", "chalet", "unifamiliar", "adosad", "paread")):
        return "vivienda", "chalet"
    return "vivienda", "flat"


def parse_npl_page(html_txt: str, loan_id: str, url: str) -> tuple[dict[str, Any] | None, str]:
    """Parsea una ficha `/npl/{loan_id}` (Compra de Deuda / NPL Anticipa-Aliseda)."""
    state = decode_angular_state(html_txt)
    if not state:
        return None, "ignored"

    loan_key = next((k for k in state.keys() if "/api/loan/loan" in k), None)
    loan_wrap = state.get(loan_key) if loan_key else None
    arr = loan_wrap.get("data") if isinstance(loan_wrap, dict) else None
    if not isinstance(arr, list) or not arr or not isinstance(arr[0], dict):
        return None, "ignored"
    loan = arr[0]
    if loan.get("status") is False:
        return None, "ignored"

    cs = loan.get("cardSummary") if isinstance(loan.get("cardSummary"), dict) else {}
    typs = cs.get("typologies") if isinstance(cs.get("typologies"), list) else []
    typ_es = ""
    if typs and isinstance(typs[0], dict):
        typ_es = str(((typs[0].get("labels") or {}).get("es")) or "")
    sub_es = str((((cs.get("subtypology") or {}).get("labels") or {}).get("es")) or "")

    categoria_bien, tipologia = classify_npl_type(typ_es, sub_es)
    if categoria_bien is None:
        return None, "ignored"

    loan_price = safe_int(loan.get("loanPrice"))
    approx_debt = safe_int(loan.get("approximateDebt"))
    appraisal = safe_int(loan.get("appraisalValue"))
    precio_ref = loan_price if (loan_price and loan_price > 0) else approx_debt
    if not precio_ref or precio_ref <= 0:
        return None, "no_price"

    provincia = normalize_province(cs.get("province"))
    municipio = (str(cs.get("municipality") or "").strip() or "Sin municipio")[:120]
    road = str((cs.get("roadType") or {}).get("es") or "").strip() if isinstance(cs.get("roadType"), dict) else ""
    street = str(cs.get("streetName") or "").strip()
    num = str(cs.get("addressNumber") or "").strip()
    direccion = " ".join(x for x in (road, street, num) if x).strip()

    lat, lng = None, None
    locs = cs.get("locations") if isinstance(cs.get("locations"), list) else []
    if locs and isinstance(locs[0], dict):
        lat, lng = valid_spain_coords(safe_float(locs[0].get("latitude")), safe_float(locs[0].get("longitude")))

    # Colateral extra (coordenadas / fotos)
    coll_key = next((k for k in state.keys() if "/api/paragraph/loan_collateral" in k), None)
    coll_wrap = state.get(coll_key) if coll_key else None
    coll_arr = coll_wrap.get("data") if isinstance(coll_wrap, dict) else []
    if (lat is None or lng is None) and coll_arr:
        gf = ((coll_arr[0].get("collateral") or {}).get("geofield") or {}) if isinstance(coll_arr[0], dict) else {}
        lat, lng = valid_spain_coords(safe_float(gf.get("lat")), safe_float(gf.get("lon")))

    m2 = safe_int(cs.get("floorArea")) or safe_int(cs.get("plotArea"))
    if m2 is not None and m2 <= 0:
        m2 = None

    fotos: list[str] = []
    for src_list in (loan.get("images"), [loan.get("staticMap")]):
        if isinstance(src_list, list):
            for u in src_list:
                if isinstance(u, str) and u.startswith("https://") and u not in fotos:
                    fotos.append(u)

    portfolio = str(loan.get("portfolio") or "NPL Aliseda").strip()
    agencia = f"Aliseda · {portfolio}" if "aliseda" not in portfolio.lower() else portfolio
    debtor_es = "Particular" if str(loan.get("debtorType") or "").lower() == "individual" else "Empresa / Jurídica"
    col_cnt = safe_int(loan.get("collateralsCount")) or 1
    year = str(cs.get("constructionYear") or "").strip()

    tipo_label = sub_es or typ_es or categoria_bien.capitalize()
    titulo = f"NPL Compra de Deuda · {tipo_label} en {direccion or municipio}, {municipio}"[:300]

    precio_nota = (
        f"Precio orientativo del crédito: {fmt_eur(loan_price)}."
        if loan_price and loan_price > 0
        else f"Precio a ofertar al servicer (se muestra la deuda aproximada como referencia: {fmt_eur(precio_ref)})."
    )
    desc_lines = [
        f"Operación de COMPRA DE DEUDA HIPOTECARIA (NPL) gestionada por {agencia}.",
        precio_nota,
        f"Deuda aproximada: {fmt_eur(approx_debt)}" if approx_debt else "",
        f"Valor de tasación garantía: {fmt_eur(appraisal)}" if appraisal else "",
        f"Garantía principal: {tipo_label}"
        + (f" de {m2} m²" if m2 else "")
        + (f" (año {year})" if year else "")
        + (f" en {direccion}, {municipio} ({provincia})" if direccion else f" en {municipio} ({provincia})")
        + (f" · {col_cnt} colaterales en garantía." if col_cnt > 1 else "."),
        f"Tipo de deudor: {debtor_es} | Ref. Préstamo Aliseda: {loan_id}",
    ]
    descripcion_completa = "\n".join(x for x in desc_lines if x)[:6000]
    resumen_base = (
        f"NPL Compra de Deuda · Deuda aprox. {fmt_eur(approx_debt) if approx_debt else fmt_eur(precio_ref)}"
        + (f" · Tasación {fmt_eur(appraisal)}" if appraisal else "")
        + " · Precio a ofertar"
    )

    return {
        "idealista_id": f"aliseda-npl-{loan_id}",
        "referencia_externa": f"NPL-{loan_id}",
        "url_anuncio": url,
        "titulo": titulo,
        "subtipo_operacion": "deuda_credito",
        "categoria_bien": categoria_bien,
        "tipologia": tipologia,
        "provincia": provincia,
        "municipio": municipio,
        "direccion_aprox": (direccion or municipio)[:220],
        "lat": lat,
        "lng": lng,
        "precio_actual": precio_ref,
        "precio_ant_portal": None,
        "m2": m2,
        "habitaciones": None,
        "banos": None,
        "planta": None,
        "ascensor": None,
        "nombre_agencia": agencia[:80],
        "nombre_contacto": None,
        "referencia_catastral": None,
        "fotos": fotos[:10],
        "descripcion_completa": descripcion_completa,
        "resumen_base": resumen_base,
        "es_proindiviso": False,
        "proindiviso_cuota": None,
        "es_vpo": False,
        "estado_ocupacion_detalle": "compra de deuda (NPL)",
    }, "imported"


# ── Helpers Supabase ─────────────────────────────────────────────────────────

def supabase_headers() -> dict[str, str]:
    headers = {
        "apikey": SUPABASE_KEY,
        "Content-Type": "application/json",
    }
    if SUPABASE_KEY.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {SUPABASE_KEY}"
    return headers


def _supabase_get_with_retry(url: str, headers: dict[str, str], params: dict[str, str], timeout: int = 45) -> requests.Response:
    last_err: Exception | None = None
    for intento in (1, 2, 3, 4):
        try:
            resp = requests.get(url, headers=headers, params=params, timeout=timeout)
        except requests.RequestException as e:
            last_err = e
            if intento < 4:
                wait_s = 3 * intento
                print(f"[SUPABASE][RETRY] Error red GET (intento {intento}/4), esperando {wait_s}s: {e}", flush=True)
                time.sleep(wait_s)
                continue
            raise
        if resp.status_code in (429, 500, 502, 503, 504) and intento < 4:
            wait_s = 4 * intento
            print(f"[SUPABASE][RETRY] HTTP {resp.status_code} GET (intento {intento}/4), esperando {wait_s}s", flush=True)
            time.sleep(wait_s)
            continue
        return resp
    if last_err:
        raise last_err
    raise RuntimeError("Fallo inesperado en _supabase_get_with_retry")


def fetch_existing_aliseda() -> dict[str, dict[str, Any]]:
    existing: dict[str, dict[str, Any]] = {}
    offset = 0
    step = 500
    while True:
        resp = _supabase_get_with_retry(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={
                "portal": "eq.aliseda",
                "order": "id.asc",
                "select": (
                    "idealista_id,subtipo_operacion,precio_actual,precio_inicial,precio_anterior,"
                    "bajada_pct,bajada_eur,num_bajadas,price_history,estado,first_seen_at,"
                    "descripcion_completa,referencia_catastral,nombre_agencia"
                ),
            },
            timeout=45,
        )
        if resp.status_code == 416:
            break
        resp.raise_for_status()
        rows = resp.json()
        if not rows:
            break
        for r in rows:
            existing[str(r["idealista_id"])] = r
        if len(rows) < step:
            break
        offset += step
    return existing


def fetch_aliseda_seen() -> dict[str, str]:
    seen: dict[str, str] = {}
    offset = 0
    step = 1000
    while True:
        resp = _supabase_get_with_retry(
            f"{SUPABASE_URL}/rest/v1/aliseda_seen",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={"select": "ref,status", "order": "ref.asc"},
            timeout=45,
        )
        if resp.status_code == 416:
            break
        resp.raise_for_status()
        rows = resp.json()
        if not rows:
            break
        for r in rows:
            if r.get("ref"):
                seen[str(r["ref"])] = str(r.get("status") or "imported")
        if len(rows) < step:
            break
        offset += step
    return seen


def upsert_aliseda_seen(records: list[dict[str, Any]]) -> int:
    if not records:
        return 0
    fallback_now = now_utc_iso()
    dedup: dict[str, dict[str, Any]] = {}
    for r in records:
        ref = str(r["ref"])
        dedup[ref] = {
            "ref": ref,
            "kind": str(r.get("kind") or "reo"),
            "status": str(r.get("status") or "imported"),
            "last_seen_at": str(r.get("last_seen_at") or fallback_now),
        }
    items = list(dedup.values())
    total = 0
    headers = {**supabase_headers(), "Prefer": "resolution=merge-duplicates,return=minimal"}
    for i in range(0, len(items), 500):
        chunk = items[i : i + 500]
        resp = requests.post(
            f"{SUPABASE_URL}/rest/v1/aliseda_seen",
            headers=headers,
            params={"on_conflict": "ref"},
            json=chunk,
            timeout=45,
        )
        if not resp.ok:
            raise RuntimeError(f"Error UPSERT aliseda_seen lote {i}: HTTP {resp.status_code} {resp.text[:240]}")
        total += len(chunk)
    return total


def build_upsert_row(parsed: dict[str, Any], prev: dict[str, Any] | None) -> tuple[dict[str, Any], bool, bool]:
    """Construye una fila lista para UPSERT en `public.granja_ocupadas`. Devuelve (row, es_nueva, es_bajada)."""
    now_iso = now_utc_iso()
    today = today_str()

    precio_int = int(parsed["precio_actual"])
    former_portal = parsed.get("precio_ant_portal")
    m2_int = int(parsed["m2"]) if parsed.get("m2") else None
    precio_m2 = int(round(precio_int / m2_int)) if m2_int and m2_int > 0 else None

    es_nueva = prev is None
    es_bajada = False

    if prev is None:
        precio_inicial = int(former_portal) if (former_portal and former_portal > precio_int) else precio_int
        bajada_eur = max(0, precio_inicial - precio_int)
        bajada_pct = round(((precio_inicial - precio_int) / precio_inicial) * 100.0, 2) if precio_inicial > precio_int else 0.0
        num_bajadas = 1 if bajada_eur > 0 else 0
        es_bajada = bajada_eur > 0
        history: list[dict[str, Any]] = []
        if former_portal and former_portal > precio_int:
            history.append({"date": today, "price": int(former_portal), "source": "aliseda_former"})
        history.append({"date": today, "price": precio_int})
        precio_anterior = int(former_portal) if (former_portal and former_portal > precio_int) else None
        first_seen_at = now_iso
    else:
        prev_actual = int(prev["precio_actual"])
        prev_inicial = int(prev.get("precio_inicial") or prev_actual)
        precio_anterior = int(prev["precio_anterior"]) if prev.get("precio_anterior") is not None else None
        num_bajadas = int(prev.get("num_bajadas") or 0)
        history = list(prev.get("price_history") or [])

        if former_portal and former_portal > prev_inicial:
            prev_inicial = int(former_portal)
            if precio_anterior is None:
                precio_anterior = int(former_portal)

        if precio_int != prev_actual:
            if precio_int < prev_actual:
                num_bajadas += 1
                es_bajada = True
                precio_anterior = prev_actual
            if precio_int > prev_inicial:
                prev_inicial = precio_int
            history.append({"date": today, "price": precio_int})

        bajada_eur = max(0, prev_inicial - precio_int)
        bajada_pct = round(((prev_inicial - precio_int) / prev_inicial) * 100.0, 2) if prev_inicial > precio_int else 0.0
        precio_inicial = prev_inicial
        first_seen_at = prev.get("first_seen_at") or now_iso

    fotos = parsed.get("fotos") or []
    resumen_clave = clean_summary(
        parsed.get("resumen_base"),
        [
            parsed["nombre_agencia"],
            parsed["categoria_bien"].capitalize(),
            (parsed.get("estado_ocupacion_detalle") or "").capitalize(),
            f"PROINDIVISO {parsed['proindiviso_cuota']}".strip() if parsed.get("es_proindiviso") else "",
            "VPO" if parsed.get("es_vpo") else "",
        ],
    )

    row = {
        "idealista_id": parsed["idealista_id"],
        "portal": "aliseda",
        "url_anuncio": parsed["url_anuncio"],
        "titulo": parsed["titulo"],
        "subtipo_operacion": parsed["subtipo_operacion"],
        "categoria_bien": parsed["categoria_bien"],
        "tipologia": parsed["tipologia"],
        "provincia": parsed["provincia"],
        "municipio": parsed["municipio"],
        "distrito": None,
        "barrio": None,
        "direccion_aprox": parsed["direccion_aprox"],
        "lat": parsed["lat"],
        "lng": parsed["lng"],
        "precio_actual": precio_int,
        "precio_inicial": int(precio_inicial),
        "precio_anterior": precio_anterior,
        "bajada_pct": bajada_pct,
        "bajada_eur": int(bajada_eur),
        "num_bajadas": int(num_bajadas),
        "price_history": history[-20:],
        "m2": m2_int,
        "precio_m2": precio_m2,
        "habitaciones": int(parsed["habitaciones"]) if parsed.get("habitaciones") is not None else None,
        "banos": int(parsed["banos"]) if parsed.get("banos") is not None else None,
        "planta": parsed.get("planta"),
        "ascensor": parsed.get("ascensor"),
        "exterior": None,
        "tipo_anunciante": "profesional",
        "nombre_agencia": parsed["nombre_agencia"],
        "nombre_contacto": parsed.get("nombre_contacto"),
        "telefono_contacto": None,
        "referencia_externa": parsed["referencia_externa"],
        "referencia_catastral": parsed.get("referencia_catastral"),
        "thumbnail_url": fotos[0] if fotos else None,
        "imagenes": [{"url": u} for u in fotos],
        "resumen_clave": resumen_clave,
        "descripcion_completa": parsed["descripcion_completa"],
        "es_proindiviso": bool(parsed.get("es_proindiviso")),
        "proindiviso_cuota": parsed.get("proindiviso_cuota"),
        "es_vpo": bool(parsed.get("es_vpo")),
        "estado_ocupacion_detalle": parsed.get("estado_ocupacion_detalle"),
        "estado": "activa",
        "first_seen_at": first_seen_at,
        "last_seen_at": now_iso,
        "updated_at": now_iso,
    }
    return row, es_nueva, es_bajada


def upsert_batches(rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    dedup = {r["idealista_id"]: r for r in rows}
    items = list(dedup.values())
    total = 0
    headers = {**supabase_headers(), "Prefer": "resolution=merge-duplicates,return=minimal"}
    for i in range(0, len(items), BATCH_SIZE):
        batch = items[i : i + BATCH_SIZE]
        resp = requests.post(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers=headers,
            params={"on_conflict": "idealista_id"},
            json=batch,
            timeout=45,
        )
        if not resp.ok:
            raise RuntimeError(f"Error UPSERT granja_ocupadas lote {i}: HTTP {resp.status_code} {resp.text[:300]}")
        total += len(batch)
    return total


def log_run(
    mode: str,
    status: str,
    total_recibidos: int,
    nuevas: int,
    actualizadas: int,
    bajadas_detectadas: int,
    retiradas: int,
    duracion_seg: float,
    started_at: str,
    notas: str | None = None,
) -> None:
    if not SUPABASE_KEY:
        return
    try:
        requests.post(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas_runs",
            headers={**supabase_headers(), "Prefer": "return=minimal"},
            json={
                "mode": mode,
                "actor_id": "aliseda-direct",
                "status": status,
                "total_recibidos": total_recibidos,
                "nuevas": nuevas,
                "actualizadas": actualizadas,
                "bajadas_detectadas": bajadas_detectadas,
                "retiradas": retiradas,
                "coste_usd": 0.0,
                "duracion_seg": round(duracion_seg, 1),
                "notas": notas[:400] if notas else None,
                "started_at": started_at,
                "finished_at": now_utc_iso(),
            },
            timeout=20,
        )
    except Exception as exc:
        print(f"[WARN] No se pudo registrar log en granja_ocupadas_runs: {exc}", flush=True)


# ── Modos principales (probe + sync REO/NPL vía sitemap) ─────────────────────

def run_probe() -> int:
    print("=========================================================================")
    print("InvestorMAP · PROBE SOLO LECTURA DE ALISEDA (GitHub Actions)")
    print("=========================================================================")
    web = Web()
    web.cargar_robots()
    _, c_idx, _ = web.get("/sitemap-index-aliseda.xml")
    reo_sms = [u for u in parse_xml_locs(c_idx) if "sitemap-inmuebles-aliseda-es-" in u]
    total_reo = 0
    for sm in reo_sms:
        _, c_sm, _ = web.get(sm)
        total_reo += len(parse_xml_locs(c_sm))
    _, c_ln, _ = web.get("/sitemap-loans.xml")
    total_npl = len(parse_xml_locs(c_ln))
    print(f"PROBE ALISEDA OK | REOs sitemap: {total_reo} | NPLs sitemap: {total_npl}", flush=True)
    return 0


def run_sync(operation: str, max_details: int, dry_run: bool) -> int:
    started_at = now_utc_iso()
    t0 = time.time()

    if not dry_run and not SUPABASE_KEY:
        print("[ERROR] Falta SUPABASE_SERVICE_KEY en variables de entorno.", flush=True)
        return 1

    want_reo = operation in ("reo", "both")
    want_npl = operation in ("npl", "both")

    print("=" * 72, flush=True)
    print(f"  InvestorMAP — Aliseda Sitemap Directo ({operation.upper()} · Coste Apify: $0.00)", flush=True)
    print(f"  REO={'SÍ' if want_reo else 'NO'} | NPL={'SÍ' if want_npl else 'NO'} | max_details={max_details}", flush=True)
    print("=" * 72, flush=True)

    web = Web()
    blocked_msg: str | None = None
    reo_urls: list[tuple[str, str]] = []  # (raw_id, url)
    npl_urls: list[tuple[str, str]] = []  # (loan_id, url)

    try:
        web.cargar_robots()
        if want_reo:
            _, c_idx, _ = web.get("/sitemap-index-aliseda.xml")
            reo_sms = [u for u in parse_xml_locs(c_idx) if "sitemap-inmuebles-aliseda-es-" in u]
            for sm in reo_sms:
                _, c_sm, _ = web.get(sm)
                for u in parse_xml_locs(c_sm):
                    if "/inmueble/" in u:
                        raw_id = u.rstrip("/").split("/inmueble/", 1)[1].split("?", 1)[0]
                        if raw_id:
                            reo_urls.append((raw_id, u))
            print(f"[SITEMAP] REOs activos en Aliseda: {len(reo_urls)}", flush=True)

        if want_npl:
            _, c_ln, _ = web.get("/sitemap-loans.xml")
            for u in parse_xml_locs(c_ln):
                if "/npl/" in u:
                    loan_id = u.rstrip("/").split("/npl/", 1)[1].split("?", 1)[0]
                    if loan_id:
                        npl_urls.append((loan_id, u))
            print(f"[SITEMAP] NPLs activos en Aliseda: {len(npl_urls)}", flush=True)
    except (Bloqueo, FalloRed) as e:
        msg = f"Error descargando sitemaps de Aliseda: {e}"
        print(f"[ERROR] {msg}", flush=True)
        if not dry_run:
            log_run(f"aliseda_{operation}", "error", 0, 0, 0, 0, 0, time.time() - t0, started_at, msg)
        return 2

    existing_map = {} if dry_run else fetch_existing_aliseda()
    seen_map = {} if dry_run else fetch_aliseda_seen()
    print(
        f"[SUPABASE] Aliseda previos en Radar: {len(existing_map)} | Caché aliseda_seen: {len(seen_map)}",
        flush=True,
    )

    now_iso = now_utc_iso()
    retiradas = 0

    # 1. Retirada automática de REOs/NPLs desaparecidos de su sitemap oficial
    if not dry_run:
        to_retire_iids: list[str] = []
        retired_seen: list[dict[str, Any]] = []

        if want_reo and len(reo_urls) >= 500:
            active_reo_iids = {f"aliseda-{rid.lower()}" for rid, _ in reo_urls}
            prev_active_reos = [
                iid for iid, r in existing_map.items()
                if r.get("estado") == "activa" and not iid.startswith("aliseda-npl-")
            ]
            vanished_reos = [iid for iid in prev_active_reos if iid not in active_reo_iids]
            if vanished_reos:
                if len(prev_active_reos) > 100 and len(vanished_reos) > len(prev_active_reos) * 0.35:
                    print(f"[GUARD] Retirada REO anómala ({len(vanished_reos)}/{len(prev_active_reos)}); omitida.", flush=True)
                else:
                    to_retire_iids.extend(vanished_reos)
                    for iid in vanished_reos:
                        retired_seen.append({"ref": f"reo:{iid.replace('aliseda-', '', 1)}", "kind": "reo", "status": "retired", "last_seen_at": now_iso})

        if want_npl and len(npl_urls) >= 500:
            active_npl_iids = {f"aliseda-npl-{lid}" for lid, _ in npl_urls}
            prev_active_npls = [
                iid for iid, r in existing_map.items()
                if r.get("estado") == "activa" and iid.startswith("aliseda-npl-")
            ]
            vanished_npls = [iid for iid in prev_active_npls if iid not in active_npl_iids]
            if vanished_npls:
                if len(prev_active_npls) > 100 and len(vanished_npls) > len(prev_active_npls) * 0.35:
                    print(f"[GUARD] Retirada NPL anómala ({len(vanished_npls)}/{len(prev_active_npls)}); omitida.", flush=True)
                else:
                    to_retire_iids.extend(vanished_npls)
                    for iid in vanished_npls:
                        retired_seen.append({"ref": f"npl:{iid.replace('aliseda-npl-', '', 1)}", "kind": "npl", "status": "retired", "last_seen_at": now_iso})

        if to_retire_iids:
            for i in range(0, len(to_retire_iids), 100):
                chunk = to_retire_iids[i : i + 100]
                resp = requests.patch(
                    f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
                    headers={**supabase_headers(), "Prefer": "return=minimal"},
                    params={"idealista_id": f"in.({','.join(chunk)})"},
                    json={"estado": "retirada", "updated_at": now_iso},
                    timeout=30,
                )
                if resp.ok:
                    retiradas += len(chunk)
            upsert_aliseda_seen(retired_seen)
            print(f"[CLEANUP] {retiradas} activos Aliseda vendidos/retirados automáticamente.", flush=True)

    # 2. Seleccionar cola de fichas pendientes (novedades + existentes Apify sin enriquecer)
    pending_reos: list[tuple[int, str, str]] = []  # (priority, raw_id, url)
    for raw_id, u in reo_urls:
        ref_key = f"reo:{raw_id.lower()}"
        iid = f"aliseda-{raw_id.lower()}"
        prev = existing_map.get(iid)
        if ref_key in seen_map:
            # Si ya está en caché, solo re-leer si es uno de los 169 Apify antiguos sin descripción directa
            if prev and not prev.get("descripcion_completa"):
                pending_reos.append((0, raw_id, u))
            continue
        # Prioridad 0: los que ya estaban en Supabase (enriquecer primero); 1: nuevos del sitemap
        prio = 0 if prev else 1
        pending_reos.append((prio, raw_id, u))

    pending_reos.sort(key=lambda x: x[0])

    pending_npls: list[tuple[str, str]] = []
    for loan_id, u in npl_urls:
        ref_key = f"npl:{loan_id}"
        if ref_key not in seen_map:
            pending_npls.append((loan_id, u))

    print(
        f"[PENDIENTES] REOs por leer: {len(pending_reos)} | NPLs por leer: {len(pending_npls)}",
        flush=True,
    )

    cap = max_details if max_details > 0 else 250
    queue: list[tuple[str, str, str]] = []  # (kind, id, url)
    if want_reo and want_npl:
        reo_quota = int(cap * 0.65)
        npl_quota = cap - reo_quota
        take_reos = pending_reos[:reo_quota]
        take_npls = pending_npls[:npl_quota]
        # Si a uno le sobra cuota, se la damos al otro
        if len(take_reos) < reo_quota:
            take_npls = pending_npls[: cap - len(take_reos)]
        elif len(take_npls) < npl_quota:
            take_reos = pending_reos[: cap - len(take_npls)]
        queue.extend(("reo", rid, u) for _, rid, u in take_reos)
        queue.extend(("npl", lid, u) for lid, u in take_npls)
    elif want_reo:
        queue.extend(("reo", rid, u) for _, rid, u in pending_reos[:cap])
    elif want_npl:
        queue.extend(("npl", lid, u) for lid, u in pending_npls[:cap])

    print(f"[COLA] Procesando {len(queue)} fichas en esta tanda (pausa respetuosa {PAUSA}s)...", flush=True)

    checkpoint_rows: list[dict[str, Any]] = []
    checkpoint_seen: list[dict[str, Any]] = []
    nuevas = 0
    actualizadas = 0
    bajadas = 0
    total_upserted = 0
    ignored_cnt = 0
    reos_ok = 0
    npls_ok = 0

    for idx, (kind, item_id, url) in enumerate(queue, start=1):
        ref_key = f"reo:{item_id.lower()}" if kind == "reo" else f"npl:{item_id}"
        try:
            st, _, html_txt = web.get(url)
            if st == 404 or not html_txt:
                ignored_cnt += 1
                checkpoint_seen.append({"ref": ref_key, "kind": kind, "status": "ignored", "last_seen_at": now_iso})
            else:
                if kind == "reo":
                    parsed, reason = parse_reo_page(html_txt, item_id, url)
                else:
                    parsed, reason = parse_npl_page(html_txt, item_id, url)

                if parsed is None:
                    ignored_cnt += 1
                    checkpoint_seen.append({"ref": ref_key, "kind": kind, "status": reason, "last_seen_at": now_iso})
                else:
                    prev = existing_map.get(parsed["idealista_id"])
                    row, es_nueva, es_bajada = build_upsert_row(parsed, prev)
                    checkpoint_rows.append(row)
                    checkpoint_seen.append({"ref": ref_key, "kind": kind, "status": "imported", "last_seen_at": now_iso})
                    if es_nueva:
                        nuevas += 1
                    else:
                        actualizadas += 1
                    if es_bajada:
                        bajadas += 1
                    if kind == "reo":
                        reos_ok += 1
                    else:
                        npls_ok += 1

            if idx == 1 or idx % 15 == 0 or idx == len(queue):
                print(
                    f"  [PROGRESO] {idx}/{len(queue)} -> REOs={reos_ok} | NPLs={npls_ok} | descartados={ignored_cnt}",
                    flush=True,
                )

            if not dry_run and (len(checkpoint_seen) >= CHECKPOINT_EVERY or idx == len(queue)):
                if checkpoint_rows:
                    total_upserted += upsert_batches(checkpoint_rows)
                    checkpoint_rows.clear()
                if checkpoint_seen:
                    upsert_aliseda_seen(checkpoint_seen)
                    checkpoint_seen.clear()

        except Bloqueo as e:
            blocked_msg = f"Bloqueo tras {idx}/{len(queue)}: {e}"
            print(f"[BLOQUEO] {blocked_msg} — guardando progreso acumulado.", flush=True)
            break
        except FalloRed as e:
            print(f"  [WARN] Fallo leyendo {kind}:{item_id}: {e}", flush=True)

    # Flush final por si salió por bloqueo
    if not dry_run:
        if checkpoint_rows:
            total_upserted += upsert_batches(checkpoint_rows)
        if checkpoint_seen:
            upsert_aliseda_seen(checkpoint_seen)

    if dry_run:
        print(f"[DRY-RUN] REOs={reos_ok} | NPLs={npls_ok} | descartados={ignored_cnt}", flush=True)
        return 0

    print(
        f"[SUPABASE] Upsert OK: {total_upserted} activos Aliseda (REOs={reos_ok}, NPLs={npls_ok}, "
        f"nuevas={nuevas}, actualizadas={actualizadas}, bajadas={bajadas})",
        flush=True,
    )

    # Deduplicación Casafari cross-portal
    dedup_clusters, dedup_retired = 0, 0
    if total_upserted > 0:
        try:
            import sync_idealista_ocupadas as idealista_sync

            dedup_clusters, dedup_retired = idealista_sync.deduplicate_active_listings(dry_run=False)
            if dedup_clusters:
                print(
                    f"[DEDUP] Fusionados {dedup_clusters} grupos ({dedup_retired} duplicados consolidados)",
                    flush=True,
                )
        except Exception as exc:
            print(f"[DEDUP][WARN] Omitida deduplicación: {exc}", flush=True)

    dur = time.time() - t0
    notas = (
        f"op={operation} | sitemap_reo={len(reo_urls)} | sitemap_npl={len(npl_urls)} | "
        f"leidas={len(queue)} | REOs={reos_ok} | NPLs={npls_ok} | desc={ignored_cnt} | "
        f"ret={retiradas} | dedup={dedup_clusters}"
    )
    if blocked_msg:
        notas = f"PARCIAL ({blocked_msg[:120]}) | " + notas

    log_run(
        mode=f"aliseda_{operation}",
        status="ok" if not blocked_msg else "partial",
        total_recibidos=len(reo_urls) + len(npl_urls),
        nuevas=nuevas,
        actualizadas=actualizadas,
        bajadas_detectadas=bajadas,
        retiradas=retiradas + dedup_retired,
        duracion_seg=dur,
        started_at=started_at,
        notas=notas,
    )

    print("=" * 72, flush=True)
    print(
        f"  Aliseda completado en {dur:.1f}s | Coste: $0.00 | REOs={reos_ok} | NPLs={npls_ok} | "
        f"Nuevas={nuevas} | Actualizadas={actualizadas} | Bajadas={bajadas} | Retiradas={retiradas}",
        flush=True,
    )
    print("=" * 72, flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="InvestorMAP Aliseda Directo REO & NPL -> Supabase")
    ap.add_argument("--probe", action="store_true", help="Prueba de acceso solo lectura")
    ap.add_argument(
        "--operation",
        choices=["both", "reo", "npl", "probe"],
        default="both",
        help="both=REOs + NPLs (diario sitemap), reo=Solo REOs, npl=Solo NPLs, probe=Solo lectura",
    )
    ap.add_argument(
        "--max-details",
        type=int,
        default=250,
        help="Máximo de fichas nuevas a leer por ejecución",
    )
    ap.add_argument("--dry-run", action="store_true", help="No escribe en Supabase")
    args = ap.parse_args()

    try:
        if args.probe or args.operation == "probe":
            return run_probe()
        return run_sync(
            operation=args.operation,
            max_details=max(1, args.max_details),
            dry_run=args.dry_run,
        )
    except Bloqueo as e:
        print(f"\n[BLOQUEO DETECTADO]: {e}", file=sys.stderr)
        return 2
    except FalloRed as e:
        print(f"\n[FALLO RED]: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
