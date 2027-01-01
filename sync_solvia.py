#!/usr/bin/env python3
"""
InvestorMAP — Granja de Oportunidades: sync_solvia.py
Sincronización directa (coste 0 € de Apify) de activos REO/CDR de www.solvia.es
hacia Supabase (`public.granja_ocupadas`) con caché en `public.solvia_seen`.

Características:
  - HTTP puro (requests + BeautifulSoup), respeta robots.txt, pausa de 5 s entre peticiones,
    sin /api/, sin /ajax/, sin proxies y parada limpia ante HTTP 401/403/429 o Imperva.
  - Soporta 4 grupos: viviendas, naves, suelos (urbano/rústico) y locales.
  - Soporta barrido nacional (`espana`) o por provincias directas (`/es/comprar/{grupo}/{zona}`).
  - Descarta automáticamente Particulares, Venta tutelada, Subastas/Venta flash y precios "a consultar".
  - Extrae del JSON `ng-state` (`propertyBasicDetail`): cartera/vendedor, referencia catastral (20 chars),
    estado posesorio detallado (ocupado sin título, ocupado, situación especial, alquilado con renta y fin
    de contrato, por comprobar), proindiviso + cuota exacta (%), VPO, hasta 25 fotos y descripción.
  - Deduplicación exacta con los activos previos de Apify (`solvia-{id2}-{id1}-O`) + Casafari cross-portal.
  - Retirada automática de vendidos cuando el barrido nacional de un grupo completa sin bloqueos.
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
from typing import Any

import requests
from bs4 import BeautifulSoup

# ── Configuración ────────────────────────────────────────────────────────────
BASE = os.getenv("SOLVIA_BASE", "https://www.solvia.es").rstrip("/")
PAUSA = float(os.getenv("SOLVIA_PAUSA", "5"))
CONTACTO = os.getenv("SOLVIA_CONTACTO", "").strip()
SUPABASE_URL = os.getenv("SUPABASE_URL", "https://grjbvzrscxljxzjoqyky.supabase.co").rstrip("/")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_KEY", "").strip()

POR_PAGINA = 20
BATCH_SIZE = 100
MAX_NOMINATIM_CALLS = 30
VALID_GROUPS = ("viviendas", "naves", "suelos", "locales")

# Slugs de provincia en Solvia
OTRO_NOMBRE = {
    "alacant": "alicante",
    "castello": "castellon",
    "las-palmas": "palmas-las",
    "la-rioja": "rioja-la",
    "baleares": "balears-illes",
    "islas-baleares": "balears-illes",
    "illes-balears": "balears-illes",
    "balears-illes": "balears-illes",
    "mallorca": "balears-illes",
    "tenerife": "santa-cruz-de-tenerife",
    "s-c-tenerife": "santa-cruz-de-tenerife",
    "gerona": "girona",
    "lerida": "lleida",
    "orense": "ourense",
    "bizkaia": "vizcaya",
    "gipuzkoa": "guipuzcoa",
    "araba": "alava",
    "araba-alava": "alava",
    "alava-araba": "alava",
    "a-coruna": "coruna-a",
    "la-coruna": "coruna-a",
    "coruna": "coruna-a",
    "valencia-valencia": "valencia",
    "alicante-alacant": "alicante",
    "castellon-castello": "castellon",
}

# Normalización canónica de provincias para unificar con Idealista / Hipoges / Aliseda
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
    "alava araba": "Álava",
    "bizkaia": "Bizkaia",
    "vizcaya": "Bizkaia",
    "gipuzkoa": "Gipuzkoa",
    "guipuzcoa": "Gipuzkoa",
    "la rioja": "La Rioja",
    "rioja la": "La Rioja",
    "las palmas": "Las Palmas",
    "palmas las": "Las Palmas",
    "santa cruz de tenerife": "Santa Cruz de Tenerife",
    "s c tenerife": "Santa Cruz de Tenerife",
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
    "albacete": "Albacete",
    "badajoz": "Badajoz",
    "barcelona": "Barcelona",
    "burgos": "Burgos",
    "cantabria": "Cantabria",
    "ceuta": "Ceuta",
    "ciudad real": "Ciudad Real",
    "cuenca": "Cuenca",
    "granada": "Granada",
    "guadalajara": "Guadalajara",
    "huelva": "Huelva",
    "huesca": "Huesca",
    "lugo": "Lugo",
    "madrid": "Madrid",
    "melilla": "Melilla",
    "murcia": "Murcia",
    "navarra": "Navarra",
    "palencia": "Palencia",
    "pontevedra": "Pontevedra",
    "salamanca": "Salamanca",
    "segovia": "Segovia",
    "sevilla": "Sevilla",
    "soria": "Soria",
    "tarragona": "Tarragona",
    "teruel": "Teruel",
    "toledo": "Toledo",
    "valladolid": "Valladolid",
    "zamora": "Zamora",
    "zaragoza": "Zaragoza",
    "asturias": "Asturias",
}

ETIQUETAS = {
    "situacion-especial": "situación especial",
    "sin-posesion": "sin posesión",
    "origenBanco": "banco",
    "superdescuento": "superdescuento",
    "alq-rentabilidad": "en rentabilidad",
    "subasta": "subasta",
    "reservado": "reservado",
    "reformar": "a reformar",
}

RE_RUTA = re.compile(r"/es/propiedades/comprar/[^\"?#\s]*?-(\d+)-(\d+)/?$")
RE_PRECIO = re.compile(r"(\d{1,3}(?:\.\d{3})+|\d+)(?:,(\d+))?\s*€")
RE_M2 = re.compile(r"(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)\s*m")
RE_ESTADO = re.compile(r"<script[^>]*\bid=\"ng-state\"[^>]*>(.*?)</script>", re.S)
RE_PESO = re.compile(r"<(script|style|svg|noscript)\b.*?</\1>", re.S | re.I)
RE_CDR = re.compile(r"cesi[oó]n(?:es)?\s+(?:del?\s+)?remate|cesi[oó]n de(?:l| la) adjudicaci[oó]n", re.I)
RE_PARTE = re.compile(
    r"(?<!sin )proindivis|(?:participaci[oó]n(?:es)?|cuotas?|partes?|mitad) ind[ie]?v[ie]?sas?|nuda propiedad|"
    r"propiedad compartida|del usufructo|"
    r"\bavas? partes?|participaci[oó]n de (?:un )?\d+\s*/\s*\d+|copropiedad (?:de|disponiendo)|es copropietari|"
    r"(?:son|es)\b[^.]{0,20}propietarios? del solar en la misma proporci[oó]n|\d+\s*/\s*\d+ (?:partes?|del pleno)|"
    r"(?:vende|transmite|venta de|propiedad de)[^.]{0,40}?\b(?!100\b)\d{1,2}(?:[.,]\d+)?\s*%|"
    r"\b(?!100\b)\d{1,2}(?:[.,]\d+)?\s*%\s*(?:de la propiedad|del? (?:pleno )?dominio|del inmueble|del solar|"
    r"del suelo|de propiedad)|%\s*de propiedad que[^.]{0,60}?es del\s*(?!100\b)\d{1,2}(?:[.,]\d+)?\s*%|"
    r"multipropiedad|aprovechamiento por turno",
    re.I,
)
RE_CUOTA = re.compile(r"(?<![\d.,/])(\d{1,2}(?:[.,]\d+)?)\s*%|(?<![\d/])(\d+\s*/\s*\d+)(?![\d/])|([¼½¾])")
RE_SIN_TITULO = re.compile(r"ocupad[oa]s?\s+ilegal|sin (?:justo )?t[ií]tulo")
RE_ALQUILADO = re.compile(
    r"(?:encuentra|est[aá]|inmueble|vivienda|piso|actualmente|activo)\s+(?:\w+\s+)?(?:alquilad|arrendad)[oa]|"
    r"con inquilino|el arrendatario se encuentra|renta mensual actual"
)
RE_RENTA = re.compile(r"renta mensual actual de este inmueble es de\s*(\d[\d.]*(?:,\d+)?)")
RE_VENCE = re.compile(r"vencimiento del contrato\s*(\d\d/\d\d/\d{4})")
RE_OCUPADO = re.compile(r"(?:encuentra|est[aá]|inmueble|vivienda|activo)\s+(?:\w+\s+)?ocupad[oa]")
RE_NO_VISITABLE = re.compile(r"estado ocupacional|no (?:es|son) visitable|no se (?:puede|pueden) (?:visitar|realizar visitas)")


class Bloqueo(Exception):
    """La web no quiere atendernos (HTTP 401/403/429 o Imperva/robots): se para y avisa."""


class FalloRed(Exception):
    """Error técnico pasajero."""


# ── Utilidades de texto / normalización ──────────────────────────────────────

def now_utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def today_str() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")


def sin_tildes(t: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", t or "") if not unicodedata.combining(c)).lower()


def _norm_key(val: str | None) -> str:
    s = sin_tildes(val or "")
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return s


def normalize_province(raw: str | None) -> str:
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


def normalize_municipality(raw: str | None) -> str:
    cleaned = (raw or "").strip()
    if not cleaned:
        return "Sin municipio"
    if "/" in cleaned:
        left = cleaned.split("/", 1)[0].strip()
        if left:
            cleaned = left
    # Ej: "Villajoyosa (la)" -> mantener limpio
    return re.sub(r"\s+", " ", cleaned)[:120]


def zona_de(provincia: str) -> str:
    z = re.sub(r"[^a-z]+", "-", sin_tildes(provincia)).strip("-")
    return OTRO_NOMBRE.get(z, z)


def fmt_coma(v: float) -> str:
    return f"{v:.2f}".rstrip("0").rstrip(".").replace(".", ",")


def euros_de(m: tuple[str, str]) -> int:
    return round(float(m[0].replace(".", "") + "." + (m[1] or "0")))


def texto_de(nodo: Any) -> str:
    return re.sub(r"\s+", " ", nodo.get_text(" ")).strip() if nodo else ""


def format_cartera_short(cartera: str | None, vendedor: str | None) -> str:
    raw = (cartera or vendedor or "").strip()
    if not raw:
        return "Solvia"
    low = sin_tildes(raw)
    if "cerberus" in low or "promontoria" in low or "promotoria" in low:
        return "Solvia · Cerberus"
    if "caixabank" in low or "livingcenter" in low or "buildingcenter" in low:
        return "Solvia · CaixaBank"
    if "divarian" in low:
        return "Solvia · Divarian"
    if "bbva" in low:
        return "Solvia · BBVA"
    if "sabadell" in low or "ipras" in low:
        return "Solvia · Sabadell"
    if "ibercaja" in low:
        return "Solvia · Ibercaja"
    if "landmark" in low:
        return "Solvia · Landmark"
    if "bfa" in low:
        return "Solvia · BFA"
    if "sareb" in low:
        return "Solvia · Sareb"
    if "intrum" in low or "lindorff" in low:
        return "Solvia · Intrum"
    if "santander" in low:
        return "Solvia · Santander"
    if "unicaja" in low:
        return "Solvia · Unicaja"
    if "abanca" in low:
        return "Solvia · Abanca"
    if "kutxabank" in low:
        return "Solvia · Kutxabank"
    if "bankinter" in low:
        return "Solvia · Bankinter"
    if "cajamar" in low:
        return "Solvia · Cajamar"
    clean = re.sub(r",?\s*(?:S\.?A\.?U?\.?|S\.?L\.?U?\.?)\s*$", "", raw, flags=re.I).strip()
    if len(clean) > 28:
        clean = clean[:27].rsplit(" ", 1)[0].strip()
    return f"Solvia · {clean}" if clean else "Solvia"


def map_group_to_category(grupo: str) -> str:
    if grupo == "naves":
        return "nave"
    if grupo == "suelos":
        return "finca"
    if grupo == "locales":
        return "local"
    return "vivienda"


def map_tipologia(grupo: str, subtipo: str | None = None, titulo: str | None = None) -> str:
    if grupo == "naves":
        return "nave"
    if grupo == "suelos":
        return "finca"
    st = sin_tildes(f"{subtipo or ''} {titulo or ''}")
    if grupo == "locales":
        return "oficina" if "oficina" in st else "local"
    if "atico" in st:
        return "penthouse"
    if "duplex" in st:
        return "duplex"
    if "estudio" in st:
        return "studio"
    if any(k in st for k in ("chalet", "casa", "adosad", "paread", "unifamiliar", "villa", "finca")):
        return "chalet"
    return "flat"


def clasificar_clase(grupo: str, *textos: str | None) -> str:
    if grupo == "viviendas":
        return "vivienda"
    if grupo == "naves":
        return "nave"
    if grupo == "locales":
        return "local"
    t = sin_tildes(" ".join(x or "" for x in textos))
    return "suelo rústico" if re.search(r"\brustic|finca r|no urbanizable", t) else "suelo urbano"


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
        self.sitemaps_robots: list[str] = []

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
                    print(f"[WEB][RETRY] robots.txt timeout/red (intento {intento}/3), esperando {wait_s}s: {e}", flush=True)
                    time.sleep(wait_s)
                    continue
                raise FalloRed(f"No se pudo leer robots.txt tras 3 intentos: {e}") from e
            if r.status_code in (401, 403, 429):
                raise Bloqueo(f"robots.txt devolvió {r.status_code}")
            if r.status_code >= 500:
                if intento < 3:
                    wait_s = 6 * intento
                    print(f"[WEB][RETRY] robots.txt HTTP {r.status_code} (intento {intento}/3), esperando {wait_s}s", flush=True)
                    time.sleep(wait_s)
                    continue
                raise FalloRed(f"robots.txt devolvió {r.status_code}")
            texto = r.text if r.status_code == 200 else ""
            self.reglas = reglas_robots(texto)
            self.sitemaps_robots = [
                line.split(":", 1)[1].strip()
                for line in texto.splitlines()
                if line.lower().startswith("sitemap:")
            ]
            return texto
        raise FalloRed(f"No se pudo leer robots.txt: {last_err}")

    def pagina(self, ruta: str) -> str | None:
        if self.reglas is None:
            self.cargar_robots()
        if not permitido(self.reglas or [], ruta):
            raise Bloqueo(f"robots.txt ya no permite leer {ruta.split('?')[0]}")
        for intento in (1, 2, 3):
            try:
                r = self._get(BASE + ruta)
            except requests.RequestException as e:
                if intento == 3:
                    raise FalloRed(str(e)) from e
                wait_s = PAUSA * (intento * 2)
                print(f"[WEB][RETRY] {ruta} timeout/red (intento {intento}/3), esperando {wait_s:.0f}s", flush=True)
                time.sleep(wait_s)
                continue
            if r.status_code in (401, 403, 429):
                raise Bloqueo(f"La web devolvió HTTP {r.status_code} en {ruta}")
            if r.status_code == 404:
                return None
            if r.status_code >= 400:
                if intento == 3:
                    raise FalloRed(f"La web devolvió HTTP {r.status_code} en {ruta}")
                time.sleep(PAUSA * (intento * 2))
                continue
            r.encoding = "utf-8"
            if "Incapsula incident" in r.text or "Request unsuccessful" in r.text:
                raise Bloqueo(f"Imperva/Incapsula cortó el acceso en {ruta}")
            return r.text
        return None


# ── Parsers de listados y fichas ng-state ────────────────────────────────────

def listado_ruta(grupo: str, zona: str, n: int = 0) -> str:
    ruta = f"/es/comprar/{grupo}" + (f"/{zona}" if zona != "espana" else "")
    return ruta + (f"?numeroPagina={n}" if n else "")


def leer_listado(
    texto: str,
    grupo: str,
    zona: str,
    include_subastas: bool = False,
) -> tuple[int | None, list[dict[str, Any]], set[str]]:
    sopa = BeautifulSoup(RE_PESO.sub("", texto), "html.parser")
    total, h1 = None, sopa.find("h1")
    if h1:
        m = re.match(r"([\d.]+)\s+\w", texto_de(h1.parent))
        total = int(m.group(1).replace(".", "")) if m else None
        if zona != "espana" and "provincia" not in texto_de(h1).lower():
            raise FalloRed(f"Solvia no reconoce la provincia '{zona}'")
    fichas: dict[str, dict[str, Any]] = {}
    vistas: set[str] = set()

    for tarjeta in sopa.find_all("figure"):
        a = tarjeta.find("a", href=RE_RUTA)
        if not a:
            continue
        href = a["href"]
        m_ref = RE_RUTA.search(href)
        if not m_ref:
            continue
        id1, id2 = m_ref.group(1), m_ref.group(2)
        ruta = "/es/propiedades/comprar/" + href.rstrip("/").split("/comprar/", 1)[1]
        ref = f"M{id2}"
        # Clave exacta compatible con el formato previo de Apify (solvia-{id2}-{id1}-O)
        iid = f"solvia-{id2}-{id1}-O"
        vistas.add(iid)

        clases = {c for li in tarjeta.select("li.etiqueta") for c in li.get("class", [])}
        marcas = [n for c, n in ETIQUETAS.items() if c in clases]
        if "subasta" in marcas and not include_subastas:
            continue

        # "Alicante/Alacant , Elda - C/ Pedrito Rico"
        provincia_raw, _, resto = texto_de(tarjeta.select_one(".build-address")).partition(",")
        municipio_raw, _, via = resto.strip().partition(" - ")

        m2 = hab = banos = None
        for li in tarjeta.select(".build-tags li"):
            t, icono = texto_de(li), li.find("span", class_=re.compile("icon-"))
            icono_cls = " ".join(icono.get("class", [])) if icono else ""
            if "medidas" in icono_cls and RE_M2.search(t):
                m2_val = float(RE_M2.search(t).group(1).replace(",", ""))
                if m2_val > 0:
                    m2 = round(m2_val, 1)
            elif "dormitorio" in icono_cls and t.isdigit():
                hab = int(t)
            elif "bano" in icono_cls and t.isdigit():
                banos = int(t)

        zona_precio = texto_de(tarjeta.select_one(".build-price"))
        precios = [euros_de(m) for m in RE_PRECIO.findall(re.sub(r"\s+€", "€", zona_precio))]
        img = tarjeta.find("img", src=re.compile(r"^https://"))
        titulo = texto_de(tarjeta.find("h3")) or municipio_raw.strip() or f"Activo Solvia {ref}"
        especial = int("situación especial" in marcas or "sin posesión" in marcas)
        reo_from_card = 1 if (especial or bool({"banco", "superdescuento"} & set(marcas))) else None

        fichas[iid] = {
            "iid": iid,
            "id1": id1,
            "id2": id2,
            "ref": ref,
            "ruta": ruta,
            "grupo": grupo,
            "zona": zona,
            "clase": clasificar_clase(grupo, titulo, ruta),
            "categoria_bien": map_group_to_category(grupo),
            "titulo": titulo,
            "via": via.strip(),
            "municipio": normalize_municipality(municipio_raw),
            "provincia": normalize_province(provincia_raw),
            "m2": m2,
            "hab": hab,
            "banos": banos,
            "precio": precios[-1] if precios else None,
            "precio_ant": precios[0] if len(precios) > 1 and precios[0] > precios[-1] else None,
            "especial": especial,
            "marcas": marcas,
            "foto": img["src"].replace("\\", "/") if img else None,
            "reo_from_card": reo_from_card,
        }

    return total, list(fichas.values()), vistas


def barrer_listado(
    web: Web,
    grupo: str,
    zona: str,
    max_pages: int = 0,
    include_subastas: bool = False,
) -> tuple[dict[str, dict[str, Any]], bool]:
    """Recorre las páginas de un listado Solvia. Devuelve (fichas_by_iid, completo)."""
    todo: dict[str, dict[str, Any]] = {}
    vistas_todas: set[str] = set()
    total: int | None = None
    n = 0

    while True:
        if max_pages > 0 and n >= max_pages:
            return todo, False
        texto = web.pagina(listado_ruta(grupo, zona, n))
        if texto is None:
            if n == 0:
                print(f"  [LISTADO] {grupo}/{zona}: HTTP 404 en pág 0 (sin resultados)", flush=True)
                return {}, False
            break
        t, fichas, vistas = leer_listado(texto, grupo, zona, include_subastas=include_subastas)
        total = t if t is not None else total
        if n == 0 and not vistas:
            if total == 0 or grupo != "viviendas":
                return {}, True
            raise FalloRed(f"El listado de {grupo}/{zona} llegó vacío inesperadamente")

        nuevas = vistas - vistas_todas
        vistas_todas |= vistas
        for f in fichas:
            todo[f["iid"]] = f

        if n == 0 or (n + 1) % 20 == 0:
            print(
                f"  [LISTADO] {grupo}/{zona} pág {n + 1}: {len(vistas_todas)}/{total or '?'} vistos ({len(todo)} candidatos)",
                flush=True,
            )

        if not nuevas or (total and (len(vistas_todas) >= total or n > total // POR_PAGINA + 3)):
            break
        n += 1

    completo = bool(max_pages == 0 and total and len(vistas_todas) >= total * 0.95)
    return todo, completo


def ocupacion_de(descripcion: str, especial: int, rentabilidad: bool = False) -> str:
    b = descripcion.lower()
    if RE_SIN_TITULO.search(b):
        return "ocupado sin título"
    if rentabilidad or RE_ALQUILADO.search(b):
        renta, vence = RE_RENTA.search(b), RE_VENCE.search(b)
        return (
            "alquilado"
            + (f" por {renta.group(1)} €/mes" if renta else "")
            + (f", contrato hasta el {vence.group(1)}" if vence else "")
        )
    if RE_OCUPADO.search(b):
        return "ocupado"
    if especial:
        return "en situación especial"
    return "ocupación por comprobar" if RE_NO_VISITABLE.search(b) else ""


def leer_ficha(texto: str) -> dict[str, Any] | None:
    """Extrae el JSON `ng-state` -> `propertyBasicDetail` de una ficha Solvia."""
    m = RE_ESTADO.search(texto)
    try:
        ng = json.loads(m.group(1)) if m else None
        p = ng.get("propertyBasicDetail") if isinstance(ng, dict) else None
    except ValueError:
        p = None
    if not isinstance(p, dict) or "fichaOrigenProducto" not in p:
        return None

    cartera = (p.get("fichaOrigenProducto") or "").strip()
    vendedor = (p.get("fichaEmpresa") or "").strip()
    desc_raw_text = p.get("textoDescripcion") or p.get("html") or ""

    # Descartar Particulares y Venta tutelada (vende el deudor, NO es REO bancario)
    if (
        re.search("particular|tutelada", cartera, re.I)
        or (not cartera and p.get("idAgencia"))
        or "propiedad de un particular" in desc_raw_text.lower()
    ):
        return {"reo": 0, "cartera": cartera or "Particulares"}

    c = p.get("caracteristicas") or {}
    crudo = re.sub(r"<br\s*/?>|</p>", "\n", desc_raw_text)
    crudo = html.unescape(re.sub(r"<[^>]+>", " ", crudo))
    lineas = [re.sub(r"\s+", " ", x).strip() for x in crudo.split("\n")]
    descripcion = "\n".join(x for x in lineas if x)[:3200]
    plano = descripcion.replace("\n", " ")

    fotos = [
        f["url"].replace("\\", "/")
        for f in sorted(p.get("listaImagenesInmueblePc") or [], key=lambda f: f.get("orden") or 0)
        if (f.get("url") or "").startswith("https://")
    ]

    extras = [
        n
        for k, n in (
            ("piscina", "piscina"),
            ("garaje", "garaje"),
            ("trastero", "trastero"),
            ("urbanizacion", "urbanización"),
            ("amueblado", "amueblado"),
            ("reformar", "a reformar"),
            ("licenciaObras", "con licencia de obras"),
        )
        if c.get(k) is True
    ]
    for k, n in (("m2Parcela", "parcela de {} m²"), ("supEdificabilidad", "edificabilidad de {} m²")):
        if c.get(k) and str(c[k]) not in ("0", "0.0"):
            extras.append(n.format(c[k]))
    if c.get("clasificacionUrb"):
        extras.append(str(c["clasificacionUrb"]))

    parte = RE_PARTE.search(plano)
    cuota_m = RE_CUOTA.search(plano[max(0, parte.start() - 15) : parte.end() + 45]) if parte else None
    cuota = ""
    if cuota_m:
        if cuota_m.group(1):
            cuota = f"{fmt_coma(float(cuota_m.group(1).replace(',', '.')))} %"
        else:
            cuota = re.sub(r"\s", "", cuota_m.group(2) or cuota_m.group(3) or "")

    cat = re.sub(r"\s", "", c.get("refCatastral") or "").upper()
    catastro = cat if re.fullmatch(r"[0-9A-Z]{14}(?:[0-9A-Z]{6})?", cat) else ""
    vpo = int(
        (c.get("vpo") is True)
        or bool(re.search(r"protecci[oó]n (?:oficial|p[uú]blica)|\bv\.?p\.?[op]\b", plano, re.I))
    )

    # Extraer superficie si la tarjeta no la traía (frecuente en suelos rústicos Divarian)
    m2_det: float | None = None
    for k in ("supConstruida", "m2Parcela", "superficieCatastral", "superficieRegistral"):
        val = c.get(k)
        if val is not None:
            try:
                fv = float(str(val).replace(",", "."))
                if fv > 0:
                    m2_det = round(fv, 1)
                    break
            except ValueError:
                pass

    return {
        "reo": 1 if (cartera or vendedor) else None,
        "cartera": cartera,
        "vendedor": vendedor,
        "tipo": "CDR" if RE_CDR.search(plano) else "REO",
        "subtipo": (p.get("tipoVivienda") or {}).get("name") or "",
        "ficha_especial": int(str(p.get("enSituacionEspecial") or "0") == "1"),
        "descripcion": descripcion,
        "fotos": fotos[:25],
        "extras": ", ".join(extras),
        "vpo": vpo,
        "proindiviso": int(bool(parte)),
        "cuota": cuota,
        "catastro": catastro,
        "cp": (p.get("cp") or "").strip(),
        "m2_det": m2_det,
        "planta": str(c.get("altura") or "").strip() or None,
    }


# ── Helpers Supabase (caché + geocoding + upsert + dedup + log) ──────────────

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


def fetch_existing_solvia() -> tuple[dict[str, dict[str, Any]], dict[tuple[str, str], str]]:
    """Devuelve (existing_by_iid, alias_by_id1_id2) para fusionar sin duplicados con los 104 de Apify."""
    existing: dict[str, dict[str, Any]] = {}
    alias_by_pair: dict[tuple[str, str], str] = {}
    offset = 0
    step = 500
    while True:
        resp = _supabase_get_with_retry(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={
                "portal": "eq.solvia",
                "order": "id.asc",
                "select": (
                    "idealista_id,url_anuncio,categoria_bien,subtipo_operacion,precio_actual,"
                    "precio_inicial,precio_anterior,bajada_pct,bajada_eur,num_bajadas,price_history,"
                    "estado,first_seen_at,lat,lng,planta,referencia_catastral,thumbnail_url,imagenes,"
                    "resumen_clave,descripcion_completa,es_proindiviso,proindiviso_cuota,es_vpo,"
                    "estado_ocupacion_detalle,nombre_agencia,m2"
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
            iid = str(r["idealista_id"])
            existing[iid] = r
            m = RE_RUTA.search(str(r.get("url_anuncio") or ""))
            if m:
                alias_by_pair[(m.group(1), m.group(2))] = iid
        if len(rows) < step:
            break
        offset += step
    return existing, alias_by_pair


def fetch_solvia_seen() -> dict[str, str]:
    """Mapa idealista_id -> status ('reo' | 'particular' | 'no_price' | 'retired')."""
    seen: dict[str, str] = {}
    offset = 0
    step = 1000
    while True:
        resp = _supabase_get_with_retry(
            f"{SUPABASE_URL}/rest/v1/solvia_seen",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={"select": "idealista_id,status", "order": "idealista_id.asc"},
            timeout=45,
        )
        if resp.status_code == 416:
            break
        resp.raise_for_status()
        rows = resp.json()
        if not rows:
            break
        for r in rows:
            if r.get("idealista_id"):
                seen[str(r["idealista_id"])] = str(r.get("status") or "reo")
        if len(rows) < step:
            break
        offset += step
    return seen


def upsert_solvia_seen(records: list[dict[str, Any]]) -> int:
    if not records:
        return 0
    # Deduplicar por idealista_id (último gana) y normalizar claves exactas (PostgREST PGRST102)
    fallback_now = now_utc_iso()
    dedup: dict[str, dict[str, Any]] = {}
    for r in records:
        iid = str(r["idealista_id"])
        dedup[iid] = {
            "idealista_id": iid,
            "status": str(r.get("status") or "reo"),
            "cartera": (str(r["cartera"]).strip() or None) if r.get("cartera") is not None else None,
            "last_seen_at": str(r.get("last_seen_at") or fallback_now),
        }
    items = list(dedup.values())
    total = 0
    headers = {**supabase_headers(), "Prefer": "resolution=merge-duplicates,return=minimal"}
    for i in range(0, len(items), 500):
        chunk = items[i : i + 500]
        resp = requests.post(
            f"{SUPABASE_URL}/rest/v1/solvia_seen",
            headers=headers,
            params={"on_conflict": "idealista_id"},
            json=chunk,
            timeout=45,
        )
        if not resp.ok:
            raise RuntimeError(f"Error UPSERT solvia_seen lote {i}: HTTP {resp.status_code} {resp.text[:240]}")
        total += len(chunk)
    return total


def fetch_muni_centroids() -> dict[tuple[str, str], tuple[float, float]]:
    accum: dict[tuple[str, str], list[tuple[float, float]]] = {}
    try:
        resp = requests.get(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": "0-2999"},
            params={"select": "municipio,provincia,lat,lng", "lat": "not.is.null", "lng": "not.is.null"},
            timeout=30,
        )
        if resp.ok:
            for r in resp.json():
                mk = _norm_key(r.get("municipio"))
                pk = _norm_key(r.get("provincia"))
                if mk and pk and r.get("lat") is not None and r.get("lng") is not None:
                    accum.setdefault((mk, pk), []).append((float(r["lat"]), float(r["lng"])))
    except Exception as e:
        print(f"[GEO][WARN] No se pudieron cargar centroides de Supabase: {e}", flush=True)

    return {
        k: (round(sum(p[0] for p in pts) / len(pts), 6), round(sum(p[1] for p in pts) / len(pts), 6))
        for k, pts in accum.items()
    }


class Geocoder:
    def __init__(self, centroids: dict[tuple[str, str], tuple[float, float]]) -> None:
        self.centroids = centroids
        self.nom_calls = 0
        self.last_nom = 0.0
        self.miss_cache: set[tuple[str, str]] = set()

    def resolve(self, municipio: str, provincia: str) -> tuple[float | None, float | None]:
        clean_muni = municipio.split("/", 1)[0].strip()
        key = (_norm_key(clean_muni), _norm_key(provincia))
        if key in self.centroids:
            return self.centroids[key]
        if key in self.miss_cache or self.nom_calls >= MAX_NOMINATIM_CALLS or not clean_muni:
            return None, None
        wait = self.last_nom + 1.15 - time.monotonic()
        if self.last_nom > 0 and wait > 0:
            time.sleep(wait)
        self.nom_calls += 1
        try:
            r = requests.get(
                "https://nominatim.openstreetmap.org/search",
                params={"q": f"{clean_muni}, {provincia}, España", "format": "json", "limit": 1, "countrycodes": "es"},
                headers={"User-Agent": "InvestorMAP-Granja-Geocoder/1.0 (uso interno)"},
                timeout=15,
            )
            self.last_nom = time.monotonic()
            if r.ok:
                arr = r.json()
                if arr:
                    lat = round(float(arr[0]["lat"]), 6)
                    lng = round(float(arr[0]["lon"]), 6)
                    self.centroids[key] = (lat, lng)
                    return lat, lng
        except Exception:
            self.last_nom = time.monotonic()
        self.miss_cache.add(key)
        return None, None


def clean_summary(desc: str | None, fallback_parts: list[str], max_len: int = 260) -> str | None:
    if desc:
        txt = re.sub(r"\s+", " ", desc).strip()
        if len(txt) > max_len:
            return txt[: max_len - 1].rsplit(" ", 1)[0] + "…"
        return txt
    fb = " · ".join(p for p in fallback_parts if p)
    return fb[:max_len] if fb else None


def build_upsert_rows(
    fichas: list[dict[str, Any]],
    details_by_iid: dict[str, dict[str, Any]],
    existing_map: dict[str, dict[str, Any]],
    geocoder: Geocoder,
) -> tuple[list[dict[str, Any]], int, int, int]:
    now_iso = now_utc_iso()
    today = today_str()
    rows: list[dict[str, Any]] = []
    nuevas = 0
    actualizadas = 0
    bajadas = 0

    for f in fichas:
        iid = f["iid"]
        precio_nuevo = f.get("precio")
        if not precio_nuevo or precio_nuevo <= 0:
            continue

        prev = existing_map.get(iid)
        det = details_by_iid.get(iid)

        # REGLA CRÍTICA: si la ficha confirmó particular (reo == 0), nunca subir a granja_ocupadas
        if det and det.get("reo") == 0:
            continue
        if det and det.get("reo") is None and not prev and f.get("reo_from_card") != 1:
            continue
        # Si NO tenía etiqueta de banco en la tarjeta, NO existía antes, y tampoco tenemos ficha confirmando REO, omitir
        if not det and not prev and f.get("reo_from_card") != 1:
            continue

        marcas = f.get("marcas") or []
        rentabilidad = "en rentabilidad" in marcas

        if det:
            fotos = det.get("fotos") or ([f["foto"]] if f.get("foto") else [])
            desc_parts = [det["descripcion"]] if det.get("descripcion") else []
            meta_bits = []
            if det.get("cartera"):
                meta_bits.append(f"Cartera: {det['cartera']}")
            if det.get("vendedor") and det.get("vendedor") != det.get("cartera"):
                meta_bits.append(f"Vendedor: {det['vendedor']}")
            if det.get("extras"):
                meta_bits.append(f"Características: {det['extras']}")
            meta_bits.append(f"Ref. Solvia: {f['ref']}")
            meta_bits.append('Revisar "Información importante" en la ficha oficial de Solvia antes de ofertar.')
            desc_parts.append(" | ".join(meta_bits))
            descripcion_completa = "\n\n".join(desc_parts)[:6000]

            especial_final = max(int(f.get("especial") or 0), int(det.get("ficha_especial") or 0))
            ocupacion = ocupacion_de(det.get("descripcion") or "", especial_final, rentabilidad) or None
            referencia_catastral = det.get("catastro") or (prev.get("referencia_catastral") if prev else None)
            es_proindiviso = bool(det.get("proindiviso"))
            proindiviso_cuota = det.get("cuota") or None
            es_vpo = bool(det.get("vpo"))
            nombre_agencia = format_cartera_short(det.get("cartera"), det.get("vendedor"))
            imagenes = [{"url": u} for u in fotos[:25]]
            thumb = fotos[0] if fotos else f.get("foto")
            planta = det.get("planta") or (prev.get("planta") if prev else None)
            tipologia = map_tipologia(f["grupo"], det.get("subtipo"), f["titulo"])
            es_cdr = det.get("tipo") == "CDR"
            m2 = f.get("m2") or det.get("m2_det") or (prev.get("m2") if prev else None)
        elif prev:
            descripcion_completa = prev.get("descripcion_completa")
            ocupacion = prev.get("estado_ocupacion_detalle") or (
                ocupacion_de("", int(f.get("especial") or 0), rentabilidad) or None
            )
            referencia_catastral = prev.get("referencia_catastral")
            es_proindiviso = bool(prev.get("es_proindiviso"))
            proindiviso_cuota = prev.get("proindiviso_cuota")
            es_vpo = bool(prev.get("es_vpo"))
            nombre_agencia = prev.get("nombre_agencia") or "Solvia"
            prev_imgs = prev.get("imagenes") or []
            imagenes = prev_imgs if prev_imgs else ([{"url": f["foto"]}] if f.get("foto") else [])
            thumb = prev.get("thumbnail_url") or f.get("foto")
            planta = prev.get("planta")
            tipologia = map_tipologia(f["grupo"], None, f["titulo"])
            es_cdr = prev.get("subtipo_operacion") == "cesion_remate"
            m2 = f.get("m2") or prev.get("m2")
        else:
            # Tarjeta confirmada banco/especial pendiente de enriquecer en la siguiente tanda
            descripcion_completa = None
            ocupacion = ocupacion_de("", int(f.get("especial") or 0), rentabilidad) or None
            referencia_catastral = None
            es_proindiviso = False
            proindiviso_cuota = None
            es_vpo = False
            nombre_agencia = "Solvia"
            imagenes = [{"url": f["foto"]}] if f.get("foto") else []
            thumb = f.get("foto")
            planta = None
            tipologia = map_tipologia(f["grupo"], None, f["titulo"])
            es_cdr = False
            m2 = f.get("m2")

        # Subtipo operativo en InvestorMAP
        if es_cdr:
            subtipo = "cesion_remate"
        elif ocupacion and ocupacion.lower().startswith("alquilado"):
            subtipo = "reo_libre"
        elif ocupacion in ("ocupado sin título", "ocupado", "en situación especial") or f.get("especial"):
            subtipo = "ocupada"
        elif prev and prev.get("subtipo_operacion") == "ocupada" and not det:
            subtipo = "ocupada"
        else:
            subtipo = "reo_libre"

        # Coordenadas: conservar previas o geocodificar por municipio
        lat = prev.get("lat") if prev else None
        lng = prev.get("lng") if prev else None
        if lat is None or lng is None:
            lat, lng = geocoder.resolve(f["municipio"], f["provincia"])

        precio_int = int(round(float(precio_nuevo)))
        former_portal = int(round(float(f["precio_ant"]))) if f.get("precio_ant") else None
        m2_int = int(round(float(m2))) if m2 is not None and float(m2) > 0 else None
        precio_m2 = int(round(precio_int / m2_int)) if m2_int and m2_int > 0 else None
        direccion_aprox = (f.get("via") or f["titulo"])[:220]

        resumen_clave = clean_summary(
            det.get("descripcion") if det else descripcion_completa,
            [
                nombre_agencia,
                f["clase"].capitalize(),
                ocupacion.capitalize() if ocupacion else "",
                f"PROINDIVISO {proindiviso_cuota}".strip() if es_proindiviso else "",
                "VPO" if es_vpo else "",
            ],
        )

        if prev is None:
            nuevas += 1
            precio_inicial = (
                former_portal if (former_portal and former_portal > precio_int) else precio_int
            )
            bajada_eur = max(0, precio_inicial - precio_int)
            bajada_pct = (
                round(((precio_inicial - precio_int) / precio_inicial) * 100.0, 2)
                if precio_inicial > precio_int
                else 0.0
            )
            num_bajadas = 1 if bajada_eur > 0 else 0
            if bajada_eur > 0:
                bajadas += 1
            history: list[dict[str, Any]] = []
            if former_portal and former_portal > precio_int:
                history.append({"date": today, "price": former_portal, "source": "solvia_former"})
            history.append({"date": today, "price": precio_int})
            precio_anterior = former_portal if (former_portal and former_portal > precio_int) else None
            first_seen_at = now_iso
        else:
            actualizadas += 1
            prev_actual = int(prev["precio_actual"])
            prev_inicial = int(prev.get("precio_inicial") or prev_actual)
            precio_anterior = prev.get("precio_anterior")
            num_bajadas = int(prev.get("num_bajadas") or 0)
            history = list(prev.get("price_history") or [])

            if former_portal and former_portal > prev_inicial:
                prev_inicial = former_portal
                if not precio_anterior:
                    precio_anterior = former_portal

            if precio_int != prev_actual:
                if precio_int < prev_actual:
                    num_bajadas += 1
                    bajadas += 1
                    precio_anterior = prev_actual
                if precio_int > prev_inicial:
                    prev_inicial = precio_int
                history.append({"date": today, "price": precio_int})

            bajada_eur = max(0, prev_inicial - precio_int)
            bajada_pct = (
                round(((prev_inicial - precio_int) / prev_inicial) * 100.0, 2)
                if prev_inicial > precio_int
                else 0.0
            )
            precio_inicial = prev_inicial
            first_seen_at = prev.get("first_seen_at") or now_iso

        rows.append(
            {
                "idealista_id": iid,
                "portal": "solvia",
                "url_anuncio": f"{BASE}{f['ruta']}",
                "titulo": f["titulo"][:300],
                "subtipo_operacion": subtipo,
                "categoria_bien": f["categoria_bien"],
                "tipologia": tipologia,
                "provincia": f["provincia"],
                "municipio": f["municipio"],
                "distrito": None,
                "barrio": None,
                "direccion_aprox": direccion_aprox,
                "lat": lat,
                "lng": lng,
                "precio_actual": precio_int,
                "precio_inicial": int(precio_inicial),
                "precio_anterior": int(precio_anterior) if precio_anterior is not None else None,
                "bajada_pct": bajada_pct,
                "bajada_eur": int(bajada_eur),
                "num_bajadas": int(num_bajadas),
                "price_history": history[-20:],
                "m2": m2_int,
                "precio_m2": precio_m2,
                "habitaciones": int(f["hab"]) if f.get("hab") is not None else None,
                "banos": int(f["banos"]) if f.get("banos") is not None else None,
                "planta": planta,
                "ascensor": None,
                "exterior": None,
                "tipo_anunciante": "profesional",
                "nombre_agencia": nombre_agencia,
                "nombre_contacto": None,
                "telefono_contacto": None,
                "referencia_externa": f["ref"],
                "referencia_catastral": referencia_catastral,
                "thumbnail_url": thumb,
                "imagenes": imagenes,
                "resumen_clave": resumen_clave,
                "descripcion_completa": descripcion_completa,
                "es_proindiviso": es_proindiviso,
                "proindiviso_cuota": proindiviso_cuota,
                "es_vpo": es_vpo,
                "estado_ocupacion_detalle": ocupacion,
                "estado": "activa",
                "first_seen_at": first_seen_at,
                "last_seen_at": now_iso,
                "updated_at": now_iso,
            }
        )

    return rows, nuevas, actualizadas, bajadas


def upsert_batches(rows: list[dict[str, Any]]) -> int:
    total = 0
    headers = {**supabase_headers(), "Prefer": "resolution=merge-duplicates,return=minimal"}
    for i in range(0, len(rows), BATCH_SIZE):
        batch = rows[i : i + BATCH_SIZE]
        resp = requests.post(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers=headers,
            params={"on_conflict": "idealista_id"},
            json=batch,
            timeout=45,
        )
        if not resp.ok:
            raise RuntimeError(f"Error UPSERT lote {i}: HTTP {resp.status_code} {resp.text[:300]}")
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
                "actor_id": "solvia-direct",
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


# ── Ejecución principal (sync + probe) ───────────────────────────────────────

def parse_groups(groups_raw: str) -> list[str]:
    out: list[str] = []
    for raw in groups_raw.split(","):
        g = raw.strip().lower()
        if g == "suelo":
            g = "suelos"
        if g in VALID_GROUPS and g not in out:
            out.append(g)
    return out or list(VALID_GROUPS)


def run_probe() -> int:
    print("=========================================================================")
    print("InvestorMAP · PROBE SOLO LECTURA DE SOLVIA (GitHub Actions)")
    print("=========================================================================")
    web = Web()
    robots_txt = web.cargar_robots()
    print(f"[ROBOTS] OK ({len(robots_txt.splitlines())} líneas)", flush=True)
    for grupo in VALID_GROUPS:
        html_txt = web.pagina(listado_ruta(grupo, "espana", 0))
        if not html_txt:
            print(f"  {grupo}: sin respuesta", flush=True)
            continue
        total, fichas, _ = leer_listado(html_txt, grupo, "espana")
        print(f"  /es/comprar/{grupo:10s} -> total={total} | tarjetas={len(fichas)}", flush=True)
    print("PROBE SOLVIA OK", flush=True)
    return 0


def run_sync(
    operation: str,
    groups_raw: str,
    provinces_raw: str,
    max_details: int,
    max_pages: int,
    include_subastas: bool,
    dry_run: bool,
) -> int:
    started_at = now_utc_iso()
    t0 = time.time()

    if not dry_run and not SUPABASE_KEY:
        print("[ERROR] Falta SUPABASE_SERVICE_KEY en variables de entorno.", flush=True)
        return 1

    groups = parse_groups(groups_raw)
    prov_list = [p.strip() for p in provinces_raw.split(",") if p.strip()]
    zones = [zona_de(p) for p in prov_list] if prov_list else ["espana"]
    is_national = zones == ["espana"]

    print("=" * 72, flush=True)
    print(f"  InvestorMAP — Solvia Directo ({operation.upper()} · Coste Apify: $0.00)", flush=True)
    print(
        f"  Grupos: {groups} | Zonas: {zones} | max_details={max_details} | max_pages={max_pages}",
        flush=True,
    )
    print("=" * 72, flush=True)

    existing_map, alias_by_pair = ({}, {}) if dry_run else fetch_existing_solvia()
    seen_map = {} if dry_run else fetch_solvia_seen()
    particulares_conocidos = sum(1 for v in seen_map.values() if v == "particular")
    print(
        f"[SUPABASE] Solvia previos en Radar: {len(existing_map)} | Caché solvia_seen: {len(seen_map)} "
        f"({particulares_conocidos} particulares ya descartados)",
        flush=True,
    )

    web = Web()
    all_fichas: dict[str, dict[str, Any]] = {}
    completed_categories: set[str] = set()
    blocked_msg: str | None = None

    try:
        web.cargar_robots()
        for zona in zones:
            for grupo in groups:
                print(f"\n[LISTADO] Barriendo Solvia {grupo} ({zona})...", flush=True)
                try:
                    found, completo = barrer_listado(
                        web,
                        grupo=grupo,
                        zona=zona,
                        max_pages=max_pages,
                        include_subastas=include_subastas,
                    )
                except FalloRed as e:
                    print(f"  [WARN] Fallo en {grupo}/{zona}: {e}", flush=True)
                    continue

                print(
                    f"[LISTADO] {grupo}/{zona}: {len(found)} candidatos | completo={completo}",
                    flush=True,
                )
                for f in found.values():
                    # Unificar con ID previo de Apify si ya existía con otro sufijo
                    pair = (f["id1"], f["id2"])
                    if pair in alias_by_pair:
                        f["iid"] = alias_by_pair[pair]
                    all_fichas[f["iid"]] = f

                if is_national and completo:
                    completed_categories.add(map_group_to_category(grupo))
    except Bloqueo as e:
        blocked_msg = str(e)
        print(f"[BLOQUEO] {blocked_msg} — guardando el progreso acumulado.", flush=True)
    except FalloRed as e:
        blocked_msg = f"Fallo de red: {e}"
        print(f"[ERROR RED] {blocked_msg}", flush=True)

    total_vistos = len(all_fichas)
    now_iso = now_utc_iso()
    seen_updates: list[dict[str, Any]] = []

    # Filtrar tarjetas ya descartadas como particulares o sin precio ("a consultar")
    candidatos: list[dict[str, Any]] = []
    skipped_particular_cache = 0
    skipped_no_price = 0
    for f in all_fichas.values():
        iid = f["iid"]
        if seen_map.get(iid) == "particular":
            skipped_particular_cache += 1
            continue
        if not f.get("precio") or f["precio"] <= 0:
            skipped_no_price += 1
            seen_updates.append({"idealista_id": iid, "status": "no_price", "last_seen_at": now_iso})
            continue
        candidatos.append(f)

    print(
        f"\n[FILTRO] Total listados={total_vistos} | Candidatos con precio={len(candidatos)} | "
        f"Saltados (particular en caché)={skipped_particular_cache} | Sin precio (a consultar)={skipped_no_price}",
        flush=True,
    )

    # Enriquecer / verificar fichas `ng-state` pendientes (con checkpoint cada 40)
    details_by_iid: dict[str, dict[str, Any]] = {}
    nuevos_particulares = 0
    nuevos_reos_verificados = 0

    if not blocked_msg and max_details > 0 and candidatos:
        def _needs_detail(f: dict[str, Any]) -> bool:
            iid = f["iid"]
            prev = existing_map.get(iid)
            if prev:
                # Releer solo si le falta descripción completa o catastro/cartera (ej. los 104 de Apify)
                has_desc = bool(prev.get("descripcion_completa"))
                has_own_cartera = bool(
                    prev.get("nombre_agencia")
                    and "Sabadell / Ibercaja" not in str(prev.get("nombre_agencia"))
                )
                return not (has_desc and has_own_cartera)
            return True

        def _priority(f: dict[str, Any]) -> tuple[int, int, float, int]:
            iid = f["iid"]
            prev = existing_map.get(iid)
            # 0 = ya existente de Apify o confirmado banco/especial sin enriquecer; 1 = sin etiqueta (a verificar)
            tier = 0 if (prev or f.get("reo_from_card") == 1) else 1
            esp = 0 if f.get("especial") else 1
            disc = (1.0 - f["precio"] / f["precio_ant"]) if f.get("precio_ant") else 0.0
            return (tier, esp, -disc, int(f.get("precio") or 999999999))

        pendientes = [f for f in candidatos if _needs_detail(f)]
        pendientes.sort(key=_priority)
        a_leer = pendientes[:max_details]
        print(
            f"[FICHAS] Leyendo {len(a_leer)} fichas ng-state pendientes (de {len(pendientes)} sin verificar/enriquecer)...",
            flush=True,
        )

        checkpoint_seen: list[dict[str, Any]] = []
        for idx, f in enumerate(a_leer, start=1):
            iid = f["iid"]
            try:
                html_det = web.pagina(f["ruta"])
                if not html_det:
                    continue
                det = leer_ficha(html_det)
                if det is None:
                    continue
                details_by_iid[iid] = det
                if det.get("reo") == 0:
                    nuevos_particulares += 1
                    checkpoint_seen.append(
                        {
                            "idealista_id": iid,
                            "status": "particular",
                            "cartera": det.get("cartera") or "Particulares",
                            "last_seen_at": now_iso,
                        }
                    )
                else:
                    nuevos_reos_verificados += 1
                    checkpoint_seen.append(
                        {
                            "idealista_id": iid,
                            "status": "reo",
                            "cartera": det.get("cartera") or "",
                            "last_seen_at": now_iso,
                        }
                    )

                if idx == 1 or idx % 15 == 0 or idx == len(a_leer):
                    print(
                        f"  [FICHAS] {idx}/{len(a_leer)} -> REO confirmados={nuevos_reos_verificados} | "
                        f"Particulares descartados={nuevos_particulares}",
                        flush=True,
                    )

                if not dry_run and len(checkpoint_seen) >= 40:
                    upsert_solvia_seen(checkpoint_seen)
                    checkpoint_seen.clear()
            except Bloqueo as e:
                blocked_msg = f"Bloqueo durante lectura de fichas ({idx}/{len(a_leer)}): {e}"
                print(f"[BLOQUEO] {blocked_msg} — guardando lo obtenido hasta ahora.", flush=True)
                break
            except FalloRed as e:
                print(f"  [WARN] Error leyendo ficha {f['ref']}: {e}", flush=True)

        if checkpoint_seen:
            seen_updates.extend(checkpoint_seen)

    if dry_run:
        print(
            f"[DRY-RUN] Candidatos={len(candidatos)} | REO verificados={nuevos_reos_verificados} | "
            f"Particulares descartados={nuevos_particulares}",
            flush=True,
        )
        return 0

    # Guardar caché solvia_seen acumulada
    if seen_updates:
        upsert_solvia_seen(seen_updates)

    # Construir y subir filas válidas (solo REOs confirmados)
    centroids = fetch_muni_centroids()
    geocoder = Geocoder(centroids)
    rows, nuevas, actualizadas, bajadas = build_upsert_rows(
        candidatos, details_by_iid, existing_map, geocoder
    )

    upserted = 0
    if rows:
        upserted = upsert_batches(rows)
        print(
            f"[SUPABASE] Upsert OK: {upserted} activos Solvia (nuevas={nuevas}, actualizadas={actualizadas}, "
            f"bajadas={bajadas}, nominatim={geocoder.nom_calls})",
            flush=True,
        )

    # Retirar automáticamente activos desaparecidos de grupos nacionales completos sin bloqueos
    retiradas = 0
    if is_national and not blocked_msg and completed_categories:
        seen_national_iids = set(all_fichas.keys())
        to_retire: list[str] = []
        active_in_completed = 0
        for iid, prev in existing_map.items():
            if prev.get("estado") != "activa":
                continue
            cat = prev.get("categoria_bien") or "vivienda"
            if cat not in completed_categories:
                continue
            active_in_completed += 1
            if iid not in seen_national_iids:
                to_retire.append(iid)

        if to_retire:
            if active_in_completed > 80 and len(to_retire) > active_in_completed * 0.35:
                print(
                    f"[GUARD] Retirada anómala detectada ({len(to_retire)}/{active_in_completed}); omitida por seguridad.",
                    flush=True,
                )
            else:
                for i in range(0, len(to_retire), 100):
                    chunk = to_retire[i : i + 100]
                    resp = requests.patch(
                        f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
                        headers={**supabase_headers(), "Prefer": "return=minimal"},
                        params={"idealista_id": f"in.({','.join(chunk)})"},
                        json={"estado": "retirada", "updated_at": now_iso},
                        timeout=30,
                    )
                    if resp.ok:
                        retiradas += len(chunk)
                upsert_solvia_seen(
                    [{"idealista_id": iid, "status": "retired", "last_seen_at": now_iso} for iid in to_retire]
                )
                print(f"[CLEANUP] {retiradas} activos Solvia vendidos/retirados automáticamente.", flush=True)

    # Deduplicación Casafari cross-portal
    dedup_clusters, dedup_retired = 0, 0
    if upserted > 0:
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
        f"op={operation} | grupos={','.join(groups)} | zonas={','.join(zones)} | "
        f"fichas={len(details_by_iid)} (REO={nuevos_reos_verificados}, part={nuevos_particulares}) | "
        f"ret={retiradas} | dedup={dedup_clusters}"
    )
    if blocked_msg:
        notas = f"PARCIAL ({blocked_msg[:120]}) | " + notas

    log_run(
        mode=f"solvia_{operation}",
        status="ok" if not blocked_msg else "partial",
        total_recibidos=total_vistos,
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
        f"  Solvia completado en {dur:.1f}s | Coste: $0.00 | Nuevas: {nuevas} | "
        f"Actualizadas: {actualizadas} | Bajadas: {bajadas} | Retiradas: {retiradas} | "
        f"Particulares descartados: {nuevos_particulares + skipped_particular_cache}",
        flush=True,
    )
    print("=" * 72, flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="InvestorMAP Solvia Directo REO & CDR -> Supabase")
    ap.add_argument("--probe", action="store_true", help="Prueba de acceso solo lectura")
    ap.add_argument(
        "--operation",
        choices=["daily", "manual", "probe"],
        default="daily",
        help="daily=Barrido diario automático, manual=Bajo demanda, probe=Solo lectura",
    )
    ap.add_argument(
        "--groups",
        default="viviendas,naves,suelos,locales",
        help="Grupos separados por coma: viviendas,naves,suelos,locales",
    )
    ap.add_argument(
        "--provinces",
        default="",
        help="Opcional: provincias separadas por coma (vacío = toda España)",
    )
    ap.add_argument(
        "--max-details",
        type=int,
        default=250,
        help="Máximo de fichas ng-state nuevas a leer por ejecución",
    )
    ap.add_argument(
        "--max-pages",
        type=int,
        default=0,
        help="Máximo de páginas por listado (0 = todas)",
    )
    ap.add_argument(
        "--include-subastas",
        action="store_true",
        help="Incluir activos marcados como subasta / venta flash en Solvia",
    )
    ap.add_argument("--dry-run", action="store_true", help="No escribe en Supabase")
    args = ap.parse_args()

    try:
        if args.probe or args.operation == "probe":
            return run_probe()
        return run_sync(
            operation=args.operation,
            groups_raw=args.groups,
            provinces_raw=args.provinces,
            max_details=max(0, args.max_details),
            max_pages=max(0, args.max_pages),
            include_subastas=args.include_subastas,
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
