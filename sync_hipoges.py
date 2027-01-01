#!/usr/bin/env python3
"""
InvestorMAP — Granja de Oportunidades: sync_hipoges.py
Sincronización 100 % manual (coste 0 € de Apify) de activos REO y Cesiones de
Remate (CDR) desde realestate.hipoges.com hacia Supabase (`public.granja_ocupadas`).

Características:
  - HTTP puro (requests + BeautifulSoup), respeta robots.txt, pausa de 5s entre páginas
    y parada limpia ante cualquier bloqueo HTTP 401/403/429 o Imperva/Incapsula.
  - Soporta operación: `cdr`, `reo` o `both` (CDR + REO).
  - Soporta grupos: `viviendas`, `naves`, `suelo` (urbano y rústico) y `locales`.
  - Enriquecimiento de fichas individuales (fotos, descripción, ocupación, referencia
    catastral, proindiviso, VPO, planta, ascensor, CEE) conservando fichas ya leídas
    en Supabase para evitar peticiones repetidas.
  - Geocodificación por municipio (caché Supabase + Nominatim) y deduplicación Casafari.
  - Registro de ejecución en `public.granja_ocupadas_runs` con coste $0.00.
"""

from __future__ import annotations

import argparse
import datetime as dt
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
BASE = os.getenv("HIPOGES_BASE", "https://realestate.hipoges.com").rstrip("/")
PAUSA = float(os.getenv("HIPOGES_PAUSA", "5"))
CONTACTO = os.getenv("HIPOGES_CONTACTO", "").strip()
SUPABASE_URL = os.getenv("SUPABASE_URL", "https://grjbvzrscxljxzjoqyky.supabase.co").rstrip("/")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_KEY", "").strip()

POR_PAGINA = 20
BATCH_SIZE = 100
MAX_NOMINATIM_CALLS = 25

# Recuadro nacional (Península + Baleares) + Canarias aparte
MAPA = "?bshape=itjh@efbjH~b%7D~B%3F%3FvmnoB_c%7D~B%3F%3FwmnoB"
GROUP_SLUGS = {
    "viviendas": "pisos-y-casas",
    "naves": "locales-y-naves",
    "locales": "locales-y-naves",
    "suelo": "terrenos",
}
OPERACION_SLUGS = {"REO": "venta", "CDR": "auction"}

RE_REF = re.compile(r"/es/detail/([A-Z0-9]+-[A-Z0-9]+)", re.I)
RE_PRECIO = re.compile(r"(\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?\s*€")
RE_M2 = re.compile(r"(\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?\s*m²")
RE_HAB = re.compile(r"(\d+)\s*Habs?\b", re.I)
RE_BANO = re.compile(r"(\d+)\s*Baños?\b", re.I)
RE_TOTAL = re.compile(r"([\d.]+)\s+(?:pisos|casas|locales|naves|terrenos|inmuebles)", re.I)
RE_PLANTA = re.compile(r"Planta\s+(\S{1,12})\s+Planta\b")
RE_CEE = re.compile(r"\b(Exento|En trámite|[A-G])\s+CEE\b")
RE_CATASTRO = re.compile(r"(?<![0-9A-Z])(?:\d{7}[A-Z]{2}\d{4}[A-Z]|\d{5}[A-Z]\d{8})\d{4}[A-Z]{2}")
RE_DET_M2 = re.compile(r"(\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?\s*(?:\|\s*)?Metros cuadrados", re.I)
RE_DET_HAB = re.compile(r"(\d+)\s*(?:\|\s*)?Habitaciones", re.I)
RE_DET_BANO = re.compile(r"(\d+)\s*(?:\|\s*)?Baños", re.I)
RE_DET_TIPO = re.compile(r"Tipo de propiedad\s*\|\s*([^|]{2,60})", re.I)
RE_META_M2 = re.compile(r"de\s+(\d{1,3}(?:\.\d{3})+|\d+)\s*m²", re.I)
RE_DISCARD_TYPE = re.compile(
    r"^(?:trastero|garaje|plaza\s+de\s+garaje|aparcamiento|parking|amarre|bodega|cuarto\s+trastero)\b",
    re.I,
)
VIAS = re.compile(
    r"^(calle|c/|cl|avenida|av|avda|plaza|paseo|carretera|camino|urbanizaci[oó]n|lugar|pasaje|"
    r"ca[nñ]ada|partida|pol[ií]gono|paraje|r[uú]a|ronda|traves[ií]a|barrio|barriada|carrer|"
    r"residencial|callej[oó]n|cuesta|sector|bloque)\b",
    re.I,
)
RELLENO = re.compile(
    r"^(?:NO COBRAMOS COMISI|Hipoges es una plataforma|Hipoges cuenta con|¿Necesitas financiaci|"
    r"Te ofrecemos la posibilidad de financiac|Entra en Finanwin)",
    re.I,
)

# Normalización de provincias para unificarlas con las ya existentes en `granja_ocupadas`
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
    "asturias": "Asturias",
    "principado de asturias": "Asturias",
    "navarra": "Navarra",
    "nafarroa": "Navarra",
    "cantabria": "Cantabria",
    "murcia": "Murcia",
    "region de murcia": "Murcia",
    "madrid": "Madrid",
    "comunidad de madrid": "Madrid",
    "malaga": "Málaga",
    "almeria": "Almería",
    "cadiz": "Cádiz",
    "cordoba": "Córdoba",
    "jaen": "Jaén",
    "caceres": "Cáceres",
    "leon": "León",
    "avila": "Ávila",
}


class Bloqueo(Exception):
    """La web ha bloqueado o rechazado el acceso: se detiene inmediatamente."""


class FalloRed(Exception):
    """Error técnico pasajero."""


def now_utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def today_str() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")


def _norm_key(s: str | None) -> str:
    if not s:
        return ""
    raw = unicodedata.normalize("NFD", s.lower().strip())
    raw = "".join(c for c in raw if unicodedata.category(c) != "Mn")
    return re.sub(r"[^a-z0-9]+", " ", raw).strip()


def normalize_province(raw: str) -> str:
    cleaned = re.sub(r"\s+", " ", (raw or "").strip())
    if not cleaned:
        return "España"
    key = _norm_key(cleaned)
    if key in PROVINCE_ALIASES:
        return PROVINCE_ALIASES[key]
    if "/" in cleaned:
        first_part = cleaned.split("/", 1)[0].strip()
        k2 = _norm_key(first_part)
        if k2 in PROVINCE_ALIASES:
            return PROVINCE_ALIASES[k2]
        return first_part
    return cleaned


def supabase_headers() -> dict[str, str]:
    headers = {
        "apikey": SUPABASE_KEY,
        "Content-Type": "application/json",
    }
    if SUPABASE_KEY.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {SUPABASE_KEY}"
    return headers


# ── Robots & Cliente HTTP respetuoso ─────────────────────────────────────────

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
                "Accept": "text/html",
                "Accept-Language": "es-ES,es;q=0.9",
            }
        )
        self.ultima = 0.0
        self.reglas: list[tuple[str, bool]] | None = None

    def _get(self, url: str) -> requests.Response:
        espera = self.ultima + PAUSA + random.uniform(0, PAUSA * 0.3) - time.monotonic()
        if self.ultima > 0 and espera > 0:
            time.sleep(espera)
        try:
            return self.s.get(url, timeout=40)
        finally:
            self.ultima = time.monotonic()

    def cargar_robots(self) -> tuple[int, int]:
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
                raise FalloRed(f"No se pudo leer robots.txt tras 3 intentos: {e}")
            if r.status_code in (401, 403, 429):
                raise Bloqueo(f"robots.txt devolvió HTTP {r.status_code}")
            if r.status_code >= 500:
                if intento < 3:
                    wait_s = 6 * intento
                    print(f"[WEB][RETRY] robots.txt HTTP {r.status_code} (intento {intento}/3), esperando {wait_s}s", flush=True)
                    time.sleep(wait_s)
                    continue
                raise FalloRed(f"robots.txt devolvió HTTP {r.status_code}")
            if "Incapsula incident" in r.text or "Request unsuccessful" in r.text:
                raise Bloqueo("Imperva/Incapsula bloqueó robots.txt")
            self.reglas = reglas_robots(r.text if r.status_code == 200 else "")
            return r.status_code, len(self.reglas)
        raise FalloRed(f"No se pudo leer robots.txt: {last_err}")

    def pagina(self, ruta: str) -> tuple[int, str | None]:
        if self.reglas is None:
            self.cargar_robots()
        assert self.reglas is not None
        if not permitido(self.reglas, ruta):
            raise Bloqueo(f"robots.txt no permite leer {ruta.split('?')[0]}")
        for intento in (1, 2, 3):
            try:
                r = self._get(BASE + ruta)
            except requests.RequestException as e:
                if intento == 3:
                    raise FalloRed(str(e))
                time.sleep(PAUSA * (intento * 2))
                continue
            if r.status_code in (401, 403, 429):
                raise Bloqueo(f"{ruta} devolvió HTTP {r.status_code}")
            if r.status_code == 404:
                return 404, None
            if r.status_code >= 400:
                if intento == 3:
                    raise FalloRed(f"{ruta} devolvió HTTP {r.status_code}")
                time.sleep(PAUSA * (intento * 2))
                continue
            r.encoding = "utf-8"
            if "Incapsula incident" in r.text or "Request unsuccessful" in r.text:
                raise Bloqueo(f"Imperva/Incapsula bloqueó {ruta}")
            return r.status_code, r.text
        return 500, None

    def descargar_sitemap(self) -> list[str]:
        if self.reglas is None:
            self.cargar_robots()
        last_err: Exception | None = None
        for intento in (1, 2, 3):
            try:
                r = self._get(BASE + "/activo_es_sitemap.xml")
            except requests.RequestException as e:
                last_err = e
                if intento < 3:
                    wait_s = 8 * intento
                    print(f"[WEB][RETRY] sitemap timeout/red (intento {intento}/3), esperando {wait_s}s: {e}", flush=True)
                    time.sleep(wait_s)
                    continue
                raise FalloRed(f"activo_es_sitemap.xml falló tras 3 intentos: {e}")
            if r.status_code in (401, 403, 429):
                raise Bloqueo(f"activo_es_sitemap.xml devolvió HTTP {r.status_code}")
            if r.status_code >= 500:
                if intento < 3:
                    wait_s = 8 * intento
                    print(f"[WEB][RETRY] sitemap HTTP {r.status_code} (intento {intento}/3), esperando {wait_s}s", flush=True)
                    time.sleep(wait_s)
                    continue
                raise FalloRed(f"activo_es_sitemap.xml devolvió HTTP {r.status_code}")
            if r.status_code != 200:
                raise FalloRed(f"activo_es_sitemap.xml devolvió HTTP {r.status_code}")
            if "Incapsula incident" in r.text or "Request unsuccessful" in r.text:
                raise Bloqueo("Imperva/Incapsula bloqueó activo_es_sitemap.xml")
            refs = [m.group(1).upper() for m in RE_REF.finditer(r.text)]
            return list(dict.fromkeys(refs))
        raise FalloRed(f"No se pudo descargar sitemap: {last_err}")


# ── Parsers HTML de Hipoges ──────────────────────────────────────────────────

def entero(t: str) -> int:
    return int(t.replace(".", ""))


def fotos_de(nodo: Any, ref: str) -> list[str]:
    marca, vistas = f"/{ref.lower()}/", []
    for img in nodo.find_all("img", src=True):
        u = img["src"]
        if u.startswith("https://") and marca in u.lower() and u not in vistas:
            vistas.append(u)
    return vistas


def localizar(titulo: str) -> tuple[str, str]:
    partes = [p.strip() for p in titulo.split(",") if p.strip()]
    if not partes:
        return "", ""
    provincia = partes[-1]
    if len(partes) >= 3:
        return partes[-2], provincia
    if len(partes) == 2:
        cola = partes[0].split(" en ", 1)[-1].strip()
        return (provincia if VIAS.match(cola) else cola), provincia
    return "", provincia.split(" en ", 1)[-1]


def listados_para_slug(tipo: str, slug: str) -> list[str]:
    op = OPERACION_SLUGS[tipo]
    return [
        f"/es/point/{op}/{slug}/espana/5{MAPA}",
        f"/es/{op}/{slug}/espana/las-palmas",
        f"/es/{op}/{slug}/espana/santa-cruz-de-tenerife",
    ]


def clasificar_item(titulo: str, slug: str, allowed_groups: set[str]) -> tuple[str, str, str] | None:
    """Devuelve (clase_legible, categoria_bien, tipologia) o None si no entra en los grupos pedidos."""
    t = titulo.lower()
    if slug == "pisos-y-casas":
        if "viviendas" not in allowed_groups:
            return None
        if any(k in t for k in ("chalet", "casa ", "adosad", "paread", "unifamiliar", "villa")):
            tip = "chalet"
        elif "dúplex" in t or "duplex" in t:
            tip = "duplex"
        elif "ático" in t or "atico" in t:
            tip = "penthouse"
        elif "estudio" in t:
            tip = "studio"
        else:
            tip = "flat"
        return ("vivienda", "vivienda", tip)

    if slug == "locales-y-naves":
        es_nave = t.startswith(("industrial", "nave"))
        if es_nave:
            if "naves" not in allowed_groups:
                return None
            return ("nave", "nave", "nave")
        if "locales" not in allowed_groups:
            return None
        if t.startswith("oficina"):
            return ("oficina", "local", "oficina")
        if t.startswith("edificio"):
            return ("edificio", "otro", "edificio")
        return ("local", "local", "local")

    if slug == "terrenos":
        if "suelo" not in allowed_groups:
            return None
        es_rustico = t.startswith(("finca r", "suelo r", "terreno r"))
        return ("suelo rústico" if es_rustico else "suelo urbano", "finca", "finca")

    return None


def leer_listado(
    texto: str, tipo: str, slug: str, allowed_groups: set[str]
) -> tuple[int | None, list[dict[str, Any]], set[str]]:
    sopa = BeautifulSoup(texto, "html.parser")
    for x in sopa(["script", "style", "noscript"]):
        x.decompose()
    total = None
    for h1 in sopa.find_all("h1"):
        m = RE_TOTAL.search(h1.get_text(" ", strip=True))
        if m:
            total = entero(m.group(1))
            break

    fichas: dict[str, dict[str, Any]] = {}
    vistas: set[str] = set()
    for a in sopa.find_all("a", href=RE_REF):
        m_ref = RE_REF.search(a["href"])
        if not m_ref:
            continue
        ref = m_ref.group(1).upper()
        if ref in vistas:
            continue
        tarjeta = None
        for nodo in a.parents:
            otras = {
                RE_REF.search(x["href"]).group(1).upper()
                for x in nodo.find_all("a", href=RE_REF)
                if RE_REF.search(x["href"])
            }
            if otras - {ref}:
                break
            if RE_PRECIO.search(nodo.get_text(" ", strip=True)):
                tarjeta = nodo
                break
        vistas.add(ref)
        if tarjeta is None:
            continue

        etiquetas = {t.strip().upper() for t in tarjeta.stripped_strings}
        exterior = tarjeta
        for nodo in tarjeta.parents:
            otras = {
                RE_REF.search(x["href"]).group(1).upper()
                for x in nodo.find_all("a", href=RE_REF)
                if RE_REF.search(x["href"])
            }
            if otras - {ref}:
                break
            etiquetas |= {t.strip().upper() for t in nodo.stripped_strings}
            exterior = nodo
        foto = next(iter(fotos_de(exterior, ref)), None)
        es_cdr = any(e.startswith("CESIÓN DE REMATE") for e in etiquetas)
        if tipo == "CDR" and not es_cdr:
            continue
        if tipo == "REO" and "SUBASTA" in etiquetas:
            continue

        h = tarjeta.find(["h2", "h3", "h4"]) or a
        titulo = re.sub(r"\s+", " ", h.get_text(" ", strip=True)) or a.get("aria-label", "")
        clasif = clasificar_item(titulo, slug, allowed_groups)
        if clasif is None:
            continue
        clase_legible, categoria_bien, tipologia = clasif

        cuerpo = tarjeta.get_text(" ", strip=True).replace("\xa0", " ").replace(titulo, " ")
        precios = [entero(p) for p in RE_PRECIO.findall(cuerpo)]
        if not precios or precios[0] <= 0:
            continue
        m2, hab, ban = RE_M2.search(cuerpo), RE_HAB.search(cuerpo), RE_BANO.search(cuerpo)
        municipio_raw, provincia_raw = localizar(titulo)
        provincia = normalize_province(provincia_raw)
        municipio = (municipio_raw or provincia).strip()

        fichas[ref] = {
            "ref": ref,
            "tipo": "CDR" if es_cdr else tipo,
            "clase": clase_legible,
            "categoria_bien": categoria_bien,
            "tipologia": tipologia,
            "titulo": titulo,
            "municipio": municipio,
            "provincia": provincia,
            "m2": entero(m2.group(1)) if m2 else None,
            "hab": int(hab.group(1)) if hab else None,
            "banos": int(ban.group(1)) if ban else None,
            "precio": precios[0],
            "precio_ant": precios[1] if len(precios) > 1 and precios[1] > precios[0] else None,
            "foto": foto,
        }
    return total, list(fichas.values()), vistas


def leer_ficha(texto: str, ref: str) -> dict[str, Any]:
    sopa = BeautifulSoup(texto, "html.parser")
    for x in sopa(["script", "style", "noscript", "footer"]):
        x.decompose()
    fotos = fotos_de(sopa, ref)
    extras: list[str] = []
    for tarjeta in sopa.find_all("init-feature-card"):
        textos = list(tarjeta.stripped_strings)
        if len(textos) == 2 and textos[0] == textos[1] and textos[0] not in extras:
            extras.append(textos[0])
    descripcion = ""
    for h2 in sopa.find_all(["h2", "h3"]):
        if h2.get_text(strip=True) == "Descripción" and h2.parent:
            lineas = [
                re.sub(r"\s+", " ", x).strip()
                for p in h2.parent.find_all("p")
                for x in p.get_text("\n").split("\n")
            ]
            descripcion = "\n".join(x for x in lineas if x and not RELLENO.match(x))[:4500]
            break
    t = re.sub(r"\s+", " ", sopa.get_text(" ", strip=True))
    corte = t.find("También puede interesarte")
    if corte > 0:
        t = t[:corte]
    t = t[max(t.find("Descripción"), 0) :]
    b = t.lower()
    if re.search(
        r"desconocer su estado de ocupaci[oó]n|se desconoce (?:su|el) estado de ocupaci[oó]n", b
    ):
        ocup = "ocupación desconocida"
    elif re.search(
        r"(?:inmueble|vivienda|piso|casa|actualmente|est[aá]|se encuentra)\s+(?:\w+\s+)?alquilad[oa]",
        b,
    ):
        ocup = "alquilado"
    elif "ocupada por terceros" in b or "ocupado por terceros" in b:
        ocup = "ocupado por terceros"
    elif "sin posesión" in b or re.search(r"(?:inmueble|vivienda|piso|casa)\s+ocupad[oa]", b):
        ocup = "sin posesión"
    else:
        ocup = ""
    cat = RE_CATASTRO.search(t)
    planta, cee = RE_PLANTA.search(t), RE_CEE.search(t)
    extras_low = " ".join(extras).lower()
    ascensor = True if "ascensor" in extras_low else None
    exterior = True if any(k in extras_low for k in ("exterior", "terraza", "balcón", "balcon")) else None

    return {
        "fotos": fotos[:30],
        "descripcion": descripcion,
        "planta": re.sub(r"^(\d+)\D+$", r"\1ª", planta.group(1)) if planta else "",
        "extras": ", ".join(extras),
        "cee": cee.group(1) if cee else "",
        "ascensor": ascensor,
        "exterior": exterior,
        "ocupacion": ocup,
        "vpo": bool(re.search(r"protecci[oó]n oficial|protecci[oó]n p[uú]blica|\bvpo\b|\bvpp\b", b)),
        "catastro": cat.group(0) if cat else "",
        "proindiviso": bool(
            re.search(
                r"(?<!sin )proindivis|(?:cuota|parte|mitad) indivisa|parte porcentual|nuda propiedad|"
                r"\d+(?:,\d+)?\s*%\s*(?:de la propiedad|del? (?:pleno )?dominio|del inmueble)",
                b,
            )
            and not re.search(r"100\s*%\s*(?:de la propiedad|del? (?:pleno )?dominio)", b)
        ),
    }


def classify_standalone_type(
    tipo_prop: str, titulo: str, allowed_groups: set[str]
) -> tuple[str, str, str] | None:
    """Clasifica una ficha individual leída desde el sitemap; devuelve None si se descarta."""
    cand = f"{tipo_prop} {titulo}".strip().lower()
    if RE_DISCARD_TYPE.search(tipo_prop.strip()) or RE_DISCARD_TYPE.search(titulo.strip()):
        return None
    if any(k in cand for k in ("nave ", "industrial", "almacén industrial", "almacen industrial", "polígono industrial")):
        return ("nave", "nave", "nave") if "naves" in allowed_groups else None
    if any(
        k in cand
        for k in (
            "suelo ",
            "terreno",
            "solar",
            "parcela",
            "finca r",
            "finca u",
            "rústic",
            "rustic",
            "urbanizable",
        )
    ):
        if "suelo" not in allowed_groups:
            return None
        es_rust = any(k in cand for k in ("rústic", "rustic", "finca r", "suelo r", "terreno r"))
        return ("suelo rústico" if es_rust else "suelo urbano", "finca", "finca")
    if any(k in cand for k in ("local", "oficina", "comercial", "despacho", "hotel", "edificio")):
        if "locales" not in allowed_groups:
            return None
        if "oficina" in cand or "despacho" in cand:
            return ("oficina", "local", "oficina")
        if "edificio" in cand:
            return ("edificio", "otro", "edificio")
        return ("local", "local", "local")
    if any(
        k in cand
        for k in (
            "piso",
            "vivienda",
            "casa",
            "chalet",
            "adosad",
            "paread",
            "dúplex",
            "duplex",
            "ático",
            "atico",
            "estudio",
            "apartamento",
            "unifamiliar",
            "loft",
            "villa",
        )
    ):
        if "viviendas" not in allowed_groups:
            return None
        if any(k in cand for k in ("chalet", "casa", "adosad", "paread", "unifamiliar", "villa")):
            tip = "chalet"
        elif "dúplex" in cand or "duplex" in cand:
            tip = "duplex"
        elif "ático" in cand or "atico" in cand:
            tip = "penthouse"
        elif "estudio" in cand:
            tip = "studio"
        else:
            tip = "flat"
        return ("vivienda", "vivienda", tip)
    return None


def parse_standalone_detail(
    html_text: str, ref: str, allowed_groups: set[str]
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str]:
    """
    Parsea una ficha `/es/detail/{ref}` obtenida desde el sitemap sin pasar por el listado.
    Devuelve (ficha_dict, detail_dict, reason). Si ficha_dict es None, el activo se descarta.
    """
    sopa = BeautifulSoup(html_text, "html.parser")
    page_title = re.sub(r"\s+", " ", (sopa.title.get_text(" ", strip=True) if sopa.title else ""))
    meta_tag = sopa.find("meta", attrs={"name": "description"})
    meta_desc = str(meta_tag.get("content", "")) if meta_tag else ""
    h1_el = sopa.find("h1")
    h1_text = re.sub(r"\s+", " ", h1_el.get_text(" ", strip=True)) if h1_el else ""

    for x in sopa(["script", "style", "noscript", "footer", "nav", "header"]):
        x.decompose()

    pipe_text = re.sub(r"\s+", " ", sopa.get_text(" | ", strip=True))
    corte_rel = pipe_text.find("También puede interesarte")
    if corte_rel > 0:
        pipe_text = pipe_text[:corte_rel]

    idx_desc = pipe_text.find("Descripción")
    head_block = pipe_text[:idx_desc] if idx_desc > 0 else pipe_text[:1200]
    head_low = head_block.lower()

    es_cdr = "cesión de remate" in head_low or "cesion de remate" in head_low or "valoración cdr" in head_low
    es_subasta_titulo = "en subasta" in page_title.lower() or "en subasta" in meta_desc.lower()
    if es_subasta_titulo and not es_cdr:
        return None, None, "subasta_descartada"

    m_tipo = RE_DET_TIPO.search(pipe_text)
    tipo_prop = m_tipo.group(1).strip() if m_tipo else ""
    titulo = h1_text or page_title.replace(" - Hipoges", "").strip()
    if not titulo:
        return None, None, "sin_titulo"

    clasif = classify_standalone_type(tipo_prop, titulo, allowed_groups)
    if clasif is None:
        return None, None, f"tipo_descartado:{tipo_prop or titulo[:30]}"
    clase_legible, categoria_bien, tipologia = clasif

    precios = [entero(p) for p in RE_PRECIO.findall(head_block)]
    if not precios:
        precios = [entero(p) for p in RE_PRECIO.findall(meta_desc)]
    precios = [p for p in precios if p > 0]
    if not precios:
        return None, None, "sin_precio"
    precio_actual = precios[0]
    precio_ant = precios[1] if len(precios) > 1 and precios[1] > precio_actual else None

    # Localización fiable desde <title> ("... en Municipio, Provincia - Hipoges") o <h1>
    loc_source = page_title.replace(" - Hipoges", "").strip()
    if " en " in loc_source:
        loc_tail = loc_source.rsplit(" en ", 1)[-1].strip()
    else:
        loc_tail = titulo
    muni_raw, prov_raw = localizar(loc_tail)
    if not prov_raw:
        muni_raw, prov_raw = localizar(titulo)
    provincia = normalize_province(prov_raw)
    municipio = (muni_raw or provincia).strip()

    m_m2 = RE_DET_M2.search(pipe_text) or RE_META_M2.search(meta_desc) or RE_M2.search(head_block)
    m_hab = RE_DET_HAB.search(pipe_text)
    m_ban = RE_DET_BANO.search(pipe_text)

    det = leer_ficha(html_text, ref)
    foto = det["fotos"][0] if det["fotos"] else None

    ficha = {
        "ref": ref,
        "tipo": "CDR" if es_cdr else "REO",
        "clase": clase_legible,
        "categoria_bien": categoria_bien,
        "tipologia": tipologia,
        "titulo": titulo,
        "municipio": municipio,
        "provincia": provincia,
        "m2": entero(m_m2.group(1)) if m_m2 else None,
        "hab": int(m_hab.group(1)) if m_hab else None,
        "banos": int(m_ban.group(1)) if m_ban else None,
        "precio": precio_actual,
        "precio_ant": precio_ant,
        "foto": foto,
    }
    return ficha, det, "ok"


def barrer_slug(
    web: Web,
    tipo: str,
    slug: str,
    allowed_groups: set[str],
    max_pages: int,
) -> tuple[dict[str, dict[str, Any]], bool]:
    todo: dict[str, dict[str, Any]] = {}
    completo = True
    for ruta in listados_para_slug(tipo, slug):
        vistas_ruta: set[str] = set()
        total: int | None = None
        n = 1
        while True:
            if max_pages > 0 and n > max_pages:
                completo = False
                break
            sep = "&" if "?" in ruta else "?"
            _, texto = web.pagina(ruta if n == 1 else f"{ruta}{sep}page={n}")
            if texto is None:
                if n == 1:
                    completo = completo and "/point/" not in ruta
                break
            t, fichas, vistas = leer_listado(texto, tipo, slug, allowed_groups)
            if t is not None:
                total = t
            if n == 1 and total is None and not vistas:
                print(f"  [WARN] Sin resultados en {ruta}", flush=True)
                break
            nuevas = vistas - vistas_ruta
            vistas_ruta |= vistas
            for f in fichas:
                todo[f["ref"]] = f
            if n == 1 or n % 10 == 0:
                print(
                    f"  {tipo} {slug} pág {n}: vistas={len(vistas_ruta)}/{total or '?'} | válidas={len(todo)}",
                    flush=True,
                )
            if not nuevas or (total is not None and len(vistas_ruta) >= total):
                break
            if total and n > total // POR_PAGINA + 5:
                break
            n += 1
        if total and len(vistas_ruta) < total * 0.95:
            completo = False
    return todo, completo


# ── Supabase helpers (lectura caché + geocoding + upsert + dedup + log) ─────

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


def fetch_existing_hipoges() -> dict[str, dict[str, Any]]:
    existing: dict[str, dict[str, Any]] = {}
    offset = 0
    step = 500
    while True:
        resp = _supabase_get_with_retry(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={
                "portal": "eq.hipoges",
                "order": "id.asc",
                "select": (
                    "idealista_id,subtipo_operacion,precio_actual,precio_inicial,precio_anterior,"
                    "bajada_pct,bajada_eur,num_bajadas,price_history,estado,first_seen_at,"
                    "lat,lng,planta,ascensor,exterior,referencia_catastral,thumbnail_url,imagenes,"
                    "resumen_clave,descripcion_completa,es_proindiviso,es_vpo,estado_ocupacion_detalle"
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


def fetch_muni_centroids() -> dict[tuple[str, str], tuple[float, float]]:
    """Construye tabla de centroides (municipio, provincia) desde activos ya geocodificados en Supabase."""
    accum: dict[tuple[str, str], list[tuple[float, float]]] = {}
    try:
        resp = requests.get(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": "0-2999"},
            params={
                "select": "municipio,provincia,lat,lng",
                "lat": "not.is.null",
                "lng": "not.is.null",
            },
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

    centroids: dict[tuple[str, str], tuple[float, float]] = {}
    for k, pts in accum.items():
        lat = sum(p[0] for p in pts) / len(pts)
        lng = sum(p[1] for p in pts) / len(pts)
        centroids[k] = (round(lat, 6), round(lng, 6))
    return centroids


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
            q = f"{clean_muni}, {provincia}, España"
            r = requests.get(
                "https://nominatim.openstreetmap.org/search",
                params={"q": q, "format": "json", "limit": 1, "countrycodes": "es"},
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
    details_by_ref: dict[str, dict[str, Any]],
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
        ref = f["ref"]
        iid = f"hipoges-{ref}"
        prev = existing_map.get(iid)
        det = details_by_ref.get(ref)

        # Conservar campos de ficha previa si ya estaba enriquecida y no se releyó hoy
        if det:
            fotos = det["fotos"] or ([f["foto"]] if f.get("foto") else [])
            desc_parts = [det["descripcion"]] if det["descripcion"] else []
            meta_bits = []
            if det["extras"]:
                meta_bits.append(f"Equipamiento: {det['extras']}")
            if det["cee"]:
                meta_bits.append(f"Certificado energético: {det['cee']}")
            if meta_bits:
                desc_parts.append(" | ".join(meta_bits))
            descripcion_completa = "\n\n".join(desc_parts)[:6000] if desc_parts else None
            planta = det["planta"] or None
            ascensor = det["ascensor"]
            exterior = det["exterior"]
            referencia_catastral = det["catastro"] or None
            ocupacion = det["ocupacion"] or None
            es_proindiviso = bool(det["proindiviso"])
            es_vpo = bool(det["vpo"])
            imagenes = [{"url": u} for u in fotos[:20]]
            thumb = fotos[0] if fotos else f.get("foto")
        elif prev:
            descripcion_completa = prev.get("descripcion_completa")
            planta = prev.get("planta")
            ascensor = prev.get("ascensor")
            exterior = prev.get("exterior")
            referencia_catastral = prev.get("referencia_catastral")
            ocupacion = prev.get("estado_ocupacion_detalle")
            es_proindiviso = bool(prev.get("es_proindiviso"))
            es_vpo = bool(prev.get("es_vpo"))
            prev_imgs = prev.get("imagenes") or []
            imagenes = prev_imgs if prev_imgs else ([{"url": f["foto"]}] if f.get("foto") else [])
            thumb = prev.get("thumbnail_url") or f.get("foto")
        else:
            descripcion_completa = None
            planta = None
            ascensor = None
            exterior = None
            referencia_catastral = None
            ocupacion = None
            es_proindiviso = False
            es_vpo = False
            imagenes = [{"url": f["foto"]}] if f.get("foto") else []
            thumb = f.get("foto")

        # Subtipo operativo en InvestorMAP
        if f["tipo"] == "CDR":
            subtipo = "cesion_remate"
        elif ocupacion in ("ocupado por terceros", "sin posesión"):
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

        precio_nuevo = int(f["precio"])
        former_portal = int(f["precio_ant"]) if f.get("precio_ant") else None
        m2 = f.get("m2")
        precio_m2 = round(precio_nuevo / m2) if m2 and m2 > 0 else None

        direccion_aprox = (
            f["titulo"].split(" en ", 1)[1].strip() if " en " in f["titulo"] else f["titulo"]
        )[:220]

        resumen_clave = clean_summary(
            descripcion_completa,
            [
                f"Hipoges · {'Cesión de remate (CDR)' if f['tipo'] == 'CDR' else 'REO Banco'}",
                f["clase"].capitalize(),
                ocupacion.capitalize() if ocupacion else "",
                "PROINDIVISO" if es_proindiviso else "",
                "VPO" if es_vpo else "",
            ],
        )

        if prev is None:
            nuevas += 1
            precio_inicial = (
                former_portal if (former_portal and former_portal > precio_nuevo) else precio_nuevo
            )
            bajada_eur = max(0, precio_inicial - precio_nuevo)
            bajada_pct = (
                round(((precio_inicial - precio_nuevo) / precio_inicial) * 100.0, 2)
                if precio_inicial > precio_nuevo
                else 0.0
            )
            num_bajadas = 1 if bajada_eur > 0 else 0
            if bajada_eur > 0:
                bajadas += 1
            history: list[dict[str, Any]] = []
            if former_portal and former_portal > precio_nuevo:
                history.append({"date": today, "price": former_portal, "source": "hipoges_former"})
            history.append({"date": today, "price": precio_nuevo})
            precio_anterior = former_portal if (former_portal and former_portal > precio_nuevo) else None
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

            if precio_nuevo != prev_actual:
                if precio_nuevo < prev_actual:
                    num_bajadas += 1
                    bajadas += 1
                    precio_anterior = prev_actual
                if precio_nuevo > prev_inicial:
                    prev_inicial = precio_nuevo
                history.append({"date": today, "price": precio_nuevo})

            bajada_eur = max(0, prev_inicial - precio_nuevo)
            bajada_pct = (
                round(((prev_inicial - precio_nuevo) / prev_inicial) * 100.0, 2)
                if prev_inicial > precio_nuevo
                else 0.0
            )
            precio_inicial = prev_inicial
            first_seen_at = prev.get("first_seen_at") or now_iso

        rows.append(
            {
                "idealista_id": iid,
                "portal": "hipoges",
                "url_anuncio": f"{BASE}/es/detail/{ref}",
                "titulo": f["titulo"][:300],
                "subtipo_operacion": subtipo,
                "categoria_bien": f["categoria_bien"],
                "tipologia": f["tipologia"],
                "provincia": f["provincia"],
                "municipio": f["municipio"],
                "distrito": None,
                "barrio": None,
                "direccion_aprox": direccion_aprox,
                "lat": lat,
                "lng": lng,
                "precio_actual": precio_nuevo,
                "precio_inicial": precio_inicial,
                "precio_anterior": precio_anterior,
                "bajada_pct": bajada_pct,
                "bajada_eur": bajada_eur,
                "num_bajadas": num_bajadas,
                "price_history": history[-20:],
                "m2": m2,
                "precio_m2": precio_m2,
                "habitaciones": f.get("hab"),
                "banos": f.get("banos"),
                "planta": planta,
                "ascensor": ascensor,
                "exterior": exterior,
                "tipo_anunciante": "profesional",
                "nombre_agencia": "Hipoges",
                "nombre_contacto": None,
                "telefono_contacto": None,
                "referencia_externa": ref,
                "referencia_catastral": referencia_catastral,
                "thumbnail_url": thumb,
                "imagenes": imagenes,
                "resumen_clave": resumen_clave,
                "descripcion_completa": descripcion_completa,
                "es_proindiviso": es_proindiviso,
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
    headers = {
        **supabase_headers(),
        "Prefer": "resolution=merge-duplicates,return=minimal",
    }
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
                "actor_id": "hipoges-direct",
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


# ── Helpers Sitemap Seen (foto inicial y seguimiento diario ultrarrápido) ────

def fetch_seen_sitemap_refs() -> set[str]:
    seen: set[str] = set()
    offset = 0
    step = 1000
    while True:
        resp = requests.get(
            f"{SUPABASE_URL}/rest/v1/hipoges_sitemap_seen",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={"select": "ref"},
            timeout=30,
        )
        if resp.status_code == 416:
            break
        resp.raise_for_status()
        rows = resp.json()
        if not rows:
            break
        for r in rows:
            if r.get("ref"):
                seen.add(str(r["ref"]).upper())
        if len(rows) < step:
            break
        offset += step
    return seen


def upsert_seen_sitemap_refs(records: list[dict[str, Any]]) -> int:
    if not records:
        return 0
    total = 0
    headers = {
        **supabase_headers(),
        "Prefer": "resolution=merge-duplicates,return=minimal",
    }
    for i in range(0, len(records), 500):
        chunk = records[i : i + 500]
        resp = requests.post(
            f"{SUPABASE_URL}/rest/v1/hipoges_sitemap_seen",
            headers=headers,
            params={"on_conflict": "ref"},
            json=chunk,
            timeout=45,
        )
        if not resp.ok:
            raise RuntimeError(f"Error UPSERT hipoges_sitemap_seen lote {i}: HTTP {resp.status_code} {resp.text[:240]}")
        total += len(chunk)
    return total


def run_sitemap_seed() -> int:
    """Foto inicial de 10 segundos: guarda todas las referencias actuales del sitemap oficial."""
    started_at = now_utc_iso()
    t0 = time.time()
    if not SUPABASE_KEY:
        print("[ERROR] Falta SUPABASE_SERVICE_KEY.", flush=True)
        return 1

    print("=" * 68, flush=True)
    print("  InvestorMAP — Hipoges Sitemap Foto Inicial (Seed)", flush=True)
    print("=" * 68, flush=True)

    web = Web()
    try:
        refs = web.descargar_sitemap()
    except (Bloqueo, FalloRed) as e:
        print(f"[ERROR] No se pudo leer sitemap: {e}", flush=True)
        log_run("hipoges_sitemap_seed", "error", 0, 0, 0, 0, 0, time.time() - t0, started_at, str(e))
        return 2

    if len(refs) < 500:
        msg = f"Sitemap inusualmente pequeño ({len(refs)} refs); abortando por seguridad."
        print(f"[WARN] {msg}", flush=True)
        return 1

    existing_map = fetch_existing_hipoges()
    now_iso = now_utc_iso()
    records = [
        {
            "ref": ref,
            "status": "imported" if f"hipoges-{ref}" in existing_map else "seed",
            "last_seen_at": now_iso,
        }
        for ref in refs
    ]
    saved = upsert_seen_sitemap_refs(records)
    imported_cnt = sum(1 for r in records if r["status"] == "imported")
    dur = time.time() - t0
    print(
        f"[SEED OK] {saved} referencias registradas en hipoges_sitemap_seen "
        f"({imported_cnt} ya importadas en Radar · {saved - imported_cnt} stock/garajes/subastas base) en {dur:.1f}s.",
        flush=True,
    )
    log_run(
        mode="hipoges_sitemap_seed",
        status="ok",
        total_recibidos=len(refs),
        nuevas=0,
        actualizadas=0,
        bajadas_detectadas=0,
        retiradas=0,
        duracion_seg=dur,
        started_at=started_at,
        notas=f"Foto inicial sitemap: {saved} refs ({imported_cnt} en Radar)",
    )
    return 0


def run_sitemap_daily(
    groups_raw: str,
    provinces_raw: str,
    max_details: int,
    dry_run: bool,
) -> int:
    """Actualización diaria ultrarrápida (~1-3 min): solo lee fichas NUEVAS del sitemap y retira vendidos."""
    started_at = now_utc_iso()
    t0 = time.time()
    if not dry_run and not SUPABASE_KEY:
        print("[ERROR] Falta SUPABASE_SERVICE_KEY.", flush=True)
        return 1

    allowed_groups = {
        g.strip().lower()
        for g in groups_raw.split(",")
        if g.strip().lower() in GROUP_SLUGS
    }
    if not allowed_groups:
        allowed_groups = {"viviendas", "naves", "suelo", "locales"}
    prov_filters = [_norm_key(p) for p in provinces_raw.split(",") if _norm_key(p)]

    print("=" * 68, flush=True)
    print("  InvestorMAP — Hipoges Novedades Sitemap (Diario · 0 € Apify)", flush=True)
    print(
        f"  Grupos: {sorted(allowed_groups)} | Provincias: {provinces_raw or 'Todas'} | max_details={max_details}",
        flush=True,
    )
    print("=" * 68, flush=True)

    web = Web()
    try:
        sitemap_refs = web.descargar_sitemap()
    except (Bloqueo, FalloRed) as e:
        msg = f"Fallo leyendo sitemap: {e}"
        print(f"[ERROR] {msg}", flush=True)
        if not dry_run:
            log_run("hipoges_sitemap_daily", "error", 0, 0, 0, 0, 0, time.time() - t0, started_at, msg)
        return 2

    if len(sitemap_refs) < 1000:
        msg = f"Sitemap incompleto ({len(sitemap_refs)} refs < 1000); se aborta sin retirar activos."
        print(f"[WARN] {msg}", flush=True)
        if not dry_run:
            log_run("hipoges_sitemap_daily", "error", len(sitemap_refs), 0, 0, 0, 0, time.time() - t0, started_at, msg)
        return 1

    sitemap_set = set(sitemap_refs)
    seen_refs = set() if dry_run else fetch_seen_sitemap_refs()
    existing_map = {} if dry_run else fetch_existing_hipoges()
    print(
        f"[SITEMAP] {len(sitemap_refs)} refs activas en Hipoges | {len(seen_refs)} conocidas en BD | {len(existing_map)} Hipoges en Radar",
        flush=True,
    )

    # Si nunca se tomó foto inicial, inicializar primero para no abrir 10.000 fichas de golpe
    if not dry_run and len(seen_refs) == 0:
        print("[SEED] Tabla hipoges_sitemap_seen vacía -> creando foto inicial automática...", flush=True)
        return run_sitemap_seed()

    now_iso = now_utc_iso()

    # 1. Retirar automáticamente activos de Hipoges que ya desaparecieron del sitemap
    retiradas = 0
    to_retire_iids: list[str] = []
    retired_seen_rows: list[dict[str, Any]] = []
    for iid, row in existing_map.items():
        if row.get("estado") != "activa":
            continue
        ref_code = iid.replace("hipoges-", "", 1).upper()
        if ref_code not in sitemap_set:
            to_retire_iids.append(iid)
            retired_seen_rows.append({"ref": ref_code, "status": "retired", "last_seen_at": now_iso})

    if not dry_run and to_retire_iids:
        # Guarda de seguridad: evitar retirada masiva anómala (>30 % de todo Hipoges a la vez)
        active_hipoges = sum(1 for r in existing_map.values() if r.get("estado") == "activa")
        if active_hipoges > 100 and len(to_retire_iids) > active_hipoges * 0.35:
            print(
                f"[GUARD] Retirada anómala detectada ({len(to_retire_iids)}/{active_hipoges}); se omite por seguridad.",
                flush=True,
            )
        else:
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
            upsert_seen_sitemap_refs(retired_seen_rows)
            print(f"[CLEANUP] {retiradas} activos de Hipoges vendidos/retirados automáticamente.", flush=True)

    # 2. Detectar referencias genuinamente NUEVAS hoy
    new_refs = [
        ref for ref in sitemap_refs if ref not in seen_refs and f"hipoges-{ref}" not in existing_map
    ]
    print(f"[NOVEDADES] {len(new_refs)} referencias nuevas detectadas hoy en sitemap.", flush=True)

    cap = max_details if max_details > 0 else 150
    to_inspect = new_refs[:cap]
    valid_fichas: list[dict[str, Any]] = []
    details_by_ref: dict[str, dict[str, Any]] = {}
    seen_updates: list[dict[str, Any]] = []
    discarded_count = 0
    blocked_msg: str | None = None

    for idx, ref in enumerate(to_inspect, start=1):
        try:
            st, html_det = web.pagina(f"/es/detail/{ref}")
            if not html_det or st == 404:
                seen_updates.append({"ref": ref, "status": "ignored", "last_seen_at": now_iso})
                discarded_count += 1
                continue
            ficha, det, reason = parse_standalone_detail(html_det, ref, allowed_groups)
            if ficha is None or det is None:
                seen_updates.append({"ref": ref, "status": "ignored", "last_seen_at": now_iso})
                discarded_count += 1
            else:
                if prov_filters and not any(
                    pf in _norm_key(ficha["provincia"]) or _norm_key(ficha["provincia"]) in pf
                    for pf in prov_filters
                ):
                    seen_updates.append({"ref": ref, "status": "ignored", "last_seen_at": now_iso})
                    discarded_count += 1
                else:
                    valid_fichas.append(ficha)
                    details_by_ref[ref] = det
                    seen_updates.append({"ref": ref, "status": "imported", "last_seen_at": now_iso})
            if idx == 1 or idx % 15 == 0 or idx == len(to_inspect):
                print(
                    f"  [NOVEDADES] {idx}/{len(to_inspect)} inspeccionadas -> válidas={len(valid_fichas)} | descartadas={discarded_count}",
                    flush=True,
                )
        except Bloqueo as e:
            blocked_msg = f"Bloqueo tras {idx}/{len(to_inspect)}: {e}"
            print(f"[BLOQUEO] {blocked_msg}", flush=True)
            break
        except FalloRed as e:
            print(f"  [WARN] Fallo leyendo {ref}: {e}", flush=True)

    if dry_run:
        print(f"[DRY-RUN] Novedades válidas={len(valid_fichas)} | descartadas={discarded_count} | a retirar={len(to_retire_iids)}", flush=True)
        return 0

    nuevas, actualizadas, bajadas = 0, 0, 0
    dedup_clusters, dedup_retired = 0, 0

    if valid_fichas:
        centroids = fetch_muni_centroids()
        geocoder = Geocoder(centroids)
        rows, nuevas, actualizadas, bajadas = build_upsert_rows(
            valid_fichas, details_by_ref, existing_map, geocoder
        )
        upserted = upsert_batches(rows)
        print(f"[SUPABASE] Upsert novedades OK: {upserted} filas (nuevas={nuevas})", flush=True)

        try:
            import sync_idealista_ocupadas as idealista_sync

            dedup_clusters, dedup_retired = idealista_sync.deduplicate_active_listings(dry_run=False)
        except Exception as exc:
            print(f"[DEDUP][WARN] Omitida deduplicación: {exc}", flush=True)

    if seen_updates:
        upsert_seen_sitemap_refs(seen_updates)

    dur = time.time() - t0
    notas = (
        f"sitemap={len(sitemap_refs)} | nuevas_refs={len(new_refs)} | leidas={len(seen_updates)} | "
        f"validas={len(valid_fichas)} | descartadas={discarded_count} | retiradas={retiradas}"
    )
    if blocked_msg:
        notas = f"PARCIAL ({blocked_msg[:120]}) | " + notas

    log_run(
        mode="hipoges_sitemap_daily",
        status="ok" if not blocked_msg else "partial",
        total_recibidos=len(new_refs),
        nuevas=nuevas,
        actualizadas=actualizadas,
        bajadas_detectadas=bajadas,
        retiradas=retiradas + dedup_retired,
        duracion_seg=dur,
        started_at=started_at,
        notas=notas,
    )

    print("=" * 68, flush=True)
    print(
        f"  Hipoges Sitemap Diario completado en {dur:.1f}s | Coste: $0.00 | "
        f"Nuevas válidas: {nuevas} | Descartadas: {discarded_count} | Retiradas: {retiradas}",
        flush=True,
    )
    print("=" * 68, flush=True)
    return 0


# ── Modos de ejecución ───────────────────────────────────────────────────────

def run_probe(province_slug: str) -> int:
    print("=== HIPOGES PROBE (GitHub Actions · Solo lectura) ===", flush=True)
    web = Web()
    try:
        st, n_rules = web.cargar_robots()
        print(f"[1/4] robots.txt -> HTTP {st} ({n_rules} reglas cargadas)", flush=True)

        ruta_cdr = f"/es/point/auction/pisos-y-casas/espana/5{MAPA}"
        st_cdr, html_cdr = web.pagina(ruta_cdr)
        total_cdr, fichas_cdr, vistas_cdr = leer_listado(
            html_cdr or "", "CDR", "pisos-y-casas", {"viviendas"}
        )
        print(
            f"[2/4] Nacional CDR viviendas -> HTTP {st_cdr} | total={total_cdr} | vistas={len(vistas_cdr)} | válidas={len(fichas_cdr)}",
            flush=True,
        )
        for f in fichas_cdr[:3]:
            print(
                f"      CDR: {f['ref']} | {f['municipio']} ({f['provincia']}) | {f['precio']}€ | {f['m2']}m²",
                flush=True,
            )

        ruta_reo = f"/es/point/venta/pisos-y-casas/espana/5{MAPA}"
        st_reo, html_reo = web.pagina(ruta_reo)
        total_reo, fichas_reo, vistas_reo = leer_listado(
            html_reo or "", "REO", "pisos-y-casas", {"viviendas"}
        )
        print(
            f"[3/4] Nacional REO viviendas -> HTTP {st_reo} | total={total_reo} | vistas={len(vistas_reo)} | válidas={len(fichas_reo)}",
            flush=True,
        )

        sample_ref = (fichas_cdr[0]["ref"] if fichas_cdr else None) or (
            fichas_reo[0]["ref"] if fichas_reo else None
        )
        if sample_ref:
            st_det, html_det = web.pagina(f"/es/detail/{sample_ref}")
            if html_det:
                det = leer_ficha(html_det, sample_ref)
                print(
                    f"[4/4] Ficha {sample_ref} -> HTTP {st_det} | fotos={len(det['fotos'])} | "
                    f"desc={len(det['descripcion'])}c | ocup='{det['ocupacion']}' | "
                    f"cat='{det['catastro']}' | proindiviso={det['proindiviso']} | vpo={det['vpo']}",
                    flush=True,
                )
        print("=== PROBE COMPLETADO OK ===", flush=True)
        return 0
    except Bloqueo as e:
        print(f"=== BLOQUEADO POR IMPERVA / WEB: {e} ===", flush=True)
        return 2
    except FalloRed as e:
        print(f"=== FALLO DE RED: {e} ===", flush=True)
        return 1


def run_import(
    operation: str,
    groups_raw: str,
    provinces_raw: str,
    max_details: int,
    max_pages: int,
    dry_run: bool,
) -> int:
    started_at = now_utc_iso()
    t0 = time.time()

    if not dry_run and not SUPABASE_KEY:
        print("[ERROR] Falta SUPABASE_SERVICE_KEY en variables de entorno.", flush=True)
        return 1

    tipos = ["CDR"] if operation == "cdr" else ["REO"] if operation == "reo" else ["CDR", "REO"]
    allowed_groups = {
        g.strip().lower()
        for g in groups_raw.split(",")
        if g.strip().lower() in GROUP_SLUGS
    }
    if not allowed_groups:
        allowed_groups = {"viviendas", "naves", "suelo"}

    # Deduplicar slugs de Hipoges (naves y locales comparten locales-y-naves)
    slugs_to_crawl: list[str] = []
    for g in ("viviendas", "naves", "locales", "suelo"):
        if g in allowed_groups:
            sl = GROUP_SLUGS[g]
            if sl not in slugs_to_crawl:
                slugs_to_crawl.append(sl)

    prov_filters = [_norm_key(p) for p in provinces_raw.split(",") if _norm_key(p)]

    print("=" * 68, flush=True)
    print("  InvestorMAP Granja — Importador Manual Hipoges (0 € Apify)", flush=True)
    print(
        f"  Operación: {operation.upper()} | Grupos: {sorted(allowed_groups)} | "
        f"Provincias: {provinces_raw or 'Todas'} | max_pages={max_pages} | max_details={max_details}",
        flush=True,
    )
    print("=" * 68, flush=True)

    web = Web()
    all_fichas: dict[str, dict[str, Any]] = {}
    blocked_msg: str | None = None

    try:
        st, n_rules = web.cargar_robots()
        print(f"[ROBOTS] HTTP {st} ({n_rules} reglas)", flush=True)

        for tipo in tipos:
            for slug in slugs_to_crawl:
                print(f"\n[LISTADO] Barriendo {tipo} · {slug}...", flush=True)
                found, _ = barrer_slug(web, tipo, slug, allowed_groups, max_pages)
                print(f"[LISTADO] {tipo} · {slug}: {len(found)} activos válidos", flush=True)
                for ref, item in found.items():
                    # Si aparece en CDR y REO, prevalece CDR
                    if ref not in all_fichas or item["tipo"] == "CDR":
                        all_fichas[ref] = item
    except Bloqueo as e:
        blocked_msg = str(e)
        print(f"[BLOQUEO] {blocked_msg}", flush=True)
    except FalloRed as e:
        blocked_msg = f"Fallo de red: {e}"
        print(f"[ERROR RED] {blocked_msg}", flush=True)

    fichas_list = list(all_fichas.values())
    total_vistos = len(fichas_list)

    # Filtrado opcional por provincias ANTES de leer fichas individuales (ahorra tiempo)
    if prov_filters:
        fichas_list = [
            f
            for f in fichas_list
            if any(
                pf in _norm_key(f["provincia"]) or _norm_key(f["provincia"]) in pf
                for pf in prov_filters
            )
        ]
        print(
            f"[FILTRO] Provincias ({provinces_raw}): {len(fichas_list)} de {total_vistos} activos seleccionados",
            flush=True,
        )

    if not fichas_list:
        dur = time.time() - t0
        status = "error" if blocked_msg else "ok"
        if not dry_run:
            log_run(
                mode=f"hipoges_{operation}",
                status=status,
                total_recibidos=total_vistos,
                nuevas=0,
                actualizadas=0,
                bajadas_detectadas=0,
                retiradas=0,
                duracion_seg=dur,
                started_at=started_at,
                notas=blocked_msg or "Sin activos coincidentes con los filtros seleccionados",
            )
        print(f"[FIN] Sin activos para importar ({dur:.1f}s).", flush=True)
        return 2 if blocked_msg else 0

    existing_map = {} if dry_run else fetch_existing_hipoges()
    print(f"[SUPABASE] Activos Hipoges previos en BD: {len(existing_map)}", flush=True)

    # Enriquecimiento de fichas individuales (solo si no bloqueó ya y max_details > 0)
    details_by_ref: dict[str, dict[str, Any]] = {}
    if not blocked_msg and max_details > 0:
        # Prioridad: 1) Sin descripción previa en Supabase, 2) CDR, 3) Mayor descuento publicado
        def _priority(f: dict[str, Any]) -> tuple[int, int, float]:
            prev = existing_map.get(f"hipoges-{f['ref']}")
            already_enriched = bool(prev and prev.get("descripcion_completa"))
            disc = (
                (1.0 - f["precio"] / f["precio_ant"]) if f.get("precio_ant") else 0.0
            )
            return (1 if already_enriched else 0, 0 if f["tipo"] == "CDR" else 1, -disc)

        candidatos = sorted(fichas_list, key=_priority)
        pendientes = [
            f
            for f in candidatos
            if not (existing_map.get(f"hipoges-{f['ref']}") or {}).get("descripcion_completa")
        ]
        a_leer = pendientes[:max_details]
        print(
            f"[FICHAS] Leyendo {len(a_leer)} fichas detalladas pendientes (de {len(pendientes)} sin enriquecer)...",
            flush=True,
        )
        for idx, f in enumerate(a_leer, start=1):
            try:
                _, html_det = web.pagina(f"/es/detail/{f['ref']}")
                if html_det:
                    details_by_ref[f["ref"]] = leer_ficha(html_det, f["ref"])
                if idx == 1 or idx % 15 == 0 or idx == len(a_leer):
                    print(f"  [FICHAS] {idx}/{len(a_leer)} leídas", flush=True)
            except Bloqueo as e:
                blocked_msg = f"Bloqueo durante lectura de fichas ({idx}/{len(a_leer)}): {e}"
                print(f"[BLOQUEO] {blocked_msg} — guardando lo obtenido hasta ahora.", flush=True)
                break
            except FalloRed as e:
                print(f"  [WARN] Error leyendo ficha {f['ref']}: {e}", flush=True)

    if dry_run:
        print(f"[DRY-RUN] {len(fichas_list)} activos listos ({len(details_by_ref)} fichas leídas).", flush=True)
        for f in fichas_list[:5]:
            det = details_by_ref.get(f["ref"])
            print(
                f"  - {f['ref']} | {f['tipo']} | {f['categoria_bien']} | {f['municipio']} ({f['provincia']}) | "
                f"{f['precio']}€ | det={'SI' if det else 'NO'}",
                flush=True,
            )
        return 0

    # Geocodificación + Upsert
    centroids = fetch_muni_centroids()
    geocoder = Geocoder(centroids)
    rows, nuevas, actualizadas, bajadas = build_upsert_rows(
        fichas_list, details_by_ref, existing_map, geocoder
    )
    upserted = upsert_batches(rows)
    print(
        f"[SUPABASE] Upsert OK: {upserted} activos (nuevas={nuevas}, actualizadas={actualizadas}, "
        f"bajadas={bajadas}, nominatim={geocoder.nom_calls})",
        flush=True,
    )

    # Deduplicación Casafari cross-portal reutilizando motor de sync_idealista_ocupadas
    dedup_clusters, dedup_retired = 0, 0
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
        f"op={operation} | grupos={','.join(sorted(allowed_groups))} | "
        f"prov={provinces_raw or 'Todas'} | fichas={len(details_by_ref)} | dedup={dedup_clusters}"
    )
    if blocked_msg:
        notas = f"PARCIAL ({blocked_msg[:140]}) | " + notas

    log_run(
        mode=f"hipoges_{operation}",
        status="ok" if not blocked_msg else "partial",
        total_recibidos=total_vistos,
        nuevas=nuevas,
        actualizadas=actualizadas,
        bajadas_detectadas=bajadas,
        retiradas=dedup_retired,
        duracion_seg=dur,
        started_at=started_at,
        notas=notas,
    )

    print("=" * 68, flush=True)
    print(
        f"  Hipoges completado en {dur:.1f}s | Coste: $0.00 | "
        f"Nuevas: {nuevas} | Actualizadas: {actualizadas} | Bajadas: {bajadas} | Fichas: {len(details_by_ref)}",
        flush=True,
    )
    print("=" * 68, flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Importador manual Hipoges REO & CDR -> Supabase")
    ap.add_argument("--probe", action="store_true", help="Prueba de conectividad de solo lectura")
    ap.add_argument("--province", default="alicante", help="Slug provincia para --probe")
    ap.add_argument(
        "--operation",
        choices=["sitemap_daily", "sitemap_seed", "cdr", "reo", "both"],
        default="sitemap_daily",
        help="sitemap_daily=Novedades diarias (~2 min), sitemap_seed=Foto inicial, cdr=Cesiones, reo=REOs, both=CDR+REO",
    )
    ap.add_argument(
        "--groups",
        default="viviendas,naves,suelo",
        help="Grupos separados por coma: viviendas,naves,suelo,locales",
    )
    ap.add_argument(
        "--provinces",
        default="",
        help="Opcional: provincias separadas por coma (vacío = toda España)",
    )
    ap.add_argument(
        "--max-details",
        type=int,
        default=80,
        help="Máximo de fichas individuales a enriquecer por ejecución (0 = ninguna)",
    )
    ap.add_argument(
        "--max-pages",
        type=int,
        default=0,
        help="Máximo de páginas por listado (0 = todas)",
    )
    ap.add_argument("--dry-run", action="store_true", help="No escribe en Supabase")
    args = ap.parse_args()

    if args.probe:
        return run_probe(args.province.strip().lower() or "alicante")
    if args.operation == "sitemap_seed":
        return run_sitemap_seed()
    if args.operation == "sitemap_daily":
        return run_sitemap_daily(
            groups_raw=args.groups,
            provinces_raw=args.provinces,
            max_details=max(0, args.max_details),
            dry_run=args.dry_run,
        )
    return run_import(
        operation=args.operation,
        groups_raw=args.groups,
        provinces_raw=args.provinces,
        max_details=max(0, args.max_details),
        max_pages=max(0, args.max_pages),
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    sys.exit(main())
