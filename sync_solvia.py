#!/usr/bin/env python3
"""
InvestorMAP — Granja de Oportunidades: sync_solvia.py (Paso 1: --probe solo lectura)

Comprobación técnica en GitHub Actions de acceso HTTP limpio a www.solvia.es:
  - Respeta robots.txt, pausa de 5 s entre peticiones, sin /api/, sin /ajax/, sin proxies.
  - Se detiene limpiamente ante cualquier HTTP 401/403/429 o corte de Imperva/Incapsula.
  - En modo --probe NO escribe nada en Supabase ni modifica InvestorMAP.
"""

from __future__ import annotations

import argparse
import gzip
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
from bs4 import BeautifulSoup

BASE = os.getenv("SOLVIA_BASE", "https://www.solvia.es").rstrip("/")
PAUSA = float(os.getenv("SOLVIA_PAUSA", "5"))
CONTACTO = os.getenv("SOLVIA_CONTACTO", "").strip()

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


def sin_tildes(t: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", t) if not unicodedata.combining(c)).lower()


def fmt_coma(v: float) -> str:
    return f"{v:.2f}".rstrip("0").rstrip(".").replace(".", ",")


def euros_de(m: tuple[str, str]) -> int:
    return round(float(m[0].replace(".", "") + "." + (m[1] or "0")))


def texto_de(nodo: Any) -> str:
    return re.sub(r"\s+", " ", nodo.get_text(" ")).strip() if nodo else ""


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
        try:
            r = self._get(BASE + "/robots.txt")
        except requests.RequestException as e:
            raise FalloRed(f"No se pudo leer robots.txt: {e}") from e
        if r.status_code in (401, 403, 429):
            raise Bloqueo(f"robots.txt devolvió {r.status_code}")
        if r.status_code >= 500:
            raise FalloRed(f"robots.txt devolvió {r.status_code}")
        texto = r.text if r.status_code == 200 else ""
        self.reglas = reglas_robots(texto)
        self.sitemaps_robots = [
            line.split(":", 1)[1].strip()
            for line in texto.splitlines()
            if line.lower().startswith("sitemap:")
        ]
        return texto

    def get_url(self, url_or_ruta: str) -> tuple[int, bytes, str]:
        if self.reglas is None:
            self.cargar_robots()
        if url_or_ruta.startswith("http"):
            url = url_or_ruta
            ruta = "/" + url.split("://", 1)[1].split("/", 1)[1] if "/" in url.split("://", 1)[1] else "/"
        else:
            ruta = url_or_ruta
            url = BASE + ruta
        if not permitido(self.reglas or [], ruta):
            raise Bloqueo(f"robots.txt no permite leer {ruta.split('?')[0]}")
        try:
            r = self._get(url)
        except requests.RequestException as e:
            raise FalloRed(str(e)) from e
        if r.status_code in (401, 403, 429):
            raise Bloqueo(f"HTTP {r.status_code} en {ruta}")
        r.encoding = "utf-8"
        body_text = r.text if not url.endswith(".gz") else ""
        if "Incapsula incident" in body_text or "Request unsuccessful" in body_text:
            raise Bloqueo(f"Imperva/Incapsula cortó el acceso en {ruta}")
        return r.status_code, r.content, body_text


def leer_listado(texto: str, grupo: str) -> tuple[int | None, list[dict[str, Any]], set[str]]:
    sopa = BeautifulSoup(RE_PESO.sub("", texto), "html.parser")
    total, h1 = None, sopa.find("h1")
    h1_text = texto_de(h1) if h1 else ""
    if h1:
        m = re.match(r"([\d.]+)\s+\w", texto_de(h1.parent))
        total = int(m.group(1).replace(".", "")) if m else None
    fichas: dict[str, dict[str, Any]] = {}
    vistas: set[str] = set()
    for tarjeta in sopa.find_all("figure"):
        a = tarjeta.find("a", href=RE_RUTA)
        if not a:
            continue
        ruta = "/es/propiedades/comprar/" + a["href"].rstrip("/").split("/comprar/", 1)[1]
        m_ref = RE_RUTA.search(a["href"])
        if not m_ref:
            continue
        ref = "M" + m_ref.group(2)
        vistas.add(ref)
        clases = {c for li in tarjeta.select("li.etiqueta") for c in li.get("class", [])}
        marcas = [n for c, n in ETIQUETAS.items() if c in clases]
        provincia, _, resto = texto_de(tarjeta.select_one(".build-address")).partition(",")
        municipio, _, via = resto.strip().partition(" - ")
        m2 = hab = banos = None
        for li in tarjeta.select(".build-tags li"):
            t, icono = texto_de(li), li.find("span", class_=re.compile("icon-"))
            icono_cls = " ".join(icono.get("class", [])) if icono else ""
            if "medidas" in icono_cls and RE_M2.search(t):
                m2 = float(RE_M2.search(t).group(1).replace(",", ""))
            elif "dormitorio" in icono_cls and t.isdigit():
                hab = int(t)
            elif "bano" in icono_cls and t.isdigit():
                banos = int(t)
        zona_precio = texto_de(tarjeta.select_one(".build-price"))
        precios = [euros_de(m) for m in RE_PRECIO.findall(re.sub(r"\s+€", "€", zona_precio))]
        img = tarjeta.find("img", src=re.compile(r"^https://"))
        titulo = texto_de(tarjeta.find("h3")) or municipio
        especial = int("situación especial" in marcas or "sin posesión" in marcas)
        fichas[ref] = {
            "ref": ref,
            "ruta": ruta,
            "grupo": grupo,
            "titulo": titulo,
            "via": via.strip(),
            "municipio": municipio.strip(),
            "provincia": provincia.strip(),
            "m2": m2,
            "hab": hab,
            "banos": banos,
            "precio": precios[-1] if precios else None,
            "precio_ant": precios[0] if len(precios) > 1 and precios[0] > precios[-1] else None,
            "especial": especial,
            "marcas": marcas,
            "foto": img["src"].replace("\\", "/") if img else None,
            "h1": h1_text,
        }
    return total, list(fichas.values()), vistas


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


def leer_ficha_probe(texto: str) -> dict[str, Any] | None:
    m = RE_ESTADO.search(texto)
    try:
        ng = json.loads(m.group(1)) if m else {}
        p = ng.get("propertyBasicDetail") if isinstance(ng, dict) else None
    except ValueError:
        return None
    if not isinstance(p, dict) or "fichaOrigenProducto" not in p:
        return None
    cartera = (p.get("fichaOrigenProducto") or "").strip()
    vendedor = (p.get("fichaEmpresa") or "").strip()
    is_part = bool(
        re.search("particular|tutelada", cartera, re.I)
        or (not cartera and p.get("idAgencia"))
        or "propiedad de un particular" in (p.get("textoDescripcion") or "").lower()
    )
    c = p.get("caracteristicas") or {}
    crudo = re.sub(r"<br\s*/?>|</p>", "\n", p.get("textoDescripcion") or p.get("html") or "")
    crudo = html.unescape(re.sub(r"<[^>]+>", " ", crudo))
    lineas = [re.sub(r"\s+", " ", x).strip() for x in crudo.split("\n")]
    descripcion = "\n".join(x for x in lineas if x)[:2500]
    plano = descripcion.replace("\n", " ")
    fotos = [
        f["url"].replace("\\", "/")
        for f in sorted(p.get("listaImagenesInmueblePc") or [], key=lambda f: f.get("orden") or 0)
        if (f.get("url") or "").startswith("https://")
    ]
    parte = RE_PARTE.search(plano)
    cuota = RE_CUOTA.search(plano[max(0, parte.start() - 15) : parte.end() + 45]) if parte else None
    cat = re.sub(r"\s", "", c.get("refCatastral") or "").upper()
    # Buscar posibles claves de coordenadas/ubicación en ng-state
    geo_hints: dict[str, Any] = {}
    for k, v in p.items():
        lk = k.lower()
        if any(tok in lk for tok in ("lat", "lon", "lng", "coord", "map", "ubic", "postal", "cp", "precio", "id")):
            if isinstance(v, (str, int, float, bool)) or v is None:
                geo_hints[k] = v
            elif isinstance(v, dict) and len(v) <= 8:
                geo_hints[k] = v
    return {
        "reo": 0 if is_part else (1 if cartera or vendedor else None),
        "cartera": cartera,
        "vendedor": vendedor,
        "tipo": "CDR" if RE_CDR.search(plano) else "REO",
        "subtipo": (p.get("tipoVivienda") or {}).get("name") or "",
        "ficha_especial": int(str(p.get("enSituacionEspecial") or "0") == "1"),
        "vpo": int(bool(c.get("vpo")) or bool(re.search(r"protecci[oó]n (?:oficial|p[uú]blica)|\bv\.?p\.?[op]\b", plano, re.I))),
        "proindiviso": int(bool(parte)),
        "cuota": ""
        if not cuota
        else (
            f"{fmt_coma(float(cuota.group(1).replace(',', '.')))} %"
            if cuota.group(1)
            else re.sub(r"\s", "", cuota.group(2) or cuota.group(3))
        ),
        "catastro": cat if re.fullmatch(r"[0-9A-Z]{14}(?:[0-9A-Z]{6})?", cat) else "",
        "publicado": p.get("fichaFechaPrimeraPub") or "",
        "n_fotos": len(fotos),
        "desc_len": len(descripcion),
        "descripcion": descripcion,
        "top_keys": sorted(p.keys()),
        "caract_keys": sorted(c.keys()) if isinstance(c, dict) else [],
        "geo_hints": geo_hints,
    }


def inspect_sitemap(web: Web) -> None:
    print("\n── 2. Inspección de sitemap.xml ────────────────────────────────────────")
    sm_url = web.sitemaps_robots[0] if web.sitemaps_robots else f"{BASE}/sitemap.xml"
    print(f"URL sitemap: {sm_url}")
    status, content, _ = web.get_url(sm_url)
    print(f"HTTP status: {status} ({len(content)} bytes)")
    if status != 200:
        return
    if sm_url.endswith(".gz"):
        content = gzip.decompress(content)
    root = ET.fromstring(content)
    tag = root.tag.split("}")[-1]
    print(f"Tipo XML raíz: <{tag}>")
    if tag == "sitemapindex":
        children = []
        for sm in root:
            loc = next((el.text.strip() for el in sm if el.tag.endswith("loc") and el.text), "")
            lastmod = next((el.text.strip() for el in sm if el.tag.endswith("lastmod") and el.text), "")
            if loc:
                children.append((loc, lastmod))
        print(f"Sub-sitemaps encontrados: {len(children)}")
        for loc, lastmod in children[:25]:
            print(f"  - {loc}" + (f" (lastmod: {lastmod})" if lastmod else ""))
        if len(children) > 25:
            print(f"  ... (+{len(children) - 25} más)")
        # Probar el primer sub-sitemap que parezca de propiedades/inmuebles/comprar
        prop_candidates = [
            loc
            for loc, _ in children
            if any(k in loc.lower() for k in ("propied", "inmuebl", "comprar", "viviend", "activo", "detail", "product"))
        ]
        sample_url = prop_candidates[0] if prop_candidates else (children[0][0] if children else None)
        if sample_url:
            print(f"\nInspeccionando 1 sub-sitemap de muestra: {sample_url}")
            st2, c2, _ = web.get_url(sample_url)
            print(f"HTTP status: {st2} ({len(c2)} bytes)")
            if st2 == 200:
                if sample_url.endswith(".gz") or c2[:2] == b"\x1f\x8b":
                    c2 = gzip.decompress(c2)
                r2 = ET.fromstring(c2)
                urls = list(r2)
                prop_urls = []
                lastmods = []
                for u in urls:
                    loc = next((el.text.strip() for el in u if el.tag.endswith("loc") and el.text), "")
                    lm = next((el.text.strip() for el in u if el.tag.endswith("lastmod") and el.text), "")
                    if lm:
                        lastmods.append(lm)
                    if "/es/propiedades/comprar/" in loc:
                        prop_urls.append((loc, lm))
                print(
                    f"  Total <url>: {len(urls)} | Propiedades /es/propiedades/comprar/: {len(prop_urls)} | Con <lastmod>: {len(lastmods)}"
                )
                for loc, lm in (prop_urls[:5] if prop_urls else [(next((el.text for el in u if el.tag.endswith("loc")), ""), "") for u in urls[:5]]):
                    print(f"    · {loc}" + (f" [{lm}]" if lm else ""))
    elif tag == "urlset":
        urls = list(root)
        prop_urls = []
        lastmods = 0
        for u in urls:
            loc = next((el.text.strip() for el in u if el.tag.endswith("loc") and el.text), "")
            lm = next((el.text.strip() for el in u if el.tag.endswith("lastmod") and el.text), "")
            if lm:
                lastmods += 1
            if "/es/propiedades/comprar/" in loc:
                prop_urls.append((loc, lm))
        print(f"Total <url>: {len(urls)} | Propiedades comprar: {len(prop_urls)} | Con <lastmod>: {lastmods}")
        for loc, lm in prop_urls[:5]:
            print(f"  · {loc}" + (f" [{lm}]" if lm else ""))


def run_probe() -> int:
    print("=========================================================================")
    print("InvestorMAP · PROBE SOLO LECTURA DE SOLVIA (GitHub Actions)")
    print("=========================================================================")
    web = Web()

    # 1. robots.txt
    print("\n── 1. robots.txt ───────────────────────────────────────────────────────")
    robots_txt = web.cargar_robots()
    print(robots_txt.strip())
    for ruta_test in (
        "/es/comprar/viviendas",
        "/es/comprar/viviendas/alicante",
        "/es/comprar/naves",
        "/es/comprar/suelos",
        "/es/comprar/locales",
        "/es/propiedades/comprar/piso-alicante-1-2",
    ):
        ok = permitido(web.reglas or [], ruta_test)
        print(f"  permitido({ruta_test}) = {ok}")

    # 2. sitemap.xml
    try:
        inspect_sitemap(web)
    except Exception as e:
        print(f"  [Aviso sitemap]: {e}")

    # 3. Totales nacionales (página 0 de cada grupo, incluyendo prueba de 'locales')
    print("\n── 3. Listados nacionales (página 0) ───────────────────────────────────")
    for grupo in ("viviendas", "naves", "suelos", "locales"):
        ruta = f"/es/comprar/{grupo}"
        st, _, html_txt = web.get_url(ruta)
        if st != 200:
            print(f"  {ruta} -> HTTP {st}")
            continue
        total, fichas, vistas = leer_listado(html_txt, grupo)
        h1 = fichas[0]["h1"] if fichas else ""
        con_precio = sum(1 for f in fichas if f["precio"])
        especial = sum(1 for f in fichas if f["especial"])
        subastas = sum(1 for f in fichas if "subasta" in f["marcas"])
        print(
            f"  {ruta:24s} -> HTTP 200 | total anunciado: {total} | tarjetas pág 0: {len(fichas)} "
            f"(vistas={len(vistas)}, con precio={con_precio}, especial={especial}, subasta={subastas})"
        )
        if h1:
            print(f"    H1: {h1}")

    # 4. Listado por provincia (Alicante) + 2 fichas detalladas (ng-state)
    print("\n── 4. Listado provincia Alicante + 2 fichas ng-state ───────────────────")
    st, _, html_ali = web.get_url("/es/comprar/viviendas/alicante")
    if st != 200:
        print(f"  /es/comprar/viviendas/alicante -> HTTP {st}")
        return 1
    total_ali, fichas_ali, _ = leer_listado(html_ali, "viviendas")
    print(f"  /es/comprar/viviendas/alicante -> HTTP 200 | total anunciado: {total_ali} | tarjetas pág 0: {len(fichas_ali)}")

    # Elegir 2 fichas interesantes: preferir una especial/banco y otra normal
    muestra: list[dict[str, Any]] = []
    for f in fichas_ali:
        if f["especial"] or "banco" in f["marcas"]:
            muestra.append(f)
            break
    for f in fichas_ali:
        if f not in muestra:
            muestra.append(f)
            if len(muestra) >= 2:
                break

    for idx, f in enumerate(muestra, 1):
        print(f"\n  [Ficha {idx}] {f['ref']} · {f['titulo']} ({f['municipio']}, {f['provincia']}) · precio={f['precio']} · marcas={f['marcas']}")
        print(f"    URL: {BASE}{f['ruta']}")
        st_f, _, html_f = web.get_url(f["ruta"])
        print(f"    HTTP {st_f} ({len(html_f)} chars)")
        if st_f != 200:
            continue
        det = leer_ficha_probe(html_f)
        if det is None:
            print("    ERROR: No se encontró <script id='ng-state'> / propertyBasicDetail")
            continue
        oc = ocupacion_de(
            det["descripcion"],
            max(f["especial"], det["ficha_especial"]),
            "en rentabilidad" in f["marcas"],
        )
        print(
            f"    OK ng-state! reo={det['reo']} | tipo={det['tipo']} | subtipo={det['subtipo']} | "
            f"cartera={det['cartera']!r} | vendedor={det['vendedor']!r}"
        )
        print(
            f"    ocupacion={oc!r} | catastro={det['catastro']!r} | vpo={det['vpo']} | "
            f"proindiviso={det['proindiviso']} ({det['cuota']}) | fotos={det['n_fotos']} | desc={det['desc_len']} chars | pub={det['publicado']}"
        )
        if idx == 1:
            print(f"    geo/meta hints: {json.dumps(det['geo_hints'], ensure_ascii=False)}")
            print(f"    caracteristicas keys: {', '.join(det['caract_keys'])}")

    print("\n=========================================================================")
    print("PROBE SOLVIA COMPLETADO SIN BLOQUEOS (0 escrituras en Supabase)")
    print("=========================================================================")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="InvestorMAP Solvia Probe")
    parser.add_argument("--probe", action="store_true", help="Prueba de acceso solo lectura")
    args = parser.parse_args()
    try:
        if args.probe:
            return run_probe()
        print("Solo está habilitado --probe en el Paso 1.")
        return 0
    except Bloqueo as e:
        print(f"\n[BLOQUEO DETECTADO]: {e}", file=sys.stderr)
        return 2
    except FalloRed as e:
        print(f"\n[FALLO RED]: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
