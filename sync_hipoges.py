#!/usr/bin/env python3
"""
InvestorMAP — Granja de Oportunidades: sync_hipoges.py (Paso 1: diagnóstico --probe)

Comprueba desde GitHub Actions si realestate.hipoges.com permite lectura respetuosa
(respetando robots.txt, pausa de 5s, sin proxies ni evasión de bloqueos):
  1. Acceso a /robots.txt y verificación de reglas.
  2. Listado nacional CDR viviendas (página 1).
  3. Listado directo por provincia REO y CDR (ej. Alicante) para barridos rápidos.
  4. Lectura de 1 ficha individual (/es/detail/{ref}) con fotos, descripción,
     ocupación, referencia catastral, proindiviso y VPO.

En modo --probe NO escribe nada en Supabase ni toca InvestorMAP.
"""

from __future__ import annotations

import argparse
import os
import random
import re
import sys
import time
from typing import Any

import requests
from bs4 import BeautifulSoup

BASE = os.getenv("HIPOGES_BASE", "https://realestate.hipoges.com").rstrip("/")
PAUSA = float(os.getenv("HIPOGES_PAUSA", "5"))
CONTACTO = os.getenv("HIPOGES_CONTACTO", "").strip()

MAPA = "?bshape=itjh@efbjH~b%7D~B%3F%3FvmnoB_c%7D~B%3F%3FwmnoB"

RE_REF = re.compile(r"/es/detail/([A-Z0-9]+-[A-Z0-9]+)", re.I)
RE_PRECIO = re.compile(r"(\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?\s*€")
RE_M2 = re.compile(r"(\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?\s*m²")
RE_HAB = re.compile(r"(\d+)\s*Habs?\b", re.I)
RE_BANO = re.compile(r"(\d+)\s*Baños?\b", re.I)
RE_TOTAL = re.compile(r"([\d.]+)\s+(?:pisos|casas|locales|naves|terrenos|inmuebles)", re.I)
RE_PLANTA = re.compile(r"Planta\s+(\S{1,12})\s+Planta\b")
RE_CEE = re.compile(r"\b(Exento|En trámite|[A-G])\s+CEE\b")
RE_CATASTRO = re.compile(r"(?<![0-9A-Z])(?:\d{7}[A-Z]{2}\d{4}[A-Z]|\d{5}[A-Z]\d{8})\d{4}[A-Z]{2}")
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


class Bloqueo(Exception):
    """La web ha bloqueado o rechazado el acceso: se detiene inmediatamente."""


class FalloRed(Exception):
    """Error técnico pasajero."""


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
        try:
            r = self._get(BASE + "/robots.txt")
        except requests.RequestException as e:
            raise FalloRed(f"No se pudo leer robots.txt: {e}")
        if r.status_code in (401, 403, 429):
            raise Bloqueo(f"robots.txt devolvió HTTP {r.status_code}")
        if r.status_code >= 500:
            raise FalloRed(f"robots.txt devolvió HTTP {r.status_code}")
        if "Incapsula incident" in r.text or "Request unsuccessful" in r.text:
            raise Bloqueo("Imperva/Incapsula bloqueó robots.txt")
        self.reglas = reglas_robots(r.text if r.status_code == 200 else "")
        return r.status_code, len(self.reglas)

    def pagina(self, ruta: str) -> tuple[int, str | None]:
        if self.reglas is None:
            self.cargar_robots()
        assert self.reglas is not None
        if not permitido(self.reglas, ruta):
            raise Bloqueo(f"robots.txt no permite leer {ruta.split('?')[0]}")
        r = self._get(BASE + ruta)
        if r.status_code in (401, 403, 429):
            raise Bloqueo(f"{ruta} devolvió HTTP {r.status_code}")
        if r.status_code == 404:
            return 404, None
        if r.status_code >= 400:
            raise FalloRed(f"{ruta} devolvió HTTP {r.status_code}")
        r.encoding = "utf-8"
        if "Incapsula incident" in r.text or "Request unsuccessful" in r.text:
            raise Bloqueo(f"Imperva/Incapsula bloqueó {ruta}")
        return r.status_code, r.text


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


def leer_listado(texto: str, tipo: str) -> tuple[int | None, list[dict[str, Any]], set[str]]:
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
        cuerpo = tarjeta.get_text(" ", strip=True).replace("\xa0", " ").replace(titulo, " ")
        precios = [entero(p) for p in RE_PRECIO.findall(cuerpo)]
        if not precios:
            continue
        m2, hab, ban = RE_M2.search(cuerpo), RE_HAB.search(cuerpo), RE_BANO.search(cuerpo)
        municipio, provincia = localizar(titulo)
        fichas[ref] = {
            "ref": ref,
            "tipo": "CDR" if es_cdr else tipo,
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
            descripcion = "\n".join(x for x in lineas if x and not RELLENO.match(x))[:2500]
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
    return {
        "fotos_count": len(fotos),
        "descripcion_len": len(descripcion),
        "descripcion_preview": descripcion[:220].replace("\n", " "),
        "planta": re.sub(r"^(\d+)\D+$", r"\1ª", planta.group(1)) if planta else "",
        "extras": ", ".join(extras),
        "cee": cee.group(1) if cee else "",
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


def run_probe(province_slug: str) -> int:
    print("=== HIPOGES PROBE (GitHub Actions · Solo lectura) ===", flush=True)
    web = Web()
    try:
        st, n_rules = web.cargar_robots()
        print(f"[1/5] robots.txt -> HTTP {st} ({n_rules} reglas cargadas)", flush=True)

        # 2. Listado nacional CDR viviendas (página 1)
        ruta_cdr = f"/es/point/auction/pisos-y-casas/espana/5{MAPA}"
        st_cdr, html_cdr = web.pagina(ruta_cdr)
        total_cdr, fichas_cdr, vistas_cdr = leer_listado(html_cdr or "", "CDR")
        print(
            f"[2/5] Nacional CDR viviendas -> HTTP {st_cdr} | total={total_cdr} | vistas={len(vistas_cdr)} | válidas={len(fichas_cdr)}",
            flush=True,
        )
        for f in fichas_cdr[:3]:
            print(
                f"      CDR: {f['ref']} | {f['municipio']} ({f['provincia']}) | {f['precio']}€ | {f['m2']}m² | foto={'SI' if f['foto'] else 'NO'}",
                flush=True,
            )

        # 3. Prueba de URL directa por provincia (REO viviendas)
        ruta_prov_reo = f"/es/venta/pisos-y-casas/espana/{province_slug}"
        st_pr, html_pr = web.pagina(ruta_prov_reo)
        if html_pr:
            tot_pr, fich_pr, vis_pr = leer_listado(html_pr, "REO")
            print(
                f"[3/5] Provincia REO ({province_slug}) -> HTTP {st_pr} | total={tot_pr} | vistas={len(vis_pr)} | válidas={len(fich_pr)}",
                flush=True,
            )
            for f in fich_pr[:3]:
                print(
                    f"      REO: {f['ref']} | {f['municipio']} ({f['provincia']}) | {f['precio']}€ | antes={f['precio_ant']} | {f['m2']}m²",
                    flush=True,
                )
        else:
            print(f"[3/5] Provincia REO ({province_slug}) -> HTTP {st_pr} (sin resultados/404)", flush=True)

        # 4. Prueba de URL directa por provincia (CDR viviendas)
        ruta_prov_cdr = f"/es/auction/pisos-y-casas/espana/{province_slug}"
        st_pc, html_pc = web.pagina(ruta_prov_cdr)
        if html_pc:
            tot_pc, fich_pc, vis_pc = leer_listado(html_pc, "CDR")
            print(
                f"[4/5] Provincia CDR ({province_slug}) -> HTTP {st_pc} | total={tot_pc} | vistas={len(vis_pc)} | válidas={len(fich_pc)}",
                flush=True,
            )
        else:
            print(f"[4/5] Provincia CDR ({province_slug}) -> HTTP {st_pc} (sin resultados/404)", flush=True)

        # 5. Prueba de 1 ficha de detalle
        sample_ref = (fichas_cdr[0]["ref"] if fichas_cdr else None) or (
            fich_pr[0]["ref"] if html_pr and fich_pr else None
        )
        if sample_ref:
            st_det, html_det = web.pagina(f"/es/detail/{sample_ref}")
            if html_det:
                det = leer_ficha(html_det, sample_ref)
                print(f"[5/5] Ficha detalle {sample_ref} -> HTTP {st_det}", flush=True)
                print(
                    f"      fotos={det['fotos_count']} | desc_len={det['descripcion_len']} | ocupacion='{det['ocupacion']}' | "
                    f"catastro='{det['catastro']}' | vpo={det['vpo']} | proindiviso={det['proindiviso']} | planta='{det['planta']}' | cee='{det['cee']}'",
                    flush=True,
                )
                if det["descripcion_preview"]:
                    print(f"      preview: {det['descripcion_preview']}", flush=True)
            else:
                print(f"[5/5] Ficha detalle {sample_ref} -> HTTP {st_det}", flush=True)
        else:
            print("[5/5] Sin referencia de muestra para probar ficha de detalle.", flush=True)

        print("=== PROBE COMPLETADO OK ===", flush=True)
        return 0
    except Bloqueo as e:
        print(f"=== BLOQUEADO POR IMPERVA / WEB: {e} ===", flush=True)
        return 2
    except FalloRed as e:
        print(f"=== FALLO DE RED: {e} ===", flush=True)
        return 1


def main() -> int:
    ap = argparse.ArgumentParser(description="Diagnóstico Hipoges para InvestorMAP")
    ap.add_argument("--probe", action="store_true", help="Ejecuta prueba de conectividad de solo lectura")
    ap.add_argument("--province", default="alicante", help="Slug de provincia para probar filtrado directo")
    args = ap.parse_args()
    if args.probe:
        return run_probe(args.province.strip().lower() or "alicante")
    print("Usa --probe para la prueba de conectividad.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
