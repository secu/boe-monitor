#!/usr/bin/env python3
"""
InvestorMAP — Granja de Oportunidades: sync_aliseda.py (Paso 1: --probe solo lectura)

Comprobación técnica en GitHub Actions de acceso HTTP limpio a www.alisedainmobiliaria.com:
  - Respeta robots.txt, pausa respetuosa entre peticiones, sin bypasses ni proxies.
  - Verifica acceso desde IPs de GitHub Actions (sin WAF/Cloudflare/Imperva).
  - Inspecciona sitemaps oficiales (REOs + NPLs/Préstamos + Categorías).
  - Inspecciona JSON embebido `<script id="serverApp-state">` en 3 fichas REO y 3 fichas NPL.
  - En modo --probe NO escribe nada en Supabase ni modifica InvestorMAP.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import sys
import time
import xml.etree.ElementTree as ET
from typing import Any

import requests

BASE = os.getenv("ALISEDA_BASE", "https://www.alisedainmobiliaria.com").rstrip("/")
PAUSA = float(os.getenv("ALISEDA_PAUSA", "3.5"))
CONTACTO = os.getenv("ALISEDA_CONTACTO", "").strip()

RE_STATE = re.compile(r'<script[^>]*\bid="serverApp-state"[^>]*>(.*?)</script>', re.S)


class Bloqueo(Exception):
    """La web ha bloqueado o limitado el acceso (401/403/429/WAF)."""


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
        try:
            r = self._get(BASE + "/robots.txt")
        except requests.RequestException as e:
            raise FalloRed(f"No se pudo leer robots.txt: {e}") from e
        if r.status_code in (401, 403, 429):
            raise Bloqueo(f"robots.txt devolvió HTTP {r.status_code}")
        if r.status_code >= 500:
            raise FalloRed(f"robots.txt devolvió HTTP {r.status_code}")
        self.reglas = reglas_robots(r.text if r.status_code == 200 else "")
        return r.text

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
        try:
            r = self._get(url)
        except requests.RequestException as e:
            raise FalloRed(str(e)) from e
        if r.status_code in (401, 403, 429):
            raise Bloqueo(f"HTTP {r.status_code} en {ruta}")
        r.encoding = "utf-8"
        low = r.text[:4000].lower()
        if any(sig in low for sig in ("incapsula incident", "request unsuccessful", "attention required! | cloudflare", "access denied")):
            raise Bloqueo(f"WAF bloqueó el acceso en {ruta}")
        return r.status_code, r.content, r.text


def parse_xml_locs(content: bytes) -> tuple[str, list[tuple[str, str]]]:
    root = ET.fromstring(content)
    tag = root.tag.split("}")[-1]
    out: list[tuple[str, str]] = []
    for el in root:
        loc = next((c.text.strip() for c in el if c.tag.endswith("loc") and c.text), "")
        lm = next((c.text.strip() for c in el if c.tag.endswith("lastmod") and c.text), "")
        if loc:
            out.append((loc, lm))
    return tag, out


def run_probe() -> int:
    print("=========================================================================")
    print("InvestorMAP · PROBE SOLO LECTURA DE ALISEDA (GitHub Actions)")
    print("=========================================================================")
    web = Web()

    # 1. robots.txt
    print("\n── 1. robots.txt ───────────────────────────────────────────────────────")
    robots_txt = web.cargar_robots()
    print(f"HTTP 200 ({len(robots_txt)} chars) | reglas cargadas: {len(web.reglas or [])}")
    for ruta_test in (
        "/sitemap-index-aliseda.xml",
        "/sitemap-inmuebles-aliseda-es-0.xml",
        "/sitemap-loans.xml",
        "/comprar-viviendas",
        "/inmueble/52457579",
        "/npl/17399600000265",
    ):
        print(f"  permitido({ruta_test}) = {permitido(web.reglas or [], ruta_test)}")

    # 2. Sitemaps oficiales
    print("\n── 2. Sitemaps oficiales Aliseda ───────────────────────────────────────")
    st_idx, c_idx, _ = web.get("/sitemap-index-aliseda.xml")
    tag_idx, idx_entries = parse_xml_locs(c_idx)
    print(f"  sitemap-index-aliseda.xml -> HTTP {st_idx} | <{tag_idx}> | {len(idx_entries)} entradas")
    reo_sitemaps = [loc for loc, _ in idx_entries if "sitemap-inmuebles-aliseda-es-" in loc]
    cat_sitemaps = [loc for loc, _ in idx_entries if "sitemap-category-aliseda-es-" in loc]
    for loc, lm in idx_entries:
        print(f"    · {loc}" + (f" [{lm}]" if lm else ""))

    reo_urls: list[tuple[str, str]] = []
    for sm in reo_sitemaps:
        st_sm, c_sm, _ = web.get(sm)
        _, locs = parse_xml_locs(c_sm)
        with_lm = sum(1 for _, lm in locs if lm)
        print(f"  {sm} -> HTTP {st_sm} | {len(locs)} URLs REO | con <lastmod>: {with_lm}")
        reo_urls.extend(locs)

    st_ln, c_ln, _ = web.get("/sitemap-loans.xml")
    _, loan_urls = parse_xml_locs(c_ln)
    loan_lm = sum(1 for _, lm in loan_urls if lm)
    print(f"  /sitemap-loans.xml -> HTTP {st_ln} | {len(loan_urls)} URLs NPL | con <lastmod>: {loan_lm}")

    # Inspeccionar categorías principales en sitemap-category-aliseda-es-0.xml
    if cat_sitemaps:
        st_cat, c_cat, _ = web.get(cat_sitemaps[0])
        _, cat_locs = parse_xml_locs(c_cat)
        top_cats = [loc for loc, _ in cat_locs if loc.count("/") == 3]
        print(f"  {cat_sitemaps[0]} -> HTTP {st_cat} | {len(cat_locs)} URLs | raíz ({len(top_cats)}): {top_cats[:15]}")

    # 3. Inspeccionar 3 fichas REO (serverApp-state -> get-property)
    print("\n── 3. Muestra de 3 fichas REO (serverApp-state) ────────────────────────")
    sample_reos: list[str] = []
    ant_urls = [u for u, _ in reo_urls if "/inmueble/ant" in u.lower()]
    num_urls = [u for u, _ in reo_urls if "/inmueble/ant" not in u.lower()]
    if ant_urls:
        sample_reos.append(ant_urls[0])
    if len(ant_urls) > 25:
        sample_reos.append(ant_urls[25])
    if num_urls:
        sample_reos.append(num_urls[0])

    for i, u in enumerate(sample_reos[:3], 1):
        st_r, _, html_r = web.get(u)
        print(f"\n  [REO {i}] {u} -> HTTP {st_r} ({len(html_r)} chars)")
        state = decode_angular_state(html_r)
        if not state:
            print("    ERROR: Sin serverApp-state")
            continue
        prop_key = next((k for k in state.keys() if "get-property" in k), None)
        if not prop_key or not isinstance(state[prop_key], dict):
            print(f"    Keys encontradas: {[k for k in state.keys() if 'translate' not in k][:10]}")
            continue
        p = state[prop_key]
        if i == 1:
            print(f"    ALL KEYS ({len(p)}): {sorted(p.keys())}")
        # Imprimir campos más relevantes de forma compacta
        summary = {}
        for k, v in p.items():
            if isinstance(v, (str, int, float, bool)) or v is None:
                sv = str(v)
                summary[k] = sv[:160] + ("…" if len(sv) > 160 else "")
            elif isinstance(v, list):
                summary[k] = f"list[{len(v)}]" + (f" sample={json.dumps(v[0], ensure_ascii=False)[:140]}" if v else "")
            elif isinstance(v, dict):
                summary[k] = f"dict({list(v.keys())[:10]})"
        print("    SCALAR/META:", json.dumps(summary, ensure_ascii=False)[:2400])

    # 4. Inspeccionar 3 fichas NPL (serverApp-state -> loan + loan_collateral)
    print("\n── 4. Muestra de 3 fichas NPL (serverApp-state) ────────────────────────")
    sample_npls = [loan_urls[0][0], loan_urls[50][0], loan_urls[250][0]] if len(loan_urls) > 250 else [u for u, _ in loan_urls[:3]]
    for i, u in enumerate(sample_npls, 1):
        st_n, _, html_n = web.get(u)
        print(f"\n  [NPL {i}] {u} -> HTTP {st_n} ({len(html_n)} chars)")
        state = decode_angular_state(html_n)
        if not state:
            print("    ERROR: Sin serverApp-state")
            continue
        loan_key = next((k for k in state.keys() if "/api/loan/loan" in k), None)
        coll_key = next((k for k in state.keys() if "/api/paragraph/loan_collateral" in k), None)
        if loan_key and isinstance(state[loan_key], dict):
            arr = state[loan_key].get("data") or []
            if arr:
                loan = arr[0]
                slim_loan = {k: v for k, v in loan.items() if k not in ("links", "relationships", "staticMap")}
                print("    LOAN:", json.dumps(slim_loan, ensure_ascii=False)[:1400])
        if coll_key and isinstance(state[coll_key], dict):
            carr = state[coll_key].get("data") or []
            if carr:
                c0 = carr[0]
                col = c0.get("collateral") or {}
                slim_col = {k: v for k, v in col.items() if k not in ("links", "relationships")}
                print(f"    COLLATERALS ({len(carr)}):", json.dumps(slim_col, ensure_ascii=False)[:1200])

    print("\n=========================================================================")
    print("PROBE ALISEDA COMPLETADO SIN BLOQUEOS (0 escrituras en Supabase)")
    print("=========================================================================")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="InvestorMAP Aliseda Probe (Paso 1)")
    ap.add_argument("--probe", action="store_true", help="Prueba de acceso solo lectura")
    args = ap.parse_args()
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
