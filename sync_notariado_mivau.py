#!/usr/bin/env python3
"""
sync_notariado_mivau.py
=======================
Sincronización mensual gratuita (0 €) de referencias oficiales de mercado para
InvestorMAP Radar Ocupadas (capa PRO):
  1. Consejo General del Notariado vía Observatorio Atísbalo (CC BY 4.0):
     https://atisbalo.com/datos/precio-escritura-municipios.csv
     (~3.007 municipios españoles: €/m² escritura pisos usados, obra nueva, casas,
      compraventas últimos 12 meses y fiabilidad).
  2. MIVAU — Ministerio de Vivienda y Agenda Urbana (CDN oficial):
     - VDP006_01.csv: Valor tasado oficial vivienda libre (€/m²) por provincia + variación interanual.
     - VDP004_01.csv: Precio medio suelo urbano (€/m²) por provincia.
  3. Actualiza también public.mercado_referencia_m2 con los 3.007 municipios reales +
     52 provincias MIVAU (sin hacer UPDATE masivo sobre granja_ocupadas).

Uso:
  python sync_notariado_mivau.py
  python sync_notariado_mivau.py --dry-run
"""

import argparse
import csv
import io
import json
import os
import re
import sys
import unicodedata
import urllib.error
import urllib.request
from datetime import datetime, timezone

ATISBALO_PAGE_URL = "https://atisbalo.com/datos/"
ATISBALO_CSV_URL = "https://atisbalo.com/datos/precio-escritura-municipios.csv"
MIVAU_TASADO_CSV_URL = "https://cdn.mivau.gob.es/portal-web-mivau/Datos_MIVAU/CSV/VDP006_01.csv"
MIVAU_SUELO_CSV_URL = "https://cdn.mivau.gob.es/portal-web-mivau/Datos_MIVAU/CSV/VDP004_01.csv"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; InvestorMAP-MarketRef/1.0; +https://app.investormap.es)"
}

# Alias cooficiales / históricos de provincias para asegurar 100 % de cruce
PROVINCIA_ALIASES = {
    "a coruna": ["la coruna", "coruna", "a coruna"],
    "la coruna": ["a coruna", "coruna", "la coruna"],
    "alava": ["araba", "araba alava", "alava"],
    "araba": ["alava", "araba alava", "araba"],
    "alicante": ["alacant", "alicante alacant", "alacant alicante", "alicante"],
    "alacant": ["alicante", "alicante alacant", "alacant alicante", "alacant"],
    "illes balears": ["baleares", "islas baleares", "balears", "balears illes", "illes balears"],
    "balears": ["baleares", "islas baleares", "illes balears", "balears illes", "balears"],
    "baleares": ["illes balears", "islas baleares", "balears", "balears illes", "baleares"],
    "castellon": ["castello", "castellon castello", "castello castellon", "castellon"],
    "castello": ["castellon", "castellon castello", "castello castellon", "castello"],
    "girona": ["gerona", "girona"],
    "gerona": ["girona", "gerona"],
    "lleida": ["lerida", "lleida"],
    "lerida": ["lleida", "lerida"],
    "ourense": ["orense", "ourense"],
    "orense": ["ourense", "orense"],
    "valencia": ["valencia valencia", "valencia"],
    "bizkaia": ["vizcaya", "bizkaia"],
    "vizcaya": ["bizkaia", "vizcaya"],
    "gipuzkoa": ["guipuzcoa", "gipuzkoa"],
    "guipuzcoa": ["gipuzkoa", "guipuzcoa"],
    "navarra": ["nafarroa", "comunidad foral de navarra", "navarra"],
    "la rioja": ["rioja", "la rioja"],
    "asturias": ["principado de asturias", "asturias"],
    "murcia": ["region de murcia", "murcia"],
    "santa cruz de tenerife": ["tenerife", "s c tenerife", "sta cruz de tenerife", "santa cruz de tenerife"],
    "las palmas": ["palmas", "las palmas"],
}

# Alias frecuentes de municipios entre INE/Notariado y portales inmobiliarios
MUNICIPIO_ALIASES = {
    "palma": ["palma de mallorca"],
    "sant carles de la rapita": ["la rapita", "rapita"],
    "la rapita": ["sant carles de la rapita", "rapita"],
    "donostia san sebastian": ["san sebastian", "donostia"],
    "vitoria gasteiz": ["vitoria", "gasteiz"],
    "castello de la plana": ["castellon de la plana", "castellon"],
    "vila real": ["villarreal"],
    "almassora": ["almazora"],
    "calonge i sant antoni": ["calonge"],
    "montserrat": ["monserrat"],
    "muros de nalon": ["muros del nalon"],
    "sagunt sagunto": ["sagunto", "sagunt"],
    "elx elche": ["elche", "elx"],
    "alacant alicante": ["alicante", "alacant"],
    "alicante alacant": ["alicante", "alacant"],
    "xabia javea": ["javea", "xabia"],
    "calp": ["calpe"],
    "peniscola penicola": ["peniscola"],
    "benicassim benicasim": ["benicasim", "benicassim"],
    "oropesa del mar orpesa": ["oropesa del mar", "orpesa"],
    "san vicente del raspeig sant vicent del raspeig": ["san vicente del raspeig", "sant vicent del raspeig"],
    "el campello": ["campello"],
    "l hospitalet de llobregat": ["hospitalet de llobregat", "el hospitalet de llobregat"],
    "el prat de llobregat": ["prat de llobregat"],
    "el vendrell": ["vendrell"],
    "la linea de la concepcion": ["linea de la concepcion"],
    "el puerto de santa maria": ["puerto de santa maria"],
    "las palmas de gran canaria": ["palmas de gran canaria"],
    "el ejido": ["ejido"],
    "la vall d uixo": ["vall d uixo", "vall de uxo"],
    "la rinconada": ["rinconada"],
    "las torres de cotillas": ["torres de cotillas"],
    "la union": ["union"],
}


def norm_clean(s: str) -> str:
    if not s:
        return ""
    s = unicodedata.normalize("NFD", str(s).lower().strip())
    s = "".join(c for c in s if unicodedata.category(c) != "Mn")
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return s


def build_geo_keys(raw_name: str, extra_aliases: dict) -> list[str]:
    if not raw_name:
        return []
    raw_low = unicodedata.normalize("NFD", str(raw_name).lower().strip())
    raw_low = "".join(c for c in raw_low if unicodedata.category(c) != "Mn")

    keys = set()
    full = re.sub(r"[^a-z0-9]+", " ", raw_low).strip()
    if len(full) >= 3:
        keys.add(full)

    # Paréntesis: "Ejido (El)", "Hospitalet de Llobregat (L')"
    m = re.match(r"^(.+?)\s*\(([^)]+)\)\s*$", raw_low)
    if m:
        base = re.sub(r"[^a-z0-9]+", " ", m.group(1)).strip()
        paren = re.sub(r"[^a-z0-9]+", " ", m.group(2)).strip()
        if len(base) >= 3:
            keys.add(base)
        if paren and base:
            keys.add(f"{paren} {base}".strip())
        if len(paren) >= 3 and paren not in {"el", "la", "los", "las", "els", "les", "os", "as", "sa", "es"}:
            keys.add(paren)

    # Slashes bilingües: "València/Valencia", "Alicante/Alacant"
    if "/" in raw_low:
        for p in raw_low.split("/"):
            cp = re.sub(r"[^a-z0-9]+", " ", p).strip()
            if len(cp) >= 3:
                keys.add(cp)

    # Comas INE: "Hospitalet de Llobregat, L'"
    if "," in raw_low:
        parts = [p.strip() for p in raw_low.split(",", 1)]
        if len(parts) == 2:
            b = re.sub(r"[^a-z0-9]+", " ", parts[0]).strip()
            a = re.sub(r"[^a-z0-9]+", " ", parts[1]).strip()
            if len(b) >= 3:
                keys.add(b)
            if a and b:
                keys.add(f"{a} {b}".strip())

    # Quitar artículos iniciales
    for k in list(keys):
        no_art = re.sub(r"^(el|la|los|las|l|els|les|os|as|sa|es)\s+", "", k).strip()
        if len(no_art) >= 3:
            keys.add(no_art)

    # Añadir alias conocidos
    for k in list(keys):
        if k in extra_aliases:
            for al in extra_aliases[k]:
                al_c = norm_clean(al)
                if len(al_c) >= 3:
                    keys.add(al_c)

    return sorted(keys)


def to_float(val) -> float | None:
    if val is None:
        return None
    s = str(val).strip().replace(" ", "")
    if not s or s in ("-", "—", "NA", "N/A", "null"):
        return None
    # Formato español "1.450,5" o estándar "1450.5"
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".")
    elif "," in s:
        s = s.replace(",", ".")
    try:
        f = float(s)
        return f if f > 0 else None
    except ValueError:
        return None


def to_int(val) -> int | None:
    f = to_float(val)
    return int(round(f)) if f is not None else None


def fetch_text(url: str) -> str:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=45) as resp:
        return resp.read().decode("utf-8-sig", errors="replace")


def detect_atisbalo_date() -> str | None:
    try:
        html = fetch_text(ATISBALO_PAGE_URL)
        m = re.search(r'"dateModified"\s*:\s*"(\d{4}-\d{2}-\d{2})"', html)
        if m:
            return m.group(1)
        m2 = re.search(r"Actualizado el\s+(\d{2})/(\d{2})/(\d{4})", html)
        if m2:
            return f"{m2.group(3)}-{m2.group(2)}-{m2.group(1)}"
    except Exception as e:
        print(f"[WARN] No se pudo detectar fecha en Atísbalo: {e}")
    return None


def load_notariado_rows() -> list[dict]:
    fecha_datos = detect_atisbalo_date()
    print(f"[Notariado] Descargando CSV ({ATISBALO_CSV_URL}) · fecha_datos={fecha_datos}")
    txt = fetch_text(ATISBALO_CSV_URL)
    reader = csv.DictReader(io.StringIO(txt))

    now_iso = datetime.now(timezone.utc).isoformat()
    out = []
    for r in reader:
        ine = (r.get("ine") or "").strip().zfill(5)
        muni = (r.get("municipio") or "").strip()
        prov = (r.get("provincia") or "").strip()
        if not ine or not muni or not prov:
            continue

        eur_gen = to_float(r.get("eur_m2_escritura"))
        eur_usa = to_float(r.get("eur_m2_escritura_usada"))
        eur_nue = to_float(r.get("eur_m2_escritura_nueva"))
        eur_cas = to_float(r.get("eur_m2_escritura_casas"))
        if not eur_gen and not eur_usa and not eur_cas:
            continue

        prov_norm = norm_clean(prov.split("/")[0])
        muni_norm = norm_clean(muni.split("/")[0])
        fiab_raw = (r.get("fiabilidad") or "orientativa").strip().lower()
        fiab = "alta" if fiab_raw == "alta" else "orientativa"

        out.append({
            "ine_code": ine,
            "municipio": muni,
            "provincia": prov,
            "ccaa": (r.get("ccaa") or "").strip() or None,
            "provincia_norm": prov_norm,
            "municipio_norm": muni_norm,
            "provincia_keys": build_geo_keys(prov, PROVINCIA_ALIASES),
            "search_keys": build_geo_keys(muni, MUNICIPIO_ALIASES),
            "eur_m2_escritura": round(eur_gen, 1) if eur_gen else None,
            "eur_m2_usada": round(eur_usa, 1) if eur_usa else None,
            "eur_m2_nueva": round(eur_nue, 1) if eur_nue else None,
            "eur_m2_casas": round(eur_cas, 1) if eur_cas else None,
            "precio_medio_escritura": to_int(r.get("precio_medio_escritura")),
            "superficie_media_m2": round(to_float(r.get("superficie_media_m2")), 1)
            if to_float(r.get("superficie_media_m2")) else None,
            "superficie_media_casas_m2": round(to_float(r.get("superficie_media_casas_m2")), 1)
            if to_float(r.get("superficie_media_casas_m2")) else None,
            "compraventas": to_int(r.get("compraventas")) or 0,
            "compraventas_casas": to_int(r.get("compraventas_casas")) or 0,
            "fiabilidad": fiab,
            "fuente": "Consejo General del Notariado (vía Atísbalo · CC BY 4.0)",
            "fecha_datos": fecha_datos,
            "updated_at": now_iso,
        })

    print(f"[Notariado] {len(out)} municipios válidos parseados.")
    return out


def load_mivau_rows() -> list[dict]:
    print(f"[MIVAU] Descargando VDP006_01.csv (Valor tasado vivienda libre)...")
    txt6 = fetch_text(MIVAU_TASADO_CSV_URL)
    r6 = csv.DictReader(io.StringIO(txt6), delimiter=";")

    # Agrupar series por cod_prov -> {(anio, trimestre): valor}
    series: dict[str, dict] = {}
    for row in r6:
        nivel = (row.get("NIVEL_TERRITORIAL") or "").strip().upper()
        cod_prov = (row.get("COD_PROV") or "").strip()
        nom_prov = (row.get("NOM_PROV") or "").strip()
        nom_ccaa = (row.get("NOM_CCAA") or "").strip()
        if nivel == "CCAA" and (row.get("COD_CCAA") or "").strip() == "00":
            cod_prov = "00"
            nom_prov = "Nacional"
            nom_ccaa = "España"
        elif nivel != "PROVINCIA" or not cod_prov:
            continue

        anio = to_int(row.get("ANIO"))
        trim = to_int(row.get("TRIMESTRE"))
        val = to_float(row.get("VALOR_TASADO_EUR_M2"))
        if not anio or not trim or not val:
            continue

        cod_prov = cod_prov.zfill(2)
        entry = series.setdefault(cod_prov, {"provincia": nom_prov, "ccaa": nom_ccaa, "pts": {}})
        entry["provincia"] = nom_prov or entry["provincia"]
        entry["ccaa"] = nom_ccaa or entry["ccaa"]
        entry["pts"][(anio, trim)] = val

    # Suelo urbano VDP004_01.csv (bonus oficial para fincas/suelos)
    suelo_by_prov: dict[str, tuple[int, int, float]] = {}
    try:
        print(f"[MIVAU] Descargando VDP004_01.csv (Precio medio suelo urbano)...")
        txt4 = fetch_text(MIVAU_SUELO_CSV_URL)
        r4 = csv.DictReader(io.StringIO(txt4), delimiter=";")
        temp_suelo: dict[str, dict[tuple[int, int], list[tuple[str, float]]]] = {}
        for row in r4:
            nivel = (row.get("NIVEL_TERRITORIAL") or "").strip().upper()
            cod_prov = (row.get("COD_PROV") or "").strip()
            if nivel == "NACIONAL":
                cod_prov = "00"
            elif nivel != "PROVINCIA" or not cod_prov:
                continue
            anio = to_int(row.get("ANIO"))
            trim = to_int(row.get("TRIMESTRE"))
            val = to_float(row.get("PRECIO_MEDIO_SUELO_EUR_M2"))
            tramo = (row.get("TRAMO_POBLACION") or "").strip().lower()
            if not anio or not trim or not val:
                continue
            cod_prov = cod_prov.zfill(2)
            temp_suelo.setdefault(cod_prov, {}).setdefault((anio, trim), []).append((tramo, val))

        for cp, by_q in temp_suelo.items():
            latest_q = max(by_q.keys())
            items = by_q[latest_q]
            # Preferir fila "todos los municipios" / "total"; si no, mediana de tramos válidos
            tot = [v for t, v in items if "total" in t or "todos" in t]
            if tot:
                sv = tot[0]
            else:
                vals = sorted(v for _, v in items)
                sv = vals[len(vals) // 2]
            suelo_by_prov[cp] = (latest_q[0], latest_q[1], round(sv, 1))
    except Exception as e:
        print(f"[WARN] No se pudo cargar VDP004_01.csv (suelo urbano): {e}")

    now_iso = datetime.now(timezone.utc).isoformat()
    out = []
    for cp, info in sorted(series.items()):
        pts = info["pts"]
        if not pts:
            continue
        latest_anio, latest_trim = max(pts.keys())
        val_now = round(pts[(latest_anio, latest_trim)], 1)
        val_prev = pts.get((latest_anio - 1, latest_trim))
        var_pct = round(((val_now - val_prev) / val_prev) * 100.0, 1) if val_prev and val_prev > 0 else None
        suelo = suelo_by_prov.get(cp)

        out.append({
            "cod_prov": cp,
            "provincia": info["provincia"],
            "ccaa": info["ccaa"] or None,
            "provincia_keys": build_geo_keys(info["provincia"], PROVINCIA_ALIASES),
            "valor_tasado_eur_m2": val_now,
            "anio": latest_anio,
            "trimestre": latest_trim,
            "valor_anio_anterior_eur_m2": round(val_prev, 1) if val_prev else None,
            "variacion_anual_pct": var_pct,
            "precio_suelo_urbano_eur_m2": suelo[2] if suelo else None,
            "suelo_anio": suelo[0] if suelo else None,
            "suelo_trimestre": suelo[1] if suelo else None,
            "fuente": "MIVAU (Ministerio de Vivienda y Agenda Urbana)",
            "updated_at": now_iso,
        })

    print(f"[MIVAU] {len(out)} ámbitos provinciales/nacional parseados (último periodo ej: {out[0]['anio']} T{out[0]['trimestre']}).")
    return out


def build_mercado_ref_rows(notariado_rows: list[dict], mivau_rows: list[dict]) -> list[dict]:
    """Sincroniza también public.mercado_referencia_m2 (3.007 municipios + 52 provincias)."""
    now_iso = datetime.now(timezone.utc).isoformat()
    dedup: dict[tuple[str, str], dict] = {}

    # 1. Medias provinciales MIVAU (municipio_norm = '')
    for m in mivau_rows:
        if m["cod_prov"] == "00":
            continue
        pm2 = int(round(m["valor_tasado_eur_m2"]))
        if pm2 <= 200:
            continue
        for pk in m["provincia_keys"]:
            dedup[(pk, "")] = {
                "provincia_norm": pk,
                "municipio_norm": "",
                "precio_m2_ref": pm2,
                "fuente": f"mivau_{m['anio']}t{m['trimestre']}",
                "updated_at": now_iso,
            }

    # 2. Municipios reales Notariado (piso 2ª mano o escritura general)
    for n in notariado_rows:
        ref = n["eur_m2_usada"] or n["eur_m2_escritura"] or n["eur_m2_casas"]
        if not ref or ref <= 200:
            continue
        pm2 = int(round(ref))
        pn = n["provincia_norm"]
        mn = n["municipio_norm"]
        if pn and mn:
            dedup[(pn, mn)] = {
                "provincia_norm": pn,
                "municipio_norm": mn,
                "precio_m2_ref": pm2,
                "fuente": "notariado_ccby4",
                "updated_at": now_iso,
            }

    return list(dedup.values())


def supabase_upsert(base_url: str, service_key: str, table: str, rows: list[dict], on_conflict: str, batch_size: int = 300):
    if not rows:
        return
    endpoint = f"{base_url.rstrip('/')}/rest/v1/{table}?on_conflict={on_conflict}"
    total = len(rows)
    for i in range(0, total, batch_size):
        chunk = rows[i : i + batch_size]
        req_headers = {
            "apikey": service_key,
            "Content-Type": "application/json",
            "Prefer": "resolution=merge-duplicates,return=minimal",
        }
        if service_key.startswith("eyJ"):
            req_headers["Authorization"] = f"Bearer {service_key}"
        req = urllib.request.Request(
            endpoint,
            data=json.dumps(chunk, ensure_ascii=False).encode("utf-8"),
            headers=req_headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=45) as resp:
                if resp.status not in (200, 201, 204):
                    raise RuntimeError(f"HTTP {resp.status} en {table}")
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Error upsert {table} (lote {i}): HTTP {e.code} -> {body[:400]}") from e
    print(f"[Supabase] Upsert OK en {table}: {total} filas.")


def main():
    parser = argparse.ArgumentParser(description="Sincroniza Notariado (3.007 municipios) + MIVAU en Supabase.")
    parser.add_argument("--dry-run", action="store_true", help="Solo descargar y validar sin escribir en Supabase.")
    args = parser.parse_args()

    notariado_rows = load_notariado_rows()
    mivau_rows = load_mivau_rows()
    mercado_ref_rows = build_mercado_ref_rows(notariado_rows, mivau_rows)

    print(
        f"[Resumen] Notariado={len(notariado_rows)} municipios | "
        f"MIVAU={len(mivau_rows)} provincias | "
        f"mercado_referencia_m2={len(mercado_ref_rows)} claves."
    )

    if args.dry_run:
        print("[DRY-RUN] Muestra Notariado[0]:", json.dumps(notariado_rows[0], ensure_ascii=False))
        print("[DRY-RUN] Muestra MIVAU[28/Madrid]:", json.dumps(next((x for x in mivau_rows if x["cod_prov"] == "28"), mivau_rows[0]), ensure_ascii=False))
        return

    sb_url = os.environ.get("SUPABASE_URL", "").strip()
    sb_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not sb_url or not sb_key:
        print("[ERROR] Faltan SUPABASE_URL y/o SUPABASE_SERVICE_KEY en el entorno.", file=sys.stderr)
        sys.exit(1)

    supabase_upsert(sb_url, sb_key, "notariado_municipios", notariado_rows, "ine_code", batch_size=300)
    supabase_upsert(sb_url, sb_key, "mivau_valor_tasado_provincias", mivau_rows, "cod_prov", batch_size=100)
    supabase_upsert(sb_url, sb_key, "mercado_referencia_m2", mercado_ref_rows, "provincia_norm,municipio_norm", batch_size=300)
    print("[OK] Sincronización Notariado + MIVAU completada con éxito.")


if __name__ == "__main__":
    main()
