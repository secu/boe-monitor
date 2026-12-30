"""
InvestorMAP — Granja de Oportunidades: sync_idealista_ocupadas.py
Sincroniza viviendas ocupadas ilegalmente / sin posesión desde Apify (Idealista)
hacia Supabase (`public.granja_ocupadas`), optimizado para coste mínimo.

Modos de ejecución:
  python sync_idealista_ocupadas.py --mode daily       -> Novedades últimas 48h toda España (Diario 07:00, ~$0.07/día)
  python sync_idealista_ocupadas.py --mode weekly      -> Novedades última semana toda España
  python sync_idealista_ocupadas.py --mode seed_month  -> Refresco último mes toda España (días 1 y 15, detecta bajadas)
  python sync_idealista_ocupadas.py --mode full        -> Barrido completo toda España + limpieza de retiradas

Variables de entorno requeridas:
  APIFY_TOKEN            Token personal de Apify
  SUPABASE_URL           URL del proyecto Supabase
  SUPABASE_SERVICE_KEY   Service Role Key de Supabase

Variables opcionales:
  APIFY_IDEALISTA_ACTOR  Por defecto: igolaizola~idealista-scraper
                         Alternativas soportadas: blackfalcondata~idealista-scraper, memo23~idealista-scraper
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import re
import sys
import time
import unicodedata
from typing import Any

import requests

# ── Configuración ────────────────────────────────────────────────────────────
SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://grjbvzrscxljxzjoqyky.supabase.co").rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
APIFY_TOKEN = os.environ.get("APIFY_TOKEN", "").strip()
DEFAULT_ACTOR = os.environ.get("APIFY_IDEALISTA_ACTOR", "igolaizola~idealista-scraper").strip()

APIFY_BASE = "https://api.apify.com/v2"
BATCH_SIZE = 200
MIN_BUDGET_USD = 0.15

AGENCY_FOOTER_RE = re.compile(
    r"(?:¡?contamos\s+con\s+una\s+amplia\s+cartera.*|disponemos\s+de\s+inmuebles\s+sin\s+posesi[oó]n.*)",
    re.IGNORECASE | re.DOTALL,
)

DEUDA_CREDITO_RE = re.compile(
    r"compra\s+de\s+deuda|venta\s+de\s+deuda|deuda\s+hipotecari|deuda\s+con\s+garant[ií]a|"
    r"cesi[oó]n\s+de\s+cr[eé]dito|cesi[oó]n\s+del\s+cr[eé]dito|compra\s+de\s+cr[eé]dito|"
    r"venta\s+de\s+cr[eé]dito|lote\s+de\s+cr[eé]dito|adquisici[oó]n\s+de\s+(?:un\s+)?cr[eé]dito|"
    r"transmisi[oó]n\s+de\s+cr[eé]dito|cr[eé]dito\s+impagado|cr[eé]dito\s+hipotecario|"
    r"derecho\s+de\s+cr[eé]dito|\bnpl\b",
    re.IGNORECASE,
)

CESION_REMATE_RE = re.compile(
    r"cesi[oó]n\s+de\s+remate|cesi[oó]n\s+del\s+remate|adjudicaci[oó]n\s+judicial|"
    r"subasta\s+judicial|puja\s+m[ií]nima|mejor\s+postor|auction\s+assignment",
    re.IGNORECASE,
)

OCCUPANCY_CONFIRM_RE = re.compile(
    r"ocupad|okupad|sin\s+posesi[oó]n|ilegalmente|illegally|no\s+visitable|sin\s+justo\s+t[ií]tulo",
    re.IGNORECASE,
)

CADASTRAL_REF_RE = re.compile(r"\b([0-9]{7}[A-Z]{2}[0-9]{4}[A-Z][0-9]{4}[A-Z]{2})\b")


def extract_cadastral_ref(text: str | None) -> str | None:
    if not text:
        return None
    m = CADASTRAL_REF_RE.search(str(text).upper())
    return m.group(1) if m else None


def _norm_txt(s: Any) -> str:
    if not s:
        return ""
    raw = unicodedata.normalize("NFD", str(s).lower().strip())
    raw = "".join(c for c in raw if unicodedata.category(c) != "Mn")
    return re.sub(r"[^a-z0-9]+", " ", raw).strip()


def _norm_ext_ref(s: Any) -> str:
    if not s:
        return ""
    r = re.sub(r"\s+", "", str(s).upper())
    if len(r) < 5 or r in ("SINREF", "00000", "12345", "N/A", "NONE"):
        return ""
    return r


def _norm_street_tokens(
    titulo: Any,
    direccion: Any,
    municipio: Any,
    distrito: Any,
    barrio: Any,
) -> set[str]:
    src = str(direccion or titulo or "")
    first_part = src.split(",")[0]
    t = _norm_txt(first_part)
    t = re.sub(
        r"^(piso|casa o chalet independiente|casa o chalet|chalet pareado|chalet adosado|chalet|duplex|atico|estudio|vivienda|finca rustica|casa de pueblo|casa adosada)\s+en\s+",
        "",
        t,
    )
    t = re.sub(
        r"\b(calle|c|carrer|avenida|av|avda|plaza|pl|placa|paseo|passeig|camino|cami|ronda|travesia|urbanizacion|urb|rambla|via|de|del|la|las|el|los|d|l|les|els|s|n|pr)\b",
        " ",
        t,
    )
    exclude: set[str] = set()
    for g in (municipio, distrito, barrio):
        if g:
            exclude.update(_norm_txt(g).split())
    return {w for w in t.split() if len(w) >= 3 and not w.isdigit() and w not in exclude}


def _haversine_m(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    earth_r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * earth_r * math.asin(min(1.0, math.sqrt(a)))


def supabase_headers() -> dict[str, str]:
    headers = {
        "apikey": SUPABASE_KEY,
        "Content-Type": "application/json",
    }
    if SUPABASE_KEY.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {SUPABASE_KEY}"
    return headers


def now_utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def today_str() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")


def safe_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return int(round(val)) if val == val else None
    if isinstance(val, str):
        cleaned = re.sub(r"[^\d.,-]", "", val)
        if not cleaned:
            return None
        cleaned = cleaned.replace(".", "").replace(",", ".")
        try:
            return int(round(float(cleaned)))
        except ValueError:
            return None
    return None


def safe_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return float(val) if val == val else None
    if isinstance(val, str):
        try:
            return float(val.replace(",", "."))
        except ValueError:
            return None
    return None


def clean_summary(desc: str | None, max_len: int = 260) -> str | None:
    if not desc:
        return None
    text = re.sub(r"\s+", " ", str(desc)).strip()
    if len(text) <= max_len:
        return text
    cut = text[: max_len - 1].rsplit(" ", 1)[0]
    return f"{cut}…"


def classify_subtipo(title: str, desc: str) -> str:
    combined = AGENCY_FOOTER_RE.sub("", f"{title} {desc}")
    if DEUDA_CREDITO_RE.search(combined):
        return "deuda_credito"
    if CESION_REMATE_RE.search(combined):
        return "cesion_remate"
    return "ocupada"


def is_occupied_item(raw: dict[str, Any]) -> bool:
    labels = raw.get("labels") or []
    for lb in labels:
        if isinstance(lb, dict):
            name = str(lb.get("name") or "").lower()
            text = str(lb.get("text") or "").lower()
            if "illegallyoccupied" in name or "ocupad" in text or "occupied" in text:
                return True
        elif isinstance(lb, str):
            low = lb.lower()
            if "ocupad" in low or "occupied" in low:
                return True
    blob = f"{raw.get('address', '')} {raw.get('title', '')} {raw.get('description', '')}"
    return bool(OCCUPANCY_CONFIRM_RE.search(blob))


def check_apify_budget() -> tuple[float, float]:
    resp = requests.get(
        f"{APIFY_BASE}/users/me/limits",
        params={"token": APIFY_TOKEN},
        timeout=20,
    )
    resp.raise_for_status()
    data = resp.json().get("data", {})
    max_u = float(data.get("limits", {}).get("maxMonthlyUsageUsd") or 5.0)
    cur_u = float(data.get("current", {}).get("monthlyUsageUsd") or 0.0)
    remaining = max(0.0, round(max_u - cur_u, 4))
    return cur_u, remaining


def build_actor_payload(
    actor_id: str,
    mode: str,
    max_items: int,
    locations: list[str] | None = None,
) -> dict[str, Any]:
    loc_list = [x.strip() for x in (locations or []) if x.strip()]

    if "blackfalcondata" in actor_id:
        pub_map = {"daily": "last48Hours", "weekly": "lastWeek", "seed_month": "lastMonth", "full": None}
        payload: dict[str, Any] = {
            "country": "ES",
            "operation": "sale",
            "propertyType": "homes",
            "occupancy": ["illegallyOccupied"],
            "includeDetails": False,
            "maxResults": max_items,
        }
        if pub_map.get(mode):
            payload["publishedWithin"] = pub_map[mode]
        if loc_list:
            payload["location"] = loc_list[0]
        return payload

    if "memo23" in actor_id:
        pub_map = {"daily": "Y", "weekly": "W", "seed_month": "M", "full": ""}
        payload = {
            "country": "es",
            "language": "es",
            "operation": "sale",
            "propertyType": "homes",
            "currentOccupationType": ["illegallyOccupied"],
            "fetchDetails": False,
            "splitByPrice": True,
            "maxItems": max_items,
        }
        if pub_map.get(mode):
            payload["publicationDate"] = pub_map[mode]
        if loc_list:
            if len(loc_list) == 1:
                payload["location"] = loc_list[0]
            else:
                payload["locations"] = loc_list
        else:
            payload["scrapeWholeCountry"] = True
        return payload

    # Default: igolaizola~idealista-scraper (más rápido, 100 % español nativo, sin límite paginación)
    # Nota Idealista venta: "Y" = Últimas 48 horas (ventana más corta para compraventa)
    pub_map = {"daily": "Y", "weekly": "W", "seed_month": "M", "full": ""}
    payload = {
        "country": "es",
        "operation": "sale",
        "propertyType": "homes",
        "propertyStatus": ["illegallyOccupied"],
        "fetchDetails": False,
        "maxItems": max_items,
    }
    if pub_map.get(mode):
        payload["publicationDate"] = pub_map[mode]
    if loc_list:
        if len(loc_list) == 1:
            payload["location"] = loc_list[0]
        else:
            payload["locations"] = loc_list
    # Si loc_list está vacío, igolaizola barre automáticamente todas las provincias de España
    return payload


def run_apify_actor(actor_id: str, payload: dict[str, Any], timeout_sec: int = 1200) -> tuple[list[dict[str, Any]], float | None, str]:
    print(f"[APIFY] Lanzando actor {actor_id}...")
    print(f"[APIFY] Payload: {json.dumps(payload, ensure_ascii=False)}")

    start_resp = requests.post(
        f"{APIFY_BASE}/acts/{actor_id}/runs",
        params={"token": APIFY_TOKEN},
        json=payload,
        timeout=60,
    )
    if not start_resp.ok:
        raise RuntimeError(f"Apify HTTP {start_resp.status_code}: {start_resp.text[:400]}")

    run_data = start_resp.json().get("data", {})
    run_id = run_data.get("id")
    if not run_id:
        raise RuntimeError("Apify no devolvió run_id")

    print(f"[APIFY] Run iniciado: {run_id}")
    deadline = time.time() + timeout_sec
    status = run_data.get("status", "READY")

    while status in ("READY", "RUNNING") and time.time() < deadline:
        time.sleep(6)
        poll = requests.get(
            f"{APIFY_BASE}/actor-runs/{run_id}",
            params={"token": APIFY_TOKEN},
            timeout=30,
        )
        poll.raise_for_status()
        run_data = poll.json().get("data", {})
        status = run_data.get("status", "UNKNOWN")
        print(f"  ... estado={status} (elapsed={int(time.time() - (deadline - timeout_sec))}s)")

    if status != "SUCCEEDED":
        raise RuntimeError(f"El run {run_id} terminó con estado={status}")

    # Breve espera para que Apify liquide usageTotalUsd
    time.sleep(3)
    settled = requests.get(
        f"{APIFY_BASE}/actor-runs/{run_id}",
        params={"token": APIFY_TOKEN},
        timeout=30,
    )
    if settled.ok:
        run_data = settled.json().get("data", run_data)

    cost_usd = safe_float(run_data.get("usageTotalUsd"))
    dataset_id = run_data.get("defaultDatasetId")
    if not dataset_id:
        return [], cost_usd, run_id

    # Paginar dataset completo (lotes de 1000)
    items: list[dict[str, Any]] = []
    offset = 0
    page_limit = 1000
    while True:
        ds_resp = requests.get(
            f"{APIFY_BASE}/datasets/{dataset_id}/items",
            params={"token": APIFY_TOKEN, "clean": "true", "limit": page_limit, "offset": offset},
            timeout=60,
        )
        ds_resp.raise_for_status()
        chunk = ds_resp.json()
        if not isinstance(chunk, list) or not chunk:
            break
        items.extend(chunk)
        if len(chunk) < page_limit:
            break
        offset += page_limit

    print(f"[APIFY] Descargados {len(items)} registros | Coste liquidado: ${cost_usd}")
    return items, cost_usd, run_id


def normalize_item(raw: dict[str, Any]) -> dict[str, Any] | None:
    idealista_id = str(raw.get("propertyCode") or raw.get("adId") or raw.get("id") or "").strip()
    if not idealista_id:
        url_tmp = str(raw.get("url") or "")
        m = re.search(r"/inmueble/(\d+)", url_tmp)
        if m:
            idealista_id = m.group(1)
    if not idealista_id:
        return None

    if not is_occupied_item(raw):
        return None

    price_info = (raw.get("priceInfo") or {}).get("price") or {}
    precio = safe_int(raw.get("price")) or safe_int(price_info.get("amount"))
    if not precio or precio < 5000:
        return None

    m2 = safe_int(raw.get("size")) or safe_int(raw.get("sizeM2")) or safe_int(raw.get("area"))
    precio_m2 = safe_int(raw.get("priceByArea")) or safe_int(raw.get("pricePerM2"))
    if not precio_m2 and m2 and m2 > 5:
        precio_m2 = int(round(precio / m2))

    url = str(raw.get("url") or f"https://www.idealista.com/inmueble/{idealista_id}/").strip()
    if url.startswith("/"):
        url = f"https://www.idealista.com{url}"

    provincia = str(raw.get("province") or "").strip()
    municipio = str(raw.get("municipality") or raw.get("city") or provincia).strip()
    if not provincia:
        provincia = municipio or "Sin especificar"
    if not municipio:
        municipio = provincia

    distrito = str(raw.get("district") or "").strip() or None
    barrio = str(raw.get("neighborhood") or "").strip() or None
    address = str(raw.get("address") or "").strip()
    suggested_title = str((raw.get("suggestedTexts") or {}).get("title") or "").strip()
    titulo = address or suggested_title or f"Vivienda en {municipio}"

    desc = str(raw.get("description") or "").strip()
    subtipo = classify_subtipo(titulo, desc)

    # Anunciante y datos de contacto (servicer/agencia y particulares)
    contact = raw.get("contactInfo") or {}
    raw_user_type = str(contact.get("userType") or raw.get("contactType") or "professional").lower()
    tipo_anunciante = "particular" if raw_user_type in ("private", "particular") else "profesional"

    nombre_agencia = None
    if tipo_anunciante == "profesional":
        ag = str(contact.get("commercialName") or raw.get("agencyName") or "").strip()
        nombre_agencia = ag[:120] if ag else None

    nombre_contacto = str(contact.get("contactName") or raw.get("contactName") or "").strip()[:100] or None

    phone_obj = contact.get("phone1") or {}
    raw_phone = (
        phone_obj.get("formattedPhone")
        or phone_obj.get("phoneNumberForMobileDialing")
        or phone_obj.get("phoneNumber")
        or raw.get("contactPhoneFormatted")
        or raw.get("contactPhone")
        or ""
    )
    telefono_contacto = str(raw_phone).strip()[:40] or None

    referencia_externa = str(raw.get("externalReference") or "").strip()[:80] or None

    # Galería de imágenes (máx. 12 URLs limpias)
    raw_images = (raw.get("multimedia") or {}).get("images") or raw.get("photos") or []
    imagenes: list[dict[str, str]] = []
    seen_img_urls: set[str] = set()
    if isinstance(raw_images, list):
        for img in raw_images:
            if isinstance(img, dict):
                iurl = str(img.get("url") or "").strip()
                itag = str(img.get("tag") or "photo").strip()[:40]
            elif isinstance(img, str):
                iurl = img.strip()
                itag = "photo"
            else:
                continue
            if iurl and iurl.startswith("http") and iurl not in seen_img_urls:
                seen_img_urls.add(iurl)
                imagenes.append({"url": iurl, "tag": itag})
                if len(imagenes) >= 12:
                    break

    thumbnail_url = str(raw.get("thumbnail") or "").strip()
    if not thumbnail_url.startswith("http"):
        thumbnail_url = imagenes[0]["url"] if imagenes else None
    elif thumbnail_url and thumbnail_url not in seen_img_urls:
        imagenes.insert(0, {"url": thumbnail_url, "tag": "cover"})
        imagenes = imagenes[:12]

    # Bajada reportada directamente por Idealista
    drop_info = price_info.get("priceDropInfo") or {}
    former_price = safe_int(drop_info.get("formerPrice")) or safe_int(raw.get("formerPrice"))
    drop_pct = safe_float(drop_info.get("priceDropPercentage")) or safe_float(raw.get("priceDropPercent")) or 0.0
    drop_eur = safe_int(drop_info.get("priceDropValue")) or safe_int(raw.get("priceDropValue")) or 0

    lat = safe_float(raw.get("latitude"))
    lng = safe_float(raw.get("longitude"))

    ascensor = raw.get("hasLift")
    if ascensor is None:
        ascensor = raw.get("hasElevator")
    exterior = raw.get("exterior")
    if exterior is None:
        exterior = raw.get("isExterior")

    tipologia = (
        str(raw.get("propertyType") or (raw.get("detailedType") or {}).get("typology") or "flat")
        .strip()
        .lower()
    )

    return {
        "idealista_id": idealista_id,
        "portal": "idealista",
        "url_anuncio": url,
        "titulo": titulo[:180],
        "subtipo_operacion": subtipo,
        "tipologia": tipologia[:40],
        "provincia": provincia[:80],
        "municipio": municipio[:100],
        "distrito": distrito[:100] if distrito else None,
        "barrio": barrio[:100] if barrio else None,
        "direccion_aprox": address[:180] if address else None,
        "lat": lat,
        "lng": lng,
        "precio_actual": precio,
        "former_price_portal": former_price,
        "drop_pct_portal": round(drop_pct, 2),
        "drop_eur_portal": drop_eur,
        "m2": m2,
        "precio_m2": precio_m2,
        "habitaciones": safe_int(raw.get("rooms")),
        "banos": safe_int(raw.get("bathrooms")),
        "planta": str(raw.get("floor")).strip()[:20] if raw.get("floor") is not None else None,
        "ascensor": bool(ascensor) if ascensor is not None else None,
        "exterior": bool(exterior) if exterior is not None else None,
        "estado_conservacion": str(raw.get("status") or "").strip()[:30] or None,
        "tipo_anunciante": tipo_anunciante,
        "nombre_agencia": nombre_agencia,
        "nombre_contacto": nombre_contacto,
        "telefono_contacto": telefono_contacto,
        "referencia_externa": referencia_externa,
        "referencia_catastral": extract_cadastral_ref(desc),
        "thumbnail_url": thumbnail_url,
        "imagenes": imagenes,
        "resumen_clave": clean_summary(desc, 260),
        "descripcion_completa": desc[:6000] if desc else None,
    }


def fetch_existing_map() -> dict[str, dict[str, Any]]:
    """Descarga mapa ligero de registros existentes en Supabase para tracking de bajadas."""
    existing: dict[str, dict[str, Any]] = {}
    offset = 0
    step = 1000
    while True:
        resp = requests.get(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={
                "select": "idealista_id,precio_actual,precio_inicial,precio_anterior,bajada_pct,bajada_eur,num_bajadas,price_history,estado,first_seen_at"
            },
            timeout=30,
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


def build_upsert_rows(
    normalized: list[dict[str, Any]],
    existing_map: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], int, int, int]:
    """Combina datos nuevos con historial previo para detectar bajadas y evitar duplicados."""
    now_iso = now_utc_iso()
    today = today_str()

    # Deduplicar por idealista_id dentro del mismo lote
    dedup: dict[str, dict[str, Any]] = {}
    for item in normalized:
        dedup[item["idealista_id"]] = item

    rows_to_upsert: list[dict[str, Any]] = []
    nuevas = 0
    actualizadas = 0
    bajadas_detectadas = 0

    for iid, item in dedup.items():
        prev = existing_map.get(iid)
        precio_nuevo = item["precio_actual"]
        former_portal = item.pop("former_price_portal")
        drop_pct_portal = item.pop("drop_pct_portal")
        drop_eur_portal = item.pop("drop_eur_portal")

        if prev is None:
            nuevas += 1
            precio_inicial = former_portal if (former_portal and former_portal > precio_nuevo) else precio_nuevo
            bajada_eur = max(0, precio_inicial - precio_nuevo) if precio_inicial > precio_nuevo else drop_eur_portal
            bajada_pct = (
                round(((precio_inicial - precio_nuevo) / precio_inicial) * 100.0, 2)
                if precio_inicial > precio_nuevo
                else drop_pct_portal
            )
            num_bajadas = 1 if bajada_eur > 0 else 0
            if bajada_eur > 0:
                bajadas_detectadas += 1
            history = []
            if former_portal and former_portal > precio_nuevo:
                history.append({"date": today, "price": former_portal, "source": "portal_former"})
            history.append({"date": today, "price": precio_nuevo})

            row = {
                **item,
                "precio_inicial": precio_inicial,
                "precio_anterior": former_portal if (former_portal and former_portal > precio_nuevo) else None,
                "bajada_pct": bajada_pct,
                "bajada_eur": bajada_eur,
                "num_bajadas": num_bajadas,
                "price_history": history,
                "estado": "activa",
                "first_seen_at": now_iso,
                "last_seen_at": now_iso,
                "updated_at": now_iso,
            }
        else:
            actualizadas += 1
            prev_actual = int(prev["precio_actual"])
            prev_inicial = int(prev["precio_inicial"] or prev_actual)
            prev_anterior = prev.get("precio_anterior")
            num_bajadas = int(prev.get("num_bajadas") or 0)
            history = list(prev.get("price_history") or [])

            if precio_nuevo != prev_actual:
                if precio_nuevo < prev_actual:
                    num_bajadas += 1
                    bajadas_detectadas += 1
                    prev_anterior = prev_actual
                if precio_nuevo > prev_inicial:
                    prev_inicial = precio_nuevo
                history.append({"date": today, "price": precio_nuevo})

            bajada_eur = max(0, prev_inicial - precio_nuevo)
            bajada_pct = round(((prev_inicial - precio_nuevo) / prev_inicial) * 100.0, 2) if prev_inicial > precio_nuevo else 0.0
            if bajada_eur == 0 and drop_eur_portal > 0:
                bajada_eur = drop_eur_portal
                bajada_pct = drop_pct_portal

            row = {
                **item,
                "precio_inicial": prev_inicial,
                "precio_anterior": prev_anterior,
                "bajada_pct": bajada_pct,
                "bajada_eur": bajada_eur,
                "num_bajadas": num_bajadas,
                "price_history": history[-20:],
                "estado": "activa",
                "first_seen_at": prev.get("first_seen_at") or now_iso,
                "last_seen_at": now_iso,
                "updated_at": now_iso,
            }

        rows_to_upsert.append(row)

    return rows_to_upsert, nuevas, actualizadas, bajadas_detectadas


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


def retire_missing_on_full(seen_ids: set[str], existing_map: dict[str, dict[str, Any]]) -> int:
    """En modo FULL, marca como 'retirada' las activas que ya no aparecen en Idealista."""
    if len(seen_ids) < 300:
        print(f"[GUARD] Solo se vieron {len(seen_ids)} anuncios en full sync (<300); se omite retirada masiva por seguridad.")
        return 0

    to_retire = [
        iid for iid, row in existing_map.items()
        if row.get("estado") == "activa" and iid not in seen_ids
    ]
    if not to_retire:
        return 0

    now_iso = now_utc_iso()
    retired = 0
    for i in range(0, len(to_retire), 100):
        chunk = to_retire[i : i + 100]
        in_filter = ",".join(chunk)
        resp = requests.patch(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Prefer": "return=minimal"},
            params={"idealista_id": f"in.({in_filter})"},
            json={"estado": "retirada", "updated_at": now_iso},
            timeout=30,
        )
        if resp.ok:
            retired += len(chunk)
    return retired


def retire_stale_records(stale_days: int) -> int:
    """Marca como 'retirada' anuncios muy antiguos sin refresco (limpieza 0 €)."""
    if stale_days <= 0:
        return 0
    cutoff = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=stale_days)).isoformat()
    resp = requests.patch(
        f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
        headers={**supabase_headers(), "Prefer": "return=representation"},
        params={"estado": "eq.activa", "last_seen_at": f"lt.{cutoff}"},
        json={"estado": "retirada", "updated_at": now_utc_iso()},
        timeout=30,
    )
    if resp.ok:
        data = resp.json()
        return len(data) if isinstance(data, list) else 0
    return 0


def fetch_active_for_dedup() -> list[dict[str, Any]]:
    """Descarga los campos ligeros de todos los activos para deduplicación estilo Casafari."""
    rows: list[dict[str, Any]] = []
    offset = 0
    step = 1000
    cols = (
        "id,idealista_id,portal,url_anuncio,titulo,subtipo_operacion,"
        "provincia,municipio,distrito,barrio,direccion_aprox,"
        "m2,habitaciones,banos,planta,lat,lng,precio_actual,"
        "nombre_agencia,referencia_externa,referencia_catastral,"
        "thumbnail_url,telefono_contacto,fuentes_adicionales,first_seen_at"
    )
    while True:
        resp = requests.get(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={"select": cols, "estado": "eq.activa"},
            timeout=30,
        )
        if resp.status_code == 416:
            break
        resp.raise_for_status()
        batch = resp.json()
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < step:
            break
        offset += step
    return rows


def deduplicate_active_listings(dry_run: bool = False) -> tuple[int, int]:
    """
    Deduplicación inteligente estilo Casafari sobre anuncios activos en Supabase:
      - Regla 1 (100% precisión): misma referencia_externa normalizada (>=5 chars) en el mismo municipio
        con m2 <= ±3 y sin conflicto de planta.
      - Regla 2 (física + calle + GPS): mismo municipio, m2 <= ±1, mismas habitaciones/baños,
        sin conflicto de planta ni de referencias distintas de la misma agencia, distancia <= 130 m,
        precio dentro de ±15 % y token de calle compartido (excluyendo barrio/distrito/municipio).
    Conserva activo el anuncio con mejor precio (desempate: foto, teléfono, más antiguo),
    adjunta los anuncios alternativos en `fuentes_adicionales` y marca los duplicados como 'retirada'.
    """
    rows = fetch_active_for_dedup()
    if len(rows) < 2:
        return 0, 0

    for x in rows:
        x["_geo"] = (_norm_txt(x.get("provincia")), _norm_txt(x.get("municipio")))
        x["_ref"] = _norm_ext_ref(x.get("referencia_externa"))
        x["_ag"] = _norm_txt(x.get("nombre_agencia"))
        x["_st"] = _norm_street_tokens(
            x.get("titulo"),
            x.get("direccion_aprox"),
            x.get("municipio"),
            x.get("distrito"),
            x.get("barrio"),
        )
        x["_plt"] = _norm_txt(x.get("planta"))

    parent = {x["id"]: x["id"] for x in rows}
    members = {x["id"]: [x] for x in rows}

    def find(uid: str) -> str:
        while parent[uid] != uid:
            parent[uid] = parent[parent[uid]]
            uid = parent[uid]
        return uid

    def can_union(ra: str, rb: str) -> bool:
        for a in members[ra]:
            for b in members[rb]:
                if a["_plt"] and b["_plt"] and a["_plt"] != b["_plt"]:
                    return False
                if a["_ag"] and a["_ag"] == b["_ag"] and a["_ref"] and b["_ref"] and a["_ref"] != b["_ref"]:
                    return False
        return True

    def try_union(a_id: str, b_id: str) -> None:
        ra, rb = find(a_id), find(b_id)
        if ra == rb or not can_union(ra, rb):
            return
        parent[rb] = ra
        members[ra].extend(members[rb])
        del members[rb]

    by_geo: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for x in rows:
        by_geo.setdefault(x["_geo"], []).append(x)

    for grp in by_geo.values():
        n = len(grp)
        if n < 2:
            continue
        for i in range(n):
            a = grp[i]
            for j in range(i + 1, n):
                b = grp[j]
                if a["_plt"] and b["_plt"] and a["_plt"] != b["_plt"]:
                    continue

                # Regla 1: misma referencia externa exacta
                if a["_ref"] and b["_ref"] and a["_ref"] == b["_ref"]:
                    if a.get("m2") and b.get("m2") and abs(int(a["m2"]) - int(b["m2"])) > 3:
                        continue
                    try_union(a["id"], b["id"])
                    continue

                # Regla 2: coincidencia física + GPS + token real de calle
                if not (a.get("m2") and b.get("m2") and a.get("lat") is not None and b.get("lat") is not None):
                    continue
                if abs(int(a["m2"]) - int(b["m2"])) > 1:
                    continue
                if (a.get("habitaciones") or -1) != (b.get("habitaciones") or -1):
                    continue
                if a.get("banos") is not None and b.get("banos") is not None and a["banos"] != b["banos"]:
                    continue
                pa, pb = int(a["precio_actual"]), int(b["precio_actual"])
                if abs(pa - pb) / max(pa, pb) > 0.15:
                    continue
                same_ag = bool(a["_ag"] and a["_ag"] == b["_ag"])
                if same_ag and a["_ref"] and b["_ref"] and a["_ref"] != b["_ref"]:
                    continue
                if _haversine_m(float(a["lat"]), float(a["lng"]), float(b["lat"]), float(b["lng"])) > 130.0:
                    continue
                if not (a["_st"] & b["_st"]):
                    continue
                if not same_ag:
                    if a.get("subtipo_operacion") == b.get("subtipo_operacion"):
                        try_union(a["id"], b["id"])
                else:
                    if int(a["m2"]) == int(b["m2"]):
                        try_union(a["id"], b["id"])

    clusters = [c for c in members.values() if len(c) > 1]
    if not clusters:
        return 0, 0

    now_iso = now_utc_iso()
    merged_clusters = 0
    retired_dups = 0

    for cluster in clusters:
        ordered = sorted(
            cluster,
            key=lambda x: (
                int(x["precio_actual"]),
                0 if x.get("thumbnail_url") else 1,
                0 if x.get("telefono_contacto") else 1,
                str(x.get("first_seen_at") or ""),
            ),
        )
        primary = ordered[0]
        dups = ordered[1:]

        # Construir lista única de fuentes adicionales (conservando las previas si ya había)
        sources_by_url: dict[str, dict[str, Any]] = {}
        for prev_src in primary.get("fuentes_adicionales") or []:
            if isinstance(prev_src, dict) and prev_src.get("url"):
                sources_by_url[str(prev_src["url"])] = prev_src

        best_thumb = primary.get("thumbnail_url")
        best_phone = primary.get("telefono_contacto")
        best_ref = primary.get("referencia_externa")
        best_cat = primary.get("referencia_catastral")

        for dup in dups:
            if not best_thumb and dup.get("thumbnail_url"):
                best_thumb = dup["thumbnail_url"]
            if not best_phone and dup.get("telefono_contacto"):
                best_phone = dup["telefono_contacto"]
            if not best_ref and dup.get("referencia_externa"):
                best_ref = dup["referencia_externa"]
            if not best_cat and dup.get("referencia_catastral"):
                best_cat = dup["referencia_catastral"]

            dup_url = str(dup.get("url_anuncio") or "").strip()
            if dup_url and dup_url != str(primary.get("url_anuncio") or "").strip():
                sources_by_url[dup_url] = {
                    "portal": dup.get("portal") or "idealista",
                    "url": dup_url,
                    "price": int(dup["precio_actual"]),
                    "agency": dup.get("nombre_agencia") or "Particular",
                    "id": dup.get("idealista_id"),
                }
            for nested in dup.get("fuentes_adicionales") or []:
                if isinstance(nested, dict) and nested.get("url"):
                    nurl = str(nested["url"]).strip()
                    if nurl != str(primary.get("url_anuncio") or "").strip():
                        sources_by_url[nurl] = nested

        merged_sources = sorted(
            sources_by_url.values(),
            key=lambda s: int(s.get("price") or 999999999),
        )[:10]

        if dry_run:
            merged_clusters += 1
            retired_dups += len(dups)
            continue

        patch_primary: dict[str, Any] = {
            "fuentes_adicionales": merged_sources,
            "updated_at": now_iso,
        }
        if best_thumb and not primary.get("thumbnail_url"):
            patch_primary["thumbnail_url"] = best_thumb
        if best_phone and not primary.get("telefono_contacto"):
            patch_primary["telefono_contacto"] = best_phone
        if best_ref and not primary.get("referencia_externa"):
            patch_primary["referencia_externa"] = best_ref
        if best_cat and not primary.get("referencia_catastral"):
            patch_primary["referencia_catastral"] = best_cat

        rp = requests.patch(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Prefer": "return=minimal"},
            params={"id": f"eq.{primary['id']}"},
            json=patch_primary,
            timeout=25,
        )
        if not rp.ok:
            print(f"[DEDUP][WARN] Error actualizando maestro {primary['id']}: HTTP {rp.status_code}")
            continue

        dup_ids = [d["id"] for d in dups]
        rd = requests.patch(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas",
            headers={**supabase_headers(), "Prefer": "return=minimal"},
            params={"id": f"in.({','.join(dup_ids)})"},
            json={"estado": "retirada", "updated_at": now_iso},
            timeout=25,
        )
        if rd.ok:
            merged_clusters += 1
            retired_dups += len(dup_ids)

    return merged_clusters, retired_dups


def log_run(
    mode: str,
    actor_id: str,
    status: str,
    total_recibidos: int,
    nuevas: int,
    actualizadas: int,
    bajadas_detectadas: int,
    retiradas: int,
    coste_usd: float | None,
    duracion_seg: float,
    started_at: str,
    notas: str | None = None,
) -> None:
    try:
        requests.post(
            f"{SUPABASE_URL}/rest/v1/granja_ocupadas_runs",
            headers={**supabase_headers(), "Prefer": "return=minimal"},
            json={
                "mode": mode,
                "actor_id": actor_id,
                "status": status,
                "total_recibidos": total_recibidos,
                "nuevas": nuevas,
                "actualizadas": actualizadas,
                "bajadas_detectadas": bajadas_detectadas,
                "retiradas": retiradas,
                "coste_usd": round(coste_usd, 4) if coste_usd is not None else None,
                "duracion_seg": round(duracion_seg, 1),
                "notas": notas[:400] if notas else None,
                "started_at": started_at,
                "finished_at": now_utc_iso(),
            },
            timeout=20,
        )
    except Exception as exc:
        print(f"[WARN] No se pudo registrar log de ejecución: {exc}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync viviendas ocupadas Idealista -> Supabase")
    parser.add_argument(
        "--mode",
        choices=["daily", "weekly", "seed_month", "full"],
        default="daily",
        help="daily=últimas 48h (defecto), weekly=última semana, seed_month=último mes (refresco bajadas), full=barrido total",
    )
    parser.add_argument("--actor", default=DEFAULT_ACTOR, help="Actor ID de Apify")
    parser.add_argument("--max-items", type=int, default=0, help="Límite máximo de resultados (0 = automático por modo)")
    parser.add_argument("--locations", default="", help="Opcional: lista separada por comas (ej. 'Barcelona,Madrid')")
    parser.add_argument("--stale-days", type=int, default=90, help="Retirar anuncios sin actualizar tras N días (0 = off)")
    parser.add_argument("--dedup-only", action="store_true", help="Solo ejecuta deduplicación Casafari en Supabase (coste $0)")
    parser.add_argument("--dry-run", action="store_true", help="No escribe en Supabase; solo muestra resumen")
    args = parser.parse_args()

    default_max = {"daily": 500, "weekly": 1500, "seed_month": 3000, "full": 28000}[args.mode]
    max_items = args.max_items if args.max_items > 0 else default_max
    locations = [x.strip() for x in args.locations.split(",") if x.strip()] if args.locations else None

    started_at = now_utc_iso()
    t0 = time.time()

    if args.dedup_only:
        if not SUPABASE_KEY:
            print("[ERROR] Falta SUPABASE_SERVICE_KEY en variables de entorno.")
            sys.exit(1)
        clusters, dups = deduplicate_active_listings(dry_run=args.dry_run)
        print(f"[DEDUP] Clusters fusionados: {clusters} | Anuncios duplicados retirados: {dups} (dry_run={args.dry_run})")
        return

    print("=" * 64)
    print(f"  InvestorMAP Granja — Sync Ocupadas Idealista")
    print(f"  Modo: {args.mode} | Actor: {args.actor} | max_items: {max_items}")
    print("=" * 64)

    if not APIFY_TOKEN:
        print("[ERROR] Falta APIFY_TOKEN en variables de entorno.")
        sys.exit(1)
    if not args.dry_run and not SUPABASE_KEY:
        print("[ERROR] Falta SUPABASE_SERVICE_KEY en variables de entorno.")
        sys.exit(1)

    # 1. Comprobar presupuesto Apify antes de lanzar nada
    used_usd, rem_usd = check_apify_budget()
    print(f"[APIFY] Saldo mensual: usado ${used_usd:.4f} | disponible ${rem_usd:.4f}")
    if rem_usd < MIN_BUDGET_USD:
        msg = f"Saldo Apify insuficiente (${rem_usd:.4f} < ${MIN_BUDGET_USD}). Abortando para evitar errores."
        print(f"[WARN] {msg}")
        if not args.dry_run:
            log_run(args.mode, args.actor, "error", 0, 0, 0, 0, 0, 0.0, time.time() - t0, started_at, msg)
        sys.exit(0)

    # 2. Ejecutar actor en Apify
    try:
        payload = build_actor_payload(args.actor, args.mode, max_items, locations)
        raw_items, cost_usd, run_id = run_apify_actor(args.actor, payload)
    except Exception as exc:
        print(f"[ERROR] Fallo en Apify: {exc}")
        if not args.dry_run:
            log_run(args.mode, args.actor, "error", 0, 0, 0, 0, 0, None, time.time() - t0, started_at, str(exc))
        sys.exit(1)

    # 3. Normalizar y filtrar solo ocupadas confirmadas
    normalized = []
    for raw in raw_items:
        norm = normalize_item(raw)
        if norm:
            normalized.append(norm)

    print(f"[PARSE] {len(normalized)} viviendas ocupadas válidas de {len(raw_items)} recibidas.")

    if args.dry_run:
        prov_counts: dict[str, int] = {}
        cesiones = sum(1 for x in normalized if x["subtipo_operacion"] == "cesion_remate")
        particulares = sum(1 for x in normalized if x["tipo_anunciante"] == "particular")
        for x in normalized:
            prov_counts[x["provincia"]] = prov_counts.get(x["provincia"], 0) + 1
        top_provs = sorted(prov_counts.items(), key=lambda kv: kv[1], reverse=True)[:10]
        print(f"[DRY-RUN] Cesiones remate: {cesiones} | Particulares: {particulares}")
        print(f"[DRY-RUN] Top provincias: {top_provs}")
        if normalized:
            print(f"[DRY-RUN] Muestra: {json.dumps(normalized[0], ensure_ascii=False, indent=2)}")
        return

    # 4. Cargar estado actual de Supabase y hacer UPSERT con tracking de bajadas
    existing_map = fetch_existing_map()
    rows_to_upsert, nuevas, actualizadas, bajadas = build_upsert_rows(normalized, existing_map)

    if rows_to_upsert:
        upserted = upsert_batches(rows_to_upsert)
        print(f"[SUPABASE] Upsert OK: {upserted} filas (nuevas={nuevas}, actualizadas={actualizadas}, bajadas={bajadas})")
    else:
        print("[SUPABASE] Sin filas válidas para sincronizar.")

    # 5. Deduplicación inteligente estilo Casafari (misma vivienda en varias agencias/portales)
    dedup_clusters, dedup_retired = deduplicate_active_listings(dry_run=False)
    if dedup_clusters:
        print(f"[DEDUP] Fusionados {dedup_clusters} grupos ({dedup_retired} anuncios duplicados consolidados en fuentes_adicionales)")

    # 6. Limpieza de retiradas
    retiradas = dedup_retired
    if args.mode == "full" and not locations:
        seen_ids = {r["idealista_id"] for r in rows_to_upsert}
        full_retired = retire_missing_on_full(seen_ids, existing_map)
        retiradas += full_retired
        print(f"[CLEANUP] Retiradas detectadas en full sync: {full_retired}")
    elif args.stale_days > 0:
        stale_retired = retire_stale_records(args.stale_days)
        retiradas += stale_retired
        if stale_retired:
            print(f"[CLEANUP] Retiradas por antigüedad (>{args.stale_days}d): {stale_retired}")

    dur = time.time() - t0
    log_run(
        mode=args.mode,
        actor_id=args.actor,
        status="ok",
        total_recibidos=len(raw_items),
        nuevas=nuevas,
        actualizadas=actualizadas,
        bajadas_detectadas=bajadas,
        retiradas=retiradas,
        coste_usd=cost_usd,
        duracion_seg=dur,
        started_at=started_at,
        notas=f"run_id={run_id} | dedup_groups={dedup_clusters}",
    )

    print("=" * 64)
    print(f"  Completado en {dur:.1f}s | Coste: ${cost_usd} | Nuevas: {nuevas} | Bajadas: {bajadas}")
    print("=" * 64)


if __name__ == "__main__":
    main()
