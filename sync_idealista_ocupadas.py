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
import os
import re
import sys
import time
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


def supabase_headers() -> dict[str, str]:
    return {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
    }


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
    parser.add_argument("--dry-run", action="store_true", help="No escribe en Supabase; solo muestra resumen")
    args = parser.parse_args()

    default_max = {"daily": 500, "weekly": 1500, "seed_month": 3000, "full": 28000}[args.mode]
    max_items = args.max_items if args.max_items > 0 else default_max
    locations = [x.strip() for x in args.locations.split(",") if x.strip()] if args.locations else None

    started_at = now_utc_iso()
    t0 = time.time()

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

    # 5. Limpieza de retiradas
    retiradas = 0
    if args.mode == "full" and not locations:
        seen_ids = {r["idealista_id"] for r in rows_to_upsert}
        retiradas = retire_missing_on_full(seen_ids, existing_map)
        print(f"[CLEANUP] Retiradas detectadas en full sync: {retiradas}")
    elif args.stale_days > 0:
        retiradas = retire_stale_records(args.stale_days)
        if retiradas:
            print(f"[CLEANUP] Retiradas por antigüedad (>{args.stale_days}d): {retiradas}")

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
        notas=f"run_id={run_id}",
    )

    print("=" * 64)
    print(f"  Completado en {dur:.1f}s | Coste: ${cost_usd} | Nuevas: {nuevas} | Bajadas: {bajadas}")
    print("=" * 64)


if __name__ == "__main__":
    main()
