"""
InvestorMAP Agencias — Captación de Particulares (FSBO): sync_idealista_particulares.py
Sincroniza viviendas de particulares en venta desde Apify (`memo23~idealista-scraper`,
sellerType='private', 100 % español nativo) hacia Supabase (`public.agencias_particulares`).

Modos de ejecución:
  python sync_idealista_particulares.py --mode daily --locations "Madrid,Barcelona,Valencia,Málaga"
  python sync_idealista_particulares.py --mode weekly --locations "Madrid,Barcelona"
  python sync_idealista_particulares.py --mode seed_month --locations "Madrid" --max-items 200

Variables de entorno requeridas:
  APIFY_TOKEN            Token personal de Apify
  SUPABASE_URL           URL del proyecto Supabase
  SUPABASE_SERVICE_KEY   Service Role Key de Supabase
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

SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://grjbvzrscxljxzjoqyky.supabase.co").rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
APIFY_TOKEN = os.environ.get("APIFY_TOKEN", "").strip()
DEFAULT_ACTOR = os.environ.get("APIFY_PARTICULARES_ACTOR", "memo23~idealista-scraper").strip()

APIFY_BASE = "https://api.apify.com/v2"
BATCH_SIZE = 200
MIN_BUDGET_USD = 0.15

ABSTENERSE_RE = re.compile(
    r"abstenerse\s+(?:inmobiliarias|agencias|intermediarios|profesionales)|"
    r"no\s+(?:llam(?:en|ar)|contact(?:en|ar))?\s*(?:inmobiliarias|agencias|intermediarios)|"
    r"sin\s+(?:agencias|inmobiliarias|intermediarios)|"
    r"agencias\s+(?:abstenerse|no\s+llamar)|"
    r"inmobiliarias\s+(?:abstenerse|no\s+llamar)|"
    r"solo\s+particulares|abst[eé]nganse\s+(?:agencias|inmobiliarias)",
    re.IGNORECASE,
)

URGENCIA_RE = re.compile(
    r"\b(urge|urgente|rebajad[oa]?|negociable|escucho\s+ofertas|acepto\s+ofertas|herencia|traslado|divorcio|bajada\s+de\s+precio)\b",
    re.IGNORECASE,
)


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


def clean_summary(desc: str | None, max_len: int = 240) -> str | None:
    if not desc:
        return None
    text = re.sub(r"\s+", " ", str(desc)).strip()
    if len(text) <= max_len:
        return text
    cut = text[: max_len - 1].rsplit(" ", 1)[0]
    return f"{cut}…"


def norm_phone_digits(raw: str | None) -> str | None:
    if not raw:
        return None
    digits = re.sub(r"\D", "", str(raw))
    if len(digits) < 9:
        return None
    if digits.startswith("0034") and len(digits) >= 13:
        digits = digits[4:]
    elif digits.startswith("34") and len(digits) == 11:
        digits = digits[2:]
    return digits[-9:]


def check_apify_budget() -> tuple[float, float]:
    resp = requests.get(f"{APIFY_BASE}/users/me/limits", params={"token": APIFY_TOKEN}, timeout=20)
    resp.raise_for_status()
    data = resp.json().get("data", {})
    max_u = float(data.get("limits", {}).get("maxMonthlyUsageUsd") or 5.0)
    cur_u = float(data.get("current", {}).get("monthlyUsageUsd") or 0.0)
    return cur_u, max(0.0, round(max_u - cur_u, 4))


def run_actor_for_location(
    actor_id: str,
    mode: str,
    location: str | None,
    max_items: int,
    timeout_sec: int = 600,
) -> tuple[list[dict[str, Any]], float, str]:
    pub_map = {"daily": "Y", "weekly": "W", "seed_month": "M"}
    payload: dict[str, Any] = {
        "country": "es",
        "language": "es",
        "operation": "sale",
        "propertyType": "homes",
        "sellerType": "private",
        "fetchDetails": False,
        "maxItems": max_items,
    }
    if pub_map.get(mode):
        payload["publicationDate"] = pub_map[mode]
    if location:
        payload["location"] = location
    else:
        payload["scrapeWholeCountry"] = True

    print(f"[APIFY] Lanzando {actor_id} | loc={location or 'España'} | mode={mode} | max={max_items}")
    start_resp = requests.post(
        f"{APIFY_BASE}/acts/{actor_id}/runs",
        params={"token": APIFY_TOKEN},
        json=payload,
        timeout=60,
    )
    if not start_resp.ok:
        raise RuntimeError(f"Apify HTTP {start_resp.status_code}: {start_resp.text[:300]}")

    run_data = start_resp.json().get("data", {})
    run_id = run_data.get("id")
    if not run_id:
        raise RuntimeError("Apify no devolvió run_id")

    deadline = time.time() + timeout_sec
    status = run_data.get("status", "READY")
    while status in ("READY", "RUNNING") and time.time() < deadline:
        time.sleep(5)
        poll = requests.get(f"{APIFY_BASE}/actor-runs/{run_id}", params={"token": APIFY_TOKEN}, timeout=25)
        poll.raise_for_status()
        run_data = poll.json().get("data", {})
        status = run_data.get("status", "UNKNOWN")

    if status != "SUCCEEDED":
        raise RuntimeError(f"Run {run_id} terminó con status={status}")

    time.sleep(2)
    settled = requests.get(f"{APIFY_BASE}/actor-runs/{run_id}", params={"token": APIFY_TOKEN}, timeout=25)
    if settled.ok:
        run_data = settled.json().get("data", run_data)

    cost_usd = safe_float(run_data.get("usageTotalUsd")) or 0.0
    dataset_id = run_data.get("defaultDatasetId")
    items: list[dict[str, Any]] = []
    if dataset_id:
        offset = 0
        limit = 1000
        while True:
            ds = requests.get(
                f"{APIFY_BASE}/datasets/{dataset_id}/items",
                params={"token": APIFY_TOKEN, "clean": "true", "limit": limit, "offset": offset},
                timeout=60,
            )
            ds.raise_for_status()
            chunk = ds.json()
            if not isinstance(chunk, list) or not chunk:
                break
            items.extend(chunk)
            if len(chunk) < limit:
                break
            offset += limit

    print(f"  -> {len(items)} registros | coste=${cost_usd:.4f} | run={run_id}")
    return items, cost_usd, run_id


def normalize_private_item(raw: dict[str, Any]) -> dict[str, Any] | None:
    contact = raw.get("contactInfo") or {}
    user_type = str(contact.get("userType") or raw.get("contactType") or "").lower()
    if user_type and user_type not in ("private", "particular"):
        return None

    code = str(raw.get("propertyCode") or raw.get("adId") or raw.get("adid") or "").strip()
    if not code:
        m = re.search(r"/inmueble/(\d+)", str(raw.get("url") or ""))
        if m:
            code = m.group(1)
    if not code:
        return None

    price_info = (raw.get("priceInfo") or {}).get("price") or {}
    precio = safe_int(raw.get("price")) or safe_int(price_info.get("amount"))
    if not precio or precio < 10000:
        return None

    m2 = safe_int(raw.get("size")) or safe_int(raw.get("sizeM2"))
    precio_m2 = safe_int(raw.get("priceByArea")) or safe_int(raw.get("pricePerM2"))
    if not precio_m2 and m2 and m2 > 5:
        precio_m2 = int(round(precio / m2))

    url = str(raw.get("url") or f"https://www.idealista.com/inmueble/{code}/").strip()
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
    combined_txt = f"{titulo} {desc}"
    abstenerse = bool(ABSTENERSE_RE.search(combined_txt))
    urg_match = URGENCIA_RE.search(combined_txt)
    urgente_motivado = bool(urg_match)
    motivo_urgencia = urg_match.group(1).strip().capitalize() if urg_match else None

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
    telefono_norm = norm_phone_digits(telefono_contacto)
    total_ads_portal = max(1, safe_int(contact.get("totalAds")) or 1)

    # Galería limpia (máx. 10 fotos)
    raw_images = (raw.get("multimedia") or {}).get("images") or raw.get("photos") or []
    imagenes: list[dict[str, str]] = []
    seen_urls: set[str] = set()
    if isinstance(raw_images, list):
        for img in raw_images:
            if isinstance(img, dict):
                u = str(img.get("url") or "").strip()
                tag = str(img.get("tag") or "photo").strip()[:40]
            elif isinstance(img, str):
                u = img.strip()
                tag = "photo"
            else:
                continue
            if u.startswith("http") and u not in seen_urls:
                seen_urls.add(u)
                imagenes.append({"url": u, "tag": tag})
                if len(imagenes) >= 10:
                    break

    thumb = str(raw.get("thumbnail") or "").strip()
    if not thumb.startswith("http"):
        thumb = imagenes[0]["url"] if imagenes else None
    elif thumb not in seen_urls:
        imagenes.insert(0, {"url": thumb, "tag": "cover"})
        imagenes = imagenes[:10]

    drop_info = price_info.get("priceDropInfo") or {}
    former_price = safe_int(drop_info.get("formerPrice")) or safe_int(raw.get("formerPrice"))
    drop_pct = safe_float(drop_info.get("priceDropPercentage")) or safe_float(raw.get("priceDropPercent")) or 0.0
    drop_eur = safe_int(drop_info.get("priceDropValue")) or safe_int(raw.get("priceDropValue")) or 0

    features = raw.get("features") or {}
    parking = raw.get("parkingSpace") or {}
    has_garage = bool(parking.get("hasParkingSpace")) if isinstance(parking, dict) else bool(raw.get("hasGarage"))
    has_terrace = bool(features.get("hasTerrace")) if isinstance(features, dict) else bool(raw.get("hasTerrace"))

    tipologia = (
        str(raw.get("propertyType") or (raw.get("detailedType") or {}).get("typology") or "flat")
        .strip()
        .lower()
    )

    return {
        "external_id": f"idealista:{code}",
        "portal": "idealista",
        "url_anuncio": url,
        "titulo": titulo[:180],
        "operacion": "venta",
        "tipologia": tipologia[:40],
        "provincia": provincia[:80],
        "municipio": municipio[:100],
        "distrito": distrito[:100] if distrito else None,
        "barrio": barrio[:100] if barrio else None,
        "direccion_aprox": address[:180] if address else None,
        "direccion_exacta": bool(raw.get("showAddress") or raw.get("addressIsExact")),
        "lat": safe_float(raw.get("latitude")),
        "lng": safe_float(raw.get("longitude")),
        "precio_actual": precio,
        "former_price_portal": former_price,
        "drop_pct_portal": round(drop_pct, 2),
        "drop_eur_portal": drop_eur,
        "m2": m2,
        "precio_m2": precio_m2,
        "habitaciones": safe_int(raw.get("rooms")),
        "banos": safe_int(raw.get("bathrooms")),
        "planta": str(raw.get("floor")).strip()[:20] if raw.get("floor") is not None else None,
        "ascensor": bool(raw.get("hasLift")) if raw.get("hasLift") is not None else None,
        "exterior": bool(raw.get("exterior")) if raw.get("exterior") is not None else None,
        "garaje": has_garage,
        "terraza": has_terrace,
        "estado_conservacion": str(raw.get("status") or "").strip()[:30] or None,
        "nombre_contacto": nombre_contacto,
        "telefono_contacto": telefono_contacto,
        "telefono_norm": telefono_norm,
        "abstenerse_agencias": abstenerse,
        "urgente_motivado": urgente_motivado,
        "motivo_urgencia": motivo_urgencia,
        "total_anuncios_portal": total_ads_portal,
        "thumbnail_url": thumb,
        "imagenes": imagenes,
        "resumen_clave": clean_summary(desc, 240),
        "descripcion_completa": desc[:6000] if desc else None,
    }


def fetch_existing_map() -> dict[str, dict[str, Any]]:
    existing: dict[str, dict[str, Any]] = {}
    offset = 0
    step = 1000
    while True:
        r = requests.get(
            f"{SUPABASE_URL}/rest/v1/agencias_particulares",
            headers={**supabase_headers(), "Range-Unit": "items", "Range": f"{offset}-{offset + step - 1}"},
            params={
                "select": "external_id,precio_actual,precio_inicial,precio_anterior,bajada_pct,bajada_eur,num_bajadas,price_history,estado,first_seen_at"
            },
            timeout=30,
        )
        if r.status_code == 416:
            break
        r.raise_for_status()
        rows = r.json()
        if not rows:
            break
        for row in rows:
            existing[str(row["external_id"])] = row
        if len(rows) < step:
            break
        offset += step
    return existing


def build_upsert_rows(
    normalized: list[dict[str, Any]],
    existing_map: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], int, int, int]:
    now_iso = now_utc_iso()
    today = today_str()

    dedup: dict[str, dict[str, Any]] = {}
    for it in normalized:
        dedup[it["external_id"]] = it

    rows: list[dict[str, Any]] = []
    nuevas = actualizadas = bajadas = 0

    for eid, item in dedup.items():
        prev = existing_map.get(eid)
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
                bajadas += 1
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
                    bajadas += 1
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

        rows.append(row)

    return rows, nuevas, actualizadas, bajadas


def upsert_batches(rows: list[dict[str, Any]]) -> int:
    total = 0
    headers = {**supabase_headers(), "Prefer": "resolution=merge-duplicates,return=minimal"}
    for i in range(0, len(rows), BATCH_SIZE):
        batch = rows[i : i + BATCH_SIZE]
        r = requests.post(
            f"{SUPABASE_URL}/rest/v1/agencias_particulares",
            headers=headers,
            params={"on_conflict": "external_id"},
            json=batch,
            timeout=45,
        )
        if not r.ok:
            raise RuntimeError(f"Error UPSERT particulares lote {i}: HTTP {r.status_code} {r.text[:300]}")
        total += len(batch)
    return total


def recalc_phone_counts() -> int:
    try:
        r = requests.post(
            f"{SUPABASE_URL}/rest/v1/rpc/recalc_agencias_phone_counts",
            headers=supabase_headers(),
            json={},
            timeout=25,
        )
        if r.ok:
            return int(r.json() or 0)
    except Exception as exc:
        print(f"[WARN] No se pudo recalcular contador de teléfonos: {exc}")
    return 0


def retire_stale(stale_days: int) -> int:
    if stale_days <= 0:
        return 0
    cutoff = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=stale_days)).isoformat()
    r = requests.patch(
        f"{SUPABASE_URL}/rest/v1/agencias_particulares",
        headers={**supabase_headers(), "Prefer": "return=representation"},
        params={"estado": "eq.activa", "last_seen_at": f"lt.{cutoff}"},
        json={"estado": "retirada", "updated_at": now_utc_iso()},
        timeout=30,
    )
    if r.ok and isinstance(r.json(), list):
        return len(r.json())
    return 0


def log_run(
    mode: str,
    actor_id: str,
    provincias: str,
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
            f"{SUPABASE_URL}/rest/v1/agencias_runs",
            headers={**supabase_headers(), "Prefer": "return=minimal"},
            json={
                "mode": mode,
                "actor_id": actor_id,
                "provincias": provincias[:300] if provincias else "España",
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
        print(f"[WARN] No se pudo registrar log en agencias_runs: {exc}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync particulares Idealista -> Supabase (Agencias)")
    parser.add_argument("--mode", choices=["daily", "weekly", "seed_month"], default="daily")
    parser.add_argument("--actor", default=DEFAULT_ACTOR)
    parser.add_argument(
        "--locations",
        default="Madrid,Barcelona,Valencia,Málaga",
        help="Provincias/ciudades separadas por coma (ej. 'Madrid,Barcelona,Valencia,Málaga')",
    )
    parser.add_argument("--max-per-location", type=int, default=0, help="Máximo por ciudad (0 = automático)")
    parser.add_argument("--stale-days", type=int, default=90)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    default_per_loc = {"daily": 60, "weekly": 150, "seed_month": 300}[args.mode]
    max_per_loc = args.max_per_location if args.max_per_location > 0 else default_per_loc
    loc_list = [x.strip() for x in args.locations.split(",") if x.strip()]
    if not loc_list:
        loc_list = ["Madrid", "Barcelona", "Valencia", "Málaga"]

    started_at = now_utc_iso()
    t0 = time.time()

    print("=" * 64)
    print(f"  InvestorMAP Agencias — Sync Particulares (FSBO)")
    print(f"  Modo: {args.mode} | Actor: {args.actor} | Zonas: {', '.join(loc_list)} | max/zona: {max_per_loc}")
    print("=" * 64)

    if not APIFY_TOKEN:
        print("[ERROR] Falta APIFY_TOKEN.")
        sys.exit(1)
    if not args.dry_run and not SUPABASE_KEY:
        print("[ERROR] Falta SUPABASE_SERVICE_KEY.")
        sys.exit(1)

    used_usd, rem_usd = check_apify_budget()
    print(f"[APIFY] Saldo mensual: usado ${used_usd:.4f} | disponible ${rem_usd:.4f}")
    if rem_usd < MIN_BUDGET_USD:
        msg = f"Saldo Apify insuficiente (${rem_usd:.4f} < ${MIN_BUDGET_USD})."
        print(f"[WARN] {msg}")
        if not args.dry_run:
            log_run(args.mode, args.actor, ", ".join(loc_list), "error", 0, 0, 0, 0, 0, 0.0, time.time() - t0, started_at, msg)
        sys.exit(0)

    all_raw: list[dict[str, Any]] = []
    total_cost = 0.0
    run_ids: list[str] = []

    for loc in loc_list:
        try:
            items, cost, rid = run_actor_for_location(args.actor, args.mode, loc, max_per_loc)
            all_raw.extend(items)
            total_cost += cost
            run_ids.append(f"{loc}:{rid}")
        except Exception as exc:
            print(f"[WARN] Error en zona '{loc}': {exc}")

    normalized = [n for raw in all_raw if (n := normalize_private_item(raw)) is not None]
    print(f"[PARSE] {len(normalized)} particulares válidos de {len(all_raw)} recibidos | coste total=${total_cost:.4f}")

    if args.dry_run:
        abst = sum(1 for x in normalized if x["abstenerse_agencias"])
        phones = sum(1 for x in normalized if x["telefono_contacto"])
        print(f"[DRY-RUN] Con teléfono: {phones}/{len(normalized)} | Abstenerse agencias: {abst}")
        return

    existing_map = fetch_existing_map()
    rows, nuevas, actualizadas, bajadas = build_upsert_rows(normalized, existing_map)

    if rows:
        upserted = upsert_batches(rows)
        print(f"[SUPABASE] Upsert OK: {upserted} filas (nuevas={nuevas}, actualizadas={actualizadas}, bajadas={bajadas})")

    phone_updates = recalc_phone_counts()
    if phone_updates:
        print(f"[DETECTOR] Actualizados contadores multi-anuncio (falsos particulares): {phone_updates}")

    retiradas = retire_stale(args.stale_days)
    dur = time.time() - t0

    log_run(
        mode=args.mode,
        actor_id=args.actor,
        provincias=", ".join(loc_list),
        status="ok",
        total_recibidos=len(all_raw),
        nuevas=nuevas,
        actualizadas=actualizadas,
        bajadas_detectadas=bajadas,
        retiradas=retiradas,
        coste_usd=total_cost,
        duracion_seg=dur,
        started_at=started_at,
        notas="; ".join(run_ids)[:390],
    )
    print(f"  Completado en {dur:.1f}s | Coste: ${total_cost:.4f} | Nuevas: {nuevas} | Bajadas: {bajadas}")


if __name__ == "__main__":
    main()
