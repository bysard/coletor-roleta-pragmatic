"""
Coletor Standalone Ultraleve (Pragmatic Play WebSocket)
Projetado para rodar via GitHub Actions (cron a cada 10 min) ou VPS gratuita 24/7.
Coleta `last20Results` de múltiplas roletas da Pragmatic Play, deduplica por `game_id`
e salva em CSVs limpos dentro de `data/coleta_cloud/`.
"""

import asyncio
import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import websockets

WS_URI = "wss://dga.pragmaticplaylive.net/ws"
CASINO_ID = os.environ.get("PRAGMATIC_CASINO_ID", "ppcdk00000005349")
OUTPUT_DIR = Path(os.environ.get("COLETA_OUTPUT_DIR", "data/coleta_cloud"))

# Formato env PRAGMATIC_TABLES: "237:brazilian_roulette,204:mega_roulette,225:auto_roulette"
DEFAULT_TABLES = "237:brazilian_roulette,204:mega_roulette,225:auto_roulette"
RED_NUMS = {1, 3, 5, 7, 9, 12, 14, 16, 18, 19, 21, 23, 25, 27, 30, 32, 34, 36}


def _parse_tables() -> List[Tuple[str, str]]:
    raw = os.environ.get("PRAGMATIC_TABLES", DEFAULT_TABLES).strip()
    out: List[Tuple[str, str]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if ":" in item:
            tid, slug = item.split(":", 1)
            out.append((tid.strip(), slug.strip()))
        else:
            out.append((item, f"pragmatic_{item}"))
    return out


def _cor_roleta(num: int) -> str:
    if num == 0:
        return "green"
    return "red" if num in RED_NUMS else "black"


def _carregar_ids_existentes(csv_path: Path) -> set:
    if not csv_path.exists():
        return set()
    ids = set()
    try:
        with open(csv_path, "r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                gid = str(row.get("game_id", "")).strip()
                if gid:
                    ids.add(gid)
    except Exception:
        pass
    return ids


async def _coletar_mesa(table_id: str, slug: str) -> Tuple[str, int, int, str]:
    """Conecta no WS da Pragmatic, lê last20Results e grava apenas giros novos."""
    try:
        async with websockets.connect(WS_URI, open_timeout=10, close_timeout=5) as ws:
            payload = {
                "type": "subscribe",
                "key": str(table_id),
                "casinoId": CASINO_ID,
                "currency": "BRL",
            }
            await ws.send(json.dumps(payload))
            raw_msg = await asyncio.wait_for(ws.recv(), timeout=10)
            data = json.loads(raw_msg)
    except Exception as e:
        return slug, 0, 0, f"ERRO WS: {e!r}"

    results = data.get("last20Results") or []
    if not results:
        return slug, 0, 0, "Sem last20Results na resposta"

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = OUTPUT_DIR / f"{slug}.csv"
    ids_existentes = _carregar_ids_existentes(csv_path)
    arquivo_novo = not csv_path.exists()

    # Pragmatic envia do mais recente [0] para o mais antigo [-1] -> invertemos para cronológico
    novas_linhas: List[Dict[str, str]] = []
    agora_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for item in reversed(results):
        try:
            num = int(str(item.get("result", "")).strip())
            if not (0 <= num <= 36):
                continue
        except Exception:
            continue

        gid = str(item.get("gameId") or f"{item.get('time', '')}_{num}").strip()
        if gid in ids_existentes:
            continue
        ids_existentes.add(gid)

        slots = item.get("slots")
        mult_str = json.dumps(slots, ensure_ascii=False) if slots else ""
        novas_linhas.append(
            {
                "game_id": gid,
                "time_pragmatic": str(item.get("time", "")),
                "collected_at_utc": agora_iso,
                "numero": str(num),
                "cor": _cor_roleta(num),
                "multiplicadores": mult_str,
            }
        )

    if novas_linhas:
        fieldnames = [
            "game_id",
            "time_pragmatic",
            "collected_at_utc",
            "numero",
            "cor",
            "multiplicadores",
        ]
        with open(csv_path, "a", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            if arquivo_novo:
                writer.writeheader()
            writer.writerows(novas_linhas)

    return slug, len(novas_linhas), len(ids_existentes), "OK"


async def main():
    mesas = _parse_tables()
    print(f"[COLETOR PRAGMATIC] Iniciando coleta de {len(mesas)} mesas...")
    total_novos = 0
    for tid, slug in mesas:
        s, novos, total, status = await _coletar_mesa(tid, slug)
        total_novos += novos
        print(f"  - {s:22s} (ID {tid:>4s}): {status} | +{novos:2d} novos | total={total}")
    print(f"[COLETOR PRAGMATIC] Concluído. Total de novos giros gravados: {total_novos}")


if __name__ == "__main__":
    asyncio.run(main())
