"""Load API credentials from the local .env without logging secret values."""

from __future__ import annotations

from pathlib import Path


def load_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def credential_status(env: dict[str, str]) -> dict[str, object]:
    poly_key = env.get("polymarket_keyId") or env.get("POLYMARKET_KEY_ID") or ""
    poly_secret = env.get("polymarket_secretKey") or env.get("POLYMARKET_SECRET_KEY") or ""
    kalshi_key = env.get("kalshi_keyId") or env.get("KALSHI_KEY_ID") or ""
    kalshi_secret = env.get("kalshi_secretKey") or env.get("KALSHI_SECRET_KEY") or ""
    return {
        "polymarket_key_present": bool(poly_key),
        "polymarket_secret_present": bool(poly_secret),
        "kalshi_key_present": bool(kalshi_key),
        "kalshi_secret_present": bool(kalshi_secret),
        "notes": [
            "Public market-data endpoints were used for this audit.",
            "Credential values are never written to logs or reports.",
        ],
    }
