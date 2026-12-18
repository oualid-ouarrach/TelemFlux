"""Chargement des exports Gold TelemFlux (partie 4 : visualisation).

Deux sources compatibles, dans cet ordre de priorité :

1. Les exports JSON de la partie traitement
   (``processing/gold_exports.py`` -> ``write_gold_exports``) :
   ``daily.json``, ``latest.json``, ``incidents.json``, ``zones.json``
   et ``status.json`` dans un même dossier.
2. Le snapshot du lakehouse (``lakehouse/export_gold.py``) :
   ``gold_snapshot.json`` (``schema_version: 1``), converti au même format.

Aucune dépendance externe : uniquement la bibliothèque standard, pour que
le chargement soit testable sans Streamlit ni Spark.
"""

import json
import os
from pathlib import Path

EXPORT_NAMES = ("daily", "latest", "incidents", "zones")

# Dossiers cherchés par défaut, relatifs à la racine du dépôt.
DEFAULT_CANDIDATES = (
    "dashboard/data",   # snapshot lakehouse (export_gold.py)
    "exports",          # run_pipeline.py --work-dir .  -> ./exports
    "processing/exports",
    "/work/exports",    # run_pipeline.py, --work-dir par défaut
)


def find_exports_dir(explicit=None):
    """Retourne le dossier d'exports à utiliser, ou None si introuvable.

    Priorité : argument explicite, variable TELEMFLUX_EXPORTS_DIR,
    puis les emplacements par défaut du projet.
    """
    candidates = []
    if explicit:
        candidates.append(explicit)
    env = os.getenv("TELEMFLUX_EXPORTS_DIR")
    if env:
        candidates.append(env)
    repo_root = Path(__file__).resolve().parent.parent
    candidates.extend(str(repo_root / c) if not c.startswith("/") else c
                      for c in DEFAULT_CANDIDATES)
    for candidate in candidates:
        path = Path(candidate)
        if (path / "daily.json").exists() or (path / "gold_snapshot.json").exists():
            return path
    return None


def _read_json(path):
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def _from_processing_exports(directory):
    data = {}
    for name in EXPORT_NAMES:
        path = directory / f"{name}.json"
        data[name] = _read_json(path) if path.exists() else []
    status_path = directory / "status.json"
    data["status"] = _read_json(status_path) if status_path.exists() else {}
    data["source"] = "processing"
    return data


def _from_lakehouse_snapshot(directory):
    """Convertit gold_snapshot.json (schema_version 1) au format commun.

    Le snapshot ne contient ni positions ni incidents ni zones, et la
    distance vit dans une table Hudi séparée : elle n'est donc pas
    inventée ici (distance_km absent, pas zéro).
    """
    snapshot = _read_json(directory / "gold_snapshot.json")
    if snapshot.get("schema_version") != 1:
        raise ValueError(
            f"gold_snapshot.json: schema_version non supportée "
            f"({snapshot.get('schema_version')!r}), attendu 1"
        )
    daily = [
        {
            "vehicle_id": v["vehicle_id"],
            "day": v["date"],
            "samples": v["gps_records"],
            "avg_speed": v["avg_speed_kmh"],
            "max_speed": v["max_speed_kmh"],
            "speeding_samples": v["above_threshold_records"],
        }
        for v in snapshot.get("vehicles", [])
    ]
    return {
        "daily": daily,
        "latest": [],
        "incidents": [],
        "zones": [],
        "status": {"updated_at": snapshot.get("exported_at_utc", "")},
        "source": "lakehouse",
    }


def load_exports(directory):
    """Charge les exports Gold depuis un dossier.

    Retourne un dict {daily, latest, incidents, zones, status, source}.
    Lève FileNotFoundError si le dossier ne contient aucun export connu.
    """
    directory = Path(directory)
    if (directory / "daily.json").exists():
        return _from_processing_exports(directory)
    if (directory / "gold_snapshot.json").exists():
        return _from_lakehouse_snapshot(directory)
    raise FileNotFoundError(
        f"Aucun export Gold dans {directory} "
        f"(daily.json ou gold_snapshot.json attendu)"
    )


def fleet_metrics(data):
    """Indicateurs affichés en tête du dashboard, robustes aux exports vides."""
    daily = data.get("daily") or []
    latest = data.get("latest") or []
    distances = [r["distance_km"] for r in daily if r.get("distance_km") is not None]
    return {
        "vehicles": len(latest) if latest else len({r.get("vehicle_id") for r in daily}),
        # None (et non 0) quand la source ne fournit pas la distance.
        "distance_km": round(sum(distances), 2) if distances else None,
        "speeding_samples": sum(r.get("speeding_samples") or 0 for r in daily),
    }
