"""DAG Airflow — rapport de conduite quotidien (partie 4).

Chaque jour : contrôle qualité des exports Gold de la partie
traitement (fraîcheur du status, cohérence des lignes daily), puis
écriture du rapport de la journée précédente (UTC) dans
<exports>/../reports/<AAAA-MM-JJ>.json.

Configuration par variables d'environnement :
- TELEMFLUX_EXPORTS_DIR : dossier des exports Gold
  (défaut : <TELEMFLUX_WORK_DIR ou /work>/exports)
- TELEMFLUX_REPORTS_DIR : dossier des rapports
  (défaut : dossier reports/ à côté des exports)
"""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.decorators import dag, task


def _exports_dir():
    env = os.getenv("TELEMFLUX_EXPORTS_DIR")
    if env:
        return Path(env)
    return Path(os.getenv("TELEMFLUX_WORK_DIR", "/work")) / "exports"


@dag(
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["ISSE-05", "telemflux"],
)
def daily_driving_report():
    @task
    def quality_and_report():
        exports = _exports_dir()
        status = json.loads((exports / "status.json").read_text(encoding="utf-8"))
        updated = datetime.fromisoformat(status["updated_at"])
        if updated.tzinfo is None:
            updated = updated.replace(tzinfo=timezone.utc)
        age = (datetime.now(timezone.utc) - updated).total_seconds()
        if age > 900:
            raise ValueError(f"Export Gold trop ancien ({age:.0f} s > 15 minutes)")

        rows = json.loads((exports / "daily.json").read_text(encoding="utf-8"))
        if any(
            (r.get("distance_km") or 0) < 0 or (r.get("samples") or 0) <= 0
            for r in rows
        ):
            raise ValueError("Contrôle qualité Gold échoué (daily incohérent)")

        from airflow.operators.python import get_current_context

        day = get_current_context()["data_interval_start"].strftime("%Y-%m-%d")
        selected = [r for r in rows if r.get("day") == day]
        report = {
            "day": day,
            "vehicles": len(selected),
            "distance_km": round(sum(r.get("distance_km") or 0 for r in selected), 3),
            "speeding_samples": sum(r.get("speeding_samples") or 0 for r in selected),
            "data": selected,
        }
        reports = Path(os.getenv("TELEMFLUX_REPORTS_DIR", exports.parent / "reports"))
        reports.mkdir(parents=True, exist_ok=True)
        (reports / f"{day}.json").write_text(
            json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return {"day": day, "vehicles": len(selected)}

    quality_and_report()


daily_driving_report()
