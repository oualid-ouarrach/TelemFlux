"""Version locale, sans Airflow, de la logique du DAG dags/daily_report.py :
controle qualite Gold puis rapport quotidien JSON + CSV dans data/.
Le vrai DAG Airflow reste dans dags/daily_report.py pour la soutenance.
Lancer : py daily_report_local.py
"""
import csv, json
from pathlib import Path

DATA = Path(__file__).parent / "data"

def main():
    rows = json.loads((DATA/"daily.json").read_text(encoding="utf-8"))
    if not rows or any(r["distance_km"] < 0 or r["samples"] <= 0 for r in rows):
        raise SystemExit("Controle qualite Gold echoue (comme dans le DAG Airflow)")
    day = max(r["day"] for r in rows)
    selected = [r for r in rows if r["day"] == day]
    report = {"day": day, "vehicles": len(selected),
              "distance_km": round(sum(r["distance_km"] for r in selected), 3),
              "speeding_samples": sum(r["speeding_samples"] for r in selected),
              "data": selected,
              "source": "SIMULE - demo legere partie 4"}
    (DATA/f"rapport_{day}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    with open(DATA/f"rapport_{day}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(selected[0].keys())); w.writeheader(); w.writerows(selected)
    print(f"Rapport {day} : {report['vehicles']} vehicules, "
          f"{report['distance_km']} km, {report['speeding_samples']} exces de vitesse")

if __name__ == "__main__":
    main()
