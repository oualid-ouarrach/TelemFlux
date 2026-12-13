"""Genere des exports Gold SIMULES au meme format que jobs/analytics.py du projet complet.
Aucun Docker, Kafka, Spark ni MinIO : Python standard uniquement.
Les donnees sont simulees et etiquetees comme telles dans status.json.
"""
import json, math, random
from datetime import datetime, timezone, timedelta
from pathlib import Path

OUT = Path(__file__).parent / "data"
ZONE = (33.50, 33.66, -7.72, -7.48)  # meme zone autorisee que app/domain.py

def haversine(lat1, lon1, lat2, lon2):
    a = (math.sin(math.radians(lat2-lat1)/2)**2
         + math.cos(math.radians(lat1))*math.cos(math.radians(lat2))
         * math.sin(math.radians(lon2-lon1)/2)**2)
    return 6371*2*math.asin(min(1, math.sqrt(a)))

def main(seed=42, vehicles=8, points=120):
    rng = random.Random(seed)
    day = datetime.now(timezone.utc).date().isoformat()
    start = datetime.now(timezone.utc).replace(hour=6, minute=0, second=0, microsecond=0)
    positions = []
    for v in range(1, vehicles+1):
        lat, lon = rng.uniform(33.54, 33.62), rng.uniform(-7.68, -7.54)
        for i in range(points):
            lat += rng.uniform(-0.004, 0.004); lon += rng.uniform(-0.004, 0.004)
            # Quelques sorties de zone volontaires pour montrer les incidents
            if v == vehicles and i > points-15:
                lat += 0.012
            speed = round(min(105, max(0, rng.gauss(44, 17))), 1)
            if rng.random() < 0.04:
                speed = round(rng.uniform(84, 98), 1)
            t = start + timedelta(minutes=3*i)
            positions.append({
                "event_id": f"sim-{v:02d}-{i:04d}", "vehicle_id": f"V{v:02d}",
                "event_ms": int(t.timestamp()*1000), "day": day,
                "latitude": round(lat, 6), "longitude": round(lon, 6),
                "speed_kmh": speed, "speeding": speed > 80,
                "outside_zone": not (ZONE[0] <= lat <= ZONE[1] and ZONE[2] <= lon <= ZONE[3]),
            })
    daily, latest = [], []
    for v in range(1, vehicles+1):
        rows = [p for p in positions if p["vehicle_id"] == f"V{v:02d}"]
        dist = sum(haversine(a["latitude"], a["longitude"], b["latitude"], b["longitude"])
                   for a, b in zip(rows, rows[1:]))
        daily.append({"vehicle_id": f"V{v:02d}", "day": day,
                      "distance_km": round(dist, 3),
                      "avg_speed_kmh": round(sum(r["speed_kmh"] for r in rows)/len(rows), 2),
                      "max_speed_kmh": max(r["speed_kmh"] for r in rows),
                      "speeding_samples": sum(r["speeding"] for r in rows),
                      "outside_samples": sum(r["outside_zone"] for r in rows),
                      "samples": len(rows), "event_ms": rows[-1]["event_ms"]})
        latest.append(rows[-1])
    incidents = sorted([p for p in positions if p["speeding"] or p["outside_zone"]],
                       key=lambda p: -p["event_ms"])[:200]
    stops = [p for p in positions if p["speed_kmh"] <= 5]
    zones = []
    if len(stops) >= 2:  # centres simples, pas un vrai KMeans : etiquete dans le README
        half = len(stops)//2
        for i, group in enumerate((stops[:half], stops[half:])):
            zones.append({"zone": i,
                          "latitude": round(sum(p["latitude"] for p in group)/len(group), 6),
                          "longitude": round(sum(p["longitude"] for p in group)/len(group), 6)})
    OUT.mkdir(exist_ok=True)
    for name, data in [("daily", daily), ("latest", latest),
                       ("incidents", incidents), ("zones", zones)]:
        (OUT/f"{name}.json").write_text(json.dumps(data, indent=2), encoding="utf-8")
    (OUT/"status.json").write_text(json.dumps({
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "rows": len(positions), "clusters": len(zones),
        "source": "SIMULE - demo legere partie 4, pas les exports Gold reels",
    }, indent=2), encoding="utf-8")
    print(f"OK: {len(positions)} positions simulees, {len(daily)} lignes daily, "
          f"{len(incidents)} incidents, {len(zones)} zones -> {OUT}")

if __name__ == "__main__":
    main()
