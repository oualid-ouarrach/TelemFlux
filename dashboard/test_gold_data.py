"""Tests du chargement des exports Gold (dashboard/gold_data.py).

Lancement : python -m unittest dashboard.test_gold_data
ou, depuis le dossier dashboard/ : python -m unittest test_gold_data
"""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from gold_data import fleet_metrics, load_exports  # noqa: E402


def write(directory, name, payload):
    (Path(directory) / name).write_text(json.dumps(payload), encoding="utf-8")


class ProcessingExportsTest(unittest.TestCase):
    def test_loads_processing_exports(self):
        with tempfile.TemporaryDirectory() as tmp:
            write(tmp, "daily.json", [
                {"vehicle_id": "V001", "day": "2026-12-17", "distance_km": 12.5,
                 "samples": 100, "avg_speed": 40.0, "max_speed": 95.0,
                 "speeding_samples": 3, "outside_samples": 1,
                 "zone_exits": 1, "incident_samples": 4},
                {"vehicle_id": "V002", "day": "2026-12-17", "distance_km": 7.5,
                 "samples": 80, "avg_speed": 35.0, "max_speed": 70.0,
                 "speeding_samples": 0, "outside_samples": 0,
                 "zone_exits": 0, "incident_samples": 0},
            ])
            write(tmp, "latest.json", [
                {"vehicle_id": "V001", "timestamp": "2026-12-17T10:00:00Z",
                 "latitude": 30.4278, "longitude": -9.5981, "speed": 0.0,
                 "outside_zone": False, "speeding": False},
            ])
            write(tmp, "incidents.json", [])
            write(tmp, "zones.json", [
                {"cluster_id": 0, "latitude": 30.43, "longitude": -9.6,
                 "stop_count": 12},
            ])
            write(tmp, "status.json", {"updated_at": "2026-12-17T10:05:00+00:00"})

            data = load_exports(tmp)
            self.assertEqual(data["source"], "processing")
            self.assertEqual(len(data["daily"]), 2)
            metrics = fleet_metrics(data)
            self.assertEqual(metrics["vehicles"], 1)
            self.assertEqual(metrics["distance_km"], 20.0)
            self.assertEqual(metrics["speeding_samples"], 3)

    def test_missing_optional_files_are_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            write(tmp, "daily.json", [])
            data = load_exports(tmp)
            self.assertEqual(data["latest"], [])
            self.assertEqual(data["status"], {})
            self.assertIsNone(fleet_metrics(data)["distance_km"])


class LakehouseSnapshotTest(unittest.TestCase):
    def test_converts_snapshot_without_inventing_distance(self):
        with tempfile.TemporaryDirectory() as tmp:
            write(tmp, "gold_snapshot.json", {
                "schema_version": 1,
                "date": "2026-12-17",
                "exported_at_utc": "2026-12-17T23:00:00Z",
                "fleet": {"date": "2026-12-17", "observed_vehicles": 1},
                "vehicles": [
                    {"date": "2026-12-17", "vehicle_id": "V001",
                     "gps_records": 100, "avg_speed_kmh": 40.0,
                     "min_speed_kmh": 0.0, "max_speed_kmh": 95.0,
                     "above_threshold_records": 3,
                     "last_timestamp_utc": "2026-12-17T10:00:00Z",
                     "last_speed_kmh": 0.0, "last_observed_status": "STATIONARY",
                     "speed_threshold_kmh": 90.0},
                ],
            })
            data = load_exports(tmp)
            self.assertEqual(data["source"], "lakehouse")
            self.assertEqual(data["daily"][0]["samples"], 100)
            self.assertNotIn("distance_km", data["daily"][0])
            metrics = fleet_metrics(data)
            self.assertEqual(metrics["vehicles"], 1)
            self.assertIsNone(metrics["distance_km"])
            self.assertEqual(metrics["speeding_samples"], 3)

    def test_rejects_unknown_schema_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            write(tmp, "gold_snapshot.json", {"schema_version": 2, "vehicles": []})
            with self.assertRaises(ValueError):
                load_exports(tmp)


class EmptyDirectoryTest(unittest.TestCase):
    def test_raises_when_no_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError):
                load_exports(tmp)


if __name__ == "__main__":
    unittest.main()
