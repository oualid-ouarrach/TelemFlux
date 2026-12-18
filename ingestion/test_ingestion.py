import json
import unittest

from ingestion.bridge import validate_payload
from ingestion.simulator import demo_messages, live_messages


class SimulatorTests(unittest.TestCase):
    def test_demo_matches_spark_scenarios(self):
        readings = demo_messages()
        self.assertEqual(readings, demo_messages())
        self.assertEqual([r["vehicle_id"] for r in readings], ["V001", "V002", "V003", "V004"])
        for reading in readings:
            self.assertEqual(validate_payload(json.dumps(reading).encode()), reading["vehicle_id"])
        self.assertEqual([r["vehicle_id"] for r in readings if r["speed"] > 80], ["V002"])
        self.assertEqual([r["vehicle_id"] for r in readings if r["speed"] == 0], ["V003"])
        outside = [r["vehicle_id"] for r in readings
                   if not (30.35 <= r["latitude"] <= 30.50 and -9.70 <= r["longitude"] <= -9.45)]
        self.assertEqual(outside, ["V004"])

    def test_live_positions_follow_vehicle_speed(self):
        timestamp = "2026-12-13T12:00:00Z"
        for start, later in zip(demo_messages(), live_messages(30, timestamp), strict=True):
            with self.subTest(vehicle=start["vehicle_id"]):
                self.assertEqual(start["longitude"] == later["longitude"], start["speed"] == 0)
                self.assertEqual(later["timestamp"], timestamp)
                self.assertEqual(validate_payload(json.dumps(later).encode()), start["vehicle_id"])


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.reading = demo_messages()[0]

    def test_required_fields(self):
        for field in self.reading:
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_payload(json.dumps({k: v for k, v in self.reading.items() if k != field}).encode())

    def test_invalid_values(self):
        for field, value in [
            ("vehicle_id", " "), ("timestamp", "2026-02-31T01:30:00Z"),
            ("timestamp", "2026-12-09T01:30:00"), ("latitude", 91), ("longitude", -181),
            ("speed", -1), ("speed", True), ("speed", "65.0"), ("speed", float("inf")),
            ("speed", float("nan")),
        ]:
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                validate_payload(json.dumps({**self.reading, field: value}).encode())

    def test_valid_boundaries(self):
        for lat, lon in [(90, -180), (-90, 180)]:
            payload = json.dumps(dict(self.reading, latitude=lat, longitude=lon, speed=0)).encode()
            self.assertEqual(validate_payload(payload), "V001")

    def test_malformed_payloads(self):
        for payload in [b"not json", b"[]", bytes([255])]:
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                validate_payload(payload)
