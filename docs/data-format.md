# GPS data format

GPS messages will be sent through MQTT to the Kafka topic positions.

## Example message

    {
        "vehicle_id": "V001",
        "timestamp": "2026-12-09T01:30:00Z",
        "latitude": 30.4278,
        "longitude": -9.5981,
        "speed": 65.0
    }

## Fields

| Field | Type | Description |
|---|---|---|
| vehicle_id | String | Vehicle identifier |
| timestamp | String | GPS timestamp in UTC |
| latitude | Double | Latitude in degrees |
| longitude | Double | Longitude in degrees |
| speed | Double | Speed in km/h |

## Validation

- All fields are required.
- Latitude must be between -90 and 90.
- Longitude must be between -180 and 180.
- Speed must be positive or zero.

This format is a first proposal for the team.
