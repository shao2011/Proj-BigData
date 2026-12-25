"""Pure-Python business logic and validation for US Traffic Accidents.

Kept free of PySpark imports so unit tests can verify transformation logic
directly on lightweight host Python environments.
"""

import math
from typing import Any, Dict, Optional, Tuple


WEATHER_GROUP_RULES = (
    ("Thunder", "Storm_Wind", 4),
    ("T-Storm", "Storm_Wind", 4),
    ("Storm", "Storm_Wind", 4),
    ("Freezing", "Snow_Ice", 4),
    ("Sleet", "Snow_Ice", 4),
    ("Ice", "Snow_Ice", 4),
    ("Snow", "Snow_Ice", 3),
    ("Wintry", "Snow_Ice", 3),
    ("Heavy Rain", "Rain", 4),
    ("Light Rain", "Rain", 2),
    ("Rain", "Rain", 3),
    ("Drizzle", "Rain", 2),
    ("Shower", "Rain", 2),
    ("Light Fog", "Fog_Visibility", 2),
    ("Fog", "Fog_Visibility", 3),
    ("Smoke", "Fog_Visibility", 3),
    ("Haze", "Fog_Visibility", 2),
    ("Mist", "Fog_Visibility", 2),
    ("Dust", "Storm_Wind", 3),
    ("Windy", "Storm_Wind", 2),
    ("Cloud", "Cloudy", 1),
    ("Overcast", "Cloudy", 1),
    ("Clear", "Clear", 1),
    ("Fair", "Clear", 1),
)


def _safe_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    if isinstance(val, bool):
        return float(int(val))
    try:
        num = float(val)
        if math.isnan(num) or math.isinf(num):
            return None
        return num
    except (TypeError, ValueError):
        return None


def _safe_int(val: Any) -> Optional[int]:
    num = _safe_float(val)
    if num is None:
        return None
    return int(round(num))


def _safe_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if val is None:
        return False
    text = str(val).strip().lower()
    return text in ("true", "1", "yes", "t", "y")


def map_weather_group(weather_condition: Optional[str]) -> str:
    """Map raw weather condition string to a canonical weather group."""
    cond = (weather_condition or "").strip()
    if not cond:
        return "Other"
    cond_lower = cond.lower()
    for keyword, group, _ in WEATHER_GROUP_RULES:
        if keyword.lower() in cond_lower:
            return group
    return "Other"


def classify_weather_hazard(
    weather_condition: Optional[str],
    visibility_mi: Optional[float],
    precipitation_in: Optional[float],
) -> Tuple[str, int]:
    """Classify combined weather + visibility + precipitation hazard.

    Returns (hazard_label, hazard_score) where hazard_score is in 1..4.
    """
    score = 1
    cond = (weather_condition or "").strip().lower()
    for keyword, _, base_score in WEATHER_GROUP_RULES:
        if keyword.lower() in cond:
            score = max(score, base_score)
            break

    vis = _safe_float(visibility_mi)
    if vis is not None:
        if vis <= 1.0:
            score = max(score, 4)
        elif vis <= 3.0:
            score = max(score, 3)
        elif vis <= 5.0:
            score = max(score, 2)

    precip = _safe_float(precipitation_in)
    if precip is not None:
        if precip >= 0.30:
            score = max(score, 4)
        elif precip >= 0.10:
            score = max(score, 3)
        elif precip > 0.0:
            score = max(score, 2)

    labels = {1: "Low", 2: "Moderate", 3: "High", 4: "Extreme"}
    return labels[score], score


def classify_time_slot(hour: Optional[int], is_weekend: bool) -> str:
    """Bucket an hour of day (0-23) and weekend flag into traffic periods."""
    if hour is None or hour < 0 or hour > 23:
        return "Unknown"
    if is_weekend:
        if 7 <= hour <= 19:
            return "Weekend_Day"
        return "Weekend_Night"
    if 6 <= hour <= 9:
        return "Morning_Rush"
    if 10 <= hour <= 15:
        return "Midday"
    if 16 <= hour <= 19:
        return "Evening_Rush"
    return "Night"


def compute_risk_index(
    severity: Optional[int],
    duration_min: Optional[float],
    distance_mi: Optional[float],
    hazard_score: Optional[int],
) -> float:
    """Compute a bounded composite severity/impact risk score in [0.0, 100.0]."""
    sev = _safe_int(severity) or 1
    sev_clamped = max(1, min(4, sev))
    dur = max(0.0, min(360.0, _safe_float(duration_min) or 0.0))
    dist = max(0.0, min(25.0, _safe_float(distance_mi) or 0.0))
    haz = max(1, min(4, _safe_int(hazard_score) or 1))

    score = (
        (sev_clamped / 4.0) * 45.0
        + (haz / 4.0) * 25.0
        + (dur / 360.0) * 15.0
        + (dist / 25.0) * 15.0
    )
    return round(score, 2)


def validate_accident_record(record: Dict[str, Any]) -> Tuple[bool, str]:
    """Validate required fields and numeric bounds of a canonical accident record."""
    if not isinstance(record, dict):
        return False, "record_not_dict"

    rec_id = str(record.get("id") or "").strip()
    if not rec_id:
        return False, "missing_id"

    state = str(record.get("state") or "").strip()
    if len(state) != 2 or not state.isalpha():
        return False, "invalid_state"

    start_time = str(record.get("start_time") or "").strip()
    if not start_time:
        return False, "missing_start_time"

    sev = _safe_int(record.get("severity"))
    if sev is None or sev < 1 or sev > 4:
        return False, "invalid_severity"

    lat = _safe_float(record.get("start_lat"))
    lng = _safe_float(record.get("start_lng"))
    if lat is not None and (lat < -90.0 or lat > 90.0):
        return False, "invalid_lat"
    if lng is not None and (lng < -180.0 or lng > 180.0):
        return False, "invalid_lng"

    return True, "ok"


def normalize_raw_csv_row(row: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize a 46-column Kaggle US Accidents dict to canonical 25-column keys."""
    def _str(key: str, default: Optional[str] = None) -> Optional[str]:
        val = row.get(key)
        if val is None:
            return default
        text = str(val).strip()
        if not text or text.lower() in ("nan", "none", "null"):
            return default
        return text

    return {
        "id": _str("ID"),
        "source": _str("Source"),
        "severity": _safe_int(row.get("Severity")),
        "start_time": _str("Start_Time"),
        "end_time": _str("End_Time"),
        "start_lat": _safe_float(row.get("Start_Lat")),
        "start_lng": _safe_float(row.get("Start_Lng")),
        "distance_mi": _safe_float(row.get("Distance(mi)")),
        "street": _str("Street"),
        "city": _str("City", "Unknown"),
        "county": _str("County", "Unknown"),
        "state": _str("State"),
        "zipcode": _str("Zipcode"),
        "timezone": _str("Timezone"),
        "temperature_f": _safe_float(row.get("Temperature(F)")),
        "humidity_pct": _safe_float(row.get("Humidity(%)")),
        "pressure_in": _safe_float(row.get("Pressure(in)")),
        "visibility_mi": _safe_float(row.get("Visibility(mi)")),
        "wind_speed_mph": _safe_float(row.get("Wind_Speed(mph)")),
        "precipitation_in": _safe_float(row.get("Precipitation(in)")),
        "weather_condition": _str("Weather_Condition", "Unknown"),
        "junction": _safe_bool(row.get("Junction")),
        "traffic_signal": _safe_bool(row.get("Traffic_Signal")),
        "crossing": _safe_bool(row.get("Crossing")),
        "sunrise_sunset": _str("Sunrise_Sunset", "Unknown"),
    }


def compute_binary_classification_metrics(
    tp: int, fp: int, tn: int, fn: int
) -> Tuple[float, float, float, float]:
    """Compute (accuracy, precision, recall, f1) safely against zero divisions."""
    total = tp + fp + tn + fn
    accuracy = (tp + tn) / total if total > 0 else 0.0
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * precision * recall) / (precision + recall) if (precision + recall) > 0 else 0.0
    return (
        round(accuracy, 4),
        round(precision, 4),
        round(recall, 4),
        round(f1, 4),
    )


def clean_feature_name(raw_name: str) -> str:
    """Clean Spark VectorAssembler feature names for dashboard readability."""
    name = (raw_name or "").strip()
    if "_ohe_" in name:
        col_name, val = name.split("_ohe_", 1)
        return f"{col_name} = {val}"
    if name.endswith("_imp"):
        name = name[:-4]
    if name.endswith("_num"):
        name = name[:-4]
    return name

