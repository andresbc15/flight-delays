import re

from gcp.storage import upload_text

RAW_WEATHER_PREFIX = "raw/weather"


def save_raw_weather(iata_code: str, raw_text: str) -> str:
    if not re.fullmatch(r"[A-Z]{3}", iata_code):
        raise ValueError(f"IATA code must be 3 uppercase letters, got {iata_code!r}")
    return upload_text(f"{RAW_WEATHER_PREFIX}/{iata_code}.json", raw_text)
