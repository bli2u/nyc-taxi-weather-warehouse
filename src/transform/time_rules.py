from datetime import timezone
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")

def local_to_utc(value):
    if value is None:
        return None, "missing_time"
    if value.tzinfo is not None:
        raise ValueError("Expected local timestamp without timezone")
    choices = set()
    for fold in (0, 1):
        aware = value.replace(tzinfo=NY, fold=fold)
        utc = aware.astimezone(timezone.utc)
        if utc.astimezone(NY).replace(tzinfo=None) == value:
            choices.add(utc)
    if not choices:
        return None, "nonexistent_local_time"
    if len(choices) == 2:
        return None, "ambiguous_local_time"
    return choices.pop(), None
