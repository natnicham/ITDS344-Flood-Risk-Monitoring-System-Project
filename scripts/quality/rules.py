import pandas as pd


def validate_rainfall(v):
    if pd.isna(v):
        return "warning"
    if v < 0:
        return "invalid"
    return "valid"


def validate_percent_storage(v):
    if pd.isna(v):
        return "warning"
    if v > 100 or v < 0:
        return "invalid"
    return "valid"


def flood_risk_score(rainfall, storage, past_flood):
    """
    Flood Risk Score = Rainfall Score + Reservoir Storage Score + Flood Event Score

    Rainfall criteria are adapted from Thai Meteorological Department (TMD):
    - 10.1–35.0 mm = Moderate rain
    - 35.1–90.0 mm = Heavy rain
    - >=90.1 mm = Very heavy rain

    Reservoir storage criteria are adapted from ThaiWater/RID-style reservoir status:
    - >80% = high water storage
    - >=90% = very high storage / near capacity concern
    """

    score = 0

    # Rainfall Score based on TMD 24-hour rainfall criteria
    if pd.notna(rainfall):
        if rainfall >= 90.1:
            score += 40
        elif rainfall >= 35.1:
            score += 25
        elif rainfall >= 10.1:
            score += 10

    # Reservoir Storage Score based on reservoir status / operating zones
    if pd.notna(storage):
        if storage >= 90:
            score += 35
        elif storage >= 80:
            score += 20

    # Existing / historical flood event factor
    if past_flood:
        score += 25

    return min(score, 100)


def classify_risk(score):
    """
    Risk Level Classification:
    0-20   = LOW
    21-40  = MODERATE
    41-70  = HIGH
    71-100 = CRITICAL
    """

    if score <= 20:
        return "LOW"
    elif score <= 40:
        return "MODERATE"
    elif score <= 60:
        return "HIGH"
    else:
        return "CRITICAL"
    
