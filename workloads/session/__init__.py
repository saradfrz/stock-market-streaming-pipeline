"""Twelve-minute stock trading sessions."""
from datetime import timedelta

INTERVAL_SECONDS = 180
INTERVALS = 4
DURATION = timedelta(seconds=INTERVAL_SECONDS * INTERVALS)
