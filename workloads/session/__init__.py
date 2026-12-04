"""Ingestion config"""
from datetime import timedelta

INTERVAL_SECONDS = 180
DURATION = timedelta(minutes=20)
INTERVALS = (int(DURATION.total_seconds()) + INTERVAL_SECONDS - 1) // INTERVAL_SECONDS
