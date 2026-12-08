"""Placeholder dashboard. The dashboard owner extends it."""
import os

import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://localhost:8000")

st.title("Session-aware recommender")

try:
    health = requests.get(f"{API_URL}/health", timeout=3).json()
    st.success(f"API: {health['status']}")
except Exception as exc:  # noqa: BLE001
    st.error(f"API not reachable at {API_URL}: {exc}")

session_id = st.text_input("user_session")
if session_id:
    resp = requests.get(f"{API_URL}/recommend/{session_id}", params={"k": 10}, timeout=5)
    data = resp.json()
    st.caption(f"source: {data['source']}")
    st.table(data["items"])
