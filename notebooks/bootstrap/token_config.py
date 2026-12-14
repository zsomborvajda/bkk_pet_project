# Databricks notebook source
# Databricks API token konfiguráció - Secret hozzáadása
# Előfeltétel: Databricks CLI vagy REST API token beállítása

import requests
import json

# Databricks workspace URL és token
DATABRICKS_HOST = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiUrl().getOrElse(None)
DATABRICKS_TOKEN = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().getOrElse(None)

headers = {
    "Authorization": f"Bearer {DATABRICKS_TOKEN}",
    "Content-Type": "application/json"
}

# --- 1. Secret Scope létrehozása (ha még nem létezik) ---
def create_secret_scope(scope_name: str):
    """Létrehoz egy Databricks-backed secret scope-ot."""
    response = requests.post(
        f"{DATABRICKS_HOST}/api/2.0/secrets/scopes/create",
        headers=headers,
        json={"scope": scope_name}
    )
    if response.status_code == 200:
        print(f"Secret scope '{scope_name}' sikeresen létrehozva.")
    elif "RESOURCE_ALREADY_EXISTS" in response.text:
        print(f"Secret scope '{scope_name}' már létezik.")
    else:
        print(f"Hiba: {response.status_code} - {response.text}")

# --- 2. Secret hozzáadása (put) ---
def put_secret(scope_name: str, key: str, value: str):
    """Secret kulcs-érték pár hozzáadása egy scope-hoz."""
    response = requests.post(
        f"{DATABRICKS_HOST}/api/2.0/secrets/put",
        headers=headers,
        json={
            "scope": scope_name,
            "key": key,
            "string_value": value
        }
    )
    if response.status_code == 200:
        print(f"Secret '{key}' sikeresen hozzáadva a '{scope_name}' scope-hoz.")
    else:
        print(f"Hiba: {response.status_code} - {response.text}")

# --- 3. Meglévő secretek listázása ---
def list_secrets(scope_name: str):
    """Listázza az adott scope-ban lévő secret kulcsokat."""
    response = requests.get(
        f"{DATABRICKS_HOST}/api/2.0/secrets/list",
        headers=headers,
        params={"scope": scope_name}
    )
    if response.status_code == 200:
        secrets = response.json().get("secrets", [])
        print(f"Secretek a '{scope_name}' scope-ban:")
        for s in secrets:
            print(f"  - {s['key']} (utolsó módosítás: {s.get('last_updated_timestamp', 'N/A')})")
        return secrets
    else:
        print(f"Hiba: {response.status_code} - {response.text}")
        return []

# --- Használat ---
SCOPE_NAME = "bkk_project"   # <-- Állítsd be a scope nevét
SECRET_KEY = ""          # <-- A secret kulcs neve
SECRET_VALUE = "" # <-- A titkos érték (API token, jelszó stb.)

# Scope létrehozása
create_secret_scope(SCOPE_NAME)

# Secret hozzáadása
put_secret(SCOPE_NAME, SECRET_KEY, SECRET_VALUE)

# Secretek listázása
list_secrets(SCOPE_NAME)

# --- Secret felhasználása későbbi cellákban ---
# retrieved_secret = dbutils.secrets.get(scope=SCOPE_NAME, key=SECRET_KEY)
# print("A secret sikeresen lekérve (rejtett érték).")