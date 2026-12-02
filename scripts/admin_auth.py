"""Credentials for requests to the configured Hogflare admin origin."""

import base64
import os


def admin_headers():
    client = os.getenv("CF_ACCESS_CLIENT_ID")
    secret = os.getenv("CF_ACCESS_CLIENT_SECRET")
    if bool(client) != bool(secret):
        raise ValueError("Configure both CF_ACCESS_CLIENT_ID and CF_ACCESS_CLIENT_SECRET")
    if client:
        return {"CF-Access-Client-Id": client, "CF-Access-Client-Secret": secret}
    password = os.getenv("HOGFLARE_REVIEWER_PASSWORD")
    if password:
        credentials = base64.b64encode(f"reviewer:{password}".encode()).decode()
        return {"Authorization": f"Basic {credentials}"}
    return {}
