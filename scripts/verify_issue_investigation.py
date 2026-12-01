"""Check the exception-to-resolution workflow against the local qualification deployment."""

from uuid import uuid4


def verify_issue_investigation(client):
    fingerprint = "qualification-" + uuid4().hex
    filename = "https://app.example/checkout.js"
    release = "qualification-1"
    payload = {
        "api_key": client.project, "distinct_id": "qualification-user", "event": "$exception",
        "properties": {
            "$exception_release": release, "$exception_fingerprint": fingerprint,
            "$session_id": "qualification-checkout",
            "$exception_list": [{
                "type": "Error", "value": "Payment declined",
                "stacktrace": {"frames": [{"filename": filename, "lineno": 1, "colno": 6, "function": "n"}]},
            }],
        },
    }
    client.request("/capture", payload=payload)
    query = {"fingerprint": fingerprint}
    inbox, _, _ = client.request("/errors/api/inbox", query=query, reviewer=True)
    if len(inbox["issues"]) != 1 or inbox["issues"][0]["affected_users"] != 1:
        raise RuntimeError("Captured exception did not reach the project issue inbox")

    source = "throw new Error('Payment declined');"
    upload = {
        "filename": filename, "release": release,
        "source_map": {"version": 3, "sources": ["src/checkout.ts"], "names": ["charge"],
                       "sourcesContent": ["function charge() {\n" + source + "\n}"], "mappings": "AACAA"},
    }
    client.request("/errors/api/sourcemaps", payload=upload, reviewer=True)
    data, _, _ = client.request("/errors/api/occurrences", query=query, reviewer=True)
    occurrence, = data["occurrences"]
    frame, = occurrence["exceptions"][0]["stacktrace"]["frames"]
    original = frame.get("original")
    if (frame["filename"] != filename or original is None or original["filename"] != "src/checkout.ts"
            or original["lineno"] != 2 or original["context_line"] != source or original["function"] != "charge"):
        raise RuntimeError("Occurrence did not restore the expected original source position")

    client.request("/errors/api/status", payload={**query, "status": "resolved"}, reviewer=True)
    resolved, _, _ = client.request("/errors/api/inbox", query={**query, "status": "resolved"}, reviewer=True)
    if len(resolved["issues"]) != 1 or resolved["issues"][0]["status"] != "resolved":
        raise RuntimeError("Issue resolution did not reach the inbox")
    return {"issue_fingerprint": fingerprint, "original_file": original["filename"],
            "original_line": original["lineno"], "status": "resolved"}
