# ZAP-Hook: injiziert "Authorization: Bearer <ZAP_AUTH_TOKEN>" in JEDEN Request,
# damit der Full/Active Scan auch die Wege HINTER dem Login prüft (authenticated).
# Der -z-Replacer scheitert am Leerzeichen in "Bearer <token>" (ZAP splittet auf
# Spaces) — die ZAP-API im Hook kann den Wert dagegen sauber setzen.
#
# Aktiviert via:  zap-full-scan.py --hook=/zap/wrk/auth_hook.py   (+ -e ZAP_AUTH_TOKEN)
import json
import os

# ohne /v1/auth/logout: das würde den eigenen Token sperren
ROUTES = [
    ("GET", "/v1/users/me", None),
    ("GET", "/config", None),
    ("GET", "/trips/history", None),
    ("GET", "/trips/driver-history", None),
    ("GET", "/trips/search?status=completed&from=2026-01-01&to=2026-12-31&min_price=1", None),
    ("GET", "/drivers/nearby?lat=52.52&lng=13.4", None),
    ("GET", "/ws/ticket", None),
    ("GET", "/v1/users/activate/test", None),
    ("POST", "/v1/users/register", {
        "display_name": "zap",
        "email": "zap@drova.local",
        "phone": "+4930123456",
        "password": "Test1234!",
        "role": "rider",
    }),
    ("POST", "/v1/auth/refresh", None),
    ("PATCH", "/v1/users/profile", {"display_name": "zap", "phone": "+4930123456", "address": "Berlin"}),
    ("POST", "/trip/preview", {
        "pickup": {"latitude": 52.52, "longitude": 13.4},
        "destination": {"latitude": 52.5, "longitude": 13.45},
        "pickupAddress": "Berlin",
        "dropoffAddress": "Berlin",
    }),
    ("POST", "/trip/start", {"rideFareID": "test"}),
    ("POST", "/trip/rate", {"trip_id": "test", "rating": 5}),
    ("POST", "/webhook/stripe", {"type": "checkout.session.completed"}),
]


def send(zap, target, method, path, body):
    data = json.dumps(body) if body else ""
    host = target.split("://", 1)[1]
    res = zap.core.send_request(
        f"{method} {target}{path} HTTP/1.1\r\nHost: {host}\r\n"
        f"Content-Type: application/json\r\nContent-Length: {len(data)}\r\n\r\n{data}"
    )
    return int(res[0]["responseHeader"].split()[1]), res[0]["responseBody"]


def zap_started(zap, target):
    token = os.environ.get("ZAP_AUTH_TOKEN", "")
    if not token:
        raise RuntimeError("auth_hook: kein ZAP_AUTH_TOKEN")
    zap.replacer.add_rule(
        description="auth-bearer",
        enabled=True,
        matchtype="REQ_HEADER",
        matchregex=False,
        matchstring="Authorization",
        replacement="Bearer " + token,
        initiators="",
    )
    print("auth_hook: Bearer-Token injiziert — authenticated scan aktiv")

    zap.ascan.set_option_max_scan_duration_in_mins(10)  # Token gilt 15 min
    for method, path, body in ROUTES:
        status, text = send(zap, target, method, path, body)
        print(f"auth_hook: {method} {path} -> {status}")
        if path == "/v1/users/me" and status != 200:
            raise RuntimeError("auth_hook: Token wird nicht angenommen")
        # 404 aus dem Router, nicht "Fahrt unbekannt"
        if status == 405 or "404 page not found" in text:
            raise RuntimeError(f"auth_hook: Route fehlt: {method} {path}")
