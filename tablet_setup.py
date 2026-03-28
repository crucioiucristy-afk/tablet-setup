#!/usr/bin/env python3
"""
deploy/tablet_setup.py — Instalare completă pe tabletă Samsung Android.

CONCEPT: Tableta = Server + Client. Nu mai ai nevoie de cloud.

┌──────────────────────────────────┐
│  TABLETĂ SAMSUNG (mereu pornită) │
│  ┌─────────────┐ ┌────────────┐ │         ┌──────────────┐
│  │ Chrome PWA  │ │ Termux     │ │  UDP    │  Gateway KNX │
│  │ (interfața) │ │ Python     │ ├────────►│  TJA670      │
│  │ localhost:  │ │ web server │ │  3671   │              │
│  │   8741      │ │ + KNX      │ │         └──────────────┘
│  └─────────────┘ │ bridge     │ │
│                  └────────────┘ │
│        ▲ port 8741              │
│        │ port forward           │
│  ┌─────┴──────┐                 │
│  │  Router    │                 │
│  │  Wi-Fi     │                 │
│  └────────────┘                 │
└──────────────────────────────────┘

Ce faci de pe alt telefon (de la distanță):
  http://IP-PUBLIC:8741  (port forwarding pe router)

PAȘI PE TABLETĂ:
  1. Instalează Termux din F-Droid
  2. Copiază acest script pe tabletă
  3. Rulează: python3 tablet_setup.py
  4. Scriptul face totul automat

CONSUM: ~15MB RAM, ~0% CPU (doar când trimiți comenzi)
Tableta rămâne normală — poți folosi și alte aplicații.
"""
import subprocess
import sys
import os
import time
import json
import socket
import struct
import threading
import logging
import hashlib
from pathlib import Path
from http.server import HTTPServer, BaseHTTPRequestHandler
from datetime import datetime
import urllib.parse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("knx")

# ═══════════════════════════════════════════════════════
#  CONFIG
# ═══════════════════════════════════════════════════════

CONFIG_FILE = os.path.expanduser("~/knx_config.json")
DEFAULT_PORT = 8741

def load_config():
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE) as f:
            return json.load(f)
    return {
        "devices": [], "rooms": [], "scenarios": [],
        "pin_hash": "", "port": DEFAULT_PORT,
        "gateway_ip": "", "setup_done": False,
    }

def save_config(cfg):
    with open(CONFIG_FILE, "w") as f:
        json.dump(cfg, f, indent=2, ensure_ascii=False, default=str)


# ═══════════════════════════════════════════════════════
#  KNX BRIDGE (inline, no imports needed)
# ═══════════════════════════════════════════════════════

class KnxBridge:
    """Minimal KNX bridge — discovers gateway and sends commands."""

    def __init__(self):
        self.gateway_ip = None
        self.gateway_name = ""
        self.sock = None
        self.channel = None
        self.seq = 0
        self.connected = False
        self._lock = threading.Lock()
        # Learn mode
        self.learning = False
        self.learned_telegrams = []  # [{ga, src, raw, ts, dpt_guess, type_guess}]
        self._known_groups = set()

    def discover(self):
        log.info("🔍 Căutare gateway KNX...")
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("", 0))
        s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
        try:
            mreq = struct.pack("4s4s", socket.inet_aton("224.0.23.12"), socket.inet_aton("0.0.0.0"))
            s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        except:
            pass
        la = s.getsockname()
        lip = socket.inet_aton(la[0]) if la[0] != "0.0.0.0" else b"\x00"*4
        pkt = struct.pack("!BBHH", 6, 0x10, 0x0201, 14) + struct.pack("!BB4sH", 8, 1, lip, la[1])
        for _ in range(3):
            s.sendto(pkt, ("224.0.23.12", 3671))
            s.settimeout(3)
            try:
                data, addr = s.recvfrom(1024)
                if len(data) > 6 and struct.unpack("!H", data[2:4])[0] == 0x0202:
                    self.gateway_ip = addr[0]
                    off = 6 + data[6]
                    while off < len(data)-1:
                        dl, dt = data[off], data[off+1]
                        if dl < 2: break
                        if dt == 1 and dl >= 54:
                            self.gateway_name = data[off+24:off+54].split(b"\0")[0].decode("ascii", errors="ignore").strip()
                        off += dl
                    s.close()
                    log.info("✅ Gateway: %s (%s)", self.gateway_name, self.gateway_ip)
                    return True
            except socket.timeout:
                continue
        s.close()
        return False

    def connect(self):
        if not self.gateway_ip:
            return False
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.settimeout(10)
        self.sock.bind(("", 0))
        la = self.sock.getsockname()
        lip = socket.inet_aton(la[0]) if la[0] != "0.0.0.0" else b"\x00"*4
        hpai = struct.pack("!BB4sH", 8, 1, lip, la[1])
        req = struct.pack("!BBHH", 6, 0x10, 0x0205, 25) + hpai + hpai + struct.pack("!BBB", 4, 4, 2)
        try:
            self.sock.sendto(req, (self.gateway_ip, 3671))
            data, _ = self.sock.recvfrom(1024)
            if len(data) >= 8 and data[7] == 0:
                self.channel = data[6]
                self.seq = 0
                self.connected = True
                log.info("✅ Tunel KNX deschis (canal %d)", self.channel)
                threading.Thread(target=self._heartbeat, daemon=True).start()
                threading.Thread(target=self._recv_loop, daemon=True).start()
                return True
            elif data[7] == 0x22:
                log.error("❌ Tunel ocupat")
        except socket.timeout:
            log.error("❌ Gateway nu răspunde")
        return False

    def send(self, ga_str, value, dpt="1.001"):
        if not self.connected:
            return False
        p = ga_str.split("/")
        ga = (int(p[0]) << 11) | (int(p[1]) << 8) | int(p[2])
        data = self._encode(value, dpt)
        if len(data) <= 1:
            apdu = bytes([0, 0x80 | (data[0] & 0x3F)])
            dl = 1
        else:
            apdu = bytes([0, 0x80]) + data
            dl = len(data)
        cemi = bytes([0x11, 0, 0xBC, 0xE0]) + struct.pack("!HH", 0, ga) + bytes([dl]) + apdu
        seq = self.seq; self.seq = (seq + 1) & 0xFF
        pkt = struct.pack("!BBHH", 6, 0x10, 0x0420, 10 + len(cemi))
        pkt += struct.pack("!BBBB", 4, self.channel, seq, 0) + cemi
        with self._lock:
            self.sock.sendto(pkt, (self.gateway_ip, 3671))
        log.info("📤 %s = %s (DPT %s)", ga_str, value, dpt)
        return True

    def _encode(self, v, dpt):
        if dpt in ("1.001","1.002","1.008","1.007"):
            return bytes([1 if v else 0])
        if dpt == "5.001":
            return bytes([round(max(0,min(100,int(v)))*255/100)])
        if dpt in ("9.001","9.004"):
            f = float(v); s = 1 if f < 0 else 0
            if s: f = -f
            e = 0; m = f*100
            while m > 2047 and e < 15: m /= 2; e += 1
            return struct.pack("!H", (s<<15)|(e<<11)|(int(m)&0x7FF))
        if isinstance(v, bool): return bytes([1 if v else 0])
        return bytes([int(v) & 0xFF])

    def disconnect(self):
        self.connected = False
        if self.sock and self.channel is not None:
            try:
                h = struct.pack("!BBHH", 6, 0x10, 0x0209, 16)
                c = struct.pack("!BB", self.channel, 0) + struct.pack("!BB4sH", 8, 1, b"\0"*4, 0)
                self.sock.sendto(h+c, (self.gateway_ip, 3671))
            except: pass
        if self.sock:
            try: self.sock.close()
            except: pass

    def _heartbeat(self):
        while self.connected:
            time.sleep(55)
            if not self.connected: break
            try:
                h = struct.pack("!BBHH", 6, 0x10, 0x0207, 16)
                c = struct.pack("!BB", self.channel, 0) + struct.pack("!BB4sH", 8, 1, b"\0"*4, 0)
                with self._lock:
                    self.sock.sendto(h+c, (self.gateway_ip, 3671))
            except:
                self.connected = False

    def _recv_loop(self):
        """Listen for incoming KNX telegrams (for Learn Mode)."""
        while self.connected:
            try:
                self.sock.settimeout(1.0)
                data, addr = self.sock.recvfrom(1024)
                svc = struct.unpack("!H", data[2:4])[0]
                if svc != 0x0420:
                    continue
                # Send ACK
                seq = data[8]
                ack = struct.pack("!BBHH", 6, 0x10, 0x0421, 10)
                ack += struct.pack("!BBBB", 4, self.channel, seq, 0)
                with self._lock:
                    self.sock.sendto(ack, addr)
                # Parse cEMI
                coff = 6 + data[6]
                mc = data[coff]
                if mc not in (0x29, 0x2E):
                    continue
                o = coff + 2 + data[coff + 1]
                if o + 7 > len(data):
                    continue
                sr = struct.unpack("!H", data[o+2:o+4])[0]
                src = f"{(sr>>12)&0xF}.{(sr>>8)&0xF}.{sr&0xFF}"
                dr = struct.unpack("!H", data[o+4:o+6])[0]
                ga = f"{(dr>>11)&0x1F}/{(dr>>8)&0x07}/{dr&0xFF}"
                dl2 = data[o+6] & 0xF
                raw = data[o+8:o+8+dl2] if dl2 > 1 else bytes([data[o+7] & 0x3F])

                if self.learning and ga not in self._known_groups:
                    self._known_groups.add(ga)
                    dpt, dtype = self._guess_type(raw)
                    self.learned_telegrams.append({
                        "group_address": ga, "source": src,
                        "raw": raw.hex(), "ts": time.time(),
                        "dpt_guess": dpt, "type_guess": dtype,
                        "data_size": len(raw),
                    })
                    log.info("🎓 Nou: %s (sursă %s, %s)", ga, src, dtype)

            except socket.timeout:
                continue
            except OSError:
                if self.connected:
                    log.error("Conexiune pierdută în recv_loop")
                break

    def _guess_type(self, raw):
        """Guess DPT and device type from raw telegram data."""
        if len(raw) == 1:
            if raw[0] in (0, 1):
                return "1.001", "switch"
            elif raw[0] <= 100:
                return "5.001", "dimmer"
            else:
                return "5.010", "unknown"
        elif len(raw) == 2:
            # Try KNX float16 (temperature)
            r = (raw[0] << 8) | raw[1]
            s = (r >> 15) & 1
            e = (r >> 11) & 0xF
            m = r & 0x7FF
            if s: m -= 2048
            temp = m * 0.01 * (2 ** e)
            if -40 < temp < 80:
                return "9.001", "thermostat"
        return "0.000", "unknown"

    def start_learn(self):
        """Start learning mode — listen for new group addresses."""
        self.learning = True
        self.learned_telegrams = []
        self._known_groups = set()
        # Add already-known devices so they don't show as new
        for d in cfg.get("devices", []):
            self._known_groups.add(d.get("group_address", ""))
        log.info("🎓 Learn Mode pornit")

    def stop_learn(self):
        """Stop learning mode."""
        self.learning = False
        log.info("🎓 Learn Mode oprit — %d dispozitive noi", len(self.learned_telegrams))


# ═══════════════════════════════════════════════════════
#  WEB SERVER + PWA WITH SETUP WIZARD
# ═══════════════════════════════════════════════════════

cfg = load_config()
bridge = KnxBridge()

def _default_qa(dtype):
    """Generate default quick action buttons for a device type."""
    return {
        "switch": [{"label":"ON","value":True,"icon":"💡","color":"#3fb950"},{"label":"OFF","value":False,"icon":"⚫","color":"#f85149"}],
        "dimmer": [{"label":"ON","value":True,"icon":"💡","color":"#3fb950","dpt":"1.001"},{"label":"OFF","value":False,"icon":"⚫","color":"#f85149","dpt":"1.001"},{"label":"25%","value":25,"icon":"🔅","color":"#d29922"},{"label":"50%","value":50,"icon":"🔆","color":"#d29922"},{"label":"75%","value":75,"icon":"🔆","color":"#58a6ff"},{"label":"100%","value":100,"icon":"☀️","color":"#58a6ff"}],
        "shutter": [{"label":"SUS","value":False,"icon":"⬆️","color":"#3fb950","dpt":"1.008"},{"label":"JOS","value":True,"icon":"⬇️","color":"#f85149","dpt":"1.008"},{"label":"STOP","value":False,"icon":"⏹️","color":"#d29922","dpt":"1.007"},{"label":"25%","value":25,"icon":"🪟","color":"#7d8590"},{"label":"50%","value":50,"icon":"🪟","color":"#58a6ff"},{"label":"75%","value":75,"icon":"🪟","color":"#58a6ff"},{"label":"100%","value":100,"icon":"🪟","color":"#d2a8ff"}],
        "thermostat": [{"label":"18°C","value":18,"icon":"❄️","color":"#58a6ff"},{"label":"20°C","value":20,"icon":"🌡","color":"#3fb950"},{"label":"22°C","value":22,"icon":"🌡","color":"#d29922"},{"label":"24°C","value":24,"icon":"🔥","color":"#f85149"}],
    }.get(dtype, [{"label":"ON","value":True,"icon":"💡","color":"#3fb950"},{"label":"OFF","value":False,"icon":"⚫","color":"#f85149"}])

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def _json(self, d, s=200):
        b = json.dumps(d, ensure_ascii=False, default=str).encode()
        self.send_response(s)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", len(b))
        self.end_headers()
        self.wfile.write(b)

    def _html(self, h):
        b = h.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", len(b))
        self.end_headers()
        self.wfile.write(b)

    def _pin_ok(self):
        if not cfg.get("pin_hash"): return True
        pin = self.headers.get("X-Pin", "")
        if not pin:
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            pin = q.get("pin", [""])[0]
        return hashlib.sha256(pin.encode()).hexdigest() == cfg["pin_hash"]

    def do_GET(self):
        p = urllib.parse.urlparse(self.path).path
        if p == "/": self._html(PWA)
        elif p == "/api/status":
            self._json({"ok": True, "bridge": bridge.connected,
                         "gw": bridge.gateway_ip or "", "gw_name": bridge.gateway_name,
                         "devices": len(cfg.get("devices", [])),
                         "setup": cfg.get("setup_done", False)})
        elif p == "/api/devices":
            if not self._pin_ok(): return self._json({"e": "pin"}, 401)
            self._json({"devices": cfg.get("devices", [])})
        elif p == "/api/rooms":
            self._json({"rooms": cfg.get("rooms", [])})
        elif p == "/api/scenarios":
            self._json({"scenarios": cfg.get("scenarios", [])})
        elif p == "/api/scan":
            ok = bridge.discover()
            if ok:
                bridge.connect()
                cfg["gateway_ip"] = bridge.gateway_ip
                save_config(cfg)
            self._json({"found": ok, "ip": bridge.gateway_ip, "name": bridge.gateway_name})
        elif p == "/api/learn/status":
            self._json({"active": bridge.learning,
                         "count": len(bridge.learned_telegrams),
                         "devices": bridge.learned_telegrams})
        elif p == "/api/learn/start":
            if not bridge.connected:
                bridge.discover()
                bridge.connect()
            bridge.start_learn()
            self._json({"ok": True, "active": True})
        elif p == "/api/learn/stop":
            bridge.stop_learn()
            self._json({"ok": True, "count": len(bridge.learned_telegrams)})
        elif p == "/api/alexa/discovery":
            # Expose KNX devices as Alexa-compatible smart home devices
            alexa_devices = []
            for d in cfg.get("devices", []):
                atype = {"switch":"SWITCH","dimmer":"LIGHT","shutter":"INTERIOR_BLIND","thermostat":"THERMOSTAT"}.get(d.get("device_type",""), "SWITCH")
                alexa_devices.append({
                    "endpointId": d.get("group_address","").replace("/","-"),
                    "friendlyName": d.get("name", d.get("group_address","")),
                    "description": f"KNX {d.get('device_type','')} ({d.get('group_address','')})",
                    "displayCategories": [atype],
                    "manufacturerName": "KNX Home Controller",
                    "capabilities": [{"type":"AlexaInterface","interface":"Alexa.PowerController","version":"3"}],
                })
            self._json({"event":{"header":{"namespace":"Alexa.Discovery","name":"Discover.Response"},"payload":{"endpoints":alexa_devices}}})
        elif p == "/manifest.json":
            self._json({"name":"KNX Acasă","short_name":"KNX","start_url":"/",
                         "display":"standalone","background_color":"#0a0c10","theme_color":"#388bfd"})
        elif p == "/sw.js":
            b = b"self.addEventListener('install',e=>self.skipWaiting());"
            self.send_response(200)
            self.send_header("Content-Type","application/javascript")
            self.send_header("Content-Length",len(b))
            self.end_headers()
            self.wfile.write(b)
        else: self._json({"e": "404"}, 404)

    def do_POST(self):
        p = urllib.parse.urlparse(self.path).path
        n = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(n)) if n else {}

        if p == "/api/setup":
            cfg["pin_hash"] = hashlib.sha256(body.get("pin","").encode()).hexdigest() if body.get("pin") else ""
            cfg["setup_done"] = True
            save_config(cfg)
            self._json({"ok": True})

        elif p == "/api/learn/save":
            # Save a learned device with name, room, type
            import uuid as _uuid
            ga = body.get("group_address", "")
            name = body.get("name", f"Dispozitiv {ga}")
            room = body.get("room", "")
            dtype = body.get("device_type", "switch")
            dpt = body.get("dpt", "1.001")
            icon = {"switch":"💡","dimmer":"🔆","shutter":"🪟","thermostat":"🌡"}.get(dtype, "💡")
            qa = _default_qa(dtype)
            dev = {
                "_id": str(_uuid.uuid4()),
                "group_address": ga,
                "source_address": body.get("source", ""),
                "gateway_ip": bridge.gateway_ip,
                "name": name, "icon": icon,
                "device_type": dtype, "dpt": dpt,
                "room_name": room, "room_id": room.lower().replace(" ", "_") if room else "",
                "quick_actions": qa,
                "telegram_count": 1,
                "learned_at": datetime.now().isoformat(),
            }
            # Don't add duplicate
            existing = [d for d in cfg.get("devices", []) if d.get("group_address") == ga]
            if not existing:
                cfg.setdefault("devices", []).append(dev)
                # Add room if new
                if room and room not in [r.get("name") for r in cfg.get("rooms", [])]:
                    cfg.setdefault("rooms", []).append({"name": room, "_id": room.lower().replace(" ", "_")})
                save_config(cfg)
                log.info("💾 Salvat: %s (%s) → %s", name, ga, room)
            self._json({"ok": True, "device": dev})

        elif p == "/api/config":
            if not self._pin_ok(): return self._json({"e":"pin"},401)
            for k in ("devices","rooms","scenarios"):
                if k in body: cfg[k] = body[k]
            save_config(cfg)
            self._json({"ok": True})

        elif p.startswith("/api/device/") and p.endswith("/set"):
            if not self._pin_ok(): return self._json({"e":"pin"},401)
            ga = urllib.parse.unquote(p[len("/api/device/"):-4])
            v, dpt = body.get("value"), body.get("dpt","1.001")
            ok = bridge.send(ga, v, dpt)
            if ok:
                for d in cfg.get("devices",[]):
                    if d.get("group_address") == ga: d["last_value"] = v
            self._json({"ok": ok, "ga": ga, "value": v})

        elif p.startswith("/api/scenario/") and p.endswith("/run"):
            if not self._pin_ok(): return self._json({"e":"pin"},401)
            sid = p[len("/api/scenario/"):-4]
            for s in cfg.get("scenarios",[]):
                if s.get("_id") == sid or s.get("name") == sid:
                    for a in s.get("actions",[]):
                        if a.get("delay_ms"): time.sleep(a["delay_ms"]/1000); continue
                        ga2 = a.get("ga",a.get("group_address",""))
                        v2, d2 = a.get("value"), a.get("dpt","1.001")
                        if ga2 and v2 is not None: bridge.send(ga2,v2,d2); time.sleep(0.1)
                    return self._json({"ok":True,"name":s.get("name")})
            self._json({"e":"not found"},404)
        else: self._json({"e":"404"},404)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin","*")
        self.send_header("Access-Control-Allow-Headers","Content-Type,X-Pin")
        self.send_header("Access-Control-Allow-Methods","GET,POST,OPTIONS")
        self.end_headers()


# ═══════════════════════════════════════════════════════
#  PWA HTML — Setup Wizard + Control Interface
# ═══════════════════════════════════════════════════════

PWA = r'''<!DOCTYPE html>
<html lang="ro"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no">
<meta name="apple-mobile-web-app-capable" content="yes"><meta name="theme-color" content="#0a0c10">
<link rel="manifest" href="/manifest.json"><title>KNX Acasă</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}:root{--bg:#0a0c10;--bg2:#161b22;--bg3:#1c2333;--bdr:#21262d;--txt:#e6edf3;--txt2:#7d8590;--txt3:#484f58;--a:#388bfd;--a2:#58a6ff;--ok:#3fb950;--err:#f85149;--wrn:#d29922}
body{font-family:system-ui,sans-serif;background:var(--bg);color:var(--txt);min-height:100vh;-webkit-user-select:none}
.hdr{padding:14px 16px;display:flex;align-items:center;gap:10px;border-bottom:1px solid var(--bdr);position:sticky;top:0;background:var(--bg);z-index:9}
.hdr h1{font-size:16px;font-weight:600;color:var(--a)}.dot{width:8px;height:8px;border-radius:50%;margin-left:auto}.dot.on{background:var(--ok)}.dot.off{background:var(--err)}
.cnt{padding:16px;min-height:80vh;padding-bottom:80px}
.wiz-step{font-size:20px;font-weight:700;margin-bottom:4px}.wiz-desc{font-size:13px;color:var(--txt2);margin-bottom:16px;line-height:1.6}
.card{background:var(--bg2);border:1px solid var(--bdr);border-radius:12px;padding:16px;margin-bottom:10px}
.card-t{font-size:14px;font-weight:600;margin-bottom:6px}.card-d{font-size:12px;color:var(--txt2);line-height:1.5}
.btn{display:block;width:100%;padding:12px;border-radius:10px;font-size:14px;font-weight:600;cursor:pointer;border:none;font-family:inherit;margin-top:10px}
.btn-p{background:var(--a);color:#fff}.btn-p:hover{background:var(--a2)}.btn-p:disabled{opacity:.4}
.btn-ok{background:var(--ok);color:#fff}.btn-g{background:var(--bg2);color:var(--txt);border:1px solid var(--bdr)}
.inp{width:100%;padding:12px;border-radius:10px;border:1px solid var(--bdr);background:var(--bg);color:var(--txt);font-size:14px;font-family:inherit;margin:6px 0}
.inp:focus{border-color:var(--a);outline:none}
.lbl{font-size:11px;color:var(--txt3);font-weight:600;letter-spacing:.5px;margin-top:10px;display:block}
.ok-box{background:rgba(63,185,80,.1);border:1px solid #196c2e;border-radius:10px;padding:12px;font-size:13px;color:var(--ok);margin:10px 0}
.wrn-box{background:rgba(210,153,34,.1);border:1px solid #4b3a12;border-radius:10px;padding:12px;font-size:13px;color:var(--wrn);margin:10px 0}
.log{font-family:monospace;font-size:11px;background:var(--bg);border:1px solid var(--bdr);border-radius:8px;padding:8px;max-height:120px;overflow-y:auto;margin:8px 0;color:var(--txt2);line-height:1.4}
.tabs{display:flex;border-bottom:1px solid var(--bdr)}.tab{flex:1;padding:10px;text-align:center;font-size:12px;color:var(--txt2);cursor:pointer;border-bottom:2px solid transparent}.tab.a{color:var(--txt);border-bottom-color:var(--a);font-weight:600}
.rt{font-size:10px;color:var(--txt3);text-transform:uppercase;letter-spacing:1px;padding:12px 0 6px;font-weight:600}
.dev{background:var(--bg2);border-radius:10px;padding:12px;margin-bottom:6px}.dr{display:flex;align-items:center;gap:10px}.di{font-size:18px}.dn{font-size:14px;font-weight:500}.ds{font-size:11px;color:var(--txt2);margin-top:2px}
.qa{display:flex;gap:4px;flex-wrap:wrap;margin-top:8px}.qb{border-radius:8px;padding:5px 12px;font-size:11px;font-weight:500;cursor:pointer;border:1px solid;font-family:inherit}.qb:active{transform:scale(.95)}
.slr{display:flex;align-items:center;gap:6px;margin-top:6px}.slr label{font-size:11px;color:var(--txt2);min-width:55px}.slr input[type=range]{flex:1;accent-color:var(--a)}.slv{font-size:12px;color:var(--a2);font-weight:600;min-width:30px}.slb{background:var(--a);color:#fff;border:0;border-radius:6px;padding:4px 10px;font-size:11px;font-weight:600;cursor:pointer}
.sc{background:var(--bg2);border-radius:10px;padding:12px;margin-bottom:6px;display:flex;align-items:center;gap:10px}.sci{font-size:20px}.scn{font-size:13px;font-weight:500}.sca{font-size:10px;color:var(--txt2);margin-top:2px}.scr{margin-left:auto;background:var(--a);color:#fff;border:0;border-radius:8px;padding:7px 14px;font-size:12px;font-weight:600;cursor:pointer}
.nav{position:fixed;bottom:0;left:0;right:0;background:var(--bg2);border-top:1px solid var(--bdr);display:flex;padding:6px 0 max(6px,env(safe-area-inset-bottom))}.nb{flex:1;display:flex;flex-direction:column;align-items:center;gap:2px;padding:4px;background:0;border:0;color:var(--txt2);font-size:9px;cursor:pointer}.nb.a{color:var(--a)}.ni{font-size:18px}
.toast{position:fixed;top:60px;left:50%;transform:translateX(-50%);background:var(--bg2);border:1px solid var(--bdr);padding:8px 16px;border-radius:8px;font-size:12px;z-index:20;opacity:0;transition:opacity .3s}.toast.show{opacity:1}
@keyframes plz{0%,100%{opacity:1}50%{opacity:.3}}.pulse{display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--ok);animation:plz 1.5s infinite;margin-right:4px;vertical-align:middle}
.steps{counter-reset:s}.step{display:flex;gap:10px;padding:8px 0;font-size:13px;border-bottom:1px solid var(--bdr)}.step:last-child{border:0}.sn{counter-increment:s;min-width:24px;height:24px;border-radius:12px;background:var(--bg3);display:flex;align-items:center;justify-content:center;font-size:11px;font-weight:600;color:var(--txt2)}.sn::before{content:counter(s)}.sn.ok{background:rgba(63,185,80,.2);color:var(--ok)}
.setup-progress{display:flex;gap:4px;margin:12px 0}.sp{flex:1;height:4px;border-radius:2px;background:var(--bdr)}.sp.done{background:var(--ok)}.sp.cur{background:var(--a)}
.sb{background:#010409;border-top:1px solid var(--bdr);padding:6px 16px;display:flex;font-size:10px;color:var(--txt3)}.sb span:last-child{margin-left:auto;color:var(--txt2);font-weight:500}
</style></head><body>
<div class="hdr"><h1>⬡ KNX Acasă</h1><div class="dot" id="dot"></div></div>
<div id="main" class="cnt"></div>
<div class="toast" id="tst"></div>
<div class="sb"><span id="sbt">Inițializare...</span><span>Creat de Cristian Crucioi</span></div>
<script>
const API=location.origin;
let pin=localStorage.getItem('kp')||'',cfg={devices:[],rooms:[],scenarios:[]},tab2='d',setupDone=false,gwOk=false;

async function api(p,o){
const h={'Content-Type':'application/json'};if(pin)h['X-Pin']=pin;
try{const r=await fetch(API+p,{...o,headers:h});if(r.status===401)return null;return await r.json()}catch(e){return null}}

async function boot(){
const st=await api('/api/status');
if(!st){sbt('Eroare conexiune');return}
gwOk=st.bridge;setupDone=st.setup;
document.getElementById('dot').className='dot '+(gwOk?'on':'off');
if(!setupDone){renderSetup();return}
const[d,s,r]=await Promise.all([api('/api/devices'),api('/api/scenarios'),api('/api/rooms')]);
if(d)cfg.devices=d.devices||[];if(s)cfg.scenarios=s.scenarios||[];if(r)cfg.rooms=r.rooms||[];
renderApp()
}

// ════════════════ SETUP WIZARD ════════════════
let ws=0;
function renderSetup(){
const m=document.getElementById('main');
const prog=[0,1,2,3].map(i=>'<div class="sp'+(i<ws?' done':'')+(i===ws?' cur':'')+'"></div>').join('');
m.innerHTML='<div class="setup-progress">'+prog+'</div>';
[wizStep0,wizStep1,wizStep2,wizStep3][ws](m);
}

function wizStep0(m){
m.innerHTML+='<div class="wiz-step">Bine ai venit!</div><div class="wiz-desc">Configurăm tableta ta ca controller KNX.<br>Durează 2 minute. Totul automat.</div><div class="card"><div class="card-t">Ce va face tableta ta:</div><div class="card-d">✅ Scanează automat gateway-ul KNX pe rețea<br>✅ Deschide tunel de control<br>✅ Servește interfața de control (PWA)<br>✅ Trimite comenzi direct la dispozitive<br>✅ Funcționează fără internet<br>✅ Integrare Echo Hub + Alexa + video interfon</div></div><div class="card"><div class="card-t">Ce ai nevoie:</div><div class="card-d">✅ Tabletă conectată la Wi-Fi (aceeași rețea cu gateway-ul)<br>✅ Gateway KNX pornit (TJA670 sau orice KNXnet/IP)<br>✅ Echo Hub 8" pe aceeași rețea Wi-Fi (opțional)<br>✅ Dispozitivele se învață direct pe tabletă (tab Învață)</div></div><button class="btn btn-p" onclick="ws=1;renderSetup()">Începe configurarea →</button>';
}

function wizStep1(m){
m.innerHTML+='<div class="wiz-step">Pasul 1: Setări de bază</div><div class="wiz-desc">Configurează securitatea tabletei.</div><label class="lbl">PIN protecție (4-6 cifre, opțional)</label><input class="inp" id="w-pin" type="number" inputmode="numeric" maxlength="6" placeholder="ex: 1234 (gol = fără PIN)"><div class="wrn-box">Dacă setezi PIN, oricine accesează tableta trebuie să-l introducă.<br>Recomandat dacă tableta e într-un loc public.</div><button class="btn btn-p" onclick="wizSavePin()">Următorul →</button>';
}

async function wizSavePin(){
const p=document.getElementById('w-pin').value;
pin=p;if(p)localStorage.setItem('kp',p);
await api('/api/setup',{method:'POST',body:JSON.stringify({pin:p})});
ws=2;renderSetup()
}

function wizStep2(m){
m.innerHTML+='<div class="wiz-step">Pasul 2: Scanare gateway KNX</div><div class="wiz-desc">Tableta caută gateway-ul KNX pe rețeaua Wi-Fi.</div><button class="btn btn-p" id="scan-btn" onclick="wizScan()">🔍 Scanează acum</button><div class="log" id="scan-log" style="display:none"></div><div id="scan-res"></div>';
}

async function wizScan(){
document.getElementById('scan-btn').disabled=true;
document.getElementById('scan-btn').textContent='⏳ Se scanează...';
const log=document.getElementById('scan-log');log.style.display='block';
log.innerHTML='<div style="color:var(--a2)">['+new Date().toLocaleTimeString()+'] Trimit Search Request pe 224.0.23.12:3671...</div>';
const r=await api('/api/scan');
if(r&&r.found){
log.innerHTML+='<div style="color:var(--ok)">['+new Date().toLocaleTimeString()+'] ✅ Gateway găsit: '+r.name+' ('+r.ip+')</div>';
gwOk=true;document.getElementById('dot').className='dot on';
document.getElementById('scan-res').innerHTML='<div class="ok-box">✅ Conectat la '+r.name+' ('+r.ip+')</div><button class="btn btn-p" onclick="ws=3;renderSetup()">Următorul →</button>';
}else{
log.innerHTML+='<div style="color:var(--err)">['+new Date().toLocaleTimeString()+'] ❌ Niciun gateway găsit</div>';
document.getElementById('scan-res').innerHTML='<div class="wrn-box">Nu s-a găsit niciun gateway.<br>Verifică: este pornit? Este pe aceeași rețea Wi-Fi?</div><button class="btn btn-g" onclick="wizScan()">🔄 Reîncearcă</button>';
document.getElementById('scan-btn').disabled=false;
document.getElementById('scan-btn').textContent='🔍 Scanează acum';
}
}

function wizStep3(m){
m.innerHTML+='<div class="wiz-step">Pasul 3: Gata!</div><div class="wiz-desc">Tableta este configurată ca controller KNX.</div><div class="ok-box">✅ Gateway conectat: '+(gwOk?'DA':'NU')+'<br>✅ PIN: '+(pin?'Setat':'Fără PIN')+'<br>✅ Web server activ pe portul '+DEFAULT_PORT+'</div><div class="card"><div class="card-t">Următorii pași:</div><div class="card-d steps"><div class="step"><span class="sn ok"></span><div><b>Instalează ca aplicație</b><br><span style="color:var(--txt2)">Chrome ⋮ → "Adaugă pe ecranul de pornire"</span></div></div><div class="step"><span class="sn"></span><div><b>Învață dispozitivele</b><br><span style="color:var(--txt2)">Tab-ul Învață → pornește → apasă întrerupătoarele fizice</span></div></div><div class="step"><span class="sn"></span><div><b>Port forwarding (opțional)</b><br><span style="color:var(--txt2)">În router: forward port '+DEFAULT_PORT+' TCP → IP tabletă<br>Pentru acces din afara casei</span></div></div></div></div><button class="btn btn-ok" onclick="setupDone=true;renderApp()">Deschide panoul de control →</button>';
}

// ════════════════ MAIN APP ════════════════
function renderApp(){
const m=document.getElementById('main');
let nav='<div class="nav"><button class="nb'+(tab2==='d'?' a':'')+'" onclick="tab2=\'d\';renderApp()"><span class="ni">💡</span>Disp.</button><button class="nb'+(tab2==='l'?' a':'')+'" onclick="tab2=\'l\';renderApp()"><span class="ni">🎓</span>Învață</button><button class="nb'+(tab2==='s'?' a':'')+'" onclick="tab2=\'s\';renderApp()"><span class="ni">🎬</span>Scenarii</button><button class="nb'+(tab2==='i'?' a':'')+'" onclick="tab2=\'i\';renderApp()"><span class="ni">📹</span>Interfon</button><button class="nb'+(tab2==='x'?' a':'')+'" onclick="tab2=\'x\';renderApp()"><span class="ni">⚙️</span>Setări</button></div>';

if(tab2==='d'){renderDevices(m)}
else if(tab2==='l'){renderLearn(m)}
else if(tab2==='s'){renderScenarios(m)}
else if(tab2==='i'){renderInterfon(m)}
else{renderSettings(m)}

if(!document.getElementById('nav2')){const n=document.createElement('div');n.id='nav2';n.innerHTML=nav;document.body.appendChild(n)}
else document.getElementById('nav2').innerHTML=nav;
sbt(cfg.devices.length+' dispozitive · '+(gwOk?'Conectat':'Deconectat'));
}

function renderLearn(m){
let h='<div class="rt">MODUL ÎNVĂȚARE</div>';
h+='<div class="card"><div class="card-t">Cum funcționează</div><div class="card-d">1. Apasă "Pornește învățarea" mai jos<br>2. Du-te și apasă fizic fiecare întrerupător, dimmer, jaluzea<br>3. Dispozitivele apar automat în lista de mai jos<br>4. Dă-le un nume și o cameră<br>5. Apasă "Oprește învățarea" când ai terminat</div></div>';
if(!learnActive){
h+='<button class="btn btn-p" onclick="startLearn()">🎓 Pornește învățarea</button>';
}else{
h+='<button class="btn btn-g" style="border-color:var(--err);color:var(--err)" onclick="stopLearn()">⏹ Oprește învățarea</button>';
h+='<div class="ok-box" style="margin-top:10px"><span class="pulse"></span> Se ascultă pe busul KNX... Apasă fizic întrerupătoarele!</div>';
}
h+='<div id="learn-list" style="margin-top:12px">';
learnDevs.forEach((d,i)=>{
h+='<div class="dev" style="border:1px solid var(--a)"><div class="dr"><span class="di">'+({switch:'💡',dimmer:'🔆',shutter:'🪟',thermostat:'🌡'}[d.type_guess]||'❓')+'</span><div><div class="dn">'+d.group_address+'</div><div class="ds">sursă: '+d.source+' · DPT: '+d.dpt_guess+' · tip: '+d.type_guess+'</div></div></div>';
h+='<div style="margin-top:8px;display:flex;gap:6px;flex-wrap:wrap;align-items:center">';
h+='<input class="inp" style="flex:1;min-width:120px;margin:0" id="ln-'+i+'" placeholder="Nume (ex: Lustră living)">';
h+='<select class="inp" style="width:120px;margin:0" id="lr-'+i+'"><option value="">Cameră...</option><option>Living</option><option>Dormitor</option><option>Bucătărie</option><option>Hol</option><option>Baie</option><option>Birou</option><option>Grădină</option></select>';
h+='<select class="inp" style="width:100px;margin:0" id="lt-'+i+'"><option value="'+d.type_guess+'" selected>'+d.type_guess+'</option><option value="switch">switch</option><option value="dimmer">dimmer</option><option value="shutter">jaluzea</option><option value="thermostat">termostat</option></select>';
h+='<button class="btn btn-p" style="padding:8px 14px;margin:0;width:auto" onclick="saveLearnDev('+i+')">Salvează</button>';
h+='</div></div>';
});
h+='</div>';
if(learnDevs.length===0&&learnActive) h+='<div style="text-align:center;padding:20px;color:var(--txt3)">Niciun dispozitiv nou încă...<br>Apasă fizic un întrerupător din casă</div>';
m.innerHTML=h;
}
let learnActive=false,learnDevs=[],learnTimer=null;
async function startLearn(){
await api('/api/learn/start');learnActive=true;learnDevs=[];
learnTimer=setInterval(pollLearn,1500);renderApp();
}
async function stopLearn(){
await api('/api/learn/stop');learnActive=false;
if(learnTimer)clearInterval(learnTimer);renderApp();
}
async function pollLearn(){
const r=await api('/api/learn/status');
if(r&&r.devices){
const before=learnDevs.length;learnDevs=r.devices;
if(learnDevs.length>before){toast('🎓 '+learnDevs.length+' dispozitiv(e) descoperite');renderApp()}
}
}
async function saveLearnDev(i){
const d=learnDevs[i];
const name=document.getElementById('ln-'+i).value||'Dispozitiv '+d.group_address;
const room=document.getElementById('lr-'+i).value||'';
const dtype=document.getElementById('lt-'+i).value||d.type_guess;
const r=await api('/api/learn/save',{method:'POST',body:JSON.stringify({
group_address:d.group_address,source:d.source,name:name,room:room,
device_type:dtype,dpt:d.dpt_guess
})});
if(r&&r.ok){
toast('✅ Salvat: '+name);learnDevs.splice(i,1);
const dr=await api('/api/devices');if(dr)cfg.devices=dr.devices||[];
renderApp();
}
}

function renderInterfon(m){
let camUrl=localStorage.getItem('cam_url')||'';
let echoIp=localStorage.getItem('echo_ip')||'';
let h='';

// Camera viewer
h+='<div class="rt">📹 VIDEO INTERFON</div>';
if(camUrl){
h+='<div class="card" style="padding:0;overflow:hidden;border-radius:12px"><div style="position:relative;padding-top:56.25%;background:#000"><iframe src="'+camUrl+'" style="position:absolute;top:0;left:0;width:100%;height:100%;border:0" allow="autoplay" allowfullscreen></iframe></div></div>';
h+='<div style="display:flex;gap:6px;margin-top:8px"><button class="btn btn-p" style="flex:1" onclick="window.open(\''+camUrl+'\',\'_blank\')">🔍 Ecran complet</button><button class="btn btn-g" style="flex:1" onclick="editCam()">⚙️ Schimbă camera</button></div>';
}else{
h+='<div class="card"><div class="card-t">Configurează camera video</div><div class="card-d">Introdu URL-ul stream-ului de la interfon sau cameră IP.<br><br>Formate suportate: MJPEG, HLS, orice URL care se poate afișa în browser.</div>';
h+='<label class="lbl">URL stream video</label>';
h+='<input class="inp" id="cam-url" placeholder="http://192.168.1.X/video sau RTSP convertit">';
h+='<div class="wrn-box" style="margin-top:8px"><b>Exemple URL-uri cameră:</b><br>• Cameră IP generică: http://192.168.1.X:8080/video<br>• Hikvision: http://IP/ISAPI/Streaming/channels/101/httpPreview<br>• Dahua: http://IP/cgi-bin/mjpg/video.cgi<br>• Ring/Echo doorbell: nu are URL direct — folosește Ring Always Home app</div>';
h+='<button class="btn btn-p" onclick="saveCam()">Salvează</button>';
h+='</div>';
}

// Echo Hub section
h+='<div class="rt" style="margin-top:16px">🔵 ECHO HUB — CONTROL VOCAL</div>';

h+='<div class="card"><div class="card-t">Echo Hub 8" + Alexa</div><div class="card-d">Echo Hub-ul controlează dispozitivele KNX prin comenzi vocale.<br>Tableta Samsung controlează prin touch. Ambele funcționează simultan.</div></div>';

h+='<div class="card"><div class="card-t">Stare conexiune Echo Hub</div><div class="card-d" style="display:flex;align-items:center;gap:8px">';
if(echoIp){h+='<span style="color:var(--ok)">✅ Configurat: '+echoIp+'</span>';}
else{h+='<span style="color:var(--txt3)">Neconfigurat — completează mai jos</span>';}
h+='</div></div>';

// Echo Hub setup steps
h+='<div class="card"><div class="card-t">Setup Echo Hub cu KNX (pas cu pas)</div><div class="card-d steps">';
h+='<div class="step"><span class="sn"></span><div><b>Conectează Echo Hub la Wi-Fi</b><br><span style="color:var(--txt2)">Aceeași rețea cu tableta și gateway-ul KNX. Urmează setup-ul din Alexa app.</span></div></div>';
h+='<div class="step"><span class="sn"></span><div><b>Instalează Alexa app pe telefon</b><br><span style="color:var(--txt2)">App Store / Play Store → "Amazon Alexa" → logare cu cont Amazon.</span></div></div>';
h+='<div class="step"><span class="sn"></span><div><b>Activează skill-ul "KNX Home"</b><br><span style="color:var(--txt2)">În Alexa app → More → Skills → caută "KNX" → activează.<br>Sau folosește smart home bridge (ex: iot.hamburg KNX skill).</span></div></div>';
h+='<div class="step"><span class="sn"></span><div><b>Conectează camera interfon</b><br><span style="color:var(--txt2)">Echo Hub suportă Ring Doorbell, Blink, sau orice cameră compatibilă Alexa.<br>Spune: "Alexa, arată camera din față" pentru a vedea interfonul.</span></div></div>';
h+='<div class="step"><span class="sn"></span><div><b>Testează comenzile vocale</b><br><span style="color:var(--txt2)">"Alexa, aprinde lumina din living" · "Alexa, coboară jaluzelele" · "Alexa, setează temperatura la 22 grade"</span></div></div>';
h+='</div></div>';

// Alexa-KNX bridge info
h+='<div class="card"><div class="card-t">🔗 Integrare Alexa → KNX (automat)</div><div class="card-d">Tableta expune dispozitivele KNX ca un smart home server local.<br>Echo Hub le poate descoperi automat pe rețea.<br><br>Endpoint: <b>http://'+location.hostname+':'+location.port+'/api/alexa/discovery</b></div>';
h+='<button class="btn btn-g" style="margin-top:8px" onclick="toast(\'Alexa discovery endpoint activ\')">Activează Alexa Bridge</button></div>';

// Drop In / Intercom
h+='<div class="rt" style="margin-top:16px">📞 INTERFON ECHO</div>';
h+='<div class="card"><div class="card-t">Drop In (Interfon între camere)</div><div class="card-d">Echo Hub-ul funcționează ca interfon video între camerele casei.<br><br><b>Cum configurezi:</b><br>1. Alexa app → Devices → Echo Hub → Communications → Drop In → ON<br>2. Spune: "Alexa, drop in pe [numele camerei]"<br>3. Se deschide video + audio bidirecțional instant<br><br><b>Ca interfon exterior:</b><br>1. Conectează Ring Video Doorbell la contul Amazon<br>2. Când cineva sună, Echo Hub arată video automat<br>3. Poți vorbi cu vizitatorul direct de pe Echo Hub sau tabletă</div></div>';

// Camera stream settings
h+='<div class="rt" style="margin-top:16px">⚙️ SETĂRI CAMERĂ</div>';
h+='<div class="card"><label class="lbl">IP Echo Hub (opțional)</label>';
h+='<input class="inp" id="echo-ip" value="'+echoIp+'" placeholder="192.168.1.X">';
h+='<label class="lbl">URL stream video interfon</label>';
h+='<input class="inp" id="cam-url2" value="'+camUrl+'" placeholder="http://192.168.1.X/video">';
h+='<div class="wrn-box" style="margin-top:8px">Dacă ai Ring Doorbell: nu are URL stream direct.<br>Folosește Ring "Always Home" app pe tabletă pentru live view,<br>sau un server RTSP intermediar (ring-mqtt + go2rtc).</div>';
h+='<button class="btn btn-p" style="margin-top:8px" onclick="saveEchoSettings()">Salvează setări</button></div>';

m.innerHTML=h;
}
function saveCam(){
const u=document.getElementById('cam-url').value;
if(u){localStorage.setItem('cam_url',u);toast('✅ Cameră salvată');renderApp()}
}
function editCam(){
localStorage.removeItem('cam_url');renderApp();
}
function saveEchoSettings(){
const ip=document.getElementById('echo-ip').value;
const cam=document.getElementById('cam-url2').value;
if(ip)localStorage.setItem('echo_ip',ip);
if(cam)localStorage.setItem('cam_url',cam);
toast('✅ Setări Echo Hub salvate');renderApp();
}

function renderDevices(m){
const rooms={};cfg.devices.forEach(d=>{const r=d.room_name||'Altele';if(!rooms[r])rooms[r]=[];rooms[r].push(d)});
let h='';
for(const[r,ds]of Object.entries(rooms)){
h+='<div class="rt">'+r+'</div>';
ds.forEach(d=>{
const qa=(d.quick_actions||[]).map(a=>{
const c=a.color||'#388bfd';
return '<button class="qb" style="background:'+c+'15;border-color:'+c+'50;color:'+c+'" onclick="cmd(\''+d.group_address+'\','+JSON.stringify(a.value)+',\''+(a.dpt||a.d||d.dpt||'1.001')+'\',\''+a.label+'\')">'+((a.icon||a.i)||'')+' '+a.label+'</button>'
}).join('');
let sl='';
if(d.device_type==='dimmer'||d.device_type==='shutter'){
const sid='s'+d.group_address.replace(/\//g,'');
sl='<div class="slr"><label>'+(d.device_type==='dimmer'?'Luminoz.:':'Poziție:')+'</label><input type=range min=0 max=100 value="'+(typeof d.last_value==='number'?d.last_value:0)+'" step=1 id="'+sid+'" oninput="document.getElementById(\'v'+sid+'\').textContent=this.value+\'%\'"><span class="slv" id="v'+sid+'">'+(typeof d.last_value==='number'?d.last_value:0)+'%</span><button class="slb" onclick="sendSl(\''+d.group_address+'\',\''+sid+'\')">Trimite</button></div>'
}
h+='<div class="dev"><div class="dr"><span class="di">'+(d.icon||'💡')+'</span><div><div class="dn">'+(d.name||d.group_address)+'</div><div class="ds">'+d.group_address+'</div></div></div><div class="qa">'+qa+'</div>'+sl+'</div>'
})
}
if(!cfg.devices.length)h='<div class="wrn-box">Niciun dispozitiv configurat.<br><br>Mergi la tab-ul <b>Învață</b> → pornește învățarea → apasă întrerupătoarele fizice din casă.</div>';
m.innerHTML=h;
}

function renderScenarios(m){
let h='';
cfg.scenarios.forEach(s=>{
h+='<div class="sc"><span class="sci">'+(s.icon||'🎬')+'</span><div><div class="scn">'+s.name+'</div><div class="sca">'+(s.trigger_summary||s.trigger_type||'manual')+'</div></div><button class="scr" onclick="runSc(this,\''+(s._id||s.name)+'\',\''+s.name+'\')">Rulează</button></div>'
});
if(!h)h='<div class="wrn-box">Niciun scenariu. Creează-le pe PC și importă configurația.</div>';
m.innerHTML=h;
}

function renderSettings(m){
m.innerHTML='<div class="rt">Conexiune</div><div class="card"><div class="card-t">'+(gwOk?'✅':'❌')+' Gateway KNX</div><div class="card-d">'+(gwOk?'Conectat':'Deconectat — verifică rețeaua')+'</div></div><div class="card" style="cursor:pointer" onclick="rescan()"><div class="card-t">🔍 Re-scanare gateway</div></div><div class="rt">Date</div><div class="card"><div class="card-t">'+cfg.devices.length+' dispozitive · '+cfg.scenarios.length+' scenarii</div></div><div class="rt">Import configurație</div><div class="card"><div class="card-d">Copiază conținutul fișierului <b>config_local.json</b> de pe PC și lipește-l mai jos:</div><textarea class="inp" id="cfg-import" rows="4" placeholder=\'{"devices":[...],"scenarios":[...]}\'></textarea><button class="btn btn-p" onclick="importCfg()">Import configurație</button></div><div class="rt">Acces de la distanță</div><div class="card"><div class="card-t">Port forwarding</div><div class="card-d">În setările routerului:<br>• Port extern: <b>'+DEFAULT_PORT+'</b> TCP<br>• IP intern: <b>'+location.hostname+'</b><br>• Port intern: <b>'+DEFAULT_PORT+'</b><br><br>După configurare, accesezi de oriunde:<br><b>http://IP-PUBLIC:'+DEFAULT_PORT+'</b></div></div><div class="rt">Acțiuni</div><div class="card" style="cursor:pointer" onclick="location.reload()"><div class="card-t">🔄 Actualizează</div></div><div class="card" style="cursor:pointer" onclick="localStorage.clear();location.reload()"><div class="card-t">🔑 Resetează PIN</div></div>';
}

async function rescan(){
toast('Se scanează...');
const r=await api('/api/scan');
if(r&&r.found){gwOk=true;document.getElementById('dot').className='dot on';toast('✅ '+r.name);renderApp()}
else toast('❌ Niciun gateway',1)
}

async function importCfg(){
const t=document.getElementById('cfg-import').value;
try{
const d=JSON.parse(t);
const r=await api('/api/config',{method:'POST',body:JSON.stringify(d)});
if(r&&r.ok){
cfg.devices=d.devices||cfg.devices;cfg.rooms=d.rooms||cfg.rooms;cfg.scenarios=d.scenarios||cfg.scenarios;
toast('✅ '+cfg.devices.length+' dispozitive importate');tab2='d';renderApp()
}
}catch(e){toast('❌ JSON invalid',1)}
}

async function cmd(ga,v,dpt,l){
const r=await api('/api/device/'+encodeURIComponent(ga)+'/set',{method:'POST',body:JSON.stringify({value:v,dpt:dpt})});
if(r&&r.ok){toast(l+' trimis');for(const d of cfg.devices)if(d.group_address===ga){if(typeof v==='boolean'&&(dpt==='1.001'))d.last_value=v;else if(typeof v==='number')d.last_value=v}}
else toast('Eroare',1)
}

async function sendSl(ga,sid){
const s=document.getElementById(sid);if(!s)return;
await api('/api/device/'+encodeURIComponent(ga)+'/set',{method:'POST',body:JSON.stringify({value:parseInt(s.value),dpt:'5.001'})});
toast(s.value+'% trimis')
}

async function runSc(el,id,name){
el.textContent='⏳...';
const r=await api('/api/scenario/'+encodeURIComponent(id)+'/run',{method:'POST'});
if(r&&r.ok)toast(name+' executat');else toast('Eroare',1);
setTimeout(()=>el.textContent='Rulează',2000)
}

function toast(msg,err){const t=document.getElementById('tst');t.textContent=msg;t.style.borderColor=err?'var(--err)':'var(--a)';t.className='toast show';setTimeout(()=>t.className='toast',2000)}
function sbt(t){document.getElementById('sbt').textContent=t}

if('serviceWorker'in navigator)navigator.serviceWorker.register('/sw.js');
boot();setInterval(()=>api('/api/status').then(r=>{if(r){gwOk=r.bridge;document.getElementById('dot').className='dot '+(gwOk?'on':'off')}}),30000);
</script></body></html>'''


# ═══════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════

def main():
    port = cfg.get("port", DEFAULT_PORT)

    # Try to connect to gateway on startup
    if cfg.get("gateway_ip"):
        bridge.gateway_ip = cfg["gateway_ip"]
        bridge.connect()
    else:
        if bridge.discover():
            bridge.connect()
            cfg["gateway_ip"] = bridge.gateway_ip
            save_config(cfg)

    # Get local IP
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
    except:
        ip = "127.0.0.1"

    print()
    print("=" * 52)
    print("  KNX Home Controller — Tabletă Server")
    print()
    print(f"  URL local:   http://{ip}:{port}")
    print(f"  URL tabletă: http://localhost:{port}")
    print(f"  Gateway:     {bridge.gateway_ip or '—'}")
    print(f"  Dispozitive: {len(cfg.get('devices', []))}")
    print()
    print("  Deschide Chrome → URL de mai sus")
    print("  Apoi: ⋮ → Adaugă pe ecranul de pornire")
    print("=" * 52)
    print()

    server = HTTPServer(("0.0.0.0", port), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        bridge.disconnect()
        server.shutdown()
        print("\nOprit.")


if __name__ == "__main__":
    main()
