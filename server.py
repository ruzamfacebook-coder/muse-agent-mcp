#!/usr/bin/env python3
"""Muse Agent MCP - key-gated media-generation queue server.
Single-file, stdlib only, plain HTTP/1.0, close per request.
Runs on 127.0.0.1:8787. Jobs persisted to data/jobs.json.
Gateway key is read from GATEWAY_KEY.txt (600) in this folder;
it is never printed or logged.
"""
import base64
import hashlib
import html
import json
import os
import secrets
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
FILES_DIR = BASE_DIR / "files"
KEY_FILE = BASE_DIR / "GATEWAY_KEY.txt"
PUBLIC_URL_FILE = BASE_DIR / "public_url.txt"
FALLBACK_URL_FILE = BASE_DIR / "fallback_url.txt"
JOBS_FILE = DATA_DIR / "jobs.json"
CODES_FILE = DATA_DIR / "codes.json"
LOCK = threading.Lock()

DATA_DIR.mkdir(parents=True, exist_ok=True)
FILES_DIR.mkdir(parents=True, exist_ok=True)


def load_or_create_key():
    env_key = os.environ.get("GATEWAY_KEY", "").strip()
    if env_key:
        return env_key
    if KEY_FILE.exists():
        k = KEY_FILE.read_text().strip()
        if k:
            return k
    k = secrets.token_urlsafe(32)
    # write atomically, 600
    tmp = KEY_FILE.with_suffix(".tmp")
    tmp.write_text(k + "\n")
    os.chmod(tmp, 0o600)
    tmp.replace(KEY_FILE)
    os.chmod(KEY_FILE, 0o600)
    return k


GATEWAY_KEY = load_or_create_key()


def load_json(path, default):
    try:
        if path.exists():
            return json.loads(path.read_text())
    except Exception:
        pass
    return default


def save_json(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2))
    tmp.replace(path)


def load_jobs():
    with LOCK:
        return load_json(JOBS_FILE, {})


def save_jobs(jobs):
    with LOCK:
        save_json(JOBS_FILE, jobs)


def load_codes():
    with LOCK:
        return load_json(CODES_FILE, {})


def save_codes(codes):
    with LOCK:
        save_json(CODES_FILE, codes)


def get_live_base(handler):
    # public_url.txt is maintained by the tunnel supervisor as the
    # CURRENT live URL (locked URL when primary is up, fallback when on fallback).
    for f in (PUBLIC_URL_FILE, FALLBACK_URL_FILE):
        try:
            if f.exists():
                v = f.read_text().strip()
                if v.startswith("http"):
                    return v.rstrip("/")
        except Exception:
            pass
    host = handler.headers.get("Host", "") if handler else ""
    if host and host not in ("127.0.0.1:8787", "localhost:8787", "127.0.0.1", "localhost"):
        # Tunnel hosts are HTTPS (current: *.tunnl.gg; old Serveo host
        # *.serveousercontent.com is kept only as a legacy fallback)
        if ":" not in host or host.endswith(".tunnl.gg") or host.endswith(".serveousercontent.com"):
            return f"https://{host}"
        return f"https://{host}"
    env = os.environ.get("PUBLIC_BASE", "").strip()
    if env:
        return env.rstrip("/")
    return "http://127.0.0.1:8787"


def job_record(job, base):
    rec = dict(job)
    if job.get("status") == "done" and job.get("filename"):
        fn = urllib.parse.quote(job["filename"])
        rec["download_url"] = f"{base}/files/{fn}?key={GATEWAY_KEY}"
    return rec


def create_job(job_type, prompt):
    jobs = load_jobs()
    job_id = uuid.uuid4().hex[:16]
    while job_id in jobs:
        job_id = uuid.uuid4().hex[:16]
    job = {
        "job_id": job_id,
        "type": job_type,
        "prompt": prompt,
        "status": "queued",
        "created_at": int(time.time()),
    }
    jobs[job_id] = job
    save_jobs(jobs)
    return job


TOOLS = [
    {
        "name": "generate_image",
        "description": "Queue an image generation job. Returns a job_id; poll with check_job.",
        "inputSchema": {
            "type": "object",
            "properties": {"prompt": {"type": "string", "description": "Image prompt, used verbatim"}},
            "required": ["prompt"],
        },
    },
    {
        "name": "generate_video",
        "description": "Queue a video generation job. Returns a job_id; poll with check_job.",
        "inputSchema": {
            "type": "object",
            "properties": {"prompt": {"type": "string", "description": "Video prompt, used verbatim"}},
            "required": ["prompt"],
        },
    },
    {
        "name": "check_job",
        "description": "Check a queued/finished job. When done, includes download_url.",
        "inputSchema": {
            "type": "object",
            "properties": {"job_id": {"type": "string"}},
            "required": ["job_id"],
        },
    },
]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"
    server_version = "MuseAgentMCP/1.0"

    # -- helpers --
    def log_message(self, fmt, *args):
        # Never log keys / auth headers. Keep logs minimal.
        try:
            sys_path = self.path.split("?")[0]
            super().log_message("%s %s", self.command, sys_path)
        except Exception:
            pass

    def send_json(self, code, obj, extra_headers=None):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.send_header("Access-Control-Allow-Origin", "*")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass

    def send_text(self, code, body, ctype="text/html; charset=utf-8", extra_headers=None):
        if isinstance(body, str):
            body = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass

    def send_401(self, is_mcp=False):
        base = get_live_base(self)
        headers = {}
        if is_mcp:
            headers["WWW-Authenticate"] = (
                f'Bearer resource_metadata="{base}/.well-known/oauth-protected-resource"'
            )
        self.send_json(401, {"error": "unauthorized"}, extra_headers=headers)

    def read_body(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except Exception:
            n = 0
        if n <= 0:
            return b""
        return self.rfile.read(n)

    def parsed_path(self):
        u = urllib.parse.urlparse(self.path)
        return u.path, urllib.parse.parse_qs(u.query)

    def check_auth(self):
        # Header Bearer first, then ?key=
        auth = self.headers.get("Authorization", "")
        if auth.startswith("Bearer "):
            token = auth[7:].strip()
            if token and secrets.compare_digest(token, GATEWAY_KEY):
                return True
        _, qs = self.parsed_path()
        keys = qs.get("key", [])
        if keys and secrets.compare_digest(keys[0], GATEWAY_KEY):
            return True
        return False

    # -- OAuth public paths --
    def handle_oauth_discovery(self, path):
        base = get_live_base(self)
        if path.startswith("/.well-known/oauth-protected-resource"):
            self.send_json(200, {
                "resource": f"{base}/mcp",
                "authorization_servers": [base],
                "bearer_methods_supported": ["header", "query"],
            })
            return True
        if path.startswith("/.well-known/oauth-authorization-server") or path.startswith("/.well-known/openid-configuration"):
            self.send_json(200, {
                "issuer": base,
                "authorization_endpoint": f"{base}/authorize",
                "token_endpoint": f"{base}/token",
                "registration_endpoint": f"{base}/register",
                "response_types_supported": ["code"],
                "grant_types_supported": ["authorization_code", "refresh_token"],
                "code_challenge_methods_supported": ["S256"],
                "token_endpoint_auth_methods_supported": ["none"],
                "scopes_supported": [],
            })
            return True
        return False

    def authorize_page(self, params, error=None):
        # params: dict of single values to carry as hidden fields
        hidden = ""
        for k, v in params.items():
            if v is None:
                continue
            hidden += f'<input type="hidden" name="{html.escape(k)}" value="{html.escape(str(v))}">\n'
        err = f'<p style="color:red">{html.escape(error)}</p>' if error else ""
        page = f"""<!doctype html><html><head><meta charset="utf-8"><title>Muse Agent MCP - Sign in</title></head>
<body style="font-family:sans-serif;max-width:480px;margin:40px auto;padding:0 16px">
<h2>Muse Agent MCP</h2>
<p>Enter your gateway key once to connect. This key is only checked on this server and is never stored in the OAuth code itself.</p>
{err}
<form method="post" action="/authorize">
{hidden}
<label>Gateway key<br><input type="password" name="gateway_key" autocomplete="off" style="width:100%;padding:10px" required></label><br><br>
<button type="submit" style="padding:10px 20px">Connect</button>
</form></body></html>"""
        return page

    def do_GET(self):
        path, qs = self.parsed_path()
        # Public OAuth discovery
        if path.startswith("/.well-known/"):
            if self.handle_oauth_discovery(path):
                return
            self.send_json(404, {"error": "not_found"})
            return
        if path == "/authorize":
            params = {k: v[0] for k, v in qs.items()}
            self.send_text(200, self.authorize_page(params))
            return
        # Everything else requires auth
        if not self.check_auth():
            self.send_401(is_mcp=(path == "/mcp"))
            return
        base = get_live_base(self)
        if path == "/mcp":
            self.send_json(200, {"name": "Muse Agent MCP", "tools": [t["name"] for t in TOOLS]})
            return
        if path == "/jobs":
            status = qs.get("status", [None])[0]
            jobs = load_jobs()
            lst = [job_record(j, base) for j in jobs.values()]
            if status:
                lst = [j for j in lst if j.get("status") == status]
            lst.sort(key=lambda x: x.get("created_at", 0))
            self.send_json(200, {"jobs": lst})
            return
        if path.startswith("/jobs/"):
            job_id = urllib.parse.unquote(path[len("/jobs/"):].strip("/"))
            jobs = load_jobs()
            job = jobs.get(job_id)
            if not job:
                self.send_json(404, {"error": "job_not_found"})
                return
            self.send_json(200, job_record(job, base))
            return
        if path.startswith("/files/"):
            name = urllib.parse.unquote(path[len("/files/"):])
            # Prevent traversal
            if "/" in name or "\\" in name or name in ("", ".", "..") or ".." in name:
                self.send_json(400, {"error": "invalid_filename"})
                return
            fp = FILES_DIR / name
            if not fp.exists() or not fp.is_file():
                self.send_json(404, {"error": "file_not_found"})
                return
            data = fp.read_bytes()
            total = len(data)
            range_hdr = self.headers.get("Range")
            if range_hdr and range_hdr.startswith("bytes="):
                spec = range_hdr[6:].strip()
                try:
                    if spec.startswith("-"):
                        # suffix
                        n = int(spec[1:])
                        start = max(0, total - n)
                        end = total - 1
                    else:
                        parts = spec.split("-", 1)
                        start = int(parts[0]) if parts[0] else 0
                        end = int(parts[1]) if len(parts) > 1 and parts[1] else total - 1
                    if start < 0 or end >= total or start > end:
                        self.send_response(416)
                        self.send_header("Content-Range", f"bytes */{total}")
                        self.send_header("Content-Length", "0")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        return
                    chunk = data[start:end + 1]
                    self.send_response(206)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
                    self.send_header("Accept-Ranges", "bytes")
                    self.send_header("Content-Length", str(len(chunk)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(chunk)
                    return
                except Exception:
                    pass
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(total))
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                self.wfile.write(data)
            except BrokenPipeError:
                pass
            return
        if path == "/" or path == "":
            self.send_json(200, {"ok": True, "service": "Muse Agent MCP"})
            return
        self.send_json(404, {"error": "not_found"})

    def do_POST(self):
        path, qs = self.parsed_path()
        # Public OAuth endpoints
        if path == "/register":
            body = self.read_body()
            try:
                req = json.loads(body) if body else {}
            except Exception:
                req = {}
            client_id = "client_" + secrets.token_hex(8)
            self.send_json(201, {
                "client_id": client_id,
                "client_secret_expires_at": 0,
                "token_endpoint_auth_method": "none",
                "grant_types": req.get("grant_types", ["authorization_code", "refresh_token"]),
                "response_types": req.get("response_types", ["code"]),
                "redirect_uris": req.get("redirect_uris", []),
            })
            return
        if path == "/authorize":
            body = self.read_body().decode(errors="ignore")
            form = urllib.parse.parse_qs(body)
            def fv(name):
                v = form.get(name)
                return v[0] if v else None
            key_input = fv("gateway_key") or fv("key") or fv("password") or ""
            params = {k: v[0] for k, v in form.items() if k not in ("gateway_key", "key", "password")}
            if not secrets.compare_digest(key_input, GATEWAY_KEY):
                self.send_text(200, self.authorize_page(params, error="Wrong gateway key. No code was issued. Try again."))
                return
            redirect_uri = fv("redirect_uri")
            if not redirect_uri:
                self.send_json(400, {"error": "missing_redirect_uri"})
                return
            code = secrets.token_urlsafe(32)
            codes = load_codes()
            codes[code] = {
                "client_id": fv("client_id"),
                "redirect_uri": redirect_uri,
                "code_challenge": fv("code_challenge"),
                "code_challenge_method": fv("code_challenge_method") or "S256",
                "expires_at": int(time.time()) + 600,
                "used": False,
            }
            save_codes(codes)
            base = get_live_base(self)
            # Build redirect
            u = urllib.parse.urlparse(redirect_uri)
            existing = urllib.parse.parse_qsl(u.query)
            existing.append(("code", code))
            state = fv("state")
            if state:
                existing.append(("state", state))
            existing.append(("iss", base))
            new_q = urllib.parse.urlencode(existing)
            dest = urllib.parse.urlunparse((u.scheme, u.netloc, u.path, u.params, new_q, u.fragment))
            self.send_response(302)
            self.send_header("Location", dest)
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()
            return
        if path == "/token":
            body_raw = self.read_body()
            ctype = self.headers.get("Content-Type", "")
            if "application/json" in ctype:
                try:
                    form_d = json.loads(body_raw) if body_raw else {}
                    form = {k: [str(v)] for k, v in form_d.items()}
                except Exception:
                    form = {}
            else:
                form = urllib.parse.parse_qs(body_raw.decode(errors="ignore"))
            def fv(name):
                v = form.get(name)
                return v[0] if v else None
            grant = fv("grant_type")
            if grant == "refresh_token":
                rt = fv("refresh_token")
                if rt and secrets.compare_digest(rt, GATEWAY_KEY):
                    self.send_json(200, {
                        "access_token": GATEWAY_KEY,
                        "token_type": "Bearer",
                        "expires_in": 31536000,
                        "refresh_token": GATEWAY_KEY,
                    })
                    return
                self.send_json(400, {"error": "invalid_grant"})
                return
            if grant != "authorization_code":
                self.send_json(400, {"error": "unsupported_grant_type"})
                return
            code = fv("code")
            redirect_uri = fv("redirect_uri")
            verifier = fv("code_verifier") or ""
            codes = load_codes()
            rec = codes.get(code) if code else None
            if not rec or rec.get("used") or rec.get("expires_at", 0) < int(time.time()):
                self.send_json(400, {"error": "invalid_grant"})
                return
            if redirect_uri and rec.get("redirect_uri") != redirect_uri:
                self.send_json(400, {"error": "invalid_grant"})
                return
            challenge = rec.get("code_challenge")
            if challenge:
                method = rec.get("code_challenge_method") or "S256"
                if method == "S256":
                    digest = hashlib.sha256(verifier.encode()).digest()
                    calc = base64.urlsafe_b64encode(digest).decode().rstrip("=")
                    if not secrets.compare_digest(calc, challenge):
                        self.send_json(400, {"error": "invalid_grant"})
                        return
                else:
                    if not secrets.compare_digest(verifier, challenge):
                        self.send_json(400, {"error": "invalid_grant"})
                        return
            rec["used"] = True
            save_codes(codes)
            self.send_json(200, {
                "access_token": GATEWAY_KEY,
                "token_type": "Bearer",
                "expires_in": 31536000,
                "refresh_token": GATEWAY_KEY,
            })
            return
        # Everything else requires auth
        if not self.check_auth():
            self.send_401(is_mcp=(path == "/mcp"))
            return
        base = get_live_base(self)
        if path == "/mcp":
            body = self.read_body()
            try:
                req = json.loads(body) if body else {}
            except Exception:
                self.send_json(400, {"error": {"code": -32700, "message": "Parse error"}, "jsonrpc": "2.0", "id": None})
                return
            method = req.get("method", "")
            req_id = req.get("id")
            # Notifications: no id, return 202 empty
            if method.startswith("notifications/") or req_id is None and method.startswith("notifications"):
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()
                return
            if method == "initialize":
                pv = (req.get("params") or {}).get("protocolVersion", "2024-11-05")
                self.send_json(200, {
                    "jsonrpc": "2.0", "id": req_id,
                    "result": {
                        "protocolVersion": pv,
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "Muse Agent MCP", "version": "1.0.0"},
                    },
                })
                return
            if method == "ping":
                self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {}})
                return
            if method == "tools/list":
                self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}})
                return
            if method == "tools/call":
                params = req.get("params") or {}
                name = params.get("name")
                args = params.get("arguments") or {}
                if name in ("generate_image", "generate_video"):
                    prompt = args.get("prompt")
                    if not prompt:
                        self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": "prompt required"}})
                        return
                    jtype = "image" if name == "generate_image" else "video"
                    job = create_job(jtype, prompt)
                    txt = json.dumps({"job_id": job["job_id"], "status": "queued", "type": jtype})
                    self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": txt}], "isError": False}})
                    return
                if name == "check_job":
                    job_id = args.get("job_id")
                    jobs = load_jobs()
                    job = jobs.get(job_id) if job_id else None
                    if not job:
                        self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": json.dumps({"error": "job_not_found", "job_id": job_id})}], "isError": True}})
                        return
                    self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": json.dumps(job_record(job, base))}], "isError": False}})
                    return
                self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": "tool not found"}})
                return
            self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": "method not found"}})
            return
        if path in ("/generate/image", "/generate/video"):
            body = self.read_body()
            try:
                req = json.loads(body) if body else {}
            except Exception:
                self.send_json(400, {"error": "invalid_json"})
                return
            prompt = req.get("prompt")
            if not prompt:
                self.send_json(400, {"error": "prompt required"})
                return
            jtype = "image" if path.endswith("/image") else "video"
            job = create_job(jtype, prompt)
            self.send_json(200, {"job_id": job["job_id"], "status": "queued", "type": jtype})
            return
        if path.startswith("/jobs/") and path.endswith("/upload"):
            if not self.check_auth():
                return
            job_id = urllib.parse.unquote(path[len("/jobs/"):-len("/upload")].strip("/"))
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
            filename = (qs.get("filename") or [""])[0]
            if not filename or "/" in filename or "\\" in filename or ".." in filename:
                self.send_json(400, {"error": "invalid_filename"})
                return
            jobs = load_jobs()
            job = jobs.get(job_id)
            if not job:
                self.send_json(404, {"error": "job_not_found"})
                return
            body = self.read_body()
            if not body:
                self.send_json(400, {"error": "empty_body"})
                return
            (FILES_DIR / filename).write_bytes(body)
            self.send_json(200, {"ok": True, "job_id": job_id, "filename": filename, "bytes": len(body)})
            return
        if path.startswith("/jobs/") and path.endswith("/complete"):
            job_id = urllib.parse.unquote(path[len("/jobs/"):-len("/complete")].strip("/"))
            body = self.read_body()
            try:
                req = json.loads(body) if body else {}
            except Exception:
                req = {}
            filename = req.get("filename")
            jobs = load_jobs()
            job = jobs.get(job_id)
            if not job:
                self.send_json(404, {"error": "job_not_found"})
                return
            if filename:
                if "/" in filename or "\\" in filename or ".." in filename:
                    self.send_json(400, {"error": "invalid_filename"})
                    return
                if not (FILES_DIR / filename).exists():
                    self.send_json(400, {"error": "file_not_found"})
                    return
                job["filename"] = filename
            job["status"] = "done"
            job["completed_at"] = int(time.time())
            jobs[job_id] = job
            save_jobs(jobs)
            self.send_json(200, job_record(job, base))
            return
        if path.startswith("/jobs/") and path.endswith("/fail"):
            job_id = urllib.parse.unquote(path[len("/jobs/"):-len("/fail")].strip("/"))
            body = self.read_body()
            try:
                req = json.loads(body) if body else {}
            except Exception:
                req = {}
            jobs = load_jobs()
            job = jobs.get(job_id)
            if not job:
                self.send_json(404, {"error": "job_not_found"})
                return
            job["status"] = "failed"
            job["error"] = req.get("error", "failed")
            jobs[job_id] = job
            save_jobs(jobs)
            self.send_json(200, job_record(job, base))
            return
        self.send_json(404, {"error": "not_found"})

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Authorization, Content-Type")
        self.send_header("Content-Length", "0")
        self.send_header("Connection", "close")
        self.end_headers()

    def do_PUT(self):
        self.send_json(405, {"error": "method_not_allowed"})

    def do_DELETE(self):
        self.send_json(405, {"error": "method_not_allowed"})


def main():
    port = int(os.environ.get("PORT", "8787"))
    host = os.environ.get("HOST", "127.0.0.1")
    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    print(f"Muse Agent MCP listening on {host}:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
