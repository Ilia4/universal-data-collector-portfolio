"""Private Unix socket bridge: fixed Hermes CLI only; no shell or arbitrary files.

The existing RQ worker need not gain Docker/root access. Install separately only
after review. Socket permissions restrict clients to the UDC service group.
"""
import json
import logging
import os
import re
import socketserver
import tempfile
import hashlib
import time
from datetime import UTC, datetime
from contextlib import contextmanager
from pathlib import Path

from app import hermes_runner
from app.artifacts import get_artifact, confirm_artifact_delivered
from app import research_runner_store as store


@contextmanager
def service_identity():
    import pwd
    original = os.geteuid()
    try:
        if original == 0:
            os.seteuid(pwd.getpwnam(os.environ["UDC_SERVICE_USER"]).pw_uid)
        yield
    finally:
        if original == 0:
            os.seteuid(0)


def analyze(task, call_id):
    """Persist model results even if the RQ caller disconnects or is killed."""
    if call_id is None:
        return hermes_runner.ask(task)
    if not isinstance(call_id,str) or not re.fullmatch(r"[a-f0-9]{32}",call_id):
        raise ValueError("Invalid model call ID")
    canonical = json.dumps(task,ensure_ascii=False,sort_keys=True,separators=(",",":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    with service_identity(),store.connect() as conn:
        turn = conn.execute("SELECT payload_json FROM runner_model_turns WHERE call_id=?",(call_id,)).fetchone()
        if turn is None or json.loads(turn[0]) != task:
            raise ValueError("Model call is not registered to this research")
        saved = conn.execute("SELECT * FROM runner_model_responses WHERE call_id=?",(call_id,)).fetchone()
        if saved:
            if saved["payload_hash"] != digest:
                raise ValueError("Model call payload changed")
            if saved["status"] == "completed":
                return json.loads(saved["response_json"])
            raise RuntimeError("Model call already started; recover or retry with a new ID")
        conn.execute("INSERT INTO runner_model_responses(call_id,payload_hash,status,started_at) VALUES(?,?,'running',?)",(call_id,digest,time.time()))
    try:
        result = hermes_runner.ask(task)
    except Exception:
        with service_identity(),store.connect() as conn:
            conn.execute("UPDATE runner_model_responses SET status='failed' WHERE call_id=?",(call_id,))
        raise
    with service_identity(),store.connect() as conn:
        conn.execute("UPDATE runner_model_responses SET status='completed',response_json=?,received_at=? WHERE call_id=?",
                     (json.dumps(result,ensure_ascii=False),datetime.now(UTC).isoformat(),call_id))
    return result


@contextmanager
def managed_attachment(research_id, artifact_id):
    """Read user-writable DB/artifact paths without root's filesystem privileges."""
    import pwd
    uid = pwd.getpwnam(os.environ["UDC_SERVICE_USER"]).pw_uid
    root_uid = os.geteuid()
    with tempfile.NamedTemporaryFile(prefix="udc-bridge-",suffix=".xlsx") as copy:
        try:
            if root_uid == 0:
                os.seteuid(uid)
            artifact = get_artifact(research_id, artifact_id)
            if artifact["status"] not in {"ready", "delivered"} or artifact["artifact_format"] != "xlsx":
                raise ValueError("Artifact unavailable")
            with Path(artifact["path"]).open("rb") as source:
                total = 0
                while chunk := source.read(65536):
                    total += len(chunk)
                    if total > 32*1024*1024:
                        raise ValueError("Attachment exceeds bridge limit")
                    copy.write(chunk)
        finally:
            if root_uid == 0:
                os.seteuid(0)
        copy.flush()
        yield Path(copy.name)


def deliver_artifact(research_id, artifact_id, target, text):
    # Persist Telegram's successful receipt before replying over the Unix socket.
    # A lost Worker connection must not cause another send of a delivered file.
    with service_identity():
        artifact = get_artifact(research_id, artifact_id)
        if artifact["status"] == "delivered":
            return {"success": True, "already_delivered": True}
    with managed_attachment(research_id, artifact_id) as path:
        result = hermes_runner.send(target, text, path)
    with service_identity():
        confirm_artifact_delivered(research_id, artifact_id)
    return result


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(210)
        try:
            line = self.rfile.readline(300001)
            if len(line)>300000:
                raise ValueError("Request too large")
            request = json.loads(line)
            if request.get("action") == "analyze":
                task = request["task"]
                if not isinstance(task, dict) or task.get("stage") not in {"plan", "extract"}:
                    raise ValueError("Unsupported analysis")
                result = analyze(task,request.get("call_id"))
            elif request.get("action") == "send":
                target, text = request["target"], request["text"]
                if not re.fullmatch(r"telegram:-?\d+(?::\d+)?", target) or len(text)>4000 or "MEDIA:" in text:
                    raise ValueError("Invalid delivery")
                if request.get("artifact_id"):
                    result = deliver_artifact(request["research_id"], request["artifact_id"], target, text)
                else:
                    result = hermes_runner.send(target, text)
            else:
                raise ValueError("Unsupported bridge operation")
            response = {"ok": True, "result": result}
        except Exception as error:
            logging.warning("Hermes bridge failed: %s", type(error).__name__)
            response = {"ok": False}
        try:
            self.wfile.write(json.dumps(response).encode()+b"\n")
        except (BrokenPipeError,ConnectionResetError):
            pass  # Model response is durable independently of the lost caller.


def main():
    os.environ["UDC_HERMES_TRANSPORT"] = "cli"
    # No supplementary root groups while temporarily reading as the service UID.
    if os.geteuid() == 0:
        os.setgroups([])
    path = Path(os.getenv("UDC_HERMES_BRIDGE_SOCKET", "/run/udc-hermes/bridge.sock"))
    # systemd RuntimeDirectory creates a private directory; do not unlink arbitrary paths.
    if path.exists():
        if not path.is_socket():
            raise RuntimeError("Bridge path is not a socket")
        path.unlink()
    with socketserver.UnixStreamServer(str(path), Handler) as server:
        os.chmod(path, 0o660)
        server.serve_forever()


if __name__ == "__main__":
    main()
