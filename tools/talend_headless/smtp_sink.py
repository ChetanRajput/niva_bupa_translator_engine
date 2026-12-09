"""Dummy SMTP server for local Talend runs: accepts any login and any recipient, delivers nothing.

Listens on 127.0.0.1 only. Every message is saved as a .eml file so a test can check what Talend tried to send.
  python tools/talend_headless/smtp_sink.py [--port 2525] [--dir %USERPROFILE%/nbt/mail]
Also usable in-process: `with SmtpSink(port) as sink: ...; sink.messages`.
"""
import argparse
import socketserver
import threading
from pathlib import Path

DEFAULT_PORT = 2525
DEFAULT_DIR = Path.home() / "nbt" / "mail"


class _Handler(socketserver.StreamRequestHandler):
    def reply(self, line):
        self.wfile.write((line + "\r\n").encode())

    def handle(self):
        sink = self.server.sink
        self.reply("220 nb-dummy-smtp ready (nothing is delivered)")
        mail_from, rcpts = None, []
        while True:
            raw = self.rfile.readline()
            if not raw:
                return
            cmd = raw.decode("utf-8", "replace").strip()
            verb = cmd.split(" ", 1)[0].upper()
            if verb == "EHLO":
                self.wfile.write(b"250-nb-dummy-smtp\r\n250-AUTH PLAIN LOGIN\r\n250 8BITMIME\r\n")
            elif verb == "HELO":
                self.reply("250 nb-dummy-smtp")
            elif verb == "AUTH":
                parts = cmd.split()
                if len(parts) >= 2 and parts[1].upper() == "LOGIN":
                    self.reply("334 VXNlcm5hbWU6")
                    self.rfile.readline()
                    self.reply("334 UGFzc3dvcmQ6")
                    self.rfile.readline()
                elif len(parts) == 2:              # AUTH PLAIN without initial response
                    self.reply("334 ")
                    self.rfile.readline()
                self.reply("235 accepted (dummy)")
            elif verb == "MAIL":
                mail_from, rcpts = cmd[10:].strip(), []
                self.reply("250 OK")
            elif verb == "RCPT":
                rcpts.append(cmd[8:].strip())
                self.reply("250 OK")
            elif verb == "DATA":
                self.reply("354 end with <CRLF>.<CRLF>")
                lines = []
                while True:
                    line = self.rfile.readline()
                    if not line or line in (b".\r\n", b".\n"):
                        break
                    lines.append(line[1:] if line.startswith(b"..") else line)
                sink.save(mail_from, rcpts, b"".join(lines))
                self.reply("250 OK queued nowhere")
            elif verb in ("RSET", "NOOP"):
                self.reply("250 OK")
            elif verb == "STARTTLS":
                self.reply("454 TLS not available")
            elif verb == "QUIT":
                self.reply("221 bye")
                return
            else:
                self.reply("502 not implemented")


class _Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class SmtpSink:
    def __init__(self, port=DEFAULT_PORT, folder=DEFAULT_DIR):
        self.port, self.folder = port, Path(folder)
        self.messages = []          # (mail_from, [rcpt], bytes)
        self._lock = threading.Lock()
        self._server = None

    def save(self, mail_from, rcpts, data):
        with self._lock:
            self.messages.append((mail_from, rcpts, data))
            self.folder.mkdir(parents=True, exist_ok=True)
            (self.folder / ("%03d.eml" % len(self.messages))).write_bytes(data)

    def __enter__(self):
        self._server = _Server(("127.0.0.1", self.port), _Handler)
        self._server.sink = self
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc):
        self._server.shutdown()
        self._server.server_close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=DEFAULT_PORT)
    ap.add_argument("--dir", default=str(DEFAULT_DIR))
    a = ap.parse_args()
    with SmtpSink(a.port, a.dir) as s:
        print("dummy SMTP on 127.0.0.1:%d, saving to %s (Ctrl+C to stop)" % (a.port, a.dir))
        threading.Event().wait()
