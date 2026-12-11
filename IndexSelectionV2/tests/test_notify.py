from __future__ import annotations

import json
import logging
import threading
from datetime import date
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from conftest import BASE

from isel.cli import main as cli_main
from isel.notify import alert

G = date(2026, 12, 8)


class Hook:
    """A webhook endpoint that answers `status` and keeps every request."""

    def __init__(self):
        self.status = 204
        self.requests = []
        hook = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                hook.requests.append((dict(self.headers), json.loads(body)))
                self.send_response(hook.status)
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/api/webhooks/1/s3cret"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def hook():
    hook = Hook()
    yield hook
    hook.server.shutdown()
    hook.server.server_close()


def test_an_alert_posts_one_discord_message(base_cfg, hook, monkeypatch, tmp_path):
    secret = tmp_path / "webhook"
    secret.write_text(hook.url + "\n")
    monkeypatch.setenv("ISEL_ALERT_WEBHOOK_FILE", str(secret))
    assert alert(base_cfg, "refresh", G, "failed", step="selection", error="BlockingIOError",
                 live=None)
    ((headers, body),) = hook.requests
    assert body == {"content": "isel refresh: golden day 2026-12-08 ended failed "
                               "(step: selection, error: BlockingIOError, live: none)",
                    "allowed_mentions": {"parse": []}}
    assert headers["Content-Type"] == "application/json"
    assert not headers["User-Agent"].startswith("Python-urllib")     # Cloudflare answers 403


@pytest.mark.parametrize("content", [None, ""])
def test_without_a_webhook_nothing_is_sent(base_cfg, monkeypatch, tmp_path, caplog, content):
    monkeypatch.delenv("ISEL_ALERT_WEBHOOK", raising=False)
    if content is not None:
        (tmp_path / "webhook").write_text(content)
        monkeypatch.setenv("ISEL_ALERT_WEBHOOK_FILE", str(tmp_path / "webhook"))
    assert not alert(base_cfg, "refresh", G, "failed")
    assert "golden day 2026-12-08 ended failed" in caplog.text


@pytest.mark.parametrize("break_it", ["http_500", "refused", "bad_url"])
def test_a_broken_webhook_is_logged_without_its_url(base_cfg, hook, monkeypatch, caplog,
                                                    break_it):
    hook.status = 500
    url = {"http_500": hook.url, "refused": "http://127.0.0.1:1/s3cret",
           "bad_url": "s3cret"}[break_it]
    monkeypatch.setenv("ISEL_ALERT_WEBHOOK", url)
    with caplog.at_level(logging.DEBUG):
        assert not alert(base_cfg, "refresh", G, "failed")
    assert "alert not sent" in caplog.text and "s3cret" not in caplog.text


def test_notify_test_command_fails_when_the_message_does_not_arrive(hook, monkeypatch):
    monkeypatch.setenv("ISEL_ALERT_WEBHOOK", hook.url)
    assert cli_main(["--config", str(BASE), "notify-test"]) == 0
    assert "test message" in hook.requests[0][1]["content"]
    hook.status = 404
    with pytest.raises(SystemExit, match="not sent"):
        cli_main(["--config", str(BASE), "notify-test"])
