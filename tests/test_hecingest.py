import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from hecingest.core import (Checkpoint, Config, ConfigError, HecClient, HecError,
                            batches, extract_records, parse_time, run_once, to_hec_events)

SAMPLE = json.loads((Path(__file__).resolve().parents[1] / "samples" / "health_response.json").read_text())


class FakeHec:
    """Tiny HEC stand-in: replies with queued status codes, records bodies."""

    def __init__(self, statuses):
        self.statuses = list(statuses)
        self.bodies, self.auth = [], []
        fake = self

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                n = int(self.headers["Content-Length"])
                fake.bodies.append(self.rfile.read(n).decode())
                fake.auth.append(self.headers["Authorization"])
                code = fake.statuses.pop(0) if fake.statuses else 200
                payload = b'{"text":"Success","code":0}' if code == 200 else b'{"text":"err"}'
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *a):
                pass

        self.srv = HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.srv.server_port}/services/collector/event"

    def close(self):
        self.srv.shutdown()


@pytest.fixture
def cfg(tmp_path):
    return Config(hec_url="http://unused", hec_token="test-token-not-real",
                  source_url="https://status.example/api", index="api_health",
                  sourcetype="svc:health:json", records_key="services",
                  time_field="checked_at", batch_size=2,
                  checkpoint_file=str(tmp_path / "cp.json"), max_retries=3)


def test_config_requires_env():
    with pytest.raises(ConfigError):
        Config.from_env({"HEC_URL": "https://x"})


def test_config_repr_hides_token():
    c = Config.from_env({"HEC_URL": "https://h", "HEC_TOKEN": "s3cret", "SOURCE_URL": "https://s"})
    assert "s3cret" not in repr(c)


def test_transform_and_time():
    recs = extract_records(SAMPLE, "services")
    assert len(recs) == 3
    c = Config("https://h", "t", "https://s", time_field="checked_at")
    evs = to_hec_events(recs, c)
    assert evs[0]["time"] == parse_time("2026-11-02T14:00:00Z")
    assert evs[1]["event"]["status"] == "DEGRADED"


def test_batches():
    assert [len(b) for b in batches(list(range(5)), 2)] == [2, 2, 1]


def test_retry_then_success(cfg):
    hec = FakeHec([503, 200, 200])
    cfg.hec_url = hec.url
    sleeps = []
    sent = run_once(cfg, fetch=lambda url, verify: SAMPLE,
                    client=HecClient(cfg, sleep=sleeps.append))
    hec.close()
    assert sent == 3
    assert len(sleeps) == 1                      # one back-off after the 503
    assert hec.auth[0] == "Splunk test-token-not-real"
    first_line = json.loads(hec.bodies[-1].splitlines()[0])
    assert first_line["index"] == "api_health"


def test_no_retry_on_auth_failure(cfg):
    hec = FakeHec([403])
    cfg.hec_url = hec.url
    with pytest.raises(HecError, match="403"):
        run_once(cfg, fetch=lambda url, verify: SAMPLE,
                 client=HecClient(cfg, sleep=lambda s: None))
    hec.close()
    assert len(hec.bodies) == 1


def test_gives_up_after_max_retries(cfg):
    hec = FakeHec([503, 503, 503])
    cfg.hec_url = hec.url
    with pytest.raises(HecError, match="giving up"):
        run_once(cfg, fetch=lambda url, verify: SAMPLE,
                 client=HecClient(cfg, sleep=lambda s: None))
    hec.close()


def test_checkpoint_prevents_duplicates(cfg):
    hec = FakeHec([])
    cfg.hec_url = hec.url
    client = HecClient(cfg, sleep=lambda s: None)
    assert run_once(cfg, fetch=lambda u, verify: SAMPLE, client=client) == 3
    # same payload again after "restart": nothing new to send
    assert run_once(cfg, fetch=lambda u, verify: SAMPLE, client=client,
                    checkpoint=Checkpoint(cfg.checkpoint_file)) == 0
    hec.close()


def test_corrupt_checkpoint_is_ignored(tmp_path):
    p = tmp_path / "cp.json"
    p.write_text("not json")
    assert Checkpoint(str(p)).last_epoch == 0.0
