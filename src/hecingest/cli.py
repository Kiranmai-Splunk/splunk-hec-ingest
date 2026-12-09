"""hec-ingest [--once] — poll SOURCE_URL and forward to Splunk HEC."""
from __future__ import annotations

import argparse
import logging
import signal
import sys
import time

from .core import Config, ConfigError, HecError, run_once

log = logging.getLogger("hecingest")
_stop = False


def _handle(sig, _frame):
    global _stop
    log.info("signal %s received; stopping after current cycle", sig)
    _stop = True


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="hec-ingest", description=__doc__)
    p.add_argument("--once", action="store_true", help="run a single poll cycle and exit")
    p.add_argument("--log-level", default="INFO")
    a = p.parse_args(argv)
    logging.basicConfig(level=a.log_level.upper(),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        cfg = Config.from_env()
    except ConfigError as e:
        log.error("%s", e)
        return 2
    log.info("starting with %r", cfg)
    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    while True:
        try:
            run_once(cfg)
        except HecError as e:
            log.error("%s", e)
            if a.once:
                return 1
        except Exception:  # keep the poller alive; log with traceback
            log.exception("poll cycle failed")
            if a.once:
                return 1
        if a.once or _stop:
            return 0
        for _ in range(cfg.poll_seconds):
            if _stop:
                return 0
            time.sleep(1)


if __name__ == "__main__":
    sys.exit(main())
