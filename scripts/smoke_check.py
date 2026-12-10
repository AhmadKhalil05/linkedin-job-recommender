"""Read-only check of the configured local services and persisted pipeline outputs."""

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bson import json_util
from pymongo.errors import PyMongoError

from frontend.repository import get_repository
from scripts.pipeline import Manager


def main():
    manager = Manager()
    result = {"read_only": True, "managed_processes": manager.status()}
    ready = True
    try:
        manager.readiness()
        result["services"] = "MongoDB ping and Kafka TCP succeeded; inspect stream progress for topic/protocol health."
    except RuntimeError as error:
        ready = False
        result["services"] = str(error)
    try:
        repo = get_repository()
        repo.ping()
        result["pipeline"] = repo.pipeline_status()
        result["market_totals"] = repo.live_market()["totals"]
        result["quality"] = repo.quality()
    except PyMongoError:
        ready = False
        result["database"] = "MongoDB check failed. Verify the configured URI and database."
    print(json_util.dumps(result, indent=2))
    return 0 if ready else 1


if __name__ == "__main__":
    raise SystemExit(main())
