# Gossip and quorum key-value simulator

Five replicas use configurable Gifford `NR`/`NW` thresholds and resolve reads using the highest version in the read quorum. Writes and deletes are assigned a monotonically increasing cluster version and applied to a write quorum. Deletes are represented by versioned tombstones. A background worker performs random-peer push-pull anti-entropy every two seconds; `converge()` provides deterministic accelerated rounds for tests.

Run `python gossip_kv.py`; install pytest with `python -m pip install -r requirements.txt` and run `python -m pytest -q`.
