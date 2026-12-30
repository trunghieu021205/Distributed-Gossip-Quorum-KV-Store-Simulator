import copy
import random
import threading
import time


class Replica:
    def __init__(self, name):
        self.name = name
        self.data = {}
        self.lock = threading.RLock()

    def apply(self, key, record):
        with self.lock:
            current = self.data.get(key)
            if current is None or record["version"] > current["version"]:
                self.data[key] = copy.deepcopy(record)

    def push_pull(self, peer):
        first, second = sorted((self, peer), key=lambda replica: replica.name)
        with first.lock:
            with second.lock:
                keys = set(self.data) | set(peer.data)
                for key in keys:
                    own = self.data.get(key)
                    other = peer.data.get(key)
                    if own is None:
                        winner = other
                    elif other is None or own["version"] >= other["version"]:
                        winner = own
                    else:
                        winner = other
                    if winner is not None:
                        self.data[key] = copy.deepcopy(winner)
                        peer.data[key] = copy.deepcopy(winner)


class GossipCluster:
    def __init__(self, nr=3, nw=3, gossip_interval=2.0, rng=None):
        if not 1 <= nr <= 5 or not 1 <= nw <= 5:
            raise ValueError("NR and NW must be in [1, 5]")
        if nr + nw <= 5 or nw <= 2.5:
            raise ValueError("quorums must satisfy NR + NW > 5 and NW > 5/2")
        self.nr, self.nw = nr, nw
        self.replicas = [Replica(f"S{i}") for i in range(1, 6)]
        self.gossip_interval = gossip_interval
        self.rng = rng or random.Random()
        self._version = 0
        self._version_lock = threading.Lock()
        self._stop = threading.Event()
        self._gossip_thread = None

    def _next_version(self):
        with self._version_lock:
            self._version += 1
            return self._version

    def write(self, key, value):
        version = self._next_version()
        record = {"value": value, "version": version, "is_tombstone": False}
        targets = self.rng.sample(self.replicas, self.nw)
        for replica in targets:
            replica.apply(key, record)
        return version

    def delete(self, key):
        version = self._next_version()
        tombstone = {"value": None, "version": version, "is_tombstone": True}
        for replica in self.rng.sample(self.replicas, self.nw):
            replica.apply(key, tombstone)
        return version

    def read_record(self, key):
        observed = []
        for replica in self.rng.sample(self.replicas, self.nr):
            with replica.lock:
                record = replica.data.get(key)
                if record is not None:
                    observed.append(copy.deepcopy(record))
        if not observed:
            return None
        winner = max(observed, key=lambda record: record["version"])
        for replica in self.replicas:
            with replica.lock:
                if key in replica.data and replica.data[key]["version"] < winner["version"]:
                    replica.data[key] = copy.deepcopy(winner)
        return winner

    def read(self, key):
        record = self.read_record(key)
        if record is None or record["is_tombstone"]:
            return None
        return record["value"]

    def gossip_once(self):
        left, right = self.rng.sample(self.replicas, 2)
        left.push_pull(right)
        return left.name, right.name

    def converge(self, rounds=30):
        for _ in range(rounds):
            self.gossip_once()

    def start_gossip(self):
        if self._gossip_thread and self._gossip_thread.is_alive():
            return

        def run():
            while not self._stop.wait(self.gossip_interval):
                self.gossip_once()

        self._gossip_thread = threading.Thread(target=run, daemon=True)
        self._gossip_thread.start()

    def stop_gossip(self):
        self._stop.set()
        if self._gossip_thread:
            self._gossip_thread.join(timeout=self.gossip_interval + 1)


if __name__ == "__main__":
    cluster = GossipCluster()
    cluster.write("city", "Hanoi")
    cluster.start_gossip()
    time.sleep(2.1)
    cluster.stop_gossip()
    cluster.converge()
    print("highest-version read:", cluster.read("city"))
