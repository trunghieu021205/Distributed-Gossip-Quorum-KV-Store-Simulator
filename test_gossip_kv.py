from gossip_kv import GossipCluster


def test_quorum_read_uses_highest_version_and_tombstones_survive_gossip():
    cluster = GossipCluster(rng=__import__("random").Random(10))
    first = cluster.write("key", "old")
    second = cluster.write("key", "new")
    assert second > first
    cluster.converge()
    assert cluster.read("key") == "new"

    deletion = cluster.delete("key")
    assert deletion > second
    cluster.converge()
    assert cluster.read("key") is None
    assert all(replica.data["key"]["is_tombstone"] for replica in cluster.replicas)


def test_quorum_configuration_enforces_gifford_rules():
    import pytest

    with pytest.raises(ValueError):
        GossipCluster(nr=2, nw=2)
    with pytest.raises(ValueError):
        GossipCluster(nr=3, nw=2)
