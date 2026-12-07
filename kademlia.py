import random

from chord import H, Network, NodeDown, LookupFailed

M = 32
K = 8
ALPHA = 3
BUCKET_WIDTH = 50
REFRESH_INTERVAL = 6
TTL_TICKS = 2 * REFRESH_INTERVAL + 1


class KadNode:
    def __init__(self, name, net, m=M, k=K, alpha=ALPHA):
        self.name, self.net, self.m, self.k, self.alpha = name, net, m, k, alpha
        self.id = H(name, m)
        if self.id in net.nodes:
            raise ValueError(f"ID collision for {name}")
        self.buckets = [[] for _ in range(m)]
        self.store = {}
        self.alive = True
        net.nodes[self.id] = self

    def _call(self, to, method, *args):
        if to == self.id:
            return getattr(self, "rpc_" + method)(*args)
        return self.net.call(to, method, *args)

    def _alive(self, pid):
        if pid == self.id:
            return True
        try:
            self.net.call(pid, "ping")
            return True
        except NodeDown:
            return False

    # routing table (k-buckets)
    def _bucket_index(self, other_id):
        return (self.id ^ other_id).bit_length() - 1

    def _touch(self, other_id):
        if other_id == self.id:
            return
        bucket = self.buckets[self._bucket_index(other_id)]
        if other_id in bucket:
            bucket.remove(other_id)
            bucket.append(other_id)
        elif len(bucket) < self.k:
            bucket.append(other_id)
        else:
            lru = bucket[0]
            try:
                self.net.call(lru, "ping")
            except NodeDown:
                bucket.pop(0)
                bucket.append(other_id)

    # RPC handlers
    def rpc_ping(self):
        return True

    def rpc_find_node(self, target, asker=None):
        if asker is not None:
            self._touch(asker)
        all_contacts = [c for bucket in self.buckets for c in bucket]
        return sorted(all_contacts, key=lambda x: x ^ target)[: self.k]

    def rpc_store(self, key, peer_id, value, tick):
        self.store.setdefault(key, {})[peer_id] = (value, tick)

    def rpc_fetch(self, key):
        return dict(self.store.get(key, {}))

    # client-side Kademlia operations
    def find_node(self, target):
        shortlist = sorted(set(c for b in self.buckets for c in b) | {self.id}, key=lambda x: x ^ target)[: self.k]
        queried, improved = set(), True
        while improved:
            improved = False
            batch = [c for c in shortlist if c not in queried][: self.alpha]
            if not batch:
                break
            for c in batch:
                queried.add(c)
                try:
                    result = self._call(c, "find_node", target, self.id)
                except NodeDown:
                    shortlist = [x for x in shortlist if x != c]
                    continue
                closest_before = shortlist[0] if shortlist else None
                shortlist = sorted(set(shortlist) | set(result), key=lambda x: x ^ target)[: self.k]
                if shortlist and shortlist[0] != closest_before:
                    improved = True
        return shortlist

    def join(self, bootstrap_id):
        self._touch(bootstrap_id)
        self.find_node(self.id)

    def publish(self, score, tick, classifications=None):
        self._score, self._classifications = score, dict(classifications or {})
        for dim, value in self._classifications.items():
            key = H(f"{dim}:{value}", self.m)
            for n in self.find_node(key):
                try:
                    self._call(n, "store", key, self.id, {"dim": dim, "value": value, "score": score}, tick)
                except NodeDown:
                    continue

    def refresh(self, tick):
        if self.alive and hasattr(self, "_score"):
            self.publish(self._score, tick, self._classifications)

    def expire(self, tick):
        for key, entries in list(self.store.items()):
            for pid, (_, last_tick) in list(entries.items()):
                if tick - last_tick > TTL_TICKS:
                    del entries[pid]
            if not entries:
                del self.store[key]

    def find_eligible(self, dims, score, tol=BUCKET_WIDTH):
        values = {}
        id_sets = []
        for dim, value in dims.items():
            key = H(f"{dim}:{value}", self.m)
            matched_this_dim = set()
            for n in self.find_node(key):
                try:
                    entries = self._call(n, "fetch", key)
                except NodeDown:
                    continue
                for pid, (val, _) in entries.items():
                    if pid == self.id:
                        continue
                    values[pid] = val
                    if val.get("dim") == dim and val.get("value") == value:
                        matched_this_dim.add(pid)
            id_sets.append(matched_this_dim)
        matched = set.intersection(*id_sets) if id_sets else set(values)
        in_window = {pid for pid in matched if abs(values[pid]["score"] - score) <= tol}
        return {pid: values[pid] for pid in in_window if self._alive(pid)}


def build_network(net, n, seed=0):
    rng = random.Random(seed)
    nodes = [KadNode(f"kad-{seed}-0", net)]
    for i in range(1, n):
        node = KadNode(f"kad-{seed}-{i}", net)
        node.join(rng.choice(nodes).id)
        nodes.append(node)
    return nodes
