import hashlib
import bisect
import random

M_DEFAULT = 32          # identifier bits (SHA-256 truncated)
BUCKET_WIDTH = 50       # eligibility window for score-based lookups


def H(text, m=M_DEFAULT):
    return int.from_bytes(hashlib.sha256(text.encode()).digest(), "big") % (1 << m)


def in_open(x, a, b):
    if a < b:
        return a < x < b
    if a > b:
        return x > a or x < b
    return x != a


def in_half(x, a, b):
    if a < b:
        return a < x <= b
    if a > b:
        return x > a or x <= b
    return True


class NodeDown(Exception):
    pass


class LookupFailed(Exception):
    pass


class Network:

    def __init__(self):
        self.nodes = {}
        self.messages = 0

    def call(self, to, method, *args):
        node = self.nodes.get(to)
        if node is None or not node.alive:
            self.messages += 1
            raise NodeDown(to)
        self.messages += 1
        return getattr(node, "rpc_" + method)(*args)

    def alive_ids(self):
        return sorted(i for i, n in self.nodes.items() if n.alive)

    def run(self, rounds=1, fingers_per_round=None, rng=None):
        for _ in range(rounds):
            ids = self.alive_ids()
            if rng:
                rng.shuffle(ids)
            for i in ids:
                n = self.nodes[i]
                if not n.alive:
                    continue
                n.check_predecessor()
                n.stabilize()
                n.fix_fingers(fingers_per_round or n.m)

    def ring_ok(self):
        live = self.alive_ids()
        if len(live) == 1:
            return True
        for k, i in enumerate(live):
            n = self.nodes[i]
            if n.successors[0] != live[(k + 1) % len(live)] or n.predecessor != live[k - 1]:
                return False
        return True

    def true_successor(self, key):
        live = self.alive_ids()
        return live[bisect.bisect_left(live, key) % len(live)]


class ChordNode:
    def __init__(self, name, net, m=M_DEFAULT, r=3):
        self.name, self.net, self.m, self.r = name, net, m, r
        self.id = H(name, m)
        if self.id in net.nodes:
            raise ValueError(f"ID collision for {name}")
        self.successors = [self.id]           
        self.predecessor = None
        self.finger = [self.id] * m
        self.store = {}                      
        self._next = 0
        self.alive = True
        net.nodes[self.id] = self

    # helpers
    def _call(self, to, method, *args):
        if to == self.id:
            return getattr(self, "rpc_" + method)(*args)
        return self.net.call(to, method, *args)

    def _alive(self, x):
        if x == self.id:
            return True
        try:
            self.net.call(x, "ping")
            return True
        except NodeDown:
            return False

    def _live_successor(self):
        for idx, s in enumerate(self.successors):
            if self._alive(s):
                self.successors = self.successors[idx:]
                return s
        return None

    # RPC handlers
    def rpc_ping(self):
        return True

    def rpc_get_predecessor(self):
        return self.predecessor

    def rpc_get_successor_list(self):
        return list(self.successors)

    def rpc_find_step(self, key):
        s = self._live_successor()
        if s is None:
            raise LookupFailed(f"{self.name}: no live successor")
        if in_half(key, self.id, s):
            return ("done", s)
        cands = []
        for f in reversed(self.finger):
            if in_open(f, self.id, key) and f not in cands:
                cands.append(f)
        if s not in cands:
            cands.append(s)
        return ("next", cands)

    def rpc_lookup_for(self, key):
        return self.lookup(key)

    def rpc_notify(self, n):
        if n == self.id:
            return {}
        if self.predecessor is None or in_open(n, self.predecessor, self.id):
            self.predecessor = n
            moved = {k: v for k, v in self.store.items() if not in_half(k, n, self.id)}
            for k in moved:
                del self.store[k]
            return moved
        return {}

    def rpc_absorb(self, items):
        self.store.update(items)

    def rpc_set_predecessor(self, p):
        self.predecessor = p

    def rpc_set_successor(self, s, old):
        self.successors = [s] + [x for x in self.successors if x not in (s, old)][: self.r - 1]

    def rpc_store_merge(self, kid, subkey, value):
        self.store.setdefault(kid, {})[subkey] = value

    def rpc_store_get(self, kid):
        return dict(self.store.get(kid, {}))

    def rpc_store_put(self, kid, value):
        self.store[kid] = value

    def rpc_store_fetch(self, kid):
        return self.store.get(kid)

    def rpc_store_remove(self, kid, subkey):
        self.store.get(kid, {}).pop(subkey, None)

    # Chord protocol
    def lookup(self, key):
        kind, val = self.rpc_find_step(key)
        hops = 0
        for _ in range(8 * self.m):
            if kind == "done":
                return val, hops
            for c in val:
                try:
                    kind, val = self._call(c, "find_step", key)
                except NodeDown:
                    continue
                hops += 1
                break
            else:
                raise LookupFailed(f"{self.name}: no reachable next hop for {key}")
        raise LookupFailed("hop limit exceeded")

    def join(self, bootstrap_id):
        self.predecessor = None
        s, _ = self._call(bootstrap_id, "lookup_for", self.id)
        self.successors = [s]
        self.finger = [s] * self.m
        self.store.update(self._call(s, "notify", self.id))

    def stabilize(self):
        s = self._live_successor()
        if s is None:
            return
        x = self._call(s, "get_predecessor")
        if x is not None and x != self.id and in_open(x, self.id, s) and self._alive(x):
            s = x
        lst = self._call(s, "get_successor_list")
        new = [s]
        for y in lst:
            if y != self.id and y not in new:
                new.append(y)
        self.successors = new[: self.r]
        if s != self.id:
            self.store.update(self._call(s, "notify", self.id))

    def fix_fingers(self, count=1):
        for _ in range(count):
            i = self._next
            try:
                self.finger[i], _ = self.lookup((self.id + (1 << i)) % (1 << self.m))
            except LookupFailed:
                pass
            self._next = (i + 1) % self.m

    def check_predecessor(self):
        if self.predecessor is not None and not self._alive(self.predecessor):
            self.predecessor = None

    def leave(self):
        s, p = self._live_successor(), self.predecessor
        if s is not None and s != self.id:
            self._call(s, "absorb", self.store)
            self._call(s, "set_predecessor", p if (p is not None and p != self.id) else None)
            if p is not None and p != self.id and self._alive(p):
                self._call(p, "set_successor", s, self.id)
        self.alive = False

    def fail(self):
        self.alive = False

    # key/value API
    def put(self, key_text, value):
        kid = H(key_text, self.m)
        owner, _ = self.lookup(kid)
        self._call(owner, "store_put", kid, value)

    def get(self, key_text):
        kid = H(key_text, self.m)
        owner, _ = self.lookup(kid)
        return self._call(owner, "store_fetch", kid)

    # inverted index over the DHT
    def _bucket_key(self, bucket):
        return H(f"bench:{bucket}", self.m)

    def publish_peer(self, score, meta=None):
        self._published_score = score
        b = int(score // BUCKET_WIDTH)
        owner, _ = self.lookup(self._bucket_key(b))
        self._call(owner, "store_merge", self._bucket_key(b), self.id, dict(score=score, **(meta or {})))

    def unpublish_peer(self):
        score = getattr(self, "_published_score", None)
        if score is None:
            return
        kid = self._bucket_key(int(score // BUCKET_WIDTH))
        owner, _ = self.lookup(kid)
        self._call(owner, "store_remove", kid, self.id)

    def find_eligible(self, score, tol=BUCKET_WIDTH):
        """Peers whose published score is within +/-tol of `score`."""
        found = {}
        for b in range(int((score - tol) // BUCKET_WIDTH), int((score + tol) // BUCKET_WIDTH) + 1):
            owner, _ = self.lookup(self._bucket_key(b))
            for pid, rec in self._call(owner, "store_get", self._bucket_key(b)).items():
                if pid != self.id and abs(rec["score"] - score) <= tol and self._alive(pid):
                    found[pid] = rec
        return found


def build_ring(net, n, m=M_DEFAULT, r=3, seed=0, settle_rounds=3):
    rng = random.Random(seed)
    bsp = ChordNode("BSP", net, m, r)
    nodes = [bsp]
    for i in range(1, n):
        node = ChordNode(f"peer-{seed}-{i}", net, m, r)
        node.join(bsp.id)
        nodes.append(node)
        net.run(1, fingers_per_round=2, rng=rng)
    net.run(settle_rounds, rng=rng)
    return nodes
