import csv
import math
import random
import sys

from chord import Network, NodeDown
from kademlia import KadNode, BUCKET_WIDTH, REFRESH_INTERVAL

TICKS = 200
RESIDENTS = 20
VISITORS = 30
CRASH_EVERY = 4
SCORE_REF, SCORE_SPREAD = 1000, 150

BACKENDS = ["OPTIX", "CUDA", "HIP", "ONEAPI", "METAL"]
BACKEND_SIGMA = 1.6

VRAM_TIERS = {
    "OPTIX":  [(8, 0.45), (12, 0.30), (16, 0.17), (24, 0.08)],
    "CUDA":   [(6, 0.30), (8, 0.35), (12, 0.25), (16, 0.10)],
    "HIP":    [(8, 0.40), (16, 0.40), (20, 0.20)],
    "ONEAPI": [(8, 0.60), (12, 0.25), (16, 0.15)],
    "METAL":  [(16, 0.25), (24, 0.30), (32, 0.25), (48, 0.15), (64, 0.05)],
}


def backend_weights(sigma=BACKEND_SIGMA):
    raw = [math.exp(-0.5 * (rank / sigma) ** 2) for rank in range(len(BACKENDS))]
    total = sum(raw)
    return [w / total for w in raw]


def sample_backend(rng):
    return rng.choices(BACKENDS, weights=backend_weights(), k=1)[0]


def assign_backends(n, rng):
    if n < len(BACKENDS):
        raise ValueError(f"need at least {len(BACKENDS)} peers to guarantee one of each backend")
    remaining = n - len(BACKENDS)
    assignment = list(BACKENDS) + rng.choices(BACKENDS, weights=backend_weights(), k=remaining)
    rng.shuffle(assignment)
    return assignment


def sample_vram(rng, backend):
    tiers, weights = zip(*VRAM_TIERS[backend])
    return rng.choices(tiers, weights=weights, k=1)[0]


def sample_score(rng):
    return max(1, int(rng.gauss(SCORE_REF, SCORE_SPREAD)))


def sample_job(rng):
    backend = sample_backend(rng)
    vram = sample_vram(rng, backend)
    return {"backend": backend, "vram_tier": vram}, sample_score(rng)


class Peer:
    def __init__(self, idx, kind, rng, backend):
        self.idx = idx
        self.kind = kind
        self.backend = backend
        self.vram = sample_vram(rng, self.backend)
        self.score = sample_score(rng)
        self.node = None
        if kind == "resident":
            self.join_tick, self.leave_tick, self.crashes = 0, None, False
        else:
            self.join_tick = rng.randint(1, TICKS - 20)
            self.leave_tick = self.join_tick + rng.randint(6, 18)
            self.crashes = (idx % CRASH_EVERY == 0)
        self.left = False


def dims_of(peer):
    return {"backend": peer.backend, "vram_tier": peer.vram}


def is_live(peer, tick):
    return peer.node is not None and peer.node.alive and not peer.left and peer.join_tick <= tick and (
        peer.leave_tick is None or tick < peer.leave_tick
    )


def ground_truth(peers, exclude_id, dims, score, tol, tick):
    return {
        p.node.id
        for p in peers
        if p.node is not None and p.node.id != exclude_id and is_live(p, tick)
        and p.backend == dims["backend"] and p.vram == dims["vram_tier"]
        and abs(p.score - score) <= tol
    }


def run(seed=0, out_prefix="ring_v4"):
    rng = random.Random(seed)
    net = Network()

    backend_assignment = assign_backends(RESIDENTS + VISITORS, rng)
    peers = [Peer(i, "resident", rng, backend_assignment[i]) for i in range(RESIDENTS)]
    peers += [Peer(RESIDENTS + i, "visitor", rng, backend_assignment[RESIDENTS + i]) for i in range(VISITORS)]

    bootstrap = None
    eligible_correct = eligible_queries = 0
    tick_rows, query_rows = [], []

    for tick in range(TICKS):
        for p in peers:
            if p.node is None and p.join_tick == tick:
                p.node = KadNode(f"peer-{seed}-{p.idx}", net)
                if bootstrap is None:
                    bootstrap = p.node
                else:
                    p.node.join(bootstrap.id)
                p.node.publish(p.score, tick, dims_of(p))

        if tick % REFRESH_INTERVAL == 0:
            for p in peers:
                if p.node is not None and p.node.alive:
                    p.node.refresh(tick)
                    p.node.expire(tick)

        for p in peers:
            if p.node is not None and p.node.alive and p.leave_tick == tick:
                p.node.alive = False
                p.left = True

        live_now = [p for p in peers if p.node is not None and p.node.alive]
        if live_now:
            requester = rng.choice(live_now)
            job_dims, job_score = sample_job(rng)
            truth = ground_truth(peers, requester.node.id, job_dims, job_score, BUCKET_WIDTH, tick)
            try:
                found = set(requester.node.find_eligible(job_dims, job_score).keys())
            except NodeDown:
                found = set()
            eligible_queries += 1
            matched = (found == truth)
            eligible_correct += matched
            query_rows.append({
                "tick": tick, "requester": requester.idx,
                "backend": job_dims["backend"], "vram_tier": job_dims["vram_tier"], "score": job_score,
                "truth_size": len(truth), "found_size": len(found), "match": matched,
            })

        tick_rows.append({
            "tick": tick,
            "alive_peers": sum(1 for p in peers if p.node is not None and p.node.alive),
            "messages": net.messages,
        })

    with open(f"{out_prefix}_peers_seed{seed}.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["idx", "kind", "backend", "vram_tier", "score",
                                          "join_tick", "leave_tick", "crashes"])
        w.writeheader()
        for p in peers:
            w.writerow({"idx": p.idx, "kind": p.kind, "backend": p.backend, "vram_tier": p.vram,
                        "score": p.score, "join_tick": p.join_tick, "leave_tick": p.leave_tick,
                        "crashes": p.crashes})

    with open(f"{out_prefix}_ticks_seed{seed}.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["tick", "alive_peers", "messages"])
        w.writeheader()
        w.writerows(tick_rows)

    with open(f"{out_prefix}_queries_seed{seed}.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["tick", "requester", "backend", "vram_tier", "score",
                                          "truth_size", "found_size", "match"])
        w.writeheader()
        w.writerows(query_rows)

    backend_counts = {b: sum(1 for p in peers if p.backend == b) for b in BACKENDS}
    print(f"seed={seed}  peers={len(peers)} (residents={RESIDENTS}, visitors={VISITORS})")
    print(f"backend counts: {backend_counts}")
    print(f"eligible-search accuracy: {eligible_correct}/{eligible_queries} "
          f"({100 * eligible_correct / eligible_queries:.1f}%)")
    print(f"total messages: {net.messages}")


if __name__ == "__main__":
    run(seed=int(sys.argv[1]) if len(sys.argv) > 1 else 0)
