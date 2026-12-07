import random

from chord import H, Network, NodeDown
from kademlia import KadNode, BUCKET_WIDTH, REFRESH_INTERVAL, K
from ring_scenario_v4 import Peer, assign_backends, dims_of, ground_truth, sample_job, RESIDENTS, VISITORS

TICKS = 200


def ideal_k_closest(net, key, k=K):
    live = [n.id for n in net.nodes.values() if n.alive]
    return sorted(live, key=lambda x: x ^ key)[:k]


def run_with_breakpoints(seed, breakpoint_ticks):
    rng = random.Random(seed)
    net = Network()

    backend_assignment = assign_backends(RESIDENTS + VISITORS, rng)
    peers = [Peer(i, "resident", rng, backend_assignment[i]) for i in range(RESIDENTS)]
    peers += [Peer(RESIDENTS + i, "visitor", rng, backend_assignment[RESIDENTS + i]) for i in range(VISITORS)]

    bootstrap = None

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

            inspecting = tick in breakpoint_ticks
            if inspecting:
                print(f"\n=== tick={tick} requester=idx{requester.idx} query={job_dims} score={job_score} ===")
                truth = ground_truth(peers, requester.node.id, job_dims, job_score, BUCKET_WIDTH, tick)
                print(f"ground truth peer ids: {truth}")
                for p in peers:
                    if p.node is not None and p.node.id in truth:
                        print(f"  -> truth peer idx={p.idx} kind={p.kind} node_id={p.node.id} "
                              f"join={p.join_tick} leave={p.leave_tick}")
                for dim, value in job_dims.items():
                    key = H(f"{dim}:{value}", 32)
                    ideal = ideal_k_closest(net, key)
                    holders = [nid for nid in ideal if key in net.nodes[nid].store
                               and any(pid in truth for pid in net.nodes[nid].store[key])]
                    print(f"  key H('{dim}:{value}'): ideal k-closest={ideal}")
                    print(f"    of those, nodes ACTUALLY HOLDING a truth-peer entry: {holders}")

                calls = []
                original_find_node = KadNode.find_node

                def recording_find_node(self, target, _orig=original_find_node):
                    result = _orig(self, target)
                    calls.append((target, list(result)))
                    return result

                KadNode.find_node = recording_find_node

            try:
                found = requester.node.find_eligible(job_dims, job_score)
            except NodeDown:
                found = {}
            finally:
                if inspecting:
                    KadNode.find_node = original_find_node

            if inspecting:
                print(f"  find_eligible's internal find_node() calls:")
                for target, result in calls:
                    print(f"    target_key={target} -> reached {result}")
                print(f"  actual find_eligible result: {found}  (truth={truth})")
                print(f"  MATCH: {set(found.keys()) == truth}")

    return peers


if __name__ == "__main__":
    run_with_breakpoints(seed=7, breakpoint_ticks={55, 69, 181})
