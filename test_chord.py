import math
import random
import statistics as st

from chord import ChordNode, LookupFailed, Network, build_ring


def lookup_stats(net, nodes, n_lookups, rng):
    live = [n for n in nodes if n.alive]
    ok = wrong = failed = 0
    hops = []
    for _ in range(n_lookups):
        src = rng.choice(live)
        key = rng.randrange(1 << src.m)
        try:
            got, h = src.lookup(key)
            if got == net.true_successor(key):
                ok += 1
                hops.append(h)
            else:
                wrong += 1
        except LookupFailed:
            failed += 1
    return ok, wrong, failed, (st.mean(hops) if hops else float("nan"))


def main():
    rng = random.Random(7)

    print("1. Ring construction and lookup path length")
    for n in (16, 64, 256):
        net = Network()
        nodes = build_ring(net, n, seed=1)
        assert net.ring_ok(), f"ring not consistent for n={n}"
        ok, wrong, failed, hops = lookup_stats(net, nodes, 500, rng)
        print(f"   n={n:4d}  ring_ok=True  lookups correct={ok}/500  mean hops={hops:.2f}  (0.5*log2 n = {0.5 * math.log2(n):.2f})")
        assert ok == 500

    print("2. Key storage and migration on join")
    net = Network()
    nodes = build_ring(net, 40, seed=2)
    for i in range(300):
        nodes[i % len(nodes)].put(f"frame-{i}", i)
    for k in range(10):
        nn = ChordNode(f"late-{k}", net)
        nn.join(nodes[0].id)
        nodes.append(nn)
        net.run(2, rng=rng)
    lost = sum(1 for i in range(300) if nodes[0].get(f"frame-{i}") != i)
    print(f"   300 keys stored, 10 nodes joined afterwards, keys unreachable: {lost}")
    assert lost == 0


    print("3. Graceful departure")
    for n in rng.sample(nodes[1:], 8):
        n.leave()
    net.run(3, rng=rng)
    lost = sum(1 for i in range(300) if nodes[0].get(f"frame-{i}") != i)
    print(f"   8 nodes left gracefully, ring_ok={net.ring_ok()}, keys unreachable: {lost}")
    assert net.ring_ok() and lost == 0

    print("4. Abrupt failure (no hand-over)")
    for r in (3, 1):
        net = Network()
        nodes = build_ring(net, 60, r=r, seed=3)
        for i in range(300):
            nodes[i % len(nodes)].put(f"frame-{i}", i)
        victims = rng.sample(nodes[1:], 12)
        for v in victims:
            v.fail()
        rounds = 0
        while not net.ring_ok() and rounds < 30:
            net.run(1, rng=rng)
            rounds += 1
        live = [n for n in nodes if n.alive]
        ok, wrong, failed, hops = lookup_stats(net, nodes, 300, rng)
        lost = sum(1 for i in range(300) if _safe_get(live[0], f"frame-{i}") != i)
        print(f"   r={r}: 12/60 nodes failed -> ring repaired={net.ring_ok()} after {rounds} rounds; "
              f"lookups ok={ok}/300 failed={failed}; keys lost={lost}/300")

    print("5. Eligible-peer search (+/-50 via bucketed keys)")
    net = Network()
    nodes = build_ring(net, 80, seed=4)
    scores = {n.id: rng.gauss(1000, 250) for n in nodes}
    for n in nodes:
        n.publish_peer(scores[n.id], {"backend": "OPTIX"})
    req = nodes[5]
    for s in (400.0, 1000.0, 1337.0):
        found = req.find_eligible(s)
        truth = {i for i, v in scores.items() if abs(v - s) <= 50 and i != req.id}
        print(f"   requestor score {s:7.1f}: found {len(found):2d}, brute force {len(truth):2d}, match={set(found) == truth}")
        assert set(found) == truth

    print("6. Message costs (isolated)")
    for n in (16, 64, 256):
        net = Network()
        nodes = build_ring(net, n, seed=5)
        newcomer = ChordNode("measured-join", net)
        before = net.messages
        newcomer.join(nodes[0].id)
        j1 = net.messages - before
        before = net.messages
        newcomer.stabilize()
        newcomer.fix_fingers(newcomer.m)
        j2 = net.messages - before
        before = net.messages
        for node in nodes:
            node.check_predecessor()
            node.stabilize()
            node.fix_fingers(1)
        maint = (net.messages - before) / n
        before = net.messages
        for _ in range(200):
            rng.choice(nodes).lookup(rng.randrange(1 << 32))
        print(f"   n={n:4d}: join() = {j1} msgs; newcomer builds its fingers = {j2} msgs; "
              f"maintenance = {maint:.1f} msgs/node/period; lookup = {(net.messages - before) / 200:.1f} msgs")
    print("\nAll checks passed.")


def _safe_get(node, key):
    try:
        return node.get(key)
    except LookupFailed:
        return None


if __name__ == "__main__":
    main()
