import argparse
import csv
import math
import os
import random
import statistics as st
import sys
from collections import Counter

from chord import BUCKET_WIDTH, ChordNode, H, LookupFailed, Network

M = 32
S_REQ = 1000.0
SCENE = dict(frames=10, frame_s=300.0, load_s=180.0)
TICK_S = 300.0
MISSED_PINGS = 3
WINDOW = 50.0
SCORE_SIGMA = 0.3


def make_plan(seed, n_res, n_vis, stagger, abrupt_every):
    rng = random.Random(seed)
    plan = []
    for i in range(n_res):
        plan.append(dict(name=f"resident-{seed}-{i}", role="resident", score=S_REQ * math.exp(rng.gauss(0, SCORE_SIGMA)),
                         join=i, leave=None, mode=None, requestor=(i == 1)))
    for i in range(n_vis):
        score = S_REQ * math.exp(rng.gauss(0, SCORE_SIGMA))
        v = score / S_REQ
        stay = math.ceil((SCENE["load_s"] + SCENE["frames"] * SCENE["frame_s"]) / v / TICK_S) + 1
        join = n_res + 2 + stagger * i
        mode = "abrupt" if abrupt_every and (i + 1) % abrupt_every == 0 else "graceful"
        plan.append(dict(name=f"visitor-{seed}-{i}", role="visitor", score=score, join=join, leave=join + stay, mode=mode, requestor=False))
    return plan


class Tee:

    def __init__(self, *streams):
        self.streams = streams

    def write(self, text):
        for s in self.streams:
            s.write(text)

    def flush(self):
        for s in self.streams:
            s.flush()


def locate_detail(net, pid, score, crashed_ids):
    kid = H(f"bench:{int(score // BUCKET_WIDTH)}", M)
    owner = net.true_successor(kid)
    live = [i for i, n in net.nodes.items() if n.alive and pid in n.store.get(kid, {})]
    dead = [i for i in crashed_ids if pid in net.nodes[i].store.get(kid, {})]
    if owner in live:
        cat = "on_owner"
    elif live:
        cat = "on_wrong_node"
    elif dead:
        cat = "lost_with_dead_node"
    else:
        cat = "never_stored"
    return cat, owner, live


def ring_relation(net, owner, holder):
    ids = net.alive_ids()
    k = ids.index(owner)
    if ids[(k + 1) % len(ids)] == holder:
        return "successor_of_owner"      
    if ids[k - 1] == holder:
        return "predecessor_of_owner"
    return "elsewhere"


def locate_record(net, pid, score, crashed_ids):
    kid = H(f"bench:{int(score // BUCKET_WIDTH)}", M)
    owner = net.true_successor(kid)
    live = [i for i, n in net.nodes.items() if n.alive and pid in n.store.get(kid, {})]
    dead = [i for i in crashed_ids if pid in net.nodes[i].store.get(kid, {})]
    if owner in live:
        return "on_owner"             
    if live:
        return "on_wrong_node"        
    if dead:
        return "lost_with_dead_node"  
    return "never_stored"             


def run(args):
    plan = make_plan(args.seed, args.residents, args.visitors, args.stagger, args.abrupt_every)
    rng = random.Random(args.seed + 1000)
    net = Network()
    end_tick = max(p["leave"] for p in plan if p["leave"]) + args.tail

    nodes, score_of = {}, {}
    bsp = requestor = None
    expected = {}
    jobs = {} 
    put_failures = 0
    rows, abrupt_ticks = [], []
    pub_info = {}
    join_of = {p["name"]: p["join"] for p in plan}
    name_of, crashed_ids, pending, err_rows = {}, set(), [], []

    def publish(node, p):
        try:
            node.publish_peer(p["score"], {"role": p["role"]})
            pub_info[node.id] = dict(tick=tick, ring_ok=net.ring_ok())
        except LookupFailed:
            pass

    def safe_put(node, key, value):
        nonlocal put_failures
        try:
            node.put(key, value)
            expected[key] = value
        except LookupFailed:
            put_failures += 1

    for tick in range(end_tick + 1):
        msg0 = net.messages

        for p in [p for p in plan if p["join"] == tick]:
            node = ChordNode(p["name"], net, M, args.r)
            nodes[p["name"]] = node
            score_of[node.id] = p["score"]
            name_of[node.id] = p["name"]
            if bsp is None:
                bsp = node
            else:
                node.join(bsp.id)
            if p["requestor"]:
                requestor = node 
            if args.publish_delay == 0:
                publish(node, p)
            else:
                pending.append((tick + args.publish_delay, node, p))
            if p["role"] == "visitor" and requestor is not None:
                key = f"job:{p['name']}"
                safe_put(requestor, key, dict(peer=node.id, status="running", frames=SCENE["frames"], start=tick))
                jobs[key] = dict(peer=node, misses=0)

        for due, node, p in [x for x in pending if x[0] == tick]:
            if node.alive:
                publish(node, p)
        pending[:] = [x for x in pending if x[0] > tick]
        if args.refresh_every and tick > 0 and tick % args.refresh_every == 0:
            for p in plan:
                node = nodes.get(p["name"])
                if node is not None and node.alive and not any(x[1] is node for x in pending):
                    publish(node, p)

        for p in [p for p in plan if p["leave"] == tick]:
            node = nodes[p["name"]]
            if p["mode"] == "graceful":
                try:
                    safe_put(node, f"job:{p['name']}", dict(peer=node.id, status="done", frames=SCENE["frames"], end=tick))
                    node.unpublish_peer()
                except LookupFailed:
                    pass
                node.leave()
            else:
                node.fail()
                crashed_ids.add(node.id)
                abrupt_ticks.append(tick)

        for key, j in jobs.items():
            if expected.get(key, {}).get("status") != "running":
                continue
            if requestor._alive(j["peer"].id):
                j["misses"] = 0
            else:
                j["misses"] += 1
                if j["misses"] >= MISSED_PINGS:
                    safe_put(requestor, key, dict(peer=j["peer"].id, status="failed", detected=tick))

        net.run(1, fingers_per_round=args.fingers, rng=rng)
        protocol_msgs = net.messages - msg0

        live = [n for n in net.nodes.values() if n.alive]
        res_live = [nodes[p["name"]] for p in plan if p["role"] == "resident" and nodes.get(p["name"]) and nodes[p["name"]].alive]
        vis_live = len(live) - len(res_live)

        ok = wrong = failed = 0
        hops = []
        for _ in range(args.probes):
            src, key = rng.choice(live), rng.randrange(1 << M)
            try:
                got, h = src.lookup(key)
                if got == net.true_successor(key):
                    ok += 1
                    hops.append(h)
                else:
                    wrong += 1
            except LookupFailed:
                failed += 1

        elig_ok = elig_n = 0
        if requestor is not None and requestor.alive:
            for r_node in res_live:
                if r_node is requestor:
                    continue
                c = score_of[r_node.id]
                truth = {n.id for n in live if n is not requestor and abs(score_of.get(n.id, 1e9) - c) <= WINDOW}
                try:
                    found = set(requestor.find_eligible(c, WINDOW))
                except LookupFailed:
                    found = None
                elig_n += 1
                elig_ok += int(found == truth)
                if found != truth:
                    got = found or set()
                    for i in sorted(truth - got):
                        cat, owner, holders = locate_detail(net, i, score_of[i], crashed_ids)
                        pub = pub_info.get(i, {})
                        err_rows.append(dict(tick=tick, center=name_of[r_node.id], center_score=round(c, 1),
                                             peer=name_of[i], peer_score=round(score_of[i], 1), category=cat,
                                             search_failed=int(found is None),
                                             owner=name_of[owner], owner_joined=join_of[name_of[owner]],
                                             holder=";".join(name_of[h] for h in holders),
                                             holder_relation=ring_relation(net, owner, holders[0]) if holders else "",
                                             published_at=pub.get("tick", ""), ring_ok_at_publish=pub.get("ring_ok", "")))
                    for i in sorted(got - truth):        # peers returned that should not have been
                        err_rows.append(dict(tick=tick, center=name_of[r_node.id], center_score=round(c, 1),
                                             peer=name_of.get(i, str(i)), peer_score=round(score_of.get(i, float("nan")), 1),
                                             category="extra", search_failed=0))

        rec_ok = 0
        for key, val in expected.items():
            try:
                rec_ok += int(requestor.get(key) == val)
            except LookupFailed:
                pass

        stale = [sum(1 for f in n.finger if not net.nodes[f].alive) / n.m for n in res_live]
        rows.append(dict(tick=tick, live=len(live), residents=len(res_live), visitors=vis_live, ring_ok=int(net.ring_ok()),
                         lookups_ok=ok, lookups_failed=failed, lookups_wrong=wrong,
                         mean_hops=round(st.mean(hops), 2) if hops else "",
                         eligible_correct=elig_ok, eligible_queries=elig_n,
                         records_ok=rec_ok, records_total=len(expected),
                         resident_stale_fingers=round(st.mean(stale), 3) if stale else "",
                         protocol_msgs=protocol_msgs))
    return plan, rows, expected, abrupt_ticks, put_failures, err_rows


def summarize(plan, rows, expected, abrupt_ticks, put_failures):
    print("\nPeer plan (tick = 5 min)")
    print(f"  {'name':18} {'role':9} {'score':>7} {'join':>5} {'leave':>6} {'how':>9}")
    for p in plan:
        print(f"  {p['name']:18} {p['role']:9} {p['score']:7.1f} {p['join']:5d} {str(p['leave'] or '-'):>6} {str(p['mode'] or 'stays'):>9}")

    n = len(rows)
    peak = max(r["live"] for r in rows)
    total_l = sum(r["lookups_ok"] + r["lookups_failed"] + r["lookups_wrong"] for r in rows)
    ok_l = sum(r["lookups_ok"] for r in rows)
    eq = sum(r["eligible_queries"] for r in rows)
    ec = sum(r["eligible_correct"] for r in rows)
    final = rows[-1]
    status = {}
    for v in expected.values():
        if isinstance(v, dict) and "status" in v:
            status[v["status"]] = status.get(v["status"], 0) + 1

    print("\nSummary")
    print(f"  ticks simulated                      : {n}  (= {n * 5 / 60:.1f} hours)")
    print(f"  peak concurrent peers                : {peak}")
    print(f"  ticks with a fully consistent ring   : {sum(r['ring_ok'] for r in rows)}/{n}")
    for t in abrupt_ticks:
        rec = next((r["tick"] - t for r in rows if r["tick"] >= t and r["ring_ok"]), None)
        print(f"  abrupt crash at tick {t:3d}: ring consistent again after {rec} tick(s)")
    print(f"  lookups correct                      : {ok_l}/{total_l} ({100 * ok_l / total_l:.1f}%)")
    print(f"  eligible-peer searches exactly right : {ec}/{eq} ({100 * ec / max(eq, 1):.1f}%)")
    print(f"  job records readable at the end      : {final['records_ok']}/{final['records_total']}   (status of last write: {status})")
    print(f"  failed job-record writes             : {put_failures}")
    print(f"  residents' stale fingers (final)     : {final['resident_stale_fingers']}  (max over run {max(r['resident_stale_fingers'] for r in rows if r['resident_stale_fingers'] != ''):.3f})")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--residents", type=int, default=8)
    ap.add_argument("--visitors", type=int, default=12)
    ap.add_argument("--stagger", type=int, default=1, help="ticks between visitor arrivals")
    ap.add_argument("--abrupt-every", type=int, default=4, help="every Nth visitor crashes instead of leaving (0 = none)")
    ap.add_argument("--r", type=int, default=3, help="successor-list size (1 = a single successor pointer, no self-repair)")
    ap.add_argument("--fingers", type=int, default=4, help="fingers refreshed per node per tick")
    ap.add_argument("--probes", type=int, default=30, help="random lookups per tick")
    ap.add_argument("--tail", type=int, default=15, help="ticks to keep running after the last departure")
    ap.add_argument("--publish-delay", type=int, default=0,
                    help="ticks to wait after joining before publishing the score (0 = publish immediately)")
    ap.add_argument("--refresh-every", type=int, default=0,
                    help="every N ticks all live peers re-publish their score record (0 = never)")
    ap.add_argument("--out", default="ring_scenario_v3")
    a = ap.parse_args()

    plan, rows, expected, abrupt, put_failures, err_rows = run(a)
    os.makedirs(a.out, exist_ok=True)
    txt_path = os.path.join(a.out, f"summary_seed{a.seed}.txt")
    txt = open(txt_path, "w")
    sys.stdout = Tee(sys.__stdout__, txt)
    path = os.path.join(a.out, f"ticks_seed{a.seed}.csv")
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    summarize(plan, rows, expected, abrupt, put_failures)
    print(f"\nper-tick data written to {path}")

    if err_rows:
        err_path = os.path.join(a.out, f"eligible_errors_seed{a.seed}.csv")
        with open(err_path, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(dict.fromkeys(k for r in err_rows for k in r)))
            w.writeheader()
            w.writerows(err_rows)
        print("\nWhy eligible-peer searches were wrong (one count per missing or extra peer per search):")
        first = {}
        for r in err_rows:
            first.setdefault(r["category"], r["tick"])
        for cat, count in Counter(r["category"] for r in err_rows).most_common():
            print(f"  {cat:22}: {count:4d}   (first seen at tick {first[cat]})")
        print(f"per-search detail written to {err_path}")

        wrong = [r for r in err_rows if r["category"] == "on_wrong_node"]
        if wrong:
            groups = {}
            for r in wrong:
                g = groups.setdefault((r["peer"], r["holder"]), dict(r, first=r["tick"], last=r["tick"]))
                g["last"] = r["tick"]
            print("\nMisplaced index records (the record exists, but not on the node that owns its key):")
            print(f"  {'peer':14} {'published':>9} {'ring ok?':>9} {'owner (joined)':>22} {'holder':>14} {'holder is':>20} {'seen ticks':>11}")
            for g in groups.values():
                owner_txt = f"{g['owner']} ({g['owner_joined']})"
                print(f"  {g['peer']:14} {str(g['published_at']):>9} {str(g['ring_ok_at_publish']):>9} "
                      f"{owner_txt:>22} {g['holder']:>14} {g['holder_relation']:>20} "
                      f"{str(g['first']) + '-' + str(g['last']):>11}")
    else:
        print("\nNo wrong eligible-peer searches.")

    sys.stdout = sys.__stdout__
    txt.close()
    print(f"\nThis summary was also saved to {txt_path}")


if __name__ == "__main__":
    main()
