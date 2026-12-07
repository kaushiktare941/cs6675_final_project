import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import random
import sys

from ring_scenario_v4 import Peer, BACKENDS, RESIDENTS, VISITORS, backend_weights, assign_backends

SEED = int(sys.argv[1]) if len(sys.argv) > 1 else 0


def build_population(seed):
    rng = random.Random(seed)
    backend_assignment = assign_backends(RESIDENTS + VISITORS, rng)
    peers = [Peer(i, "resident", rng, backend_assignment[i]) for i in range(RESIDENTS)]
    peers += [Peer(RESIDENTS + i, "visitor", rng, backend_assignment[RESIDENTS + i]) for i in range(VISITORS)]
    return peers


def main():
    peers = build_population(SEED)

    print(f"seed={SEED}  total peers={len(peers)}  residents={RESIDENTS}  visitors={VISITORS}")
    print()
    print("Target backend weights (half-normal, sigma=1.6):")
    for b, w in zip(BACKENDS, backend_weights()):
        print(f"  {b:7s} {w * 100:5.1f}%")
    print()

    backend_counts = {b: sum(1 for p in peers if p.backend == b) for b in BACKENDS}
    print("Realized backend counts (seed=%d, n=%d):" % (SEED, len(peers)))
    for b in BACKENDS:
        print(f"  {b:7s} {backend_counts[b]:3d}  ({100 * backend_counts[b] / len(peers):5.1f}%)")
    print()

    print("VRAM tier breakdown per backend:")
    vram_by_backend = {b: {} for b in BACKENDS}
    for p in peers:
        vram_by_backend[p.backend][p.vram] = vram_by_backend[p.backend].get(p.vram, 0) + 1
    for b in BACKENDS:
        tiers = sorted(vram_by_backend[b].items())
        tier_str = ", ".join(f"{gb}GB:{c}" for gb, c in tiers)
        print(f"  {b:7s} (n={backend_counts[b]:2d})  {tier_str if tier_str else '(none sampled)'}")
    print()

    scores = [p.score for p in peers]
    mean = sum(scores) / len(scores)
    var = sum((s - mean) ** 2 for s in scores) / len(scores)
    print(f"Score distribution: mean={mean:.1f}  stdev={var ** 0.5:.1f}  "
          f"min={min(scores)}  max={max(scores)}")
    print()

    visitor_jobs = [p.leave_tick - p.join_tick for p in peers if p.kind == "visitor"]
    crash_count = sum(1 for p in peers if p.kind == "visitor" and p.crashes)
    print(f"Visitor job length: mean={sum(visitor_jobs) / len(visitor_jobs):.1f} ticks  "
          f"min={min(visitor_jobs)}  max={max(visitor_jobs)}")
    print(f"Visitors departing as 'crash': {crash_count}/{VISITORS} "
          f"({100 * crash_count / VISITORS:.1f}%)")

    # figure
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.2))

    ax = axes[0]
    counts = [backend_counts[b] for b in BACKENDS]
    ax.bar(BACKENDS, counts, color="#4C72B0")
    for i, c in enumerate(counts):
        ax.text(i, c + 0.5, str(c), ha="center", fontsize=9)
    ax.set_title(f"Backend distribution (n={len(peers)}, seed={SEED})")
    ax.set_ylabel("peer count")

    ax = axes[1]
    all_tiers = sorted({p.vram for p in peers})
    bottom = [0] * len(BACKENDS)
    palette = ["#4C72B0", "#DD8452", "#55A868", "#C44E52", "#8172B2", "#937860",
               "#DA8BC3", "#8C8C8C", "#CCB974", "#64B5CD"]
    for ti, tier in enumerate(all_tiers):
        vals = [vram_by_backend[b].get(tier, 0) for b in BACKENDS]
        ax.bar(BACKENDS, vals, bottom=bottom, label=f"{tier}GB", color=palette[ti % len(palette)])
        bottom = [a + b for a, b in zip(bottom, vals)]
    ax.set_title("VRAM tier within each backend")
    ax.legend(fontsize=7, ncol=2)

    ax = axes[2]
    ax.hist(scores, bins=12, color="#55A868", edgecolor="white")
    ax.axvline(1000, color="black", linestyle="--", linewidth=1, label="reference score")
    ax.set_title("Benchmark score distribution")
    ax.set_xlabel("score")
    ax.set_ylabel("peer count")
    ax.legend(fontsize=8)

    fig.suptitle(f"Dataset: 50-peer population, seed={SEED}", fontsize=11)
    fig.tight_layout(rect=[0, 0, 1, 0.95])
    fig.savefig("fig_dataset_distribution.png", dpi=150)
    print("\nwrote fig_dataset_distribution.png")

    fig_a, ax = plt.subplots(figsize=(6, 4.5))
    ax.bar(BACKENDS, counts, color="#4C72B0")
    for i, c in enumerate(counts):
        ax.text(i, c + 0.5, str(c), ha="center", fontsize=9)
    ax.set_title(f"Backend distribution (n={len(peers)}, seed={SEED})")
    ax.set_ylabel("peer count")
    fig_a.tight_layout()
    fig_a.savefig("fig_backend_distribution.png", dpi=150)

    fig_b, ax = plt.subplots(figsize=(6, 4.5))
    bottom = [0] * len(BACKENDS)
    for ti, tier in enumerate(all_tiers):
        vals = [vram_by_backend[b].get(tier, 0) for b in BACKENDS]
        ax.bar(BACKENDS, vals, bottom=bottom, label=f"{tier}GB", color=palette[ti % len(palette)])
        bottom = [a + b for a, b in zip(bottom, vals)]
    ax.set_title("VRAM tier within each backend")
    ax.set_ylabel("peer count")
    ax.legend(fontsize=8, ncol=2)
    fig_b.tight_layout()
    fig_b.savefig("fig_vram_tiers.png", dpi=150)

    fig_c, ax = plt.subplots(figsize=(6, 4.5))
    ax.hist(scores, bins=12, color="#55A868", edgecolor="white")
    ax.axvline(1000, color="black", linestyle="--", linewidth=1, label="reference score")
    ax.set_title("Benchmark score distribution")
    ax.set_xlabel("score")
    ax.set_ylabel("peer count")
    ax.legend(fontsize=8)
    fig_c.tight_layout()
    fig_c.savefig("fig_score_histogram.png", dpi=150)

    print("wrote fig_backend_distribution.png, fig_vram_tiers.png, fig_score_histogram.png")


if __name__ == "__main__":
    main()
