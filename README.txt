P2P Render Farm

A simulation comparing two peer-to-peer DHT designs for indexing render-farm peers:
a Chord-based baseline and a Kademlia-based refinement Peers join and leave a simulated network over time;
each design is measured on whether it correctly finds the eligible peers for a job, and at what message cost.

The network transport is simulated in-process (`chord.py`'s `Network` class) rather than running
over real sockets, so runs are fully deterministic given a seed and message counts are exact.

Files

`chord.py` - Chord DHT: ring topology, finger-table routing, single-owner score index
`kademlia.py` - Kademlia DHT: k-bucket routing, replicated classification index (depends on `chord.py` for `H()`, `Network`, `NodeDown`)
`test_chord.py` - Sanity checks for `chord.py` — ring correctness, lookup scaling, failure handling, message costs
`ring_scenario_v3.py` - 20-peer Chord baseline scenario: residents + visitors joining/leaving, measuring ring consistency, lookup accuracy, and eligible-peer search accuracy under churn
`ring_scenario_v4.py` - 50-peer Kademlia scenario: same churn model, extended with GPU backend + VRAM classification
`dataset_stats.py` - Prints and plots the population `ring_scenario_v4.py` generates, without running the DHT protocol
`diagnose_v4.py` - Replays a `ring_scenario_v4.py` run tick-by-tick to diagnose a specific wrong query (which nodes should hold a record vs. which actually do)

Requirements

Python 3.8+, standard library only, except `dataset_stats.py` which needs `matplotlib`:

pip install matplotlib

Usage

Run python3 test_chord.py

Run the 20-peer Chord baseline scenario (writes `ring_scenario_v3/ticks_seed<seed>.csv`,
`summary_seed<seed>.txt`, and `eligible_errors_seed<seed>.csv` if any searches were wrong):

python3 ring_scenario_v3.py --seed 0
python3 ring_scenario_v3.py --seed 0 --r 1 # single successor pointer, no self-repair
python3 ring_scenario_v3.py --seed 0 --refresh-every 20 # periodic re-publish (soft state)

Run `python3 ring_scenario_v3.py --help` for the full list of options (residents/visitors count,
crash rate, successor-list size, fingers refreshed per tick, probes per tick, etc).

Run the 50-peer Kademlia scenario\*\* (writes `<prefix>_peers_seed<seed>.csv`,
`<prefix>_ticks_seed<seed>.csv`, `<prefix>_queries_seed<seed>.csv`):
python3 ring_scenario_v4.py 0
The single positional argument is the seed (defaults to 0).

Inspect the generated population and its distribution plots:
python3 dataset_stats.py 0
Writes `fig_dataset_distribution.png` (combined) plus `fig_backend_distribution.png`,
`fig_vram_tiers.png`, `fig_score_histogram.png` (separate).

Diagnose a specific wrong query from a `ring_scenario_v4.py` run:
python3 diagnose_v4.py
Edit the `seed` and `breakpoint_ticks` arguments at the bottom of the file to target the seed and
tick(s) you want to inspect (find these from a `<prefix>_queries_seed<seed>.csv` row where
`match` is `False`). Prints, for each queried dimension: the ideal k=8 closest live nodes to that
key, which of those actually hold the record, and every `find_node()` call the real lookup made.
