# RMW_ZENOH_GRAPH=local

Stock rmw_zenoh mirrors the whole ROS graph in every process: a `**` liveliness subscriber feeds a GraphCache with every
remote node, publisher, subscription, service and client, about 8 KB per remote endpoint. On a 280-node robot that is
30-45 MB per process. `RMW_ZENOH_GRAPH=local` drops the mirror:

- The process keeps only its own entities, plus interest liveliness subscribers for the remote entities they need:
  publisher -> subscriptions on its topic, subscription -> publishers on its topic, client -> services on its service
  (matched events, service_server_is_available, wait-for-subscribers keep working and stay event driven).
- Every other graph query (node names, topic/service lists, counts, endpoint info, node info) does a liveliness get on a
  key narrowed to what was asked, through a second client-mode session to the router (a peer-mode get only returns the
  tokens that peer has seen). Timeout `RMW_ZENOH_GRAPH_QUERY_TIMEOUT_MS`, default 1000.
- A key queried 3 times in 10 s gets a liveliness subscriber with history, seeded from the client session, and is then
  answered locally (at most 256 per process). This keeps 10 Hz `count_publishers` polling off the router.
- Graph change events still fire for the entities the process tracks and for mirrored keys.
- `RMW_ZENOH_GRAPH_STATS=<seconds>` writes per-process call counters to `/tmp/rmw_graph_stats/<pid>`.

Unset (the default), behavior is unchanged.

## Tests

`test_rmw_zenoh_cpp/test/test_local_graph.cpp` (gtest, runs with `colcon test`) starts its own router and covers graph
queries against another session, match counts, service availability, polled counts and own-entity counts.

`local_graph_tests.py` starts its own router on 7447 and helper processes (`gl_peer.py`), and checks pub/sub, matched
events, latched topics, services appearing late, actions, parameters, graph queries and node info against peers, query
latency, churn memory, router restart, a 100-node graph, history completeness and hot-key mirroring.

```bash
RMW_IMPLEMENTATION=rmw_zenoh_cpp RMW_ZENOH_GRAPH=local python3 local_graph_tests.py               # local observer, local peers
RMW_IMPLEMENTATION=rmw_zenoh_cpp RMW_ZENOH_GRAPH=local python3 local_graph_tests.py --peer-graph full
RMW_IMPLEMENTATION=rmw_zenoh_cpp python3 local_graph_tests.py                                      # stock observer, local peers
python3 local_graph_tests.py --two-routers                                                          # peers behind a second router
```

## Results (Tally robot, 0.10.8, ROS Lyrical)

- Graph identical to stock: 278 nodes, 602 topics, 1414 services, 27 actions; nav2 lifecycle, topic rates unchanged.
- Main computer (x86_64, ~200 ROS processes): ROS PSS 12.8 -> 10.9 GB, 30-45 MB per ROS node.
- Aux computer (Orin): 851 -> 634 MB; the router itself 71 -> 51 MB.
- Robot soak (15 h so far): no restarts, no errors, router CPU ~2%.
- Local, 300-node graph: C++ talker 57.8 -> 5.5 MB PSS, Python node 84.9 -> 32.6 MB.
