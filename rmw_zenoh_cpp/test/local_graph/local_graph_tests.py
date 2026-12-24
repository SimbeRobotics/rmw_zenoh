# Copyright 2026 Simbe Robotics, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Behavior tests for RMW_ZENOH_GRAPH=local, run against a rmw_zenohd on tcp/127.0.0.1:7447 (started by the tests).

python3 local_graph_tests.py [--peer-graph local|full] [--only NAME,...] [--no-router]
The observer (this process) uses whatever RMW_ZENOH_GRAPH is set in its environment; peers use --peer-graph.
Prints one PASS/FAIL line per test and a JSON summary at the end.
"""
import argparse
import json
import os
import resource
import signal
import statistics
import subprocess
import sys
import threading
import time
import traceback

import rclpy
try:
    from example_interfaces.action import Fibonacci as TestAction
except ImportError:  # robot images ship nav2_msgs but not example_interfaces
    from nav2_msgs.action import Wait as TestAction
from action_msgs.msg import GoalStatus
from rcl_interfaces.srv import GetParameters
from rclpy.action import ActionClient
from rclpy.event_handler import PublisherEventCallbacks, SubscriptionEventCallbacks
from rclpy.executors import MultiThreadedExecutor
from rclpy.node import Node
from rclpy.qos import DurabilityPolicy, QoSProfile, ReliabilityPolicy
from std_msgs.msg import String
from std_srvs.srv import Trigger

HERE = os.path.dirname(os.path.abspath(__file__))
ROUTER = "/opt/ros/lyrical/lib/rmw_zenoh_cpp/rmw_zenohd"
PEERS = []
ARGS = None


def latched_qos():
    return QoSProfile(depth=1, durability=DurabilityPolicy.TRANSIENT_LOCAL, reliability=ReliabilityPolicy.RELIABLE)


def peer_env():
    env = dict(os.environ)
    if ARGS.peer_graph == "local":
        env["RMW_ZENOH_GRAPH"] = "local"
    else:
        env.pop("RMW_ZENOH_GRAPH", None)
    if ARGS.two_routers:
        env["ZENOH_CONFIG_OVERRIDE"] = 'connect/endpoints=["tcp/127.0.0.1:7448"]'
    return env


def peer(*args, wait=True):
    p = subprocess.Popen([sys.executable, os.path.join(HERE, "gl_peer.py"), *map(str, args)], env=peer_env(),
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, start_new_session=True)
    PEERS.append(p)
    if wait:
        line = p.stdout.readline()
        while line and not line.startswith("READY"):
            line = p.stdout.readline()
        if not line:
            raise RuntimeError(f"peer {args} exited before READY")
    return p


def kill(p, sig=signal.SIGINT):
    try:
        os.killpg(p.pid, sig)
        p.wait(timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        os.killpg(p.pid, signal.SIGKILL)
    if p in PEERS:
        PEERS.remove(p)


def kill_all():
    for p in list(PEERS):
        kill(p, signal.SIGKILL)


ROUTER_PROC = [None]
ROUTER_B = [None]


def start_router():
    ROUTER_PROC[0] = subprocess.Popen([ROUTER], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                      start_new_session=True)
    time.sleep(1.5)
    if ARGS.two_routers and ROUTER_B[0] is None:
        env = dict(os.environ, ZENOH_CONFIG_OVERRIDE='listen/endpoints=["tcp/127.0.0.1:7448"];'
                                                      'connect/endpoints=["tcp/127.0.0.1:7447"]')
        ROUTER_B[0] = subprocess.Popen([ROUTER], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                       start_new_session=True)
        time.sleep(1.5)


def stop_router(both=False):
    if ROUTER_PROC[0]:
        os.killpg(ROUTER_PROC[0].pid, signal.SIGKILL)
        ROUTER_PROC[0].wait()
        ROUTER_PROC[0] = None
    if both and ROUTER_B[0]:
        os.killpg(ROUTER_B[0].pid, signal.SIGKILL)
        ROUTER_B[0].wait()
        ROUTER_B[0] = None


def until(pred, timeout=5.0, step=0.05):
    end = time.time() + timeout
    while time.time() < end:
        v = pred()
        if v:
            return v
        time.sleep(step)
    return pred()


def check(cond, msg):
    if not cond:
        raise AssertionError(msg)


class Observer:
    def __init__(self):
        self.node = Node("gl_observer")
        self.ex = MultiThreadedExecutor(num_threads=4)
        self.ex.add_node(self.node)
        self.thread = threading.Thread(target=self.ex.spin, daemon=True)
        self.thread.start()


def t_pubsub(o):
    got = []
    s = o.node.create_subscription(String, "/t1", lambda m: got.append(m.data), 10)
    peer("pub", "/t1", "--rate", 20)
    check(until(lambda: len(got) >= 5, 5), f"received {len(got)} msgs")
    o.node.destroy_subscription(s)
    return f"{len(got)} msgs"


def t_matched_immediate_pub(o):
    a = peer("sub", "/t2", "--node", "sub_a")
    time.sleep(0.5)
    pub = o.node.create_publisher(String, "/t2", 10)
    n0 = pub.get_subscription_count()
    check(n0 == 1, f"count right after create = {n0}")
    b = peer("sub", "/t2", "--node", "sub_b")
    check(until(lambda: pub.get_subscription_count() == 2), f"second sub: {pub.get_subscription_count()}")
    kill(a)
    check(until(lambda: pub.get_subscription_count() == 1), f"after kill: {pub.get_subscription_count()}")
    kill(b, signal.SIGKILL)
    check(until(lambda: pub.get_subscription_count() == 0, 15), f"after SIGKILL: {pub.get_subscription_count()}")
    o.node.destroy_publisher(pub)
    return "1 -> 2 -> 1 -> 0 (SIGKILL)"


def t_matched_immediate_sub(o):
    peer("pub", "/t3")
    time.sleep(0.5)
    s = o.node.create_subscription(String, "/t3", lambda m: None, 10)
    n0 = s.get_publisher_count()
    check(n0 == 1, f"count right after create = {n0}")
    o.node.destroy_subscription(s)
    return "1"


def t_matched_events(o):
    events = []
    pub = o.node.create_publisher(
        String, "/t4", 10, event_callbacks=PublisherEventCallbacks(matched=lambda e: events.append(e.current_count)))
    p = peer("sub", "/t4")
    check(until(lambda: 1 in events), f"pub matched events {events}")
    kill(p)
    check(until(lambda: events and events[-1] == 0), f"pub unmatched events {events}")
    sub_events = []
    s = o.node.create_subscription(
        String, "/t4b", lambda m: None, 10,
        event_callbacks=SubscriptionEventCallbacks(matched=lambda e: sub_events.append(e.current_count)))
    p2 = peer("pub", "/t4b")
    check(until(lambda: 1 in sub_events), f"sub matched events {sub_events}")
    kill(p2)
    check(until(lambda: sub_events and sub_events[-1] == 0), f"sub unmatched events {sub_events}")
    o.node.destroy_publisher(pub)
    o.node.destroy_subscription(s)
    return f"pub {events} sub {sub_events}"


def t_latched(o):
    peer("pub", "/t5", "--latched")
    time.sleep(1.0)
    got = []
    s = o.node.create_subscription(String, "/t5", lambda m: got.append(m.data), latched_qos())
    check(until(lambda: "latched" in got), f"late joiner got {got}")
    o.node.destroy_subscription(s)
    return "late joiner received"


def t_service(o):
    p = peer("srv", "/t6")
    c = o.node.create_client(Trigger, "/t6")
    check(c.wait_for_service(timeout_sec=5), "wait_for_service")
    f = c.call_async(Trigger.Request())
    check(until(lambda: f.done()) and f.result().success, "call")
    kill(p)
    check(until(lambda: not c.service_is_ready()), "still ready after server killed")
    peer("srv", "/t6")
    check(c.wait_for_service(timeout_sec=5), "wait_for_service after restart")
    f = c.call_async(Trigger.Request())
    check(until(lambda: f.done()) and f.result().success, "call after restart")
    o.node.destroy_client(c)
    return "call, down, up, call"


def t_service_appears_later(o):
    c = o.node.create_client(Trigger, "/t6b")
    check(not c.service_is_ready(), "ready before server exists")
    res = {}

    def wait():
        t0 = time.time()
        res["ok"] = c.wait_for_service(timeout_sec=15)
        res["t"] = time.time() - t0
    th = threading.Thread(target=wait)
    th.start()
    time.sleep(1.0)
    t_start = time.time()
    peer("srv", "/t6b")
    ready_after = time.time() - t_start
    th.join()
    check(res.get("ok"), f"wait_for_service returned {res}")
    o.node.destroy_client(c)
    return f"waited {res['t']:.2f}s (server took {ready_after:.2f}s to start)"


def t_action(o):
    peer("action", "/t7")
    ac = ActionClient(o.node, TestAction, "/t7")
    check(ac.wait_for_server(timeout_sec=5), "wait_for_server")
    gf = ac.send_goal_async(TestAction.Goal())
    check(until(lambda: gf.done()) and gf.result().accepted, "goal accepted")
    rf = gf.result().get_result_async()
    check(until(lambda: rf.done()), "result")
    check(rf.result().status == GoalStatus.STATUS_SUCCEEDED, f"status {rf.result().status}")
    ac.destroy()
    return f"{TestAction.__name__} goal succeeded"


def t_parameters(o):
    peer("param", "--node", "param_peer")
    c = o.node.create_client(GetParameters, "/param_peer/get_parameters")
    check(c.wait_for_service(timeout_sec=5), "get_parameters service")
    f = c.call_async(GetParameters.Request(names=["answer"]))
    check(until(lambda: f.done()), "call")
    v = f.result().values[0].integer_value
    check(v == 42, f"value {v}")
    o.node.destroy_client(c)
    return "answer=42"


def topic_names(o):
    return dict(o.node.get_topic_names_and_types())


def t_graph_queries(o):
    p = peer("pub", "/t9", "--node", "q_pub")
    s = peer("sub", "/t9b", "--node", "q_sub")
    v = peer("srv", "/t9srv", "--node", "q_srv")
    check(until(lambda: o.node.count_publishers("/t9") == 1), f"count_publishers {o.node.count_publishers('/t9')}")
    check(o.node.count_subscribers("/t9b") == 1, f"count_subscribers {o.node.count_subscribers('/t9b')}")
    check(o.node.count_subscribers("/t9") == 0, "count_subscribers on pub-only topic")
    names = topic_names(o)
    check(names.get("/t9") == ["std_msgs/msg/String"] and "/t9b" in names, f"topic names {sorted(names)[:20]}")
    nodes = o.node.get_node_names()
    check({"q_pub", "q_sub", "q_srv", "gl_observer"} <= set(nodes), f"node names {nodes}")
    check(until(lambda: dict(o.node.get_service_names_and_types()).get("/t9srv") == ["std_srvs/srv/Trigger"]),
          f"services {sorted(dict(o.node.get_service_names_and_types()))[-5:]}")
    info = o.node.get_publishers_info_by_topic("/t9")
    check(len(info) == 1 and info[0].node_name == "q_pub", f"pub info {info}")
    sinfo = o.node.get_subscriptions_info_by_topic("/t9b")
    check(len(sinfo) == 1 and sinfo[0].node_name == "q_sub", f"sub info {sinfo}")
    kill(p)
    kill(s)
    kill(v)
    check(until(lambda: o.node.count_publishers("/t9") == 0), "count after peer exit")
    check(until(lambda: "/t9b" not in topic_names(o)), "topic names after peer exit")
    check(until(lambda: "q_pub" not in o.node.get_node_names()), "node names after peer exit")
    return "counts, names, types, endpoint info, cleanup"


def t_node_info(o):
    peer("pub", "/t10", "--node", "ni_pub")
    until(lambda: "/t10" in dict(o.node.get_publisher_names_and_types_by_node("ni_pub", "/")), 5)
    pubs = dict(o.node.get_publisher_names_and_types_by_node("ni_pub", "/"))
    check("/t10" in pubs, f"publishers by node {pubs}")
    clients = o.node.get_client_names_and_types_by_node("ni_pub", "/")
    check(clients == [], f"clients by node {clients}")
    subs = o.node.get_subscriber_names_and_types_by_node("ni_pub", "/")
    srvs = dict(o.node.get_service_names_and_types_by_node("ni_pub", "/"))
    check("/ni_pub/get_parameters" in srvs, f"services by node {sorted(srvs)}")
    own = dict(o.node.get_publisher_names_and_types_by_node("gl_observer", "/"))
    check("/rosout" in own, f"own publishers {own}")
    try:
        o.node.get_publisher_names_and_types_by_node("no_such_node", "/")
        raise AssertionError("missing node did not raise")
    except rclpy._rclpy_pybind11.NodeNameNonExistentError:
        pass
    return f"pubs {sorted(pubs)}, subs {len(subs)}, srvs {len(srvs)}"


def t_local_queries(o):
    pub = o.node.create_publisher(String, "/t11", 10)
    s = o.node.create_subscription(String, "/t11", lambda m: None, 10)
    check(o.node.count_publishers("/t11") == 1 and o.node.count_subscribers("/t11") == 1, "local counts")
    check(until(lambda: pub.get_subscription_count() == 1), f"intra-process match {pub.get_subscription_count()}")
    check(s.get_publisher_count() == 1, f"intra-process sub match {s.get_publisher_count()}")
    o.node.destroy_subscription(s)
    check(until(lambda: pub.get_subscription_count() == 0), "intra-process unmatch")
    o.node.destroy_publisher(pub)
    check(until(lambda: o.node.count_publishers("/t11") == 0), "local count after destroy")
    return "local pub+sub see each other"


def t_query_latency(o):
    peer("pub", "/t12")
    lat = []
    for _ in range(200):
        t0 = time.perf_counter()
        o.node.count_publishers("/t12")
        lat.append((time.perf_counter() - t0) * 1000)
    full = []
    for _ in range(20):
        t0 = time.perf_counter()
        o.node.get_topic_names_and_types()
        full.append((time.perf_counter() - t0) * 1000)
    lat.sort()
    full.sort()
    return (f"count_publishers median {statistics.median(lat):.2f} ms p99 {lat[197]:.2f} ms; "
            f"get_topic_names_and_types median {statistics.median(full):.2f} ms max {full[-1]:.2f} ms")


def rss_mb():
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmRSS"):
                return int(line.split()[1]) / 1024
    return 0


def t_churn(o):
    pub = o.node.create_publisher(String, "/t13", 10)
    rss0 = rss_mb()
    per_round = []
    for rnd in range(int(os.environ.get("CHURN_ROUNDS", "3"))):
        p = peer("churn", "/t13", 300)
        line = ""
        end = time.time() + 120
        while time.time() < end and not line.startswith("DONE"):
            line = p.stdout.readline()
        kill(p)
        check(until(lambda: pub.get_subscription_count() == 0, 10), f"round {rnd}: count {pub.get_subscription_count()}")
        per_round.append(round(rss_mb() - rss0, 1))
    print("churn RSS growth per round (MB):", per_round, flush=True)
    grow = rss_mb() - rss0
    check(grow < float(os.environ.get("CHURN_MAX_MB", "5")), f"observer RSS grew {grow:.1f} MB")
    o.node.destroy_publisher(pub)
    return f"{300 * len(per_round)} remote sub create/destroy, count back to 0, RSS +{grow:.1f} MB {per_round}"


def t_router_restart(o):
    if ARGS.no_router:
        return "skipped (--no-router)"
    pub = o.node.create_publisher(String, "/t14", 10)
    peer("sub", "/t14", "--node", "rr_sub")
    check(until(lambda: pub.get_subscription_count() == 1), "matched before")
    stop_router()
    t0 = time.time()
    names = o.node.get_topic_names_and_types()
    dt = time.time() - t0
    check(dt < 3.0, f"query with router down took {dt:.2f}s")
    start_router()
    check(until(lambda: o.node.count_subscribers("/t14") == 1, 20), "query after router restart")
    check(until(lambda: pub.get_subscription_count() == 1, 20), f"match after restart {pub.get_subscription_count()}")
    peer("sub", "/t14", "--node", "rr_sub2")
    check(until(lambda: pub.get_subscription_count() == 2, 20), f"new sub after restart {pub.get_subscription_count()}")
    o.node.destroy_publisher(pub)
    return f"router down: query returned in {dt:.2f}s ({len(names)} topics); recovered"


def t_big_graph(o):
    peer("nodes", "bg", 100, wait=True)
    def filler_topics():
        return len([n for n, _ in o.node.get_topic_names_and_types() if n.startswith("/filler/bg_")])
    t_wait = time.time()
    settled = until(lambda: filler_topics() == 600, 20) and until(
        lambda: len([n for n in o.node.get_node_names() if n.startswith("filler_bg_")]) == 99, 20)
    waited = time.time() - t_wait
    check(settled, f"filler topics {filler_topics()} after {waited:.1f}s")
    t0 = time.perf_counter()
    names = o.node.get_topic_names_and_types()
    dt = (time.perf_counter() - t0) * 1000
    t0 = time.perf_counter()
    nodes = o.node.get_node_names()
    dn = (time.perf_counter() - t0) * 1000
    check(len([n for n in nodes if n.startswith("filler_bg_")]) == 99, f"filler nodes {len(nodes)}")
    return f"600 topics (settled after {waited:.1f}s) in {dt:.1f} ms, {len(nodes)} nodes in {dn:.1f} ms"


def t_history_complete(o):
    results = []
    for rnd in range(5):
        p = peer("manypub", "/t15", 100)
        time.sleep(0.5 + rnd * 0.3)
        s = o.node.create_subscription(String, "/t15", lambda m: None, 10)
        n0 = s.get_publisher_count()
        ok = until(lambda: s.get_publisher_count() == 100, 10)
        n1 = s.get_publisher_count()
        stable = all(s.get_publisher_count() == 100 for _ in range(20) if not time.sleep(0.1))
        kill(p, signal.SIGKILL)
        gone = until(lambda: s.get_publisher_count() == 0, 20)
        n2 = s.get_publisher_count()
        o.node.destroy_subscription(s)
        results.append((n0, n1, n2))
        check(ok and stable and gone, f"round {rnd}: immediate {n0}, settled {n1}, stable {stable}, after kill {n2}")
    return f"(immediate, settled, after SIGKILL) per round: {results}"


def t_hot_query(o):
    def poll(want, timeout):
        end = time.time() + timeout
        n = -1
        while time.time() < end:
            n = o.node.count_publishers("/t16")
            if n == want:
                return n
            time.sleep(0.05)
        return n
    check(poll(0, 2) == 0, "initial count")
    for _ in range(5):
        o.node.count_publishers("/t16")
    time.sleep(0.7)
    t0 = time.perf_counter()
    for _ in range(200):
        o.node.count_publishers("/t16")
    per_call_ms = (time.perf_counter() - t0) * 1000 / 200
    p1 = peer("pub", "/t16")
    check(poll(1, 5) == 1, "count after remote publisher appeared")
    p2 = peer("pub", "/t16", "--node", "pub2")
    check(poll(2, 5) == 2, "count after second publisher")
    kill(p1, signal.SIGKILL)
    kill(p2, signal.SIGKILL)
    check(poll(0, 20) == 0, f"count after SIGKILL {o.node.count_publishers('/t16')}")
    p3 = peer("pub", "/t16")
    check(poll(1, 5) == 1, "count after a new publisher")
    kill(p3, signal.SIGTERM)
    check(poll(0, 20) == 0, "count after SIGTERM")
    return f"polled count_publishers {per_call_ms:.3f} ms/call; 0 -> 1 -> 2 -> 0 (SIGKILL) -> 1 -> 0"


TESTS = [t_pubsub, t_matched_immediate_pub, t_matched_immediate_sub, t_matched_events, t_latched, t_service,
         t_service_appears_later, t_action, t_parameters, t_graph_queries, t_node_info, t_local_queries,
         t_query_latency, t_churn, t_router_restart, t_big_graph, t_history_complete, t_hot_query]


def main():
    global ARGS
    ap = argparse.ArgumentParser()
    ap.add_argument("--peer-graph", default="local", choices=["local", "full"])
    ap.add_argument("--only", default="")
    ap.add_argument("--no-router", action="store_true")
    ap.add_argument("--two-routers", action="store_true",
                    help="peers behind a second router linked to the observer's, like aux behind main")
    ARGS = ap.parse_args()
    if not ARGS.no_router:
        start_router()
    rclpy.init()
    o = Observer()
    results = {}
    only = set(ARGS.only.split(",")) if ARGS.only else None
    mode = os.environ.get("RMW_ZENOH_GRAPH", "full")
    for t in TESTS:
        if only and t.__name__ not in only:
            continue
        t0 = time.time()
        try:
            detail = t(o)
            results[t.__name__] = ["PASS", detail]
        except Exception as e:  # noqa: BLE001
            results[t.__name__] = ["FAIL", f"{type(e).__name__}: {e}"]
            traceback.print_exc()
        finally:
            kill_all()
            time.sleep(0.5)
        print(f"{results[t.__name__][0]} {t.__name__} ({time.time() - t0:.1f}s): {results[t.__name__][1]}", flush=True)
    print("SUMMARY", json.dumps({"observer": mode, "peers": ARGS.peer_graph, "two_routers": ARGS.two_routers, "results": results,
                                 "maxrss_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024}), flush=True)
    os._exit(0 if all(r[0] == "PASS" for r in results.values()) else 1)


if __name__ == "__main__":
    try:
        main()
    finally:
        kill_all()
        stop_router(both=True)
