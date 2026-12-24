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

"""Remote helper process for local_graph_tests.py: hosts one ROS entity setup and prints READY.

gl_peer.py pub TOPIC [--latched] [--rate HZ]
gl_peer.py sub TOPIC [--latched]          prints GOT <data> per message
gl_peer.py srv NAME                       std_srvs/Trigger server
gl_peer.py action NAME                    example_interfaces/Fibonacci action server
gl_peer.py param                          node 'param_peer' with parameter 'answer'=42
gl_peer.py churn TOPIC CYCLES             creates and destroys a subscription on TOPIC CYCLES times
gl_peer.py nodes N                        N nodes with 3 pubs, 3 subs, 1 service each (graph filler)
"""
import argparse
import sys
import time

import rclpy
try:
    from example_interfaces.action import Fibonacci as TestAction
except ImportError:  # robot images ship nav2_msgs but not example_interfaces
    from nav2_msgs.action import Wait as TestAction
from rclpy.action import ActionServer
from rclpy.executors import MultiThreadedExecutor
from rclpy.node import Node
from rclpy.qos import DurabilityPolicy, QoSProfile, ReliabilityPolicy
from std_msgs.msg import String
from std_srvs.srv import Trigger


def qos(latched):
    if latched:
        return QoSProfile(depth=1, durability=DurabilityPolicy.TRANSIENT_LOCAL, reliability=ReliabilityPolicy.RELIABLE)
    return QoSProfile(depth=10)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode")
    p.add_argument("name", nargs="?", default="")
    p.add_argument("count", nargs="?", type=int, default=0)
    p.add_argument("--latched", action="store_true")
    p.add_argument("--rate", type=float, default=10.0)
    p.add_argument("--node", default="")
    a = p.parse_args()
    rclpy.init()
    nodes = [Node(a.node or f"peer_{a.mode}")]
    node = nodes[0]
    keep = []
    if a.mode == "pub":
        pub = node.create_publisher(String, a.name, qos(a.latched))
        sent = [0]

        def tick():
            sent[0] += 1
            pub.publish(String(data=f"m{sent[0]}"))
        if a.latched:
            pub.publish(String(data="latched"))
        else:
            keep.append(node.create_timer(1.0 / a.rate, tick))
    elif a.mode == "sub":
        keep.append(node.create_subscription(String, a.name, lambda m: print("GOT", m.data, flush=True), qos(a.latched)))
    elif a.mode == "srv":
        def handle(req, resp):
            resp.success = True
            resp.message = "ok"
            return resp
        keep.append(node.create_service(Trigger, a.name, handle))
    elif a.mode == "action":
        def execute(goal):
            goal.succeed()
            return TestAction.Result()
        keep.append(ActionServer(node, TestAction, a.name, execute))
    elif a.mode == "param":
        node.declare_parameter("answer", 42)
    elif a.mode == "churn":
        print("READY", flush=True)
        for _ in range(a.count):
            s = node.create_subscription(String, a.name, lambda m: None, 10)
            rclpy.spin_once(node, timeout_sec=0.05)
            node.destroy_subscription(s)
            rclpy.spin_once(node, timeout_sec=0.05)
        print("DONE", flush=True)
        rclpy.shutdown()
        return
    elif a.mode == "manypub":
        for i in range(a.count):
            n = Node(f"manypub_{i}") if i else node
            if i:
                nodes.append(n)
            keep.append(n.create_publisher(String, a.name, 10))
    elif a.mode == "nodes":
        for i in range(a.count):
            n = Node(f"filler_{a.name}_{i}") if i else node
            if i:
                nodes.append(n)
            for j in range(3):
                keep.append(n.create_publisher(String, f"/filler/{a.name}_{i}/out{j}", 10))
                keep.append(n.create_subscription(String, f"/filler/{a.name}_{i}/in{j}", lambda m: None, 10))
            keep.append(n.create_service(Trigger, f"/filler/{a.name}_{i}/srv", lambda q, r: r))
    else:
        sys.exit(f"unknown mode {a.mode}")
    print("READY", flush=True)
    ex = MultiThreadedExecutor()
    for n in nodes:
        ex.add_node(n)
    try:
        ex.spin()
    except (KeyboardInterrupt, rclpy.executors.ExternalShutdownException):
        pass


if __name__ == "__main__":
    main()
