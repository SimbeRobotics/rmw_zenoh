// Copyright 2026 Simbe Robotics, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <sstream>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "rclcpp/rclcpp.hpp"
#include "std_msgs/msg/string.hpp"
#include "test_msgs/srv/empty.hpp"

using namespace std::chrono_literals;

namespace
{
// Each "process" gets its own context, hence its own zenoh session, and they only meet through the
// router the fixture starts: the situation RMW_ZENOH_GRAPH=local is built for.
class TestLocalGraph : public ::testing::Test
{
public:
  static void SetUpTestCase()
  {
    const std::string port = std::to_string(20000 + getpid() % 20000);
    const std::string router = find_router();
    ASSERT_FALSE(router.empty()) << "rmw_zenohd not found on AMENT_PREFIX_PATH";
    const std::string listen = "listen/endpoints=[\"tcp/127.0.0.1:" + port +
      "\"];scouting/multicast/enabled=false";
    router_pid_ = fork();
    if (router_pid_ == 0) {
      setenv("ZENOH_CONFIG_OVERRIDE", listen.c_str(), 1);
      execl(router.c_str(), router.c_str(), nullptr);
      _exit(127);
    }
    ASSERT_GT(router_pid_, 0);
    const std::string connect = "connect/endpoints=[\"tcp/127.0.0.1:" + port +
      "\"];scouting/multicast/enabled=false";
    setenv("ZENOH_CONFIG_OVERRIDE", connect.c_str(), 1);
    setenv("RMW_ZENOH_GRAPH", "local", 1);
    std::this_thread::sleep_for(1s);
  }

  static std::string find_router()
  {
    const char * prefixes = std::getenv("AMENT_PREFIX_PATH");
    std::stringstream stream(prefixes != nullptr ? prefixes : "");
    std::string prefix;
    while (std::getline(stream, prefix, ':')) {
      const std::filesystem::path router =
        std::filesystem::path(prefix) / "lib" / "rmw_zenoh_cpp" / "rmw_zenohd";
      if (std::filesystem::exists(router)) {
        return router.string();
      }
    }
    return "";
  }

  static void TearDownTestCase()
  {
    if (router_pid_ > 0) {
      kill(router_pid_, SIGTERM);
      waitpid(router_pid_, nullptr, 0);
    }
  }

  void SetUp() override
  {
    observer_ = make_context();
    remote_ = make_context();
  }

  void TearDown() override
  {
    observer_->shutdown("test done");
    remote_->shutdown("test done");
  }

  static std::shared_ptr<rclcpp::Context> make_context()
  {
    auto context = std::make_shared<rclcpp::Context>();
    context->init(0, nullptr);
    return context;
  }

  static rclcpp::Node::SharedPtr make_node(
    const std::shared_ptr<rclcpp::Context> & context,
    const std::string & name)
  {
    return std::make_shared<rclcpp::Node>(name, rclcpp::NodeOptions().context(context));
  }

  static bool eventually(
    const std::function<bool()> & predicate,
    std::chrono::milliseconds timeout = 5s)
  {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      if (predicate()) {
        return true;
      }
      std::this_thread::sleep_for(50ms);
    }
    return predicate();
  }

  static pid_t router_pid_;
  std::shared_ptr<rclcpp::Context> observer_;
  std::shared_ptr<rclcpp::Context> remote_;
};

pid_t TestLocalGraph::router_pid_ = -1;

using Empty = test_msgs::srv::Empty;
using String = std_msgs::msg::String;

bool contains(const std::vector<std::string> & names, const std::string & name)
{
  return std::find(names.begin(), names.end(), name) != names.end();
}

void ignore_message(String::ConstSharedPtr) {}

void empty_service(Empty::Request::ConstSharedPtr, Empty::Response::SharedPtr) {}
}  // namespace

TEST_F(TestLocalGraph, QueriesSeeRemoteEntities)
{
  auto remote = make_node(remote_, "remote_node");
  auto pub = remote->create_publisher<String>("lg_chatter", 10);
  auto sub = remote->create_subscription<String>("lg_input", 10, ignore_message);
  auto srv = remote->create_service<Empty>("lg_service", empty_service);
  auto observer = make_node(observer_, "observer_node");
  auto graph = observer->get_node_graph_interface();

  auto node_listed = [&]() {return contains(observer->get_node_names(), "/remote_node");};
  auto topic_listed = [&]() {return observer->get_topic_names_and_types().count("/lg_chatter");};
  auto service_listed = [&]() {
      return observer->get_service_names_and_types().count("/lg_service");
    };
  auto pub_info = [&]() {return observer->get_publishers_info_by_topic("/lg_chatter").size();};
  auto pubs = [&]() {return graph->get_publisher_names_and_types_by_node("remote_node", "/");};
  auto subs = [&]() {return graph->get_subscriber_names_and_types_by_node("remote_node", "/");};
  auto srvs = [&]() {return graph->get_service_names_and_types_by_node("remote_node", "/");};
  EXPECT_TRUE(eventually(node_listed));
  EXPECT_TRUE(eventually(topic_listed));
  EXPECT_TRUE(eventually(service_listed));
  EXPECT_TRUE(eventually([&]() {return observer->count_publishers("/lg_chatter") == 1;}));
  EXPECT_TRUE(eventually([&]() {return observer->count_subscribers("/lg_input") == 1;}));
  EXPECT_TRUE(eventually([&]() {return pub_info() == 1;}));
  EXPECT_TRUE(eventually([&]() {return pubs().count("/lg_chatter") == 1;}));
  EXPECT_TRUE(eventually([&]() {return subs().count("/lg_input") == 1;}));
  EXPECT_TRUE(eventually([&]() {return srvs().count("/lg_service") == 1;}));
}

TEST_F(TestLocalGraph, PublisherAndSubscriptionMatchCounts)
{
  auto observer = make_node(observer_, "match_observer");
  auto pub = observer->create_publisher<String>("lg_matched", 10);
  auto remote = make_node(remote_, "match_remote");
  {
    auto sub = remote->create_subscription<String>("lg_matched", 10, ignore_message);
    EXPECT_TRUE(eventually([&]() {return pub->get_subscription_count() == 1;}));
  }
  EXPECT_TRUE(eventually([&]() {return pub->get_subscription_count() == 0;}));

  auto sub = observer->create_subscription<String>("lg_reverse", 10, ignore_message);
  auto remote_pub = remote->create_publisher<String>("lg_reverse", 10);
  EXPECT_TRUE(eventually([&]() {return sub->get_publisher_count() == 1;}));
}

TEST_F(TestLocalGraph, ServiceAvailabilityFollowsServer)
{
  auto observer = make_node(observer_, "client_node");
  auto client = observer->create_client<Empty>("lg_late_service");
  EXPECT_FALSE(client->service_is_ready());
  auto remote = make_node(remote_, "server_node");
  {
    auto srv = remote->create_service<Empty>("lg_late_service", empty_service);
    EXPECT_TRUE(client->wait_for_service(5s));
  }
  EXPECT_TRUE(eventually([&]() {return !client->service_is_ready();}));
}

TEST_F(TestLocalGraph, PolledCountStaysExact)
{
  auto observer = make_node(observer_, "poller");
  auto remote = make_node(remote_, "poll_remote");
  for (int i = 0; i < 5; ++i) {
    EXPECT_EQ(observer->count_publishers("/lg_polled"), 0u);
  }
  auto pub = remote->create_publisher<String>("lg_polled", 10);
  EXPECT_TRUE(eventually([&]() {return observer->count_publishers("/lg_polled") == 1;}));
  pub.reset();
  EXPECT_TRUE(eventually([&]() {return observer->count_publishers("/lg_polled") == 0;}));
}

TEST_F(TestLocalGraph, OwnEntitiesCountedWithoutDelay)
{
  auto node = make_node(observer_, "own_node");
  for (int i = 0; i < 20; ++i) {
    auto sub = node->create_subscription<String>("lg_own", 10, ignore_message);
    EXPECT_EQ(node->count_subscribers("/lg_own"), 1u);
    sub.reset();
    EXPECT_EQ(node->count_subscribers("/lg_own"), 0u);
  }
}
