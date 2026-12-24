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

#include "local_graph.hpp"

#include <sys/stat.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <utility>
#include <vector>

#include "logging_macros.hpp"

namespace rmw_zenoh_cpp
{
namespace
{
constexpr uint64_t DEFAULT_QUERY_TIMEOUT_MS = 1000;
constexpr std::size_t MIRROR_AFTER_HITS = 3;
constexpr int64_t MIRROR_WINDOW_MS = 10000;
constexpr std::size_t MAX_MIRRORS = 256;

// Runs a liveliness_get and returns the key expressions of every reply.
std::vector<std::string> liveliness_keys(
  const zenoh::Session & session,
  const std::string & keyexpr,
  uint64_t timeout_ms)
{
  std::vector<std::string> keys;
  zenoh::ZResult result;
  auto options = zenoh::Session::LivelinessGetOptions::create_default();
  options.timeout_ms = timeout_ms;
  auto replies = session.liveliness_get(
    zenoh::KeyExpr(keyexpr),
    zenoh::channels::FifoChannel(SIZE_MAX - 1),
    std::move(options),
    &result);
  if (result != Z_OK) {
    RMW_ZENOH_LOG_ERROR_NAMED(
      "rmw_zenoh_cpp", "liveliness_get failed for %s", keyexpr.c_str());
    return keys;
  }
  for (auto res = replies.recv(); std::holds_alternative<zenoh::Reply>(res); res = replies.recv()) {
    const zenoh::Reply & reply = std::get<zenoh::Reply>(res);
    if (reply.is_ok()) {
      keys.emplace_back(reply.get_ok().get_keyexpr().as_string_view());
    }
  }
  return keys;
}

// Seconds between dumps of graph call counts to /tmp/rmw_graph_stats/<pid>; 0 (unset) disables.
int64_t stats_interval_s()
{
  static const int64_t interval = [] {
      const char * env = std::getenv("RMW_ZENOH_GRAPH_STATS");
      return env == nullptr ? int64_t{0} : static_cast<int64_t>(std::strtoll(env, nullptr, 10));
    }();
  return interval;
}

// True when a liveliness key (@ros2_lv/<domain>/<zid>/...) was declared by the session with zid.
bool is_from_zid(const std::string & key, const std::string & zid)
{
  const std::size_t domain_end = key.find('/', key.find('/') + 1);
  if (domain_end == std::string::npos) {
    return false;
  }
  return key.compare(domain_end + 1, zid.size(),
        zid) == 0 && key.size() > domain_end + 1 + zid.size() &&
         key[domain_end + 1 + zid.size()] == '/';
}
}  // namespace

///=============================================================================
void LocalGraph::count(const std::string & what) const
{
  const int64_t interval = stats_interval_s();
  if (interval <= 0) {
    return;
  }
  const int64_t now = std::chrono::duration_cast<std::chrono::seconds>(
    std::chrono::steady_clock::now().time_since_epoch()).count();
  std::lock_guard<std::mutex> lock(stats_mutex_);
  ++stats_[what];
  if (stats_last_dump_ == 0) {
    stats_last_dump_ = now;
  }
  if (now - stats_last_dump_ < interval) {
    return;
  }
  stats_last_dump_ = now;
  ::mkdir("/tmp/rmw_graph_stats", 0777);
  std::ifstream comm("/proc/self/cmdline");
  std::string cmd;
  std::getline(comm, cmd);
  for (char & c : cmd) {
    if (c == '\0') {
      c = ' ';
    }
  }
  std::ofstream out("/tmp/rmw_graph_stats/" + std::to_string(::getpid()), std::ios::trunc);
  out << "cmd " << cmd.substr(0, 200) << "\n";
  for (const auto & [key, n] : stats_) {
    out << n << " " << key << "\n";
  }
}

///=============================================================================
bool local_graph_mode_enabled()
{
  static const bool enabled = [] {
      const char * env = std::getenv("RMW_ZENOH_GRAPH");
      return env != nullptr && std::string(env) == "local";
    }();
  return enabled;
}

///=============================================================================
uint64_t LocalGraph::query_timeout_ms()
{
  static const uint64_t timeout = [] {
      const char * env = std::getenv("RMW_ZENOH_GRAPH_QUERY_TIMEOUT_MS");
      if (env == nullptr || *env == '\0') {
        return DEFAULT_QUERY_TIMEOUT_MS;
      }
      return static_cast<uint64_t>(std::strtoull(env, nullptr, 10));
    }();
  return timeout;
}

///=============================================================================
LocalGraph::LocalGraph(
  std::shared_ptr<zenoh::Session> session,
  std::shared_ptr<zenoh::Session> query_session,
  std::shared_ptr<GraphCache> graph_cache,
  std::size_t domain_id,
  std::function<void()> on_graph_change)
: session_(std::move(session)),
  query_session_(std::move(query_session)),
  graph_cache_(std::move(graph_cache)),
  domain_id_(domain_id),
  on_graph_change_(std::move(on_graph_change)),
  zid_(session_->get_zid())
{
}

///=============================================================================
LocalGraph::~LocalGraph()
{
  shutdown();
}

///=============================================================================
void LocalGraph::fetch_into_graph(const std::string & interest_key)
{
  count("fetch " + interest_key);
  const std::string zid_str = zid_.to_string();
  for (const std::string & key : liveliness_keys(*query_session_, interest_key,
      query_timeout_ms()))
  {
    auto entity = liveliness::Entity::make(key);
    if (entity == nullptr || entity->zid() == zid_str) {
      continue;
    }
    {
      std::lock_guard<std::mutex> lock(mutex_);
      auto it = interests_.find(interest_key);
      if (it == interests_.end()) {
        return;
      }
      it->second.remote_keyexprs.insert(key);
    }
    graph_cache_->parse_put(key, true);
  }
}

///=============================================================================
void LocalGraph::on_sample(const std::string & interest_key, const zenoh::Sample & sample)
{
  const std::string key(sample.get_keyexpr().as_string_view());
  count("sample " + interest_key);
  const bool is_put = sample.get_kind() == zenoh::SampleKind::Z_SAMPLE_KIND_PUT;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = interests_.find(interest_key);
    if (is_shutdown_ || it == interests_.end()) {
      return;
    }
    auto entity = liveliness::Entity::make(key);
    if (entity == nullptr || entity->zid() == zid_.to_string()) {
      return;
    }
    if (is_put) {
      if (!it->second.remote_keyexprs.insert(key).second) {
        return;
      }
    } else if (it->second.remote_keyexprs.erase(key) == 0) {
      return;
    }
  }
  if (is_put) {
    graph_cache_->parse_put(key, true);
  } else {
    graph_cache_->parse_del(key, true);
  }
  on_graph_change_();
}

///=============================================================================
void LocalGraph::track(const liveliness::Entity & local_entity)
{
  const std::string own_key = local_entity.liveliness_keyexpr();
  const std::string interest_key = liveliness::interest_keyexpr(domain_id_, local_entity);
  bool new_interest = false;
  count("track " + own_key.substr(0, 160));
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (is_shutdown_) {
      return;
    }
    local_keyexprs_.insert(own_key);
    if (!interest_key.empty()) {
      Interest & interest = interests_[interest_key];
      new_interest = interest.users++ == 0;
    }
  }
  if (local_entity.type() != liveliness::EntityType::Node) {
    graph_cache_->parse_put(own_key, false);
  }

  if (new_interest) {
    fetch_into_graph(interest_key);
    auto options = zenoh::Session::LivelinessSubscriberOptions::create_default();
    options.history = true;
    zenoh::ZResult result;
    auto subscriber = session_->liveliness_declare_subscriber(
      zenoh::KeyExpr(interest_key),
      [this, interest_key](const zenoh::Sample & sample) {on_sample(interest_key, sample);},
      zenoh::closures::none,
      std::move(options),
      &result);
    if (result != Z_OK) {
      RMW_ZENOH_LOG_ERROR_NAMED(
        "rmw_zenoh_cpp", "Unable to subscribe to graph interest %s", interest_key.c_str());
    } else {
      std::lock_guard<std::mutex> lock(mutex_);
      auto it = interests_.find(interest_key);
      if (it != interests_.end()) {
        it->second.subscriber.emplace(std::move(subscriber));
      }
    }
  }
  on_graph_change_();
}

///=============================================================================
void LocalGraph::untrack(const liveliness::Entity & local_entity)
{
  const std::string own_key = local_entity.liveliness_keyexpr();
  const std::string interest_key = liveliness::interest_keyexpr(domain_id_, local_entity);
  std::optional<zenoh::Subscriber<void>> subscriber;
  std::unordered_set<std::string> remote_keys;
  count("untrack " + own_key.substr(0, 160));
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (local_keyexprs_.erase(own_key) == 0) {
      return;
    }
    if (!interest_key.empty()) {
      auto it = interests_.find(interest_key);
      if (it != interests_.end() && --it->second.users == 0) {
        subscriber = std::move(it->second.subscriber);
        remote_keys = std::move(it->second.remote_keyexprs);
        interests_.erase(it);
      }
    }
  }
  if (local_entity.type() != liveliness::EntityType::Node) {
    graph_cache_->parse_del(own_key, false);
  }
  if (subscriber.has_value()) {
    zenoh::ZResult result;
    std::move(subscriber).value().undeclare(&result);
  }
  for (const std::string & key : remote_keys) {
    graph_cache_->parse_del(key, true);
  }
  on_graph_change_();
}

///=============================================================================
bool LocalGraph::mirrored_keys(const std::string & keyexpr, std::vector<std::string> & keys) const
{
  const int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::now().time_since_epoch()).count();
  bool declare = false;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (is_shutdown_) {
      return false;
    }
    auto it = mirrors_.find(keyexpr);
    if (it == mirrors_.end()) {
      if (mirrors_.size() >= MAX_MIRRORS) {
        return false;
      }
      it = mirrors_.emplace(keyexpr, Mirror{}).first;
    }
    Mirror & mirror = it->second;
    if (mirror.seeded) {
      keys.assign(mirror.keys.begin(), mirror.keys.end());
      return true;
    }
    if (mirror.subscriber.has_value()) {
      return false;
    }
    auto & hits = mirror.hits_ms;
    hits.push_back(now);
    while (!hits.empty() && now - hits.front() > MIRROR_WINDOW_MS) {
      hits.erase(hits.begin());
    }
    declare = hits.size() >= MIRROR_AFTER_HITS;
    if (declare) {
      hits.clear();
    }
  }
  if (declare) {
    count("mirror " + keyexpr);
    auto options = zenoh::Session::LivelinessSubscriberOptions::create_default();
    options.history = true;
    zenoh::ZResult result;
    auto subscriber = session_->liveliness_declare_subscriber(
      zenoh::KeyExpr(keyexpr),
      [this, keyexpr](const zenoh::Sample & sample) {on_mirror_sample(keyexpr, sample);},
      zenoh::closures::none,
      std::move(options),
      &result);
    if (result != Z_OK) {
      return false;
    }
    {
      std::lock_guard<std::mutex> lock(mutex_);
      auto it = mirrors_.find(keyexpr);
      if (it == mirrors_.end() || is_shutdown_) {
        return false;
      }
      it->second.subscriber.emplace(std::move(subscriber));
    }
    // Peer-mode subscriber history can be partial, as with one-shot queries: seed the mirror from
    // the client session, skipping tokens the subscriber saw deleted meanwhile.
    std::vector<std::string> seed = liveliness_keys(*query_session_, keyexpr, query_timeout_ms());
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = mirrors_.find(keyexpr);
    if (it == mirrors_.end() || is_shutdown_) {
      return false;
    }
    Mirror & mirror = it->second;
    for (std::string & key : seed) {
      if (mirror.deleted_while_seeding.count(key) == 0) {
        mirror.keys.insert(std::move(key));
      }
    }
    mirror.deleted_while_seeding.clear();
    mirror.seeded = true;
    keys.assign(mirror.keys.begin(), mirror.keys.end());
    return true;
  }
  return false;
}

///=============================================================================
void LocalGraph::on_mirror_sample(const std::string & keyexpr, const zenoh::Sample & sample) const
{
  const std::string key(sample.get_keyexpr().as_string_view());
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = mirrors_.find(keyexpr);
    if (is_shutdown_ || it == mirrors_.end()) {
      return;
    }
    Mirror & mirror = it->second;
    if (sample.get_kind() == zenoh::SampleKind::Z_SAMPLE_KIND_PUT) {
      mirror.keys.insert(key);
      mirror.deleted_while_seeding.erase(key);
    } else {
      mirror.keys.erase(key);
      if (!mirror.seeded) {
        mirror.deleted_while_seeding.insert(key);
      }
    }
  }
  on_graph_change_();
}

///=============================================================================
std::shared_ptr<GraphCache> LocalGraph::query(const std::vector<std::string> & keyexprs) const
{
  auto result = std::make_shared<GraphCache>(zid_);
  // Our own entities come from local_keyexprs_ only: the router may still hold a token we
  // already undeclared.
  const std::string own_zid = zid_.to_string();
  std::unordered_set<std::string> seen;
  for (const std::string & keyexpr : keyexprs) {
    std::vector<std::string> keys;
    if (mirrored_keys(keyexpr, keys)) {
      count("local " + keyexpr);
    } else {
      count("query " + keyexpr);
      keys = liveliness_keys(*query_session_, keyexpr, query_timeout_ms());
    }
    for (std::string & key : keys) {
      if (!is_from_zid(key, own_zid) && seen.insert(key).second) {
        result->parse_put(key, false);
      }
    }
  }
  std::vector<std::string> local_keys;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    local_keys.assign(local_keyexprs_.begin(), local_keyexprs_.end());
  }
  for (const std::string & key : local_keys) {
    if (seen.insert(key).second) {
      result->parse_put(key, false);
    }
  }
  return result;
}

///=============================================================================
void LocalGraph::shutdown()
{
  std::vector<zenoh::Subscriber<void>> subscribers;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (is_shutdown_) {
      return;
    }
    is_shutdown_ = true;
    for (auto & [_, interest] : interests_) {
      if (interest.subscriber.has_value()) {
        subscribers.push_back(std::move(interest.subscriber).value());
      }
    }
    for (auto & [_, mirror] : mirrors_) {
      if (mirror.subscriber.has_value()) {
        subscribers.push_back(std::move(mirror.subscriber).value());
      }
    }
    mirrors_.clear();
    interests_.clear();
    local_keyexprs_.clear();
  }
  for (auto & subscriber : subscribers) {
    zenoh::ZResult result;
    std::move(subscriber).undeclare(&result);
  }
}
}  // namespace rmw_zenoh_cpp
