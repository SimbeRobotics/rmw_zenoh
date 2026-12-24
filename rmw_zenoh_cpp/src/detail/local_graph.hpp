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

#ifndef DETAIL__LOCAL_GRAPH_HPP_
#define DETAIL__LOCAL_GRAPH_HPP_

#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <zenoh.hxx>

#include "graph_cache.hpp"
#include "liveliness_utils.hpp"

namespace rmw_zenoh_cpp
{
/// True when RMW_ZENOH_GRAPH=local.
bool local_graph_mode_enabled();

/**
 * Graph state for RMW_ZENOH_GRAPH=local. Instead of mirroring every liveliness token on the robot,
 * the process keeps only its own entities plus the remote entities its own entities need for
 * events (matched counts, service availability, buffer endpoint discovery). Every other graph
 * query is answered by a liveliness_get to the router at the time it is asked.
 */
class LocalGraph final
{
public:
  /// session carries the interest subscribers (the data session: a client session would keep a
  /// key expression mapping for every remote token it ever saw); query_session answers one-shot
  /// graph queries (a client session: peer-mode liveliness queries can return partial answers).
  LocalGraph(
    std::shared_ptr<zenoh::Session> session,
    std::shared_ptr<zenoh::Session> query_session,
    std::shared_ptr<GraphCache> graph_cache,
    std::size_t domain_id,
    std::function<void()> on_graph_change);

  ~LocalGraph();

  /// Add a local entity's token and, on first use of its interest key, fetch and subscribe to the
  /// remote entities it needs.
  void track(const liveliness::Entity & local_entity);

  /// Remove a local entity's token; drop the interest and its remote entities with the last user.
  void untrack(const liveliness::Entity & local_entity);

  /// A fresh GraphCache holding every token matching any of the key expressions, plus all local
  /// tokens. Asks the router; nothing is kept after the caller drops it.
  std::shared_ptr<GraphCache> query(const std::vector<std::string> & keyexprs) const;

  /// Undeclare all liveliness subscribers.
  void shutdown();

  static uint64_t query_timeout_ms();

private:
  struct Interest
  {
    std::size_t users{0};
    std::optional<zenoh::Subscriber<void>> subscriber;
    std::unordered_set<std::string> remote_keyexprs;
  };

  /// A query key expression polled often enough gets a standing liveliness subscriber (a mirror),
  /// so later queries on it are answered locally instead of by the router.
  struct Mirror
  {
    std::vector<int64_t> hits_ms;
    std::optional<zenoh::Subscriber<void>> subscriber;
    bool seeded{false};
    std::unordered_set<std::string> keys;
    std::unordered_set<std::string> deleted_while_seeding;
  };

  bool mirrored_keys(const std::string & keyexpr, std::vector<std::string> & keys) const;
  void on_mirror_sample(const std::string & keyexpr, const zenoh::Sample & sample) const;
  void on_sample(const std::string & interest_key, const zenoh::Sample & sample);
  void count(const std::string & what) const;
  void fetch_into_graph(const std::string & interest_key);

  std::shared_ptr<zenoh::Session> session_;
  std::shared_ptr<zenoh::Session> query_session_;
  std::shared_ptr<GraphCache> graph_cache_;
  std::size_t domain_id_;
  std::function<void()> on_graph_change_;
  zenoh::Id zid_;

  mutable std::mutex mutex_;
  std::unordered_map<std::string, Interest> interests_;
  std::unordered_set<std::string> local_keyexprs_;
  bool is_shutdown_{false};
  mutable std::unordered_map<std::string, Mirror> mirrors_;
  mutable std::mutex stats_mutex_;
  mutable std::unordered_map<std::string, uint64_t> stats_;
  mutable int64_t stats_last_dump_{0};
};
}  // namespace rmw_zenoh_cpp

#endif  // DETAIL__LOCAL_GRAPH_HPP_
