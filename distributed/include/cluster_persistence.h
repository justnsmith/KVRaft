#ifndef DISTRIBUTED_CLUSTER_PERSISTENCE_H
#define DISTRIBUTED_CLUSTER_PERSISTENCE_H

#include "replication_types.h"
#include <string>
#include <vector>

namespace distributed {

// Persists the known peer list to data_dir/cluster_peers.conf so that a
// restarted node can rejoin the cluster without manual peer reconfiguration.
//
// File format — plain text, one peer per line:
//   # comments ignored
//   <node_id> <host> <replication_port> <client_port>
//
// This is intentionally human-readable so operators can inspect and, if
// necessary, edit it before restarting a node.

class ClusterPersistence {
  public:
    explicit ClusterPersistence(const std::string &data_dir);

    // Write the peer list to disk.  Uses write-then-rename for atomicity.
    // Returns true on success.
    bool save(const std::vector<PeerInfo> &peers) const;

    // Read the peer list from disk.
    // Returns an empty vector if the file does not exist or cannot be parsed.
    std::vector<PeerInfo> load() const;

  private:
    std::string path_;  // full path to cluster_peers.conf
};

} // namespace distributed

#endif
