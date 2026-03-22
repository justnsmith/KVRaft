#ifndef KV_METRICS_SERVER_H
#define KV_METRICS_SERVER_H

#include <atomic>
#include <cstdint>
#include <thread>

namespace metrics {

// Lightweight HTTP server that serves Prometheus metrics at /metrics.
//
// Binds to the given port and responds to any HTTP GET with the Prometheus
// text exposition format.  Non-GET requests get a 405.  Unknown paths get
// a 301 redirect to /metrics.
//
// Usage:
//   metrics::MetricsServer server(9090);
//   server.start();  // spawns background thread
//   // ... application runs ...
//   server.stop();   // joins thread, closes socket

class MetricsServer {
  public:
    explicit MetricsServer(uint16_t port);
    ~MetricsServer();

    MetricsServer(const MetricsServer &) = delete;
    MetricsServer &operator=(const MetricsServer &) = delete;

    void start();
    void stop();

  private:
    uint16_t port_;
    int listen_fd_ = -1;
    std::thread server_thread_;
    std::atomic<bool> shutdown_{false};

    void serverLoop();
    void handleRequest(int client_fd);
};

} // namespace metrics

#endif
