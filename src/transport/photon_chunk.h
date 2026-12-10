#pragma once
#include <memory>
#include <string>
#include <vector>

#include "chunkserver/chunk_types.h"
#include "chunkserver/local_chunk.h"
#include "chunkserver/rtc_events.h"
#include "client/chunkserver_client.h"
#include "service/admission.h"
#include "service/chunkserver_options.h"
#include "service/metrics_types.h"
namespace kyte::v2::local {
// Bounded, versioned Chunk RPC over Photon data streams.
class PhotonChunkServer {
 public:
  explicit PhotonChunkServer(LocalChunkStore& store, PhotonChunkServerOptions options = {});
  ~PhotonChunkServer();
  void SetRepairer(class ChunkRepairer* repairer);
  void SetMembership(class ChunkServerMembership* membership);
  Result Start(uint16_t port = 0);
  Result StartListener(uint16_t port = 0);  // Host registers InspectRequests with its scheduler.
  Result InspectRequests();
  // Stop listening and disconnect clients before waiting for storage completions.
  void CloseConnections();
  void Stop();
  uint16_t port() const;       // Bound TCP data port, zero if disabled.
  uint16_t rdma_port() const;  // Bound RDMA data port, zero if disabled.
  // Owner-only, synchronous configuration transactions. In-flight work is never cancelled.
  const PhotonChunkServerOptions& Options() const;
  void UpdateRpcTuning(const PhotonChunkServerOptions&);
  kyte::AdmissionConfig GetAdmissionConfig() const;
  Result UpdateAdmissionConfig(const kyte::AdmissionConfig& config);
  kyte::AdmissionSnapshot GetAdmissionSnapshot() const;
  RpcAdmissionStats GetRpcAdmissionStats() const;
  RpcConnectionStats GetConnectionStats() const;
  // Queue-only consumers can skip filesystem capacity sampling on the RTC owner.
  RpcMetricsSnapshot GetMetricsSnapshot(bool include_disk_allocation = true) const;
  const std::vector<RtcEvent>& CaptureRtcEvents();

 private:
  Result StartImpl(uint16_t port, bool embedded_watchdog);
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
// Source compatibility for existing demos/tests; new internal code uses the
// independent ChunkServerClient header, and user applications use kytestore::Sdk.
using PhotonChunkClient = kytestore::client::ChunkServerClient;
}  // namespace kyte::v2::local
