#pragma once
#include <photon/net/socket.h>

#include <functional>

#include "transport/rdma/protocol.h"
#include "transport/rdma/queue_pair.h"

namespace kytestore::wire::rdma {
photon::net::ISocketClient* NewClient(kytestore_rdma_params_t params = {});
bool ReportsPlan(photon::net::ISocketStream*);
uint64_t BindPlan(photon::net::ISocketStream*);
photon::net::ISocketServer* NewServer(std::function<bool()> has_room = {}, size_t budget = SIZE_MAX,
                                      QueuePairOptions options = {});
bool Disconnected(photon::net::ISocketStream* socket);
Counters Observe(photon::net::ISocketStream* socket);
}  // namespace kytestore::wire::rdma
