#pragma once
#include <photon/net/socket.h>

#include <functional>

#include "transport/rdma/protocol.h"

namespace kytestore::wire::rdma {
photon::net::ISocketClient* NewClient();
photon::net::ISocketServer* NewServer(std::function<bool()> has_room = {});
bool Disconnected(photon::net::ISocketStream* socket);
Counters Observe(photon::net::ISocketStream* socket);
}  // namespace kytestore::wire::rdma
