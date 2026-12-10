#pragma once

// Initial transport choice for a new ChunkServer data connection. Both choices
// permit the other advertised transport before issuing any application request.
typedef enum { KYTESTORE_PREFER_TCP = 0, KYTESTORE_PREFER_RDMA = 1 } kytestore_transport_preference_t;
