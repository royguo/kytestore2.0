# RSClient and MSClient endpoint selection and retries

This document retains the design from the review phase. RS and SDK directory calls, as well as the heartbeat communication between CS and MS, have been integrated into the public node pool. RS reads the seed address from the configuration, while MS's address is discovered by RS. Both entities maintain independent addresses, health status, and polling cursors. A Client is bound to a specific namespace. The same node pool is shared among concurrent requests from this Client, and cooling is only applied to this Client.[Implemented interfaces](../../include/kyte/control/endpoint_pool.h) · [Operational contract](../publish/rootserver.md)

## Integration points

| Existing path | Existing guarantee | Planned integration |
|---|---|---|
| `RootServerClient::Run` | Both native threads and Photon have their own transmission implementations. The binding of the namespace was discovered for the first time, and the preferred RS is selected based on `attempt_id`. | Hand over the loop that iterates through each address once to the node pool. The RS protocol layer continues to verify the namespace, complete directory pages, leases, sessions, and registration receipts.[Implementation](../../src/client/root_client.cc) |
| `BlobDirectory::Catalog` | Cache RS returns MS directory, Create generates a 128-bit operation ID per call | Create and Lookup share the MS node pool. Retain directory expiration refresh and credential writing. Remove the redundant retries from the outer two rounds and inner traversal.[Implementation](../../src/sdk/blob_directory.cc) |
| CS's `NetworkMetaServerClient::Heartbeat` | RS discovers MS, Photon sends heartbeats, verifies namespace and original disk session. | Use the same node pool and error classification. The scheduled heartbeat is still initiated by the existing scheduler and is resent from the same session.[Client](../../src/client/meta_heartbeat_client.cc) · [Server](../../src/metaserver/replicas.cc) |

The other MS methods already have in-process interfaces. When RPC is introduced in the future, each method will need to declare replay rules. Data reading and writing between Blob and CS follow their own request paths.[MS Interface](../../include/kyte/meta/client.h)

## Scheduling rules

| Option | Recommended default | Meaning |
|---|---:|---|
| `retries_per_endpoint` | 1 | After the first attempt, the same address can only be tried once more before moving to the next available address. |
| `max_extra_attempts` | 5 | A logical call can send up to five additional messages. The same service RPC can be sent up to six times together with the first attempt. |
| `failures_to_open` | 3 | If the same address experiences three consecutive node failures across requests, it will enter a cooling period. If the threshold is reached, switching can be done in advance. |
| `initial_cooldown_us / max_cooldown_us` | 5 seconds / 30 seconds | When half-open detection fails continuously, backoff is performed for 5, 10, 20, 30 seconds. The jitter is calculated at 80% to 100% of the baseline duration, with 30 seconds as the upper limit. |

1. In a regular call, the first available address is selected based on polling, and the cursor is advanced to the next item at the actual selected address. Only one attempt is made at a time. The response is returned immediately after the normal process is completed. The first RS identity discovery starts with the first seed configured. If the budget for this round is only sufficient to check a limited number of seeds, the next round will continue from the positions that have not yet been checked. When the preferred observer for registration goes missing, this cursor is also used for the backup address, to prevent the end of the long list from never being tried. After binding, all requests carry the same namespace.
2. Continuous failures are counted in the order of completion within the current level of the address. When the threshold is reached, the address is skipped. When the cooling period expires, the next normal request will obtain the unique permission to perform the detection. Effective responses from the same namespace can close the circuit breaker, while a clear endpoint failure will re-enable the cooling. If the shared dependency is still unavailable, the detection permission must be released, and the process will be retried after the initial cooling period. After entering a new level, late responses from old requests cannot lift the cooling. Detection cancellations or early local returns must also release the permission.
3. All addresses should return as soon as possible during cooling periods. Subsequent requests will trigger probes after the cooling period expires. If the MS directory allows for one failure to refresh, only those newly available nodes will be attempted to be refreshed. After entering the cooling period, ongoing calls should continue to be processed. Regular clients do not need to initiate threads or go into hibernation. Evidence of initial writes that may have been committed should be retained, as well as confirmed namespace mismatches. Regular failures should be returned with a `Unavailable` or `DeadlineExceeded` status based on the remaining duration. The local cooling time is independent of the RS lease's `retry_after_us`.
4. Each business call establishes an absolute deadline for a monotonic clock. Cold start, pagination, one-time-on-demand refresh, and all actual retries share this deadline and additional attempt budget. Successfully reading a new directory page is considered normal operation. Repeated reading of the same page consumes additional budget. The current upper limit for direct connection to RS is 3 seconds, while the default upper limit for Blob SDK calls is 30 seconds. Single transmissions are constrained by RPC limits. For other candidates, remaining time is allocated based on the number of remaining attempts, allowing subsequent nodes to have opportunities to try. If the caller's budget is exhausted, a immediate return is provided. Timesouts caused solely by the caller's short deadline are not counted as node failures.
5. The MS directory of the SDK is discovered first during cold start or expiration. After exhausting the current candidates, each logical call can refresh the RS once more. The same directory level is refreshed by one call, and other calls can wait for the same result within their own deadline. The failure refresh for the same Client occurs at least after an initial cooling period, to prevent each SDK request from triggering a discovery. The cooling status and the number of times a same address has been used are retained. New addresses become available, while removed addresses stop accepting new attempts. If the refresh fails, the original known results and written evidence are retained. The CS heartbeat uses the results of the current discovery.

When A fails to connect twice in a row, the request is redirected to B. If B succeeds, the next request from A fails again, and A immediately enters a cooling period. This distinction allows for recovery from single network disruptions and also limits the number of requests directed at a faulty node. In the event of simultaneous failures of all nodes, cold starts and side-effect-prone retries are also subject to the aforementioned budget constraints.

## Error attribution and write replay

Currently, `Resolve` may return `Unavailable` for both "No valid leases on the disk" and "RS cannot access MySQL". Ignoring these status codes will result in the health of RS being suspended. It is recommended to add a unified internal response prompt in the existing control frames for RS response packets, MS directory operation response packets, and MS heartbeat ACKs, indicating the origin of the error and the evidence held by the server. During implementation, the versions, encoding, and protocol testing of these three internal protocols should be updated simultaneously. The `Status` of the public SDK should maintain its original semantics. The server should fill in the cause when it can be distinguished, while the client should not parse error strings. [Disk Parsing](../../src/rootserver/mysql/store.cc) · [MS Control Protocol](../../src/metaserver/control_rpc.cc)

| Fact | Call | Endpoint health |
|---|---|---|
| DNS or connection failures, connection interruptions, truncated response packets received, endpoint timeout with a separate attempt budget | Retry based on sent evidence and replay rules. Switch to another node after reaching N attempts. Directly switch to another node for packets with format errors | Count as one node failure. Local timeout before the call, active cancellation, and local encoding errors are not counted |
| The instance is starting, listening is normal, but the instance cannot provide services for the time being | Can directly switch to another node | Clearly attributed to this node, counted as one failure |
| Verified `NamespaceMismatch` | Immediately switch to other candidates and retain the original namespace. Return a mismatch if there are no correct candidates | Immediately cool down the address for this namespace |
| `LookupBlobId` returns `NotFound`, target disks with expired leases, parameter errors, or business conflicts. | Return the business results as they were. The RS registration will return the heartbeat scheduler when it receives `Busy + retry_after_us`. | Normal business response packets, node is reachable |
| Shared MySQL is temporarily unwriteable, database lock waiting, and other clear dependency failures | At most one attempt with another node of the same service during the entire call, subject to the total budget and replay rules. Shared dependency errors do not trigger repeated refreshing of the MS directory | Not counted as consecutive node failures |
| The write request has begun to be sent and has not received a valid response, or the server has explicitly returned `OutcomeUnknown`. | Retain uncertain results. Only allow replay of protected operations with the same identity | Loss of connection can affect node health. Loss of MySQL COMMIT acknowledgments is a dependency failure. |

Ordinary reads can be replayed. For writes, ensure that each method adheres to its own contract. Service processes are stateless, only providing conditions for other nodes to take over.

| Operation | Identity and decision to preserve across attempts |
|---|---|
| MS `CreateBlob` | The same namespace, operation ID, name, and all creation parameters. If A has already committed the operation but the response packet is lost, B can retrieve the same BlobId from the shared transaction receipt. The fact that only the name is occupied does not cancel the previous write operation.[Transaction acknowledgments.](../../src/metaserver/service.cc) |
| Initial registration and lease renewal for RS, MS publishing addresses to RS. | The registration continues to use `attempt_id` and the original request. The renewal continues to use the original `session + heartbeat_sn`. The MS address is published using the original `instance_id + heartbeat_sn`. All original parameters are retained. The expired or replaced session is the current reality, and it alone cannot determine whether the previous attempt was successful.[Registration and lease renewal.](../../src/rootserver/mysql/store.cc) · [MS address publication.](../../src/rootserver/mysql/discovery.cc) |
| CS sending heartbeats to MS. | Replay the same `namespace_id + node_id + disk_id + session`. MS will repeatedly confirm the same session, and the old session will still be rejected according to existing rules. [Heartbeat transactions.](../../src/metaserver/replicas.cc) |
| Subsequent write interfaces lacking idempotent contracts. | By default, the node is only reattempted when it can be proven that no side effects occurred. If the result is unknown, return `OutcomeUnknown`, along with the original reason. |

If the same write has already been potentially committed, only a successfully verified confirmation or an authoritative final response from the same operation can settle the issue. Subsequent attempts that are not executed, have an empty address directory, have the deadline expired, or are in the `Busy` state will retain the previous `OutcomeUnknown`. The RS's address takeover also has a local observation window. It is recommended that the current CS try to remember the RS that actually returns the wait prompt, schedule according to the prompt, and prioritize returning to this observer. If the observer goes missing, another RS can be selected, and the corresponding security wait may start again.[Lease takeover.](../publish/rootserver.md)

## Proposed C++ interface

The common parts of the client will be placed in `include/kyte/control/endpoint_pool.h` and `src/client/control_endpoint_pool.cc`. RS and MS each have a `ControlEndpointPool`. Currently, Native and Photon transmission provide one call each. The following demonstrates the review interface, and the implementation of the address status is part of the private section of the node pool.

```cpp
#include "kyte/io_deadline.h"
#include "kytestore/chunk_options.h"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

namespace kyte::control {
using Endpoint = kytestore::ChunkServerEndpoint;
using Result = kytestore::client::Result;
using Deadline = kyte::v2::local::IoDeadline;

struct RetryOptions {
  unsigned retries_per_endpoint = 1;
  unsigned max_extra_attempts = 5;
  unsigned failures_to_open = 3;
  uint64_t initial_cooldown_us = 5'000'000;
  uint64_t max_cooldown_us = 30'000'000;
};

struct RetryBudget {
  Deadline deadline;
  unsigned extra_attempts_left;
};

enum class Replay { ConfirmedNoEffectOnly, ReadOnly, IdempotentMutation };
enum class FailureScope { Request, Endpoint, Dependency };
enum class Execution { NoEffectThisAttempt, MayHaveApplied, OperationDecided };

struct AttemptResult {
  Result status;
  FailureScope scope;
  Execution execution;
};

struct EndpointPreference {
  uint64_t affinity_key;
  std::optional<Endpoint> observer;
};

class ControlEndpointPool {
 public:
  explicit ControlEndpointPool(RetryOptions options = {});
  void ReplaceEndpoints(std::span<const Endpoint> endpoints);

  // SendOnce(const Endpoint&, const Deadline&) -> AttemptResult.
  // Refresh(RetryBudget&) -> Result. A successful refresh publishes the new endpoints.
  template<class SendOnce, class Refresh = std::nullptr_t>
  Result Call(RetryBudget&, Replay, SendOnce&& send_once,
              const EndpointPreference* preferred = nullptr, Refresh&& refresh = nullptr);

 private:
  struct EndpointState;
  RetryOptions options_;
  std::mutex mutex_;
  std::vector<std::shared_ptr<EndpointState>> peers_;
  std::size_t next_ = 0;
};
}
```

`SendOnce` accesses only one address at a time. The adapter verifies the namespace and response identity, retains method-specific outputs, and delivers only the accepted results at the end of the call. Once transmission begins, it is processed as soon as possible, unless a credible non-execution proof is obtained. The reuse of response hints depends on the values of `FailureScope` and `Execution`. For example, when the target disk lease expires, it is represented as `Request + NoEffectThisAttempt`. When the instance is not ready, it is represented as `Endpoint + NoEffectThisAttempt`. When the MySQL commit confirmation is lost, it is represented as `Dependency + MayHaveApplied`. The server only reports `OperationDecided` when there is a proof of submission or acknowledgment for the method. In the absence of a credible response, a conservative classification is provided by the transmission progress. The replay permission is determined by the `Replay` declaration of the method.

Normal requests use polling. Registration requests can include a stable `affinity_key` and known observers. The pool lock only protects the cursor, address set, and state publication. DNS, TCP, Photon waiting, directory refresh, and business callbacks all execute outside the lock. Each attempt only holds a reference to the selected address and its state. After the address is deleted from the directory, late completion can only affect the old records. The number of addresses determines the persistent space of the pool, and there is no need to copy the entire directory or create background threads for normal paths.

## Acceptance tests

| Test | Expected result |
|---|---|
| Injecting a clock, A refuses to connect, B is normal, then A recovers | Verify the number of times at the same address, accumulate across requests, skip cooling addresses, and rejoin the polling after recovery. 100 concurrent requests will only generate one probe at the cooling boundary, and old successful responses cannot lift the new cooling. |
| Two MSs share MySQL, A loses the reply after Create is committed | B receives the same operation ID and parameters, and returns the original BlobId. There is only one Blob in the database. If B also goes missing, the SDK returns `OutcomeUnknown` and the original reason. |
| Two RSs report the same business error, or lose shared MySQL simultaneously | Nodes are not penalized if the target disk expires. Shared failures are bounded and switchable. Stopping after reaching the outer deadline. No RPC sent during overall cooling |
| RSs take over waiting, mix with other namespaces, old session heartbeats | Keep waiting prompts and observers, do not submit across namespaces, do not accept old sessions |
| RSs with longer than budget seed lists continue to fail | Single calls are still bounded. Subsequent calls continue from the backup cursor, reaching the last healthy node in the list |
| MS directory deletion, addition, or rearrangement of addresses, with ongoing calls in progress | Refresh and merge, retaining the cooling and retry budgets for the same addresses. New nodes can take over, and the status of the old response's address cannot be updated again. Successful pagination does not consume retry budgets. |

During verification, existing injection points for the lost Create response and multi-RS testing can be reused. Observations should include additional attempts, cross-node switching, cooling periods, detection results, and budget exhaustion, categorized by service. Node state transitions can record addresses, error causes, and cooling durations. Counter labels should use fixed categories for services and causes. [MS injection points](../../src/metaserver/control_rpc.cc) · [Multi-RS testing](../../tests/ut/run_rootserver.py)
