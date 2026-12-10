#include "client/chunkserver_client.h"

#include <photon/thread/thread.h>
#include <poll.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cstring>
#include <optional>

#include "client/metrics.h"
#include "common/append_dispatch_probe.h"
#include "common/log.h"
#include "common/system_util.h"
#include "transport/chunk_socket.h"
#include "transport/photon_wire.h"
namespace kytestore::client {
using namespace kytestore::wire;
class ClientTransport {
 public:
  static Result Error(bool sent = false, bool mutation = false) {
    const int error = errno;
    const bool disconnected = error == ECONNRESET || error == EPIPE || error == ENOTCONN || error == ECONNABORTED ||
                              error == ESHUTDOWN || error == ENETRESET;
    const bool uncertain = sent && (mutation || disconnected);
    auto result =
        NormalizeTransport({Code::kIoError, std::string("transport: ") + std::strerror(error), true, uncertain, error});
    result.transport_before_send = !sent;
    return result;
  }
};

struct ChunkServerClient::Impl {
  ChunkTransport transport = ChunkTransport::Tcp;  // Actual transport of the bound data stream.
  RequestOrigin source;                            // Request origin used in framing.
  ChunkServerTarget bound_target;                  // Stable node and disk verified on this connection.
  bool explicitly_bound = false;                   // Target validation was explicitly requested.
  ChunkWireTrace::Sampler wire_sampler;            // Selects physical data RPCs on this lane when requested.
  explicit Impl(RequestOrigin s) : source(s) {}
  std::unique_ptr<photon::net::ISocketClient> dialer;   // Socket client used to establish the connection.
  std::unique_ptr<photon::net::ISocketStream> stream;   // Currently connected RPC stream.
  photon::mutex lock;                                   // Serializes exchanges on the stream.
  long owner = kytestore::SystemUtil::ThreadId();       // Thread owning the Photon connection.
  uint64_t timeout = ClientOptions::kDefaultTimeoutUs;  // Request timeout in microseconds.
  uint64_t sequence = 0;                                // Next RPC correlation sequence.
  uint64_t last_request_us = 0;                         // Timestamp of the latest request in microseconds.
  // A lane owns the stream and has no pending replies here. Readability means EOF, error or a stray frame.
  void DropFailedStream() {
    if (transport == ChunkTransport::Rdma) failed_rdma_stream = true;
    stream.reset();
  }
  bool failed_rdma_stream = false;  // Prefer the alternative on the next bind after this lane loses an RDMA stream.
  bool IdleDisconnected(uint64_t now) const {
    if (!stream) return true;
    if (!last_request_us || now - last_request_us < ClientOptions::kIdlePeerProbeUs) return false;
    return ChunkSocket::IdleDisconnected(transport, stream.get());
  }
  Result MutateInstance(Operation op, uint64_t id, uint64_t uid, uint64_t offset, uint64_t length) {
    if (!uid) return {Code::kInvalidArgument, "local unique_id is required"};
    InstanceFields fields;
    FrameCodec::Encode(fields, InstanceSlot::UniqueId, uid);
    const std::string_view input(reinterpret_cast<const char*>(fields.data()), fields.size());
    std::string output;
    return Call(op, id, offset, length, {&input, 1}, output);
  }
  Result Call(Operation op, uint64_t id, uint64_t offset, uint64_t length, std::span<const std::string_view> input,
              std::string& output, void* direct = nullptr, ClientGroupTrace* trace = nullptr, bool grouped = false,
              uint64_t* actual_offset = nullptr, kytestore_append_info_t* receipt = nullptr,
              std::span<const iovec> destination = {}, uint64_t operation_timeout = 0, uint64_t expect_uid = 0,
              kytestore_seal_info_t* seal = nullptr, std::optional<SealMode> recovery_mode = std::nullopt,
              uint64_t receipt_deadline_us = 0) {
    if (kytestore::SystemUtil::ThreadId() != owner) return {Code::kInvalidArgument, "wrong client owner thread"};
    if (source != RequestOrigin::Sdk && source != RequestOrigin::Internal)
      return {Code::kInvalidArgument, "RPC source"};
    if (op == Operation::Append || op == Operation::Read || op == Operation::Trim) {
      auto range = ValidateRange(offset, length);
      if (!range.ok()) return range;
    }
    if (op == Operation::Append || op == Operation::Read) {
      auto valid = ValidatePayload(length);
      if (!valid.ok()) return valid;
    }
    if (input.size() > ClientOptions::kMaxAppendBatch) return {Code::kInvalidArgument, "too many append segments"};
    photon::scoped_lock guard(lock);
    if (!explicitly_bound && (recovery_mode || op == Operation::Inventory ||
                              (op == Operation::Delete && offset == uint64_t(DeleteMode::Notify))))
      return {Code::kInvalidArgument, "physical notification or recovery requires an expected node and disk"};
    if (!stream) return {Code::kUnavailable, "client disconnected", true, false};
    const auto now = SystemUtil::MonotonicMicros();
    if (IdleDisconnected(now)) {
      DropFailedStream();
      Result lost{Code::kUnavailable, "idle ChunkServer connection closed before send", true, false};
      lost.transport_before_send = true;
      return lost;
    }
    last_request_us = now;
    Header request{};
    const auto tag = ++sequence;
    const auto tracing = wire_sampler.Select(kytestore::tracing::Context::Options(), op, source);
    ChunkStream socket{stream.get(), transport};
    ChunkWireTrace wire_trace(socket, tracing, op, false, id, tag, now,
                              {expect_uid, bound_target.node_id, bound_target.disk_id});
    FrameCodec::SetTraceOptions(request, tracing);
    FrameCodec::Encode(request, HeaderSlot::UniqueId, expect_uid);
    const bool freezing = recovery_mode == SealMode::FreezeAtLocalEnd;
    if (recovery_mode) FrameCodec::Encode(request, HeaderSlot::SealMode, uint64_t(*recovery_mode));
    FrameCodec::Encode(request, HeaderSlot::Magic, kMagic);
    FrameCodec::Encode(request, HeaderSlot::OperationOrStatus,
                       FrameCodec::OperationWord(op, recovery_mode ? RequestOrigin::Internal : source, grouped));
    FrameCodec::Encode(request, HeaderSlot::ChunkId, id);
    FrameCodec::Encode(request, HeaderSlot::Offset, offset);
    FrameCodec::Encode(request, HeaderSlot::Length, length);
    FrameCodec::Encode(request, HeaderSlot::Tag, tag);
    PhotonWireIO::Deadline deadline(operation_timeout ? operation_timeout : timeout);
    if ((op == Operation::Append || op == Operation::Read) && length > KYTESTORE_IO_SOFT_LIMIT)
      LOG_EVERY_N_SECONDS(WARNING, 30, (logging::Fields{expect_uid, bound_target.node_id, bound_target.disk_id}),
                          "large client IO: op=%llu chunk=%llu bytes=%llu exceeds soft limit 16 MiB; hard limit 64 MiB "
                          "must not be exceeded",
                          (unsigned long long)op, (unsigned long long)id, (unsigned long long)length);
    {
      ClientStageScope checksum(trace, KYTESTORE_CLIENT_REQUEST_CRC);
      if (trace) {
        KYTE_FAULT_DELAY("client.request_crc", photon::thread_usleep);
      }
      if (!PhotonWireIO::ChecksumRequest(request, input, deadline, nullptr,
                                         trace ? trace->Time(KYTESTORE_CLIENT_REQUEST_CRC_WORK) : nullptr))
        return {Code::kDeadlineExceeded, "CRC deadline before send; not sent"};
    }
    std::array<iovec, ClientOptions::kMaxAppendBatch + 1> vectors{};
    vectors[0] = {request.data(), request.size()};
    for (size_t i = 0; i < input.size(); ++i) vectors[i + 1] = {const_cast<char*>(input[i].data()), input[i].size()};
    Header response{};
    const bool mutation = op != Operation::Read && op != Operation::Info && op != Operation::Inventory &&
                          op != Operation::OpenReplica && op != Operation::ReplicaInfo;
    {
      ClientStageScope send(trace, KYTESTORE_CLIENT_SEND);
      if (trace) {
        KYTE_FAULT_DELAY("client.send", photon::thread_usleep);
      }
      bool sent = false;
      KYTE_APPEND_PROBE(op == Operation::Append, Sending, id, offset, 0, 0, 0, 0);
      if (!PhotonWireIO::SendV(socket, vectors.data(), input.size() + 1, deadline, nullptr, &sent)) {
        auto result = ClientTransport::Error(sent, mutation);
        if (!sent && result.transport_errno == ETIMEDOUT) {
          result.code = Code::kDeadlineExceeded;
          result.message = "send deadline before first request byte";
        }
        DropFailedStream();
        return result;
      }
    }
    KYTE_APPEND_PROBE(op == Operation::Append, Sent, id, offset, 0, 0, 0, 0);
    if (FrameCodec::OneWay(request)) return {};
    // Only a fully transmitted mutation can use this shared receipt window. Never extend admission or send.
    if (receipt_deadline_us) deadline = PhotonWireIO::Deadline(PhotonWireIO::Deadline::Until(receipt_deadline_us));
    {
      ClientStageScope wait(trace, KYTESTORE_CLIENT_RESPONSE_WAIT);
      if (!PhotonWireIO::ReceiveHeader(socket, response, deadline)) {
        auto result = ClientTransport::Error(true, mutation);
        DropFailedStream();
        return result;
      }
    }
    KYTE_APPEND_PROBE(op == Operation::Append, Header, id, offset, 0, 0, 0, 0);
    const auto code = FrameCodec::Decode(response, HeaderSlot::OperationOrStatus),
               bytes = FrameCodec::Decode(response, HeaderSlot::Length);
    const auto cause = FrameCodec::Decode(response, HeaderSlot::ResponseCause);
    const auto prefix = FrameCodec::Decode(response, HeaderSlot::ChunkId);
    if (FrameCodec::Decode(response, HeaderSlot::Magic) != kMagic ||
        FrameCodec::Decode(response, HeaderSlot::Tag) != tag ||
        FrameCodec::Decode(response, HeaderSlot::TraceId) != tracing.trace_id || bytes > kHardLimit ||
        !IsValidCode(cause) || (cause && code != uint64_t(Code::kOutcomeUnknown)) || prefix > bytes ||
        (op == Operation::Append ? (prefix < AppendFields{}.size() || prefix > kMaxAppendPrefix) : prefix != 0) ||
        (code && bytes - prefix > kMaxErrorBytes) || !IsValidCode(code)) {
      DropFailedStream();
      return NormalizeTransport({Code::kProtocolError, "invalid RPC response", true, mutation});
    }
    const auto expected = op == Operation::Read                                            ? length
                          : (op == Operation::Info || freezing)                            ? InfoFields{}.size()
                          : (op == Operation::OpenReplica || op == Operation::ReplicaInfo) ? ReplicaFields{}.size()
                          : op == Operation::Repair                                        ? RepairReply{}.size()
                                                                                           : 0;
    if (!code && (op == Operation::Inventory ? !protocol::ChunkInventoryPage::ValidSize(bytes, length)
                                             : bytes - prefix != expected)) {
      DropFailedStream();
      return NormalizeTransport({Code::kProtocolError, "unexpected RPC result length", true, mutation});
    }
    uint32_t crc;
    {
      ClientStageScope checksum(trace, KYTESTORE_CLIENT_RESPONSE_CRC);
      crc = FrameCodec::HeaderCrc(response);
    }
    auto verify = [&]() -> Result {
      if (FrameCodec::Decode(response, HeaderSlot::Crc) == crc) {
        ChunkWireTrace::ResponseComplete(socket);
        return {};
      }
      DropFailedStream();
      return NormalizeTransport({Code::kCrcFailed, "RPC response CRC32C mismatch", true, mutation});
    };
    ClientStageScope receive(trace, KYTESTORE_CLIENT_RESPONSE_BODY);
    if (!code && op == Operation::Read && !destination.empty()) {
      while (!destination.empty()) {
        std::array<iovec, 64> batch;
        const auto count = std::min(batch.size(), destination.size());
        std::copy_n(destination.begin(), count, batch.begin());
        if (!PhotonWireIO::ReceiveV(socket, batch.data(), count, deadline, &crc, nullptr,
                                    trace ? trace->Time(KYTESTORE_CLIENT_RESPONSE_CRC) : nullptr)) {
          auto result = ClientTransport::Error(true);
          DropFailedStream();
          return result;
        }
        destination = destination.subspan(count);
        if (!destination.empty()) photon::thread_yield();
      }
      return verify();
    }
    if (!code && op == Operation::Read && direct) {
      if (!PhotonWireIO::Receive(socket, direct, bytes, deadline, &crc, nullptr,
                                 trace ? trace->Time(KYTESTORE_CLIENT_RESPONSE_CRC) : nullptr)) {
        auto result = ClientTransport::Error(true);
        DropFailedStream();
        return result;
      }
      return verify();
    }
    // Receive the small receipt separately; successful Appends allocate no response body.
    std::array<unsigned char, kMaxAppendPrefix> metadata;
    if (prefix && !PhotonWireIO::Receive(socket, metadata.data(), prefix, deadline, &crc, nullptr)) {
      auto result = ClientTransport::Error(true, mutation);
      DropFailedStream();
      return result;
    }
    std::string body(bytes - prefix, '\0');
    if (!PhotonWireIO::Receive(socket, body.data(), body.size(), deadline, &crc, nullptr,
                               trace ? trace->Time(KYTESTORE_CLIENT_RESPONSE_CRC) : nullptr)) {
      auto result = ClientTransport::Error(true, mutation);
      DropFailedStream();
      return result;
    }
    auto checked = verify();
    if (!checked.ok()) return checked;
    if (receipt_deadline_us && deadline.Expired())
      return UnknownMutation({Code::kDeadlineExceeded, "append receipt arrived after the collection window"});
    if (op == Operation::Append) {
      const auto actual = FrameCodec::Decode(response, HeaderSlot::Offset);
      const auto eof = FrameCodec::Decode(metadata, AppendSlot::ObservedEof);
      const auto uid = FrameCodec::Decode(metadata, AppendSlot::UniqueId);
      const auto node_size = FrameCodec::Decode(metadata, AppendSlot::NodeBytes);
      const auto names = prefix - AppendFields{}.size();
      const auto* node = reinterpret_cast<const char*>(metadata.data() + AppendFields{}.size());
      if (FrameCodec::Decode(metadata, AppendSlot::Chunk) != id || node_size > KYTESTORE_NODE_ID_MAX ||
          node_size > names || names - node_size > KYTESTORE_DISK_ID_MAX || std::memchr(node, 0, names) ||
          (code && actual != UINT64_MAX) || (eof != UINT64_MAX && eof > uint64_t(INT64_MAX)) ||
          (!code && (actual > uint64_t(INT64_MAX) - length || eof != actual + length || actual != offset ||
                     uid != expect_uid)) ||
          (code == uint64_t(Code::kOffsetMismatch) &&
           (uid != expect_uid || !uid || eof == UINT64_MAX || eof == offset))) {
        DropFailedStream();
        return NormalizeTransport({Code::kProtocolError, "invalid append receipt", true, true});
      }
      if (actual_offset) *actual_offset = actual;
      if (receipt) {
        receipt->assigned_offset = actual;
        receipt->observed_eof = eof;
        receipt->unique_id = uid;
        receipt->cause_code = cause;
        receipt->request_tag = tag;
        receipt->server_replied = 1;
        receipt->rpc_expect_offset = offset;
        receipt->rpc_length = length;
        std::memcpy(receipt->node_id, node, node_size);
        receipt->node_id[node_size] = 0;
        std::memcpy(receipt->disk_id, node + node_size, names - node_size);
        receipt->disk_id[names - node_size] = 0;
      }
    }
    if (seal) {
      const auto actual = FrameCodec::Decode(response, HeaderSlot::Offset);
      if ((actual != UINT64_MAX && actual > uint64_t(INT64_MAX)) || (!code && actual != offset) ||
          (code == uint64_t(Code::kSealNeedsRepair) && actual == UINT64_MAX)) {
        DropFailedStream();
        return NormalizeTransport({Code::kProtocolError, "invalid seal receipt", true, true});
      }
      seal->observed_eof = actual;
      seal->server_replied = 1;
    }
    if ((freezing || recovery_mode == SealMode::PhysicalBatch) && !code && actual_offset)
      *actual_offset = FrameCodec::Decode(response, HeaderSlot::Offset);
    if (code) {
      const bool rejected_crc =
          code == static_cast<uint64_t>(Code::kCrcFailed) && body.starts_with("RPC request CRC32C mismatch");
      if (rejected_crc) DropFailedStream();
      Result failure{static_cast<Code>(code), std::move(body), rejected_crc, false};
      failure.cause = static_cast<Code>(cause);
      return failure;
    }
    if (op == Operation::Create && actual_offset) {
      const auto uid = FrameCodec::Decode(response, HeaderSlot::CreatedUid);
      if (!uid) {
        DropFailedStream();
        return NormalizeTransport({Code::kProtocolError, "missing created chunk UID", true, true});
      }
      *actual_offset = uid;
    }
    output = std::move(body);
    return {};
  }
};
ChunkServerClient::ChunkServerClient(RequestOrigin source) : impl_(std::make_unique<Impl>(source)) {}
ChunkServerClient::~ChunkServerClient() { Close(); }
Result ChunkServerClient::Connect(const std::string& host, uint16_t port, uint64_t timeout,
                                  const ChunkServerTarget& expected, ChunkServerTarget* observed) {
  return Connect({host, port}, KYTESTORE_PREFER_TCP, timeout, expected, observed);
}
Result ChunkServerClient::Connect(const ChunkServerEndpoint& endpoint, kytestore_transport_preference_t preference,
                                  uint64_t timeout, const ChunkServerTarget& expected, ChunkServerTarget* observed) {
  if (SystemUtil::ThreadId() != impl_->owner || !timeout || timeout > ClientOptions::kMaxTimeoutUs ||
      !endpoint.HasPort() || (!expected.Empty() && !expected.Valid()) ||
      (preference != KYTESTORE_PREFER_TCP && preference != KYTESTORE_PREFER_RDMA))
    return {Code::kInvalidArgument, "invalid data connection options"};
  photon::scoped_lock guard(impl_->lock);
  PhotonWireIO::Deadline total(timeout);
  impl_->stream.reset();
  impl_->dialer.reset();
  impl_->timeout = timeout;
  const bool recovering = impl_->failed_rdma_stream && endpoint.port && preference == KYTESTORE_PREFER_RDMA &&
                          (expected.Empty() || expected == impl_->bound_target);
  const bool rdma_first = preference == KYTESTORE_PREFER_RDMA && !recovering;
  const auto first = rdma_first ? ChunkTransport::Rdma : ChunkTransport::Tcp;
  const auto other = rdma_first ? ChunkTransport::Tcp : ChunkTransport::Rdma;
  Result failure{Code::kUnavailable, "preferred transport is not advertised"};
  // No application frame has been sent. Each candidate must bind the expected disk using its own stream.
  // Reserve half the remaining deadline for the other port if both are advertised.
  for (auto kind : {first, other}) {
    const uint16_t port = kind == ChunkTransport::Rdma ? endpoint.rdma_port : endpoint.port;
    if (!port) continue;
    const auto left = total.Remaining();
    if (!left) return PhotonWireIO::Deadline::Rejected();
    const auto budget = kind == first && endpoint.port && endpoint.rdma_port ? std::max<uint64_t>(left / 2, 1) : left;
    if (recovering && kind == first)
      LOG(WARNING, (logging::Fields{std::nullopt, expected.node_id, expected.disk_id}),
          "chunk_transport_fallback from=RDMA to=TCP host=%s port=%u reason=previous RDMA data stream failed",
          endpoint.ip.c_str(), unsigned(port));
    if (kind == other)
      LOG(WARNING, (logging::Fields{std::nullopt, expected.node_id, expected.disk_id}),
          "chunk_transport_fallback from=%s to=%s host=%s port=%u node=%s disk=%s reason=%s", ChunkSocket::Name(first),
          ChunkSocket::Name(other), endpoint.ip.c_str(), unsigned(port), expected.node_id.c_str(),
          expected.disk_id.c_str(), failure.message.c_str());
    PhotonWireIO::Deadline attempt(budget);
    std::unique_ptr<photon::net::ISocketClient> dialer(ChunkSocket::Client(kind));
    if (!dialer) {
      failure = ClientTransport::Error();
      continue;
    }
    dialer->timeout(budget);
    std::unique_ptr<photon::net::ISocketStream> stream(
        dialer->connect(photon::net::EndPoint(photon::net::IPAddr(endpoint.ip.c_str()), port)));
    if (!stream) {
      failure = ClientTransport::Error();
      continue;
    }
    ChunkServerTarget actual;
    failure = PhotonWireIO::BindTarget(stream.get(), impl_->source, expected.Empty() ? impl_->bound_target : expected,
                                       actual, attempt);
    if (observed) *observed = actual;
    if (!failure.ok()) continue;
    LOG(INFO, (logging::Fields{std::nullopt, actual.node_id, actual.disk_id}),
        "chunk_transport_connected transport=%s host=%s port=%u", ChunkSocket::Name(kind), endpoint.ip.c_str(),
        unsigned(port));
    impl_->failed_rdma_stream = false;
    impl_->transport = kind;
    impl_->bound_target = std::move(actual);
    impl_->explicitly_bound = expected.Valid();
    impl_->dialer = std::move(dialer);
    impl_->stream = std::move(stream);
    return {};
  }
  return failure;
}
bool ChunkServerClient::IdleDisconnected() const {
  const bool lost = impl_->IdleDisconnected(SystemUtil::MonotonicMicros());
  if (lost && impl_->stream && impl_->transport == ChunkTransport::Rdma) impl_->failed_rdma_stream = true;
  return lost;
}
bool ChunkServerClient::FailedRdmaStream() const { return impl_->failed_rdma_stream; }
Result ChunkServerClient::SetTimeout(uint64_t timeout) {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner || timeout == 0 || timeout > ClientOptions::kMaxTimeoutUs)
    return {Code::kInvalidArgument, "client owner/timeout"};
  photon::scoped_lock guard(impl_->lock);
  impl_->timeout = timeout;
  return {};
}
Result ChunkServerClient::Create(uint64_t id, ChunkCreateProfile options, uint64_t* created_uid) {
  if (created_uid) *created_uid = 0;
  if (!options.ValidProfile()) return {Code::kInvalidArgument, "invalid replica type or shard"};
  std::string out;
  return impl_->Call(Operation::Create, id, options.capacity, options.Flags(), {}, out, nullptr, nullptr, false,
                     created_uid, nullptr, {}, 0, options.creation_tag);
}
Result ChunkServerClient::MarkReadOnly(uint64_t id, uint64_t unique_id, uint64_t observed_eof) {
  std::string out;
  return impl_->Call(Operation::MarkReadOnly, id, observed_eof, unique_id, {}, out);
}
Result ChunkServerClient::Delete(uint64_t id, uint64_t uid, bool notify) {
  return impl_->MutateInstance(Operation::Delete, id, uid, uint64_t(notify ? DeleteMode::Notify : DeleteMode::Confirm),
                               0);
}
Result ChunkServerClient::SyncChunk(uint64_t id, uint64_t uid, uint64_t end) {
  return impl_->MutateInstance(Operation::Sync, id, uid, end, 0);
}
Result ChunkServerClient::Trim(uint64_t id, uint64_t uid, uint64_t offset, uint64_t length) {
  return impl_->MutateInstance(Operation::Trim, id, uid, offset, length);
}
Result ChunkServerClient::Append(uint64_t id, uint64_t unique_id, uint64_t expect_offset, std::string_view data) {
  return AppendV(id, unique_id, expect_offset, {&data, 1});
}
Result ChunkServerClient::AppendV(uint64_t id, uint64_t unique_id, uint64_t expect_offset,
                                  std::span<const std::string_view> parts, ClientGroupTrace* trace, bool grouped,
                                  uint64_t* assigned_offset, kytestore_append_info_t* info,
                                  uint64_t receipt_deadline_us) {
  if (assigned_offset) *assigned_offset = UINT64_MAX;
  if (info) *info = AppendInfo(id, expect_offset, 0);
  uint64_t length = 0;
  for (auto part : parts) {
    if (part.size() > uint64_t(INT64_MAX) - length) return {Code::kLengthOverflow, "append length overflow"};
    length += part.size();
  }
  if (info) info->request_length = length;
  auto range = ValidateRange(expect_offset, length);
  if (!range.ok()) return range;
  if (!unique_id) return {Code::kInvalidArgument, "append requires the local unique_id"};
  std::string out;
  return impl_->Call(Operation::Append, id, expect_offset, length, parts, out, nullptr, trace, grouped, assigned_offset,
                     info, {}, 0, unique_id, nullptr, std::nullopt, receipt_deadline_us);
}
Result ChunkServerClient::ReadInto(uint64_t id, uint64_t offset, size_t length, void* output, ClientGroupTrace* trace,
                                   uint64_t uid) {
  if (length && !output) return {Code::kInvalidArgument, "null read buffer"};
  std::string unused;
  return impl_->Call(Operation::Read, id, offset, length, {}, unused, output, trace, false, nullptr, nullptr, {}, 0,
                     uid);
}
Result ChunkServerClient::Read(uint64_t id, uint64_t offset, size_t length, std::string& output) {
  output.clear();
  return impl_->Call(Operation::Read, id, offset, length, {}, output);
}
Result ChunkServerClient::FreezeChunk(uint64_t id, uint64_t uid, ChunkFreezeToken token, ChunkInfo& observation) {
  observation = {};
  if (!uid || !token.Valid())
    return {Code::kInvalidArgument, "freeze requires UID, writer epoch and freeze operation ID"};
  const auto fields = FrameCodec::EncodeSeal(uid, 0, 0, token);
  const std::string_view input(reinterpret_cast<const char*>(fields.data()), fields.size());
  std::string output;
  uint64_t eof = UINT64_MAX;
  auto result = impl_->Call(Operation::Seal, id, 0, input.size(), {&input, 1}, output, nullptr, nullptr, false, &eof,
                            nullptr, {}, 0, 0, nullptr, SealMode::FreezeAtLocalEnd);
  if (!result.ok()) return result;
  InfoFields reply;
  std::memcpy(reply.data(), output.data(), reply.size());
  ChunkInfo info;
  if (!FrameCodec::DecodeInfo(reply, id, info) || info.unique_id != uid || info.freeze != token ||
      info.disposition.phase != ChunkPhase::Frozen || info.seal_revision || !info.chunk_journal_sn ||
      (info.recovery_flags & kWriteRecoveryRequired) || eof != info.length) {
    impl_->stream.reset();
    return UnknownMutation({Code::kProtocolError, "invalid freeze receipt"});
  }
  observation = info;
  return {};
}
Result ChunkServerClient::SealBatch(uint64_t id, uint64_t cluster_id, std::string_view body, uint64_t* mask) {
  if (mask) *mask = 0;
  if (!cluster_id || !FrameCodec::ValidSealBatchSize(body.size()))
    return {Code::kInvalidArgument, "invalid Seal batch"};
  std::string output;
  auto s = impl_->Call(Operation::Seal, id, cluster_id, body.size(), {&body, 1}, output, nullptr, nullptr, false, mask,
                       nullptr, {}, 0, 0, nullptr, mask ? SealMode::PhysicalBatch : SealMode::NotifyBatch);
  if (!mask) return s;
  if (!s.ok()) *mask = 0;
  if (*mask >> (body.size() / sizeof(DiskSealFields))) {
    *mask = 0;
    return UnknownMutation({Code::kProtocolError, "invalid Seal confirmation mask"});
  }
  return s;
}
Result ChunkServerClient::Seal(uint64_t id, kytestore_seal_info_t& decision, ChunkFreezeToken token) {
  if (!token.Empty() && !token.Valid()) return {Code::kInvalidArgument, "incomplete writer freeze identity"};
  const auto fields = FrameCodec::EncodeSeal(decision.unique_id, decision.revision, decision.seal_time, token);
  const std::string_view input(reinterpret_cast<const char*>(fields.data()), fields.size());
  std::string output;
  decision.observed_eof = UINT64_MAX;
  decision.server_replied = 0;
  return impl_->Call(Operation::Seal, id, decision.final_size, input.size(), {&input, 1}, output, nullptr, nullptr,
                     false, nullptr, nullptr, {}, 0, 0, &decision,
                     token.Empty() ? std::nullopt : std::optional{SealMode::FinalizeAtSize});
}
Result ChunkServerClient::ScheduleInstall(uint64_t id) {
  std::string body;
  return impl_->Call(Operation::ScheduleInstall, id, 0, 0, {}, body);
}
Result ChunkServerClient::Quarantine(uint64_t id, uint64_t revision, uint64_t sn) {
  std::string body;
  return impl_->Call(Operation::Quarantine, id, revision, sn, {}, body);
}
Result ChunkServerClient::GetReplicaInfo(uint64_t id, ReplicaDescriptor& descriptor) {
  descriptor = {};
  std::string body;
  auto result = impl_->Call(Operation::ReplicaInfo, id, 0, 0, {}, body);
  if (!result.ok()) return result;
  ReplicaFields fields;
  std::memcpy(fields.data(), body.data(), fields.size());
  if (!FrameCodec::DecodeReplica(fields, descriptor)) {
    Close();
    return {Code::kProtocolError, "invalid replica info"};
  }
  return {};
}
Result ChunkServerClient::Repair(const ChunkRepairRequest& request, ChunkRepairResult& result) {
  result = {};
  if (!request.ValidTimeout()) return {Code::kInvalidArgument, "invalid repair deadline"};
  RepairFields fields{};
  FrameCodec::Encode(fields, RepairSlot::Kind, uint64_t(request.kind));
  FrameCodec::Encode(fields, RepairSlot::FirstPage, request.first_page);
  FrameCodec::Encode(fields, RepairSlot::PageCount, request.page_count);
  FrameCodec::Encode(fields, RepairSlot::TimeoutUs, request.timeout_us);
  const std::string_view bytes{reinterpret_cast<const char*>(fields.data()), fields.size()};
  std::string response;
  auto call = impl_->Call(Operation::Repair, request.chunk_id, 0, bytes.size(), {&bytes, 1}, response, nullptr, nullptr,
                          false, nullptr, nullptr, {}, request.timeout_us);
  if (!call.ok()) return call;
  RepairReply reply;
  std::memcpy(reply.data(), response.data(), reply.size());
  const auto published = FrameCodec::Decode(reply, RepairReplySlot::Published);
  const auto uid = FrameCodec::Decode(reply, RepairReplySlot::UniqueId);
  const auto verified = FrameCodec::Decode(reply, RepairReplySlot::VerifiedBytes);
  if (!uid || published > 1 || (request.kind == RepairKind::Pages ? !verified : !published)) {
    Close();
    return {Code::kOutcomeUnknown, "invalid repair receipt", true, true};
  }
  result = {verified, uid, bool(published)};
  return {};
}
Result ChunkServerClient::OpenReplica(uint64_t id, ReplicaDescriptor& descriptor) {
  descriptor = {};
  std::string body;
  auto result = impl_->Call(Operation::OpenReplica, id, 0, 0, {}, body);
  if (!result.ok()) return result;
  ReplicaFields fields;
  std::memcpy(fields.data(), body.data(), fields.size());
  if (!FrameCodec::DecodeReplica(fields, descriptor)) {
    Close();
    return {Code::kProtocolError, "invalid source replica descriptor"};
  }
  return {};
}
Result ChunkServerClient::ReadIntoV(uint64_t id, uint64_t offset, std::span<const iovec> buffers,
                                    ClientGroupTrace* trace, uint64_t uid) {
  size_t bytes;
  auto status = ReadVectorSize(buffers, bytes);
  if (!status.ok()) return status;
  std::string unused;
  return impl_->Call(Operation::Read, id, offset, bytes, {}, unused, nullptr, trace, false, nullptr, nullptr, buffers,
                     0, uid);
}
Result ChunkServerClient::ReadVectorSize(std::span<const iovec> buffers, size_t& bytes) {
  bytes = 0;
  for (const auto& v : buffers) {
    if (!v.iov_len || !v.iov_base) return {Code::kInvalidArgument, "empty read segment"};
    if (v.iov_len > kHardLimit - bytes) return {Code::kRequestTooLarge, "read exceeds hard limit"};
    bytes += v.iov_len;
  }
  return {};
}
Result ChunkServerClient::Inventory(const protocol::InventoryCursor& cursor, uint32_t limit,
                                    protocol::ChunkInventoryPage& page) {
  page = {};
  if (!cursor.Valid() || !limit || limit > protocol::ChunkInventoryPage::kMaxSlots)
    return {Code::kInvalidArgument, "invalid inventory cursor"};
  std::string body;
  auto s = impl_->Call(Operation::Inventory, cursor.incarnation, cursor.position, limit, {}, body, nullptr, nullptr,
                       false, nullptr, nullptr, {}, 0, cursor.ceiling);
  if (s.ok() && !protocol::ChunkInventoryPage::Decode(body, cursor, limit, page))
    return {Code::kProtocolError, "invalid inventory response"};
  return s;
}
Result ChunkServerClient::GetInfo(uint64_t id, ChunkInfo& info, uint64_t creation_tag) {
  info = {};
  std::string output;
  auto result = impl_->Call(Operation::Info, id, 0, 0, {}, output, nullptr, nullptr, false, nullptr, nullptr, {}, 0,
                            creation_tag);
  if (!result.ok()) return result;
  InfoFields fields{};
  std::memcpy(fields.data(), output.data(), fields.size());
  if (!FrameCodec::DecodeInfo(fields, id, info)) {
    Close();
    return {Code::kProtocolError, "invalid chunk info", true, false};
  }
  return {};
}
void ChunkServerClient::Close() {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  photon::scoped_lock guard(impl_->lock);
  impl_->stream.reset();
  impl_->dialer.reset();
}
}  // namespace kytestore::client
