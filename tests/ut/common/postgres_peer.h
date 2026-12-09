#pragma once

#include <array>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <functional>
#include <map>

#include "metastore/sql.h"
#include "protocol/control_listener.h"
#include "protocol/control_socket.h"

namespace kytestore::tests::postgres_peer {
// Minimal extended-query peer for deterministic adapter tests. libpq does all client-side encoding and decoding.
using Parameters = std::vector<std::optional<std::string>>;
struct Reply {
  std::string tag;                // CommandComplete tag, e.g. "UPDATE 1".
  kyte::metastore::SqlRows rows;  // Nullable text cells for SELECT.
  std::string sqlstate;           // Nonempty sends ErrorResponse instead of CommandComplete.
  bool disconnect = false;        // Close after receiving Execute, before returning its outcome.
  uint32_t column_type = 25;      // PostgreSQL OID for every result column (text by default).
  bool binary = false;            // Use wire bytes for a binary-format result.
};
class Peer {
 public:
  using Script = std::function<Reply(std::string_view, const Parameters&)>;
  explicit Peer(Script script, unsigned workers = 1) : script_(std::move(script)) {
    assert(listener_.Start("127.0.0.1", 0, workers, [this](int fd, unsigned) { Serve(fd); }).ok());
  }
  kyte::metastore::MetaStoreOptions Options() const {
    kyte::metastore::MetaStoreOptions options;
    options.backend = "postgres";
    options.port = listener_.port();
    options.database = options.user = "unit";
    options.pool_size = 1;
    return options;
  }
  std::atomic<unsigned> connections{0};
  std::atomic<unsigned> prepared{0};  // Named Parse requests received across all sessions.

 private:
  using IoDeadline = kyte::v2::local::IoDeadline;
  using Socket = kyte::protocol::ControlSocket;
  template <class UInt>
  static UInt Take(std::string_view& bytes) {
    assert(bytes.size() >= sizeof(UInt));
    UInt value = 0;
    for (unsigned char c : bytes.substr(0, sizeof(UInt))) value = static_cast<UInt>((value << 8) | c);
    bytes.remove_prefix(sizeof(UInt));
    return value;
  }
  static void Word(std::string& out, uint32_t value, size_t width) {
    for (size_t i = width; i; --i) out.push_back(static_cast<char>(value >> ((i - 1) * 8)));
  }
  static void Message(std::string& output, char type, std::string_view body) {
    output += type;
    Word(output, 4 + body.size(), 4);
    output += body;
  }
  static bool Body(int fd, const IoDeadline& deadline, std::string& body) {
    std::array<char, 4> header;
    if (!Socket::Transfer(fd, header, false, deadline)) return false;
    std::string_view bytes(header.data(), header.size());
    const auto length = Take<uint32_t>(bytes);
    assert(length >= 4 && length <= 65536);
    body.resize(length - 4);
    return Socket::Transfer(fd, body, false, deadline);
  }
  static std::string Name(std::string_view& body) {
    const auto end = body.find('\0');
    assert(end != body.npos);
    std::string name(body.substr(0, end));
    body.remove_prefix(end + 1);
    return name;
  }
  static Parameters Bind(std::string_view body) {
    const auto formats = Take<uint16_t>(body);
    assert(body.size() >= 2U * formats);
    body.remove_prefix(2U * formats);
    Parameters args(Take<uint16_t>(body));
    for (auto& arg : args) {
      const auto size = Take<uint32_t>(body);
      if (size == UINT32_MAX) continue;
      assert(body.size() >= size);
      arg = body.substr(0, size);
      body.remove_prefix(size);
    }
    return args;
  }
  static void Rows(std::string& response, const Reply& reply) {
    const auto& rows = reply.rows;
    const auto fields = rows.front().size();
    std::string description;
    Word(description, fields, 2);
    for (size_t i = 0; i < fields; ++i) {
      description += std::string("value") + '\0';
      Word(description, 0, 4);  // Table OID.
      Word(description, 0, 2);  // Attribute index.
      Word(description, reply.column_type, 4);
      Word(description, UINT16_MAX, 2);
      Word(description, UINT32_MAX, 4);
      Word(description, reply.binary, 2);
    }
    Message(response, 'T', description);
    for (const auto& cells : rows) {
      assert(cells.size() == fields);
      std::string data;
      Word(data, fields, 2);
      for (const auto& cell : cells) {
        Word(data, cell ? cell->size() : UINT32_MAX, 4);
        if (cell) data += *cell;
      }
      Message(response, 'D', data);
    }
  }
  void Serve(int fd) {
    using namespace std::string_literals;
    IoDeadline deadline(10'000'000);
    std::string body, response;
    for (;;) {
      if (!Body(fd, deadline, body)) return;
      std::string_view startup(body);
      const auto version = Take<uint32_t>(startup);
      if (version == 196608) break;
      assert(version == 80877103 || version == 80877104);  // TLS or GSSAPI negotiation.
      char no = 'N';
      if (!Socket::Transfer(fd, {&no, 1}, true, deadline)) return;
    }
    ++connections;
    Message(response, 'R', std::string(4, '\0'));
    Message(response, 'S',
            "server_version\0"
            "16.0\0"s);
    Message(response, 'S', "client_encoding\0UTF8\0"s);
    Message(response, 'Z', "I");
    if (!Socket::Transfer(fd, response, true, deadline)) return;
    char transaction = 'I';
    std::string sql;
    std::map<std::string, std::string> statements;
    bool parsed = false, executed = false;
    Parameters args;
    for (;;) {
      char type;
      if (!Socket::Transfer(fd, {&type, 1}, false, deadline) || !Body(fd, deadline, body) || type == 'X') return;
      std::string_view input(body);
      if (type == 'P') {
        const auto name = Name(input);
        sql = Name(input);
        statements[name] = sql;
        if (!name.empty()) ++prepared;
        parsed = true;
      }
      if (type == 'B') {
        assert(Name(input).empty());
        sql = statements.at(Name(input));
        args = Bind(input);
      }
      if (type == 'E') executed = true;
      if (type != 'S') continue;
      response.clear();
      if (parsed) Message(response, '1', {});
      parsed = false;
      if (!executed) {
        Message(response, 'Z', {&transaction, 1});
        if (!Socket::Transfer(fd, response, true, deadline)) return;
        continue;
      }
      executed = false;
      if (sql.starts_with("BEGIN ")) transaction = 'T';
      if (sql == "COMMIT" || sql == "ROLLBACK") transaction = 'I';
      auto reply = script_(sql, args);
      if (reply.disconnect) return;
      Message(response, '2', {});
      if (sql == "DISCARD ALL" && reply.sqlstate.empty()) statements.clear();
      if (reply.sqlstate.empty()) {
        if (reply.rows.empty())
          Message(response, 'n', {});
        else
          Rows(response, reply);
        Message(response, 'C', reply.tag + '\0');
      } else {
        if (transaction == 'T') transaction = 'E';
        Message(response, 'E', "SERROR\0C"s + reply.sqlstate + "\0Mscripted rejection\0\0"s);
      }
      Message(response, 'Z', {&transaction, 1});
      if (!Socket::Transfer(fd, response, true, deadline)) return;
    }
  }
  const Script script_;
  kyte::protocol::ControlListener listener_;
};
}  // namespace kytestore::tests::postgres_peer
