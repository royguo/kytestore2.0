#pragma once

#include <cstdint>
#include <initializer_list>
#include <string>
#include <string_view>
#include <utility>

namespace kyte::protocol {
// Diagnostic snapshots use fixed family names and label values defined by the caller.
class OpenMetricsCounters {
 public:
  void Family(std::string_view name) {
    name_ = name;
    text_.append("# TYPE ").append(name).append(" counter\n");
  }
  void Sample(uint64_t count, std::initializer_list<std::pair<std::string_view, std::string_view>> labels = {}) {
    text_.append(name_).append("_total");
    if (labels.size()) {
      char separator = '{';
      for (const auto& [key, value] : labels) {
        text_.push_back(separator);
        text_.append(key).append("=\"").append(value).push_back('"');
        separator = ',';
      }
      text_.push_back('}');
    }
    text_.push_back(' ');
    text_.append(std::to_string(count)).push_back('\n');
  }
  void Gauge(std::string_view name, uint64_t value) {
    text_.append("# TYPE ").append(name).append(" gauge\n");
    text_.append(name).push_back(' ');
    text_.append(std::to_string(value)).push_back('\n');
  }
  std::string Finish() {
    text_.append("# EOF\n");
    return std::move(text_);
  }

 private:
  std::string_view name_;
  std::string text_;
};
}  // namespace kyte::protocol
