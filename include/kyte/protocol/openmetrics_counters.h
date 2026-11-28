#pragma once

#include <charconv>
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
    gauge_ = false;
    name_ = name;
    text_.append("# TYPE ").append(name).append(" counter\n");
  }
  void GaugeFamily(std::string_view name) {
    gauge_ = true;
    name_ = name;
    text_.append("# TYPE ").append(name).append(" gauge\n");
  }
  void Sample(uint64_t count, std::initializer_list<std::pair<std::string_view, std::string_view>> labels = {}) {
    text_.append(name_);
    if (!gauge_) text_.append("_total");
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
    char digits[20];  // UINT64_MAX has 20 decimal digits.
    auto end = std::to_chars(digits, digits + sizeof(digits), count).ptr;
    text_.append(digits, end).push_back('\n');
  }
  void Gauge(std::string_view name, uint64_t value) {
    GaugeFamily(name);
    Sample(value);
  }
  std::string Finish() {
    text_.append("# EOF\n");
    return std::move(text_);
  }

 private:
  bool gauge_ = false;
  std::string_view name_;
  std::string text_;
};
}  // namespace kyte::protocol
