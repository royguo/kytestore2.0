#pragma once
#include <string_view>

// Arms one fault in a file transfer or publication from this test process.
bool ArmFileFault(std::string_view name);
