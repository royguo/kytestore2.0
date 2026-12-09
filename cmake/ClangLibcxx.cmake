# Select the native drivers. The project applies its standard library to every C++ target.
find_program(KYTE_CLANGXX NAMES clang++-16 clang++ REQUIRED)
get_filename_component(_kyte_clang_dir "${KYTE_CLANGXX}" DIRECTORY)
get_filename_component(_kyte_clang_name "${KYTE_CLANGXX}" NAME)
string(REPLACE "clang++" "clang" _kyte_clang_name "${_kyte_clang_name}")
set(CMAKE_C_COMPILER "${_kyte_clang_dir}/${_kyte_clang_name}")
set(CMAKE_CXX_COMPILER "${KYTE_CLANGXX}")
