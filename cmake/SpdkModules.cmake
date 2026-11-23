# Compile the two changed v25.09 modules against the configured SPDK headers.
# Each build owns its patched copies. The external checkout and archives can
# be shared by other KyteStore builds.
find_program(KYTE_PATCH_EXECUTABLE patch REQUIRED)
find_path(KYTE_LIBAIO_HEADERS libaio.h HINTS "${LIBAIO_INCLUDE_DIR}" REQUIRED)
set(module_dir "${CMAKE_CURRENT_BINARY_DIR}/spdk-modules")
set(module_patch "${CMAKE_CURRENT_LIST_DIR}/spdk-v25.09-aio.patch")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${module_patch}")
set(module_sources)
foreach(source module/bdev/aio/bdev_aio.c module/blob/bdev/blob_bdev.c)
  configure_file("${SPDK_ROOT}/${source}" "${module_dir}/${source}" COPYONLY)
  list(APPEND module_sources "${module_dir}/${source}")
endforeach()
execute_process(COMMAND "${KYTE_PATCH_EXECUTABLE}" --batch --forward --fuzz=0 -p1 -i "${module_patch}"
  WORKING_DIRECTORY "${module_dir}" COMMAND_ERROR_IS_FATAL ANY)
if(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS)
  set(uring_source module/bdev/uring/bdev_uring.c)
  set(uring_patch "${CMAKE_CURRENT_LIST_DIR}/spdk-v25.09-uring.patch")
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${uring_patch}")
  configure_file("${SPDK_ROOT}/${uring_source}" "${module_dir}/${uring_source}" COPYONLY)
  execute_process(COMMAND "${KYTE_PATCH_EXECUTABLE}" --batch --forward --fuzz=0 -p1 -i "${uring_patch}"
    WORKING_DIRECTORY "${module_dir}" COMMAND_ERROR_IS_FATAL ANY)
  list(APPEND module_sources "${module_dir}/${uring_source}")
endif()
add_library(kyte_spdk_modules OBJECT ${module_sources} "${SPDK_ROOT}/module/bdev/aio/bdev_aio_rpc.c")
target_include_directories(kyte_spdk_modules PRIVATE "${SPDK_ROOT}/module/bdev/aio"
  "${KYTE_LIBAIO_HEADERS}" ${SPDK_INCLUDE_DIRS} "${SPDK_ROOT}/include")
if(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS)
  target_include_directories(kyte_spdk_modules PRIVATE "${SPDK_ROOT}/module/bdev/uring" "${KYTE_URING_INCLUDE}")
endif()
target_compile_definitions(kyte_spdk_modules PRIVATE _GNU_SOURCE)
target_compile_options(kyte_spdk_modules PRIVATE -fno-strict-aliasing)
