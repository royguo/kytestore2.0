include(CMakeFindDependencyMacro)
find_dependency(KyteStoreClient CONFIG)
include("${CMAKE_CURRENT_LIST_DIR}/KyteStoreCacheTargets.cmake")
