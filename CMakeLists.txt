cmake_minimum_required(VERSION 3.0.0)
project(RTPS VERSION 0.1.0 LANGUAGES C CXX)

include(CTest)
enable_testing()

#include(FetchContent)

#FetchContent_Declare(fmt
#  GIT_REPOSITORY https://github.com/fmtlib/fmt.git
#  GIT_TAG master
#)
#FetchContent_MakeAvailable(fmt)

# FetchContent_Declare(Eigen
#   GIT_REPOSITORY https://gitlab.com/libeigen/eigen.git
#   GIT_TAG master
# )
# FetchContent_MakeAvailable(Eigen)

#FetchContent_Declare(xtl
#  GIT_REPOSITORY https://github.com/xtensor-stack/xtl.git
#  GIT_TAG master
#)
#FetchContent_MakeAvailable(xtl)

#FetchContent_Declare(xtensor
#  GIT_REPOSITORY https://github.com/xtensor-stack/xtensor.git
#  GIT_TAG master
#)
#FetchContent_MakeAvailable(xtensor)

#find_package(Threads REQUIRED)
find_package(Threads REQUIRED)

add_executable(main src/broadcast.cpp)
# add_subdirectory(fmt)
target_link_libraries(main PRIVATE
  #fmt::fmt
  #Threads::Threads
  #xtensor
)
target_include_directories(main PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
set_property(TARGET main PROPERTY CXX_STANDARD 20)

set(name main2)
add_executable(${name} src/receiver.cpp)
target_link_libraries(${name} PRIVATE )
target_include_directories(${name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
set_property(TARGET ${name} PROPERTY CXX_STANDARD 20)

add_executable(node src/node.cpp)
target_link_libraries(node PRIVATE Threads::Threads)
target_include_directories(node PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
set_property(TARGET node PROPERTY CXX_STANDARD 20)

# Python ctypes-loadable module: a thin extern "C" wrapper around rtps::Node.
# Built as a MODULE (not SHARED) so it's loaded via dlopen/ctypes.CDLL but
# never linked into other binaries at build time. Forced suffix ".so" so the
# Python loader path is uniform across macOS and Linux.
add_library(rtps_python MODULE src/rtps_capi.cpp)
target_link_libraries(rtps_python PRIVATE Threads::Threads)
target_include_directories(rtps_python PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
set_target_properties(rtps_python PROPERTIES
    PREFIX ""
    SUFFIX ".so"
    CXX_STANDARD 20)
# Default output location: ${build}/librtps_python.so so the Python loader can
# find it deterministically.
set_target_properties(rtps_python PROPERTIES
    LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR})

if(BUILD_TESTING)
  add_subdirectory(tests)
endif()

set(CPACK_PROJECT_NAME ${PROJECT_NAME})
set(CPACK_PROJECT_VERSION ${PROJECT_VERSION})
include(CPack)


