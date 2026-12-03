cmake_minimum_required(VERSION 3.22)
project(cpp_message_queue LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Protobuf REQUIRED)
protobuf_generate_cpp(MQ_PROTO_SOURCES MQ_PROTO_HEADERS proto/mq.proto)
add_library(mq_proto STATIC ${MQ_PROTO_SOURCES} ${MQ_PROTO_HEADERS})
target_include_directories(mq_proto PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(mq_proto PUBLIC protobuf::libprotobuf)

add_library(mq_warnings INTERFACE)
target_compile_options(mq_warnings INTERFACE -Wall -Wextra -Wpedantic)

# Build only the two upstream targets used by the protocol transport.
include(FetchContent)
if(POLICY CMP0135)
  cmake_policy(SET CMP0135 NEW)
endif()
set(MQ_MUDUO_ARCHIVE
    "https://codeload.github.com/chenshuo/muduo/tar.gz/refs/tags/v2.0.3"
    CACHE STRING "URL or local archive for the pinned Muduo source")
FetchContent_Declare(muduo
  URL "${MQ_MUDUO_ARCHIVE}"
  URL_HASH SHA256=5e90c2f07074ed5ab9347959edc8d387e40a57fbffb92e4a99cfb9a230851371
  TLS_VERIFY ON
  SOURCE_SUBDIR unused
)
FetchContent_MakeAvailable(muduo)
find_package(Boost REQUIRED)
find_package(Threads REQUIRED)

function(mq_add_muduo)
  set(BUILD_SHARED_LIBS OFF)
  set(MUDUO_BUILD_EXAMPLES OFF)
  set(PROTOBUF_FOUND OFF)
  add_subdirectory("${muduo_SOURCE_DIR}/muduo/base" "${muduo_BINARY_DIR}/base" EXCLUDE_FROM_ALL)
  add_subdirectory("${muduo_SOURCE_DIR}/muduo/net" "${muduo_BINARY_DIR}/net" EXCLUDE_FROM_ALL)
  target_include_directories(muduo_base SYSTEM PUBLIC "${muduo_SOURCE_DIR}" ${Boost_INCLUDE_DIRS})
endfunction()
mq_add_muduo()

add_library(mq_net STATIC
  src/net/frame_codec.cc
  src/net/broker_server.cc
  src/client/mq_client.cc
)
target_include_directories(mq_net PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(mq_net PUBLIC mq_proto muduo_net Threads::Threads PRIVATE mq_warnings)

add_library(mq_router STATIC src/broker/router.cc)
target_include_directories(mq_router PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(mq_router PUBLIC mq_proto PRIVATE mq_warnings)

find_package(SQLite3 REQUIRED)
add_library(mq_store STATIC src/store/sqlite_store.cc)
target_include_directories(mq_store PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(mq_store PUBLIC mq_proto SQLite::SQLite3 PRIVATE mq_warnings)

add_library(mq_broker STATIC src/broker/broker_core.cc)
target_link_libraries(mq_broker PUBLIC mq_router mq_store Threads::Threads PRIVATE mq_warnings)

foreach(app IN ITEMS broker producer consumer)
  add_executable(${app} apps/${app}_main.cc)
  target_link_libraries(${app} PRIVATE mq_net mq_warnings)
endforeach()
target_link_libraries(broker PRIVATE mq_broker)

enable_testing()

function(mq_add_test name library)
  add_executable(${name} tests/${name}.cc)
  target_link_libraries(${name} PRIVATE ${library} mq_warnings)
  add_test(NAME ${name} COMMAND ${name})
endfunction()

mq_add_test(proto_test mq_proto)
mq_add_test(frame_codec_test mq_net)
mq_add_test(router_test mq_router)
mq_add_test(sqlite_store_test mq_store)
mq_add_test(broker_test mq_broker)
mq_add_test(network_test mq_net)
set_tests_properties(broker_test network_test PROPERTIES TIMEOUT 15)

find_package(Python3 3.10 REQUIRED COMPONENTS Interpreter)
add_test(NAME e2e_test
  COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/e2e_test.py"
          --bin-dir "$<TARGET_FILE_DIR:broker>"
)
set_tests_properties(e2e_test PROPERTIES TIMEOUT 45)
