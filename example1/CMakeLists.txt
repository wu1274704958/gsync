add_custom_command(
        OUTPUT ${CMAKE_SOURCE_DIR}/src/example1/p2p_datagram.pb.cc ${CMAKE_SOURCE_DIR}/src/example1/p2p_datagram.pb.h
        COMMAND $<TARGET_FILE:protobuf::protoc> --cpp_out=. p2p_datagram.proto
        DEPENDS ${CMAKE_SOURCE_DIR}/src/example1/p2p_datagram.proto protobuf::protoc
        WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}/src/example1
        COMMENT "Generating p2p_datagram proto"
)
add_custom_target(gsync_e1_proto DEPENDS
        ${CMAKE_SOURCE_DIR}/src/example1/p2p_datagram.pb.cc
        ${CMAKE_SOURCE_DIR}/src/example1/p2p_datagram.pb.h)

add_library(gsync_e1 SHARED
        ../src/example1/lib.cpp ../src/example1/lobby.cpp ../src/example1/p2p_session_registry.cpp
        ../src/example1/p2p_session.cpp ../src/example1/p2p_server.cpp
        ../src/example1/p2p_datagram_stream.cpp ../src/example1/p2p_connection_datagram.cpp
        ../src/example1/p2p_reliable_stream.cpp ../src/example1/p2p_connection_reliable.cpp
        ../src/example1/p2p_datagram.pb.cc
        ${GSY_SOURCE_FILES})

add_dependencies(gsync_e1 gsync_e1_proto)

add_dependencies(gsync_e1 mqas)

target_link_libraries(gsync_e1 PRIVATE mqas)
target_include_directories(gsync_e1 PUBLIC
        $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>)
install(TARGETS gsync_e1 RUNTIME DESTINATION bin LIBRARY DESTINATION lib ARCHIVE DESTINATION lib)
install(DIRECTORY ${CMAKE_SOURCE_DIR}/include/gsync DESTINATION include FILES_MATCHING PATTERN "*.h")

add_custom_command(TARGET gsync_e1 POST_BUILD
        COMMAND ${CMAKE_COMMAND}
        -D TARGET_DIR="$<TARGET_FILE_DIR:gsync_e1>"
        -D FILE_LIST="$<TARGET_FILE_DIR:mqas>/dependencies.ini"
        -P "${CMAKE_SOURCE_DIR}/cmake/CopyFiles.cmake"
        COMMENT "Copying mqas dependencies binary files"
)

if(GSYNC_BUILD_UNIT_TEST)
        # Isolate test-only observability from the production SDK binary.
        get_target_property(GSYNC_E1_TEST_SOURCES gsync_e1 SOURCES)
        add_library(gsync_e1_test SHARED ${GSYNC_E1_TEST_SOURCES} tests/server_reuse_test_hooks.cpp)
        target_compile_definitions(gsync_e1_test PRIVATE GSYNC_BUILD_UNIT_TEST=1)
        target_link_libraries(gsync_e1_test PRIVATE mqas)
        add_dependencies(gsync_e1_test gsync_e1_proto mqas)
        add_executable(te1 main.cpp)
        target_link_libraries(te1 PRIVATE gsync_e1 mqas)
        target_compile_definitions(te1 PRIVATE CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/conf.txt")

        add_subdirectory(tests)
endif()
