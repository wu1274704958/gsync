add_subdirectory(test_launch_server)
add_subdirectory(test_connect_server)

add_executable(test_p2p_session_registry test_p2p_session_registry.cpp ../../src/example1/p2p_session_registry.cpp ../../src/example1/p2p_session.cpp)
target_link_libraries(test_p2p_session_registry PRIVATE mqas ${boringssl_crypto_LIBRARY})
add_test(NAME p2p_session_registry COMMAND test_p2p_session_registry)

add_executable(test_stream_request_ids test_stream_request_ids.cpp)
target_link_libraries(test_stream_request_ids PRIVATE gsync_e1 mqas)
target_compile_definitions(test_stream_request_ids PRIVATE
    CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_connect_server/conf.txt")
add_executable(test_custom_stream test_custom_stream.cpp)
target_link_libraries(test_custom_stream PRIVATE mqas)
target_compile_definitions(test_custom_stream PRIVATE
    CLIENT_CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_connect_server/conf.txt"
    SERVER_CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_launch_server/conf.txt")
add_executable(test_custom_stream_psk test_custom_stream_psk.cpp)
target_include_directories(test_custom_stream_psk PRIVATE ${boringssl_INCLUDE_DIR})
target_link_libraries(test_custom_stream_psk PRIVATE mqas ${boringssl_ssl_LIBRARY} ${boringssl_crypto_LIBRARY})
target_compile_definitions(test_custom_stream_psk PRIVATE
    CLIENT_CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_connect_server/conf.txt"
    SERVER_CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_launch_server/conf.txt")
add_executable(test_p2p_example_auth test_p2p_example_auth.cpp)
target_link_libraries(test_p2p_example_auth PRIVATE mqas ${boringssl_crypto_LIBRARY})
target_compile_definitions(test_p2p_example_auth PRIVATE CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_connect_server/conf.txt")
add_test(NAME p2p_example_auth COMMAND test_p2p_example_auth)
add_executable(test_lobby_registration test_lobby_registration.cpp)
target_link_libraries(test_lobby_registration PRIVATE gsync_e1 mqas)
target_compile_definitions(test_lobby_registration PRIVATE
    CLIENT_CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_connect_server/conf.txt"
    SERVER_CONFIG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_launch_server/conf.txt")
add_executable(test_lobby_cert_pin test_lobby_cert_pin.cpp)
target_link_libraries(test_lobby_cert_pin PRIVATE gsync_e1)
# Compile the migrated examples without requiring their interactive runtimes.
foreach(sample custom_stream_cli send_file pb_stream_cli test_variant_stream_cli test_relay_cli)
    add_library(compile_${sample} OBJECT EXCLUDE_FROM_ALL
        ${CMAKE_SOURCE_DIR}/mqas/examples/${sample}/main.cpp)
    target_link_libraries(compile_${sample} PRIVATE mqas)
endforeach()
find_package(unofficial-pdcurses CONFIG QUIET)
if(TARGET unofficial::pdcurses::pdcurses)
    # Build the standalone mqas samples from the parent workspace as well.
    add_executable(mqas_p2p_sample_client EXCLUDE_FROM_ALL
        ${CMAKE_SOURCE_DIR}/mqas/examples/test_p2p_cli/main.cpp
        ${CMAKE_SOURCE_DIR}/mqas/examples/test_p2p_cli/p2p_chat.cpp
        ${CMAKE_SOURCE_DIR}/mqas/examples/test_p2p_cli/test_p2p.pb.cc)
    target_link_libraries(mqas_p2p_sample_client PRIVATE mqas unofficial::pdcurses::pdcurses ${boringssl_crypto_LIBRARY})
    add_executable(mqas_p2p_sample_server EXCLUDE_FROM_ALL
        ${CMAKE_SOURCE_DIR}/mqas/examples/test_p2p_ser/main.cpp)
    target_link_libraries(mqas_p2p_sample_server PRIVATE mqas)
    foreach(sample test_p2p_cli p2p_voice)
        add_library(compile_${sample} OBJECT EXCLUDE_FROM_ALL
            ${CMAKE_SOURCE_DIR}/mqas/examples/${sample}/main.cpp)
        target_link_libraries(compile_${sample} PRIVATE mqas unofficial::pdcurses::pdcurses)
    endforeach()
    target_include_directories(compile_p2p_voice PRIVATE
        ${CMAKE_SOURCE_DIR}/mqas/third_party/webrtc-audio-processing/webrtc)
endif()
find_package(Python3 COMPONENTS Interpreter QUIET)
if(Python3_Interpreter_FOUND)
    add_test(NAME lobby_cert_pin COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_lobby_cert_pin.py
        $<TARGET_FILE:test_lobby_registration> $<TARGET_FILE:test_lobby_cert_pin>
        ${CMAKE_CURRENT_SOURCE_DIR}/test_connect_server/conf.txt
        ${CMAKE_SOURCE_DIR}/mqas/certificate/cert-def.pem)
    set_tests_properties(lobby_cert_pin PROPERTIES TIMEOUT 35 RUN_SERIAL TRUE)
    add_test(NAME stream_request_ids
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_stream_request_ids.py
        $<TARGET_FILE:test_stream_request_ids> $<TARGET_FILE:test_launch_server>)
    set_tests_properties(stream_request_ids PROPERTIES TIMEOUT 75 RUN_SERIAL TRUE)
    add_test(NAME custom_stream COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_stream_examples.py custom $<TARGET_FILE:test_custom_stream>)
    add_test(NAME custom_stream_psk COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_stream_examples.py custom $<TARGET_FILE:test_custom_stream_psk>)
    set_tests_properties(custom_stream_psk PROPERTIES TIMEOUT 30 RUN_SERIAL TRUE)
    add_test(NAME custom_stream_psk_mismatch COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_custom_stream_psk_mismatch.py $<TARGET_FILE:test_custom_stream_psk>)
    set_tests_properties(custom_stream_psk_mismatch PROPERTIES TIMEOUT 30 RUN_SERIAL TRUE)
    add_test(NAME p2p_psk_wrong_session_name COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_custom_stream_psk_mismatch.py $<TARGET_FILE:test_custom_stream_psk> wrong-name)
    set_tests_properties(p2p_psk_wrong_session_name PROPERTIES TIMEOUT 30 RUN_SERIAL TRUE)
    add_test(NAME psk_connection_isolation COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_psk_connection_isolation.py $<TARGET_FILE:test_custom_stream_psk>
        ${CMAKE_CURRENT_SOURCE_DIR}/test_connect_server/conf.txt)
    set_tests_properties(psk_connection_isolation PROPERTIES TIMEOUT 30 RUN_SERIAL TRUE)
    add_test(NAME lobby_registration COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_stream_examples.py lobby $<TARGET_FILE:test_lobby_registration>)
    add_test(NAME p2p_unauthenticated_rejected COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_stream_examples.py p2p
        $<TARGET_FILE:test_launch_server> $<TARGET_FILE:test_connect_server>)
    foreach(scenario relay-forced relay-fallback relay-mixed relay-bad-pin relay-no-datagram)
        add_test(NAME p2p_${scenario} COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/test_ipv6_fallback.py $<TARGET_FILE:gsync_e1>
            $<TARGET_FILE:test_lobby_registration> ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/p2p_isolated_config.toml ${scenario}
            $<TARGET_FILE:mqas_relay_sample_server>)
        set_tests_properties(p2p_${scenario} PROPERTIES TIMEOUT 45 RUN_SERIAL TRUE)
    endforeach()
    if(MQAS_TEST_IPV6_LOOPBACK)
        add_test(NAME p2p_ipv6_fallback COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/test_ipv6_fallback.py $<TARGET_FILE:gsync_e1>
            $<TARGET_FILE:test_lobby_registration> ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/p2p_isolated_config.toml)
        add_test(NAME p2p_ipv6_bind_failure COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/test_ipv6_fallback.py $<TARGET_FILE:gsync_e1>
            $<TARGET_FILE:test_lobby_registration> ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/p2p_isolated_config.toml bind-failure)
        add_test(NAME p2p_dual_stack_ipv4_wins COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/test_ipv6_fallback.py $<TARGET_FILE:gsync_e1>
            $<TARGET_FILE:test_lobby_registration> ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/p2p_isolated_config.toml both-reachable)
        set_tests_properties(p2p_dual_stack_ipv4_wins p2p_ipv6_fallback p2p_ipv6_bind_failure PROPERTIES TIMEOUT 40 RUN_SERIAL TRUE)
    endif()
    add_test(NAME p2p_basic_server COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_isolated_p2p.py $<TARGET_FILE:gsync_e1>
        $<TARGET_FILE:test_lobby_registration> ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}/example1/tests/p2p_isolated_config.toml server)
    add_test(NAME p2p_basic_server_ipv6 COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_isolated_p2p.py $<TARGET_FILE:gsync_e1>
        $<TARGET_FILE:test_lobby_registration> ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}/example1/tests/p2p_isolated_config.toml ipv6)
    add_test(NAME p2p_basic_server_timeout COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_isolated_p2p.py $<TARGET_FILE:gsync_e1>
        $<TARGET_FILE:test_lobby_registration> ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}/example1/tests/p2p_isolated_config.toml check_timeout)
    set_tests_properties(p2p_basic_server p2p_basic_server_ipv6 p2p_basic_server_timeout PROPERTIES TIMEOUT 45 RUN_SERIAL TRUE)
    set_tests_properties(custom_stream p2p_unauthenticated_rejected lobby_registration PROPERTIES TIMEOUT 30 RUN_SERIAL TRUE)
endif()

if(Python3_Interpreter_FOUND)
    add_test(NAME server_engine_reuse COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test_server_engine_reuse.py ${CMAKE_SOURCE_DIR} $<TARGET_FILE:gsync_e1_test>)
    set_tests_properties(server_engine_reuse PROPERTIES TIMEOUT 45 RUN_SERIAL TRUE)
endif()

add_executable(mqas_relay_sample_server ${CMAKE_SOURCE_DIR}/mqas/examples/test_relay_ser/main.cpp)
target_link_libraries(mqas_relay_sample_server PRIVATE mqas)

add_executable(test_direct_stream_registry test_direct_stream_registry.cpp)
target_link_libraries(test_direct_stream_registry PRIVATE mqas)
add_test(NAME direct_stream_registry COMMAND test_direct_stream_registry)

add_executable(test_engine_stages test_engine_stages.cpp)
target_include_directories(test_engine_stages PRIVATE ${CMAKE_SOURCE_DIR}/include)
add_test(NAME engine_stages COMMAND test_engine_stages)
