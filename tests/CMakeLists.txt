add_executable(test_parser test_parser.cpp)
target_include_directories(test_parser PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
set_property(TARGET test_parser PROPERTY CXX_STANDARD 20)
add_test(NAME parser_unit COMMAND test_parser)
set_tests_properties(parser_unit PROPERTIES LABELS "unit")

add_executable(test_sedp test_sedp.cpp)
target_include_directories(test_sedp PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
set_property(TARGET test_sedp PROPERTY CXX_STANDARD 20)
add_test(NAME sedp_unit COMMAND test_sedp)
set_tests_properties(sedp_unit PROPERTIES LABELS "unit")

add_executable(smoke_spdp smoke_spdp.cpp)
target_include_directories(smoke_spdp PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
set_property(TARGET smoke_spdp PROPERTY CXX_STANDARD 20)
add_test(NAME spdp_smoke
         COMMAND smoke_spdp $<TARGET_FILE:main2> $<TARGET_FILE:main>)
set_tests_properties(spdp_smoke PROPERTIES LABELS "smoke" TIMEOUT 30)

add_executable(smoke_pubsub smoke_pubsub.cpp)
set_property(TARGET smoke_pubsub PROPERTY CXX_STANDARD 20)
add_test(NAME pubsub_smoke
         COMMAND smoke_pubsub $<TARGET_FILE:node>)
set_tests_properties(pubsub_smoke PROPERTIES LABELS "smoke" TIMEOUT 30)
