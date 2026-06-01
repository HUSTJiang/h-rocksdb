add_library(gtest gtest-all.cc)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
	target_compile_options(gtest PRIVATE -Wno-error=maybe-uninitialized)
endif()

# Add dependency of gtest on thread library
target_link_libraries(gtest ${CMAKE_THREAD_LIBS_INIT})
