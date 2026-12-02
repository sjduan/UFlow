cmake_minimum_required(VERSION 3.16)
set(CMAKE_ASC_ARCHITECTURES "dav-3510" CACHE STRING "Ascend 950 architecture")
find_package(ASC REQUIRED)
project(run08_ddr_aiv LANGUAGES ASC CXX)

add_library(run08_ddr_aiv SHARED ddr_aiv.asc)
target_compile_options(run08_ddr_aiv PRIVATE $<$<COMPILE_LANGUAGE:ASC>:--npu-arch=dav-3510>)
target_link_libraries(run08_ddr_aiv PRIVATE hcomm hccl ascendcl)
