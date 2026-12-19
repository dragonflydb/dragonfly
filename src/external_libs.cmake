# This file runs in two places: in the Dragonfly build, and, with -DHELIO_SHARED_DEPS=ON, in
# helio's standalone dependency bootstrap (HELIO_DEPS_BOOTSTRAP), which builds and installs
# the dependencies into the shared cache. In the Dragonfly build, add_third_party() then only
# imports the cached results, and raw ExternalProject calls below must be skipped as well.
if(HELIO_SHARED_DEPS AND NOT HELIO_DEPS_BOOTSTRAP)
  set(DFLY_BUILD_DEPS OFF)
else()
  set(DFLY_BUILD_DEPS ON)
endif()

if ("${CMAKE_SYSTEM_NAME}" STREQUAL "FreeBSD")
  set(DFLY_TOOLS_MAKE "gmake")
else()
  set(DFLY_TOOLS_MAKE "make")
endif()

add_third_party(
  lua
  GIT_REPOSITORY https://github.com/dragonflydb/lua
  GIT_TAG Dragonfly-5.4.9
  CONFIGURE_COMMAND echo
  BUILD_IN_SOURCE 1
  BUILD_COMMAND ${DFLY_TOOLS_MAKE} all
  INSTALL_COMMAND cp <SOURCE_DIR>/liblua.a ${THIRD_PARTY_LIB_DIR}/lua/lib/
  COMMAND cp <SOURCE_DIR>/lualib.h <SOURCE_DIR>/lua.h <SOURCE_DIR>/lauxlib.h
          <SOURCE_DIR>/luaconf.h ${THIRD_PARTY_LIB_DIR}/lua/include
)


# Header-only, so we only fetch the headers.
add_third_party(
  dragonbox
  URL https://github.com/jk-jeon/dragonbox/archive/beeeef91cf6fef89a4d4ba5e95d47ca64ccb3a44.tar.gz
  CONFIGURE_COMMAND echo skip
  BUILD_COMMAND echo skip
  INSTALL_COMMAND cp -r <SOURCE_DIR>/include/dragonbox ${THIRD_PARTY_LIB_DIR}/dragonbox/include/
  LIB "none"
)

add_third_party(
  reflex
  URL https://github.com/Genivia/RE-flex/archive/refs/tags/v6.5.0.tar.gz
  PATCH_COMMAND autoreconf -fi
  CONFIGURE_COMMAND <SOURCE_DIR>/configure --disable-avx2 --prefix=${THIRD_PARTY_LIB_DIR}/reflex
          CXX=${CMAKE_CXX_COMPILER} CC=${CMAKE_C_COMPILER}
)

set(REFLEX "${THIRD_PARTY_LIB_DIR}/reflex/bin/reflex")
if(DFLY_BUILD_DEPS)
  ExternalProject_Add_Step(reflex_project reflex_executable
    DEPENDEES install
    COMMAND ${CMAKE_COMMAND} -E true
    BYPRODUCTS ${REFLEX}
  )
  ExternalProject_Add_StepTargets(reflex_project reflex_executable)
else()
  # The cached reflex binary already exists; gen_flex() only needs the target name.
  add_custom_target(reflex_project-reflex_executable)
endif()

add_third_party(
  jsoncons
  GIT_REPOSITORY https://github.com/dragonflydb/jsoncons
  GIT_TAG Dragonfly1.5.0
  GIT_SHALLOW 1
  CMAKE_PASS_FLAGS "-DJSONCONS_BUILD_TESTS=OFF -DJSONCONS_HAS_POLYMORPHIC_ALLOCATOR=ON"
  LIB "none"
)

add_third_party(
  lz4
  URL https://github.com/lz4/lz4/archive/refs/tags/v1.10.0.tar.gz

  BUILD_IN_SOURCE 1
  CONFIGURE_COMMAND echo skip
  BUILD_COMMAND ${DFLY_TOOLS_MAKE} lib-release
  INSTALL_COMMAND ${DFLY_TOOLS_MAKE} install BUILD_SHARED=no PREFIX=${THIRD_PARTY_LIB_DIR}/lz4
)

# MiMalloc is built with a raw ExternalProject_Add rather than add_third_party:
# its build needs custom patches, bespoke -DMI_* CMAKE_ARGS, non-standard output dirs, extra header copying, and a
# hand-declared imported target - none of which fit add_third_party's conventional layout. It still downloads a URL
# tarball, so it reuses the shared retry policy (see third_party.cmake) via DOWNLOAD_COMMAND (see below).
set(MIMALLOC_ROOT_DIR ${THIRD_PARTY_LIB_DIR}/mimalloc2)
set(MIMALLOC_INCLUDE_DIR ${MIMALLOC_ROOT_DIR}/include)
set(MIMALLOC_PATCH_DIR ${CMAKE_CURRENT_LIST_DIR}/../patches/mimalloc-v2.5.2)
set(MIMALLOC_C_FLAGS "-O3 -g -DMI_STAT=0 -DNDEBUG")
set(MIMALLOC_URL https://github.com/microsoft/mimalloc/archive/refs/tags/v2.5.2.tar.gz)
set(MIMALLOC_SHA256 5cf9d2a10fae5551b764e888a623da411c6c6beb0221b847f83492ab1932bdab)
if(DFLY_BUILD_DEPS)
  file(MAKE_DIRECTORY ${MIMALLOC_INCLUDE_DIR})

  ExternalProject_Add(mimalloc2_project
    # Download via the shared retry policy (see note above). HELIO_CMAKE_DIR is
    # exported by helio/cmake/third_party.cmake.
    DOWNLOAD_COMMAND ${CMAKE_COMMAND}
        -DURL=${MIMALLOC_URL}
        -DDEST=${THIRD_PARTY_DIR}/mimalloc2-src-archive
        -DEXTRACT_DIR=${THIRD_PARTY_DIR}/mimalloc2
        -DEXPECTED_HASH=${MIMALLOC_SHA256}
        -P ${HELIO_CMAKE_DIR}/download_retry.cmake
    # DOWNLOAD_DIR (the download step's working dir) must differ from the source
    # dir: download_retry.cmake removes EXTRACT_DIR (=the source dir) before
    # moving the extracted tree into place, so it must not be the step's own CWD.
    DOWNLOAD_DIR ${THIRD_PARTY_DIR}
    SOURCE_DIR ${THIRD_PARTY_DIR}/mimalloc2
    # INSTALL_DIR ${MIMALLOC_ROOT_DIR}
    UPDATE_COMMAND ""

    PATCH_COMMAND
        patch -p1 -d ${THIRD_PARTY_DIR}/mimalloc2/ -i ${MIMALLOC_PATCH_DIR}/0_base.patch
        COMMAND patch -p1 -d ${THIRD_PARTY_DIR}/mimalloc2/ -i ${MIMALLOC_PATCH_DIR}/1_add_stat_type.patch
        COMMAND patch -p1 -d ${THIRD_PARTY_DIR}/mimalloc2/ -i ${MIMALLOC_PATCH_DIR}/2_return_stat.patch
    BUILD_COMMAND make mimalloc-static

    INSTALL_COMMAND make install
    # Copy internal types like mi_page_usage_stats_s and mi_heap_s
    COMMAND cp -r <SOURCE_DIR>/include/mimalloc ${MIMALLOC_INCLUDE_DIR}/

    LOG_INSTALL ON
    LOG_DOWNLOAD ON
    LOG_CONFIGURE ON
    LOG_BUILD ON
    LOG_PATCH ON
    LOG_UPDATE ON

    CMAKE_GENERATOR "Unix Makefiles"

    # Add -DCMAKE_BUILD_TYPE=Debug -DCMAKE_C_FLAGS=-O0 to debug, and set BUILD_BYPRODUCTS to
    # libmimalloc-debug.a

    BUILD_BYPRODUCTS ${MIMALLOC_ROOT_DIR}/lib/libmimalloc.a

    CMAKE_ARGS -DCMAKE_ARCHIVE_OUTPUT_DIRECTORY:PATH=${MIMALLOC_ROOT_DIR}/lib
          -DCMAKE_LIBRARY_OUTPUT_DIRECTORY:PATH=${MIMALLOC_ROOT_DIR}/lib
          -DCMAKE_BUILD_TYPE:STRING=Release
          -DCMAKE_CXX_COMPILER:STRING=${CMAKE_CXX_COMPILER}
          -DMI_INSTALL_TOPLEVEL=ON
          -DMI_OVERRIDE=OFF
          -DMI_NO_PADDING=ON
          -DMI_BUILD_TESTS=OFF
          -DMI_BUILD_SHARED=OFF
          -DMI_BUILD_OBJECT=OFF
          -DCMAKE_C_FLAGS=${MIMALLOC_C_FLAGS}
          -DCMAKE_INSTALL_PREFIX:PATH=${MIMALLOC_ROOT_DIR}
  )
else()
  if(NOT EXISTS "${MIMALLOC_ROOT_DIR}/lib/libmimalloc.a")
    message(FATAL_ERROR "Shared dependency mimalloc2 is missing from ${MIMALLOC_ROOT_DIR}")
  endif()
  add_custom_target(mimalloc2_project)
endif()

add_library(TRDP::mimalloc2 STATIC IMPORTED)
add_dependencies(TRDP::mimalloc2 mimalloc2_project)
set_target_properties(TRDP::mimalloc2 PROPERTIES IMPORTED_LOCATION ${MIMALLOC_ROOT_DIR}/lib/libmimalloc.a
                      INTERFACE_INCLUDE_DIRECTORIES ${MIMALLOC_ROOT_DIR}/include)

add_third_party(
  croncpp
  URL https://github.com/mariusbancila/croncpp/archive/refs/tags/v2026.08.12.tar.gz
  LIB "none"
)

if (WITH_SEARCH)
  add_third_party(
    uni-algo
    URL https://github.com/uni-algo/uni-algo/archive/refs/tags/v1.2.0.tar.gz

    CMAKE_PASS_FLAGS "-DCMAKE_CXX_STANDARD:STRING=20"
  )

  add_third_party(
    hnswlib
    GIT_REPOSITORY https://github.com/dragonflydb/hnswlib.git
    # HEAD of dragonfly branch
    GIT_TAG d07dd1da2bf48b85d2f03b8396193ad7120f75c2

    BUILD_COMMAND echo SKIP
    INSTALL_COMMAND cp -R <SOURCE_DIR>/hnswlib ${THIRD_PARTY_LIB_DIR}/hnswlib/include/
    LIB "none"
  )

  # No autoconf/cmake/install in upstream Makefile; manual install copy.
  add_third_party(
    stemmer
    URL https://github.com/snowballstem/snowball/archive/refs/tags/v3.1.1.tar.gz
    BUILD_IN_SOURCE 1
    CONFIGURE_COMMAND echo skip
    BUILD_COMMAND ${DFLY_TOOLS_MAKE} -j4 CFLAGS=-O3\ -fPIC libstemmer.a
    INSTALL_COMMAND bash -c "\
      mkdir -p ${THIRD_PARTY_LIB_DIR}/stemmer/include ${THIRD_PARTY_LIB_DIR}/stemmer/lib && \
      cp <SOURCE_DIR>/include/libstemmer.h ${THIRD_PARTY_LIB_DIR}/stemmer/include/ && \
      cp <SOURCE_DIR>/libstemmer.a ${THIRD_PARTY_LIB_DIR}/stemmer/lib/"
    LIB libstemmer.a
  )
endif()

add_third_party(
  fast_float
  URL https://github.com/fastfloat/fast_float/archive/refs/tags/v8.3.0.tar.gz
  LIB "none"
)

add_third_party(
  flatbuffers
  URL https://github.com/google/flatbuffers/archive/refs/tags/v23.5.26.tar.gz
  CMAKE_PASS_FLAGS "-DFLATBUFFERS_BUILD_TESTS=OFF -DFLATBUFFERS_LIBCXX_WITH_CLANG=OFF
                    -DFLATBUFFERS_BUILD_FLATC=OFF"
)

add_third_party(
  hdr_histogram
  GIT_REPOSITORY https://github.com/HdrHistogram/HdrHistogram_c/
  GIT_TAG 0.12.0
  CMAKE_PASS_FLAGS "-DHDR_LOG_REQUIRED=OFF -DHDR_HISTOGRAM_BUILD_PROGRAMS=OFF
                    -DHDR_HISTOGRAM_INSTALL_SHARED=OFF"
  LIB libhdr_histogram_static.a
)

# Built in-tree like a Dragonfly target, so the shared dependency bootstrap skips it.
if(WITH_NUMKONG AND NOT HELIO_DEPS_BOOTSTRAP)
  set(NUMKONG_VERSION 7.8.7)
  set(NUMKONG_TARBALL "${CMAKE_BINARY_DIR}/numkong-${NUMKONG_VERSION}.tar.gz")
  fetch_tarball_with_retry(numkong
    "https://github.com/ashvardanian/NumKong/archive/refs/tags/v${NUMKONG_VERSION}.tar.gz"
    "${NUMKONG_TARBALL}")
  if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
  endif()
  FetchContent_Declare(numkong URL "${NUMKONG_TARBALL}")
  FetchContent_GetProperties(numkong)
  if(NOT numkong_POPULATED)
    FetchContent_Populate(numkong)
  endif()

  set(NK_PUBLIC_DEFS NK_DYNAMIC_DISPATCH=1 NK_NATIVE_F16=0 NK_NATIVE_BF16=0)

  if(NOT CMAKE_VERSION VERSION_LESS 3.20)
    # Native NumKong build. It only provides a shared library (nk_shared), so we archive its
    # objects into a static library instead of linking the .so.
    set(NK_BUILD_SHARED ON)
    add_subdirectory("${numkong_SOURCE_DIR}" "${numkong_BINARY_DIR}" EXCLUDE_FROM_ALL)
    set_target_properties(nk_shared PROPERTIES INTERPROCEDURAL_OPTIMIZATION_RELEASE OFF)
    target_compile_definitions(nk_shared PRIVATE NDEBUG NK_NATIVE_F16=0 NK_NATIVE_BF16=0)

    # Same codegen as NumKong's release build regardless of our build type. Its scalar tails load
    # unaligned uint16_t (see NkDist in vector_utils.cc), which UBSan would abort on.
    target_compile_options(nk_shared PRIVATE -O3 -w -fno-sanitize=alignment)

    # TARGET_OBJECTS isn't limited to OBJECT libraries; it works on this SHARED target
    # (verified with CMake 3.20 and 3.28), and its objects are already PIC.
    add_library(dfly_numkong STATIC $<TARGET_OBJECTS:nk_shared>)
    set_target_properties(dfly_numkong PROPERTIES LINKER_LANGUAGE C)
  else()
    # TODO: drop this fallback and always use the native build above once all build
    # environments (release containers ship CMake 3.16/3.18) have CMake >= 3.20.
    # NumKong's CMakeLists.txt needs CMake >= 3.20, so we build its runtime-dispatch C sources
    # here directly.
    # ISA probes mirror NumKong's cmake/nk_*_isa_probes.cmake: a kernel family is compiled in if
    # the compiler can emit it; nk_capabilities() then picks the best one at runtime.
    if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
      set(NK_BASELINE_FLAGS -march=x86-64)
      set(NK_PROBES
        "HASWELL|-mavx2 -mfma -mf16c|x86_haswell"
        "SKYLAKE|-mavx512f -mavx512bw -mavx512dq -mavx512vl|x86_skylake"
        "ICELAKE|-mavx512vnni -mavx512vl|x86_icelake"
        "GENOA|-mavx512bf16 -mavx512vl|x86_genoa"
        "SAPPHIRE|-mavx512fp16 -mavx512vl|x86_sapphire"
        "SAPPHIREAMX|-mamx-tile -mamx-int8 -mamx-bf16 -mavx512fp16|x86_sapphireamx"
        "GRANITEAMX|-mamx-tile -mamx-fp16|x86_graniteamx"
        "DIAMOND|-mavx10.2-512|x86_diamond"
        "TURIN|-mavx512vp2intersect -mavx512bf16|x86_turin"
        "ALDER|-mavxvnni|x86_alder"
        "SIERRA|-mavxvnniint8|x86_sierra")
    elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64|arm64|ARM64)$")
      set(NK_BASELINE_FLAGS -march=armv8-a)
      set(NK_PROBES
        "NEON|-march=armv8-a+simd|arm_neon"
        "NEONHALF|-march=armv8.2-a+simd+fp16|arm_neon_half"
        "NEONSDOT|-march=armv8.2-a+dotprod|arm_neon_sdot"
        "NEONBFDOT|-march=armv8.6-a+simd+bf16|arm_neon_bfdot"
        "NEONFHM|-march=armv8.2-a+simd+fp16+fp16fml|arm_neon_fhm"
        "SVE|-march=armv8.2-a+sve|arm_sve"
        "SVEHALF|-march=armv8.2-a+sve+fp16|arm_sve_half"
        "SVEBFDOT|-march=armv8.2-a+sve+bf16|arm_sve_bfdot"
        "SVESDOT|-march=armv8.2-a+sve+dotprod|arm_sve_sdot"
        "SVE2|-march=armv8.2-a+sve2|arm_sve2"
        "SVE2P1|-march=armv8.2-a+sve2p1|arm_sve2p1"
        "NEONFP8|-march=armv8-a+simd+fp8dot4|arm_neonfp8"
        "SME|-march=armv8-a+sme|arm_sme"
        "SME2|-march=armv8-a+sme2|arm_sme2"
        "SME2P1|-march=armv8-a+sme2p1|arm_sme2p1"
        "SMEF64|-march=armv8-a+sme+sme-f64f64|arm_sme_f64"
        "SMEHALF|-march=armv8-a+sme+sme-f16f16|arm_sme_half"
        "SMEBF16|-march=armv8-a+sme2+sme-b16b16|arm_sme_bf16"
        "SMEBI32|-march=armv8-a+sme2|arm_sme_bi32"
        "SMELUT2|-march=armv8-a+sme2+sme-lutv2|arm_sme_lut2"
        "SMEFA64|-march=armv8-a+sme+sme-fa64|arm_sme_fa64")
    else()
      # Other architectures get the portable serial kernels only.
      set(NK_BASELINE_FLAGS "")
      set(NK_PROBES "")
    endif()

    include(CheckCSourceCompiles)
    set(_nk_saved_required_flags "${CMAKE_REQUIRED_FLAGS}")
    set(_nk_saved_try_compile_type "${CMAKE_TRY_COMPILE_TARGET_TYPE}")
    set(CMAKE_TRY_COMPILE_TARGET_TYPE STATIC_LIBRARY)
    set(NK_TARGET_DEFS "")
    foreach(_nk_probe IN LISTS NK_PROBES)
      string(REPLACE "|" ";" _nk_probe "${_nk_probe}")
      list(GET _nk_probe 0 _nk_isa)
      list(GET _nk_probe 1 CMAKE_REQUIRED_FLAGS)
      list(GET _nk_probe 2 _nk_file)
      file(READ "${numkong_SOURCE_DIR}/probes/${_nk_file}.c" _nk_probe_src)
      check_c_source_compiles("${_nk_probe_src}" NK_TARGET_${_nk_isa}_COMPILES)
      if(NK_TARGET_${_nk_isa}_COMPILES)
        list(APPEND NK_TARGET_DEFS NK_TARGET_${_nk_isa}=1)
      else()
        list(APPEND NK_TARGET_DEFS NK_TARGET_${_nk_isa}=0)
      endif()
    endforeach()
    set(CMAKE_REQUIRED_FLAGS "${_nk_saved_required_flags}")
    set(CMAKE_TRY_COMPILE_TARGET_TYPE "${_nk_saved_try_compile_type}")
    message(STATUS "NumKong ISA targets: ${NK_TARGET_DEFS}")

    file(GLOB NK_SOURCES "${numkong_SOURCE_DIR}/c/numkong.c"
         "${numkong_SOURCE_DIR}/c/dispatch_*.c")
    add_library(dfly_numkong STATIC ${NK_SOURCES})
    target_compile_definitions(dfly_numkong PRIVATE NDEBUG ${NK_TARGET_DEFS})

    # Same codegen as NumKong's release build regardless of our build type.
    target_compile_options(dfly_numkong PRIVATE -O3 -w -fno-sanitize=alignment ${NK_BASELINE_FLAGS}
                           -fno-tree-vectorize -fno-tree-slp-vectorize)
    set_target_properties(dfly_numkong PROPERTIES C_STANDARD 11 C_STANDARD_REQUIRED ON
                                                  POSITION_INDEPENDENT_CODE ON)
  endif()

  # Clang 17 (alpine-dev CI image) crashes in the optimizer on NumKong's AVX512-BF16 (Genoa)
  # complex-bf16 kernels; clang 18 is fine. We don't use complex types, so drop that ISA there.
  if(CMAKE_C_COMPILER_ID STREQUAL "Clang" AND CMAKE_C_COMPILER_VERSION VERSION_LESS 18)
    set(_nk_bf16c "${numkong_SOURCE_DIR}/c/dispatch_bf16c.c")
    set(_nk_bf16c_opts -UNK_TARGET_GENOA -DNK_TARGET_GENOA=0)
    if(TARGET nk_shared)
      set_source_files_properties("${_nk_bf16c}" TARGET_DIRECTORY nk_shared
                                  PROPERTIES COMPILE_OPTIONS "${_nk_bf16c_opts}")
    else()
      set_source_files_properties("${_nk_bf16c}" PROPERTIES COMPILE_OPTIONS "${_nk_bf16c_opts}")
    endif()
  endif()

  target_include_directories(dfly_numkong SYSTEM PUBLIC "${numkong_SOURCE_DIR}/include")
  target_compile_definitions(dfly_numkong PUBLIC ${NK_PUBLIC_DEFS})
  add_library(TRDP::numkong ALIAS dfly_numkong)
endif()


add_library(TRDP::jsoncons INTERFACE IMPORTED)
add_dependencies(TRDP::jsoncons jsoncons_project)
set_target_properties(TRDP::jsoncons PROPERTIES
                      INTERFACE_INCLUDE_DIRECTORIES "${JSONCONS_INCLUDE_DIR}")

add_library(TRDP::dragonbox INTERFACE IMPORTED)
add_dependencies(TRDP::dragonbox dragonbox_project)
set_target_properties(TRDP::dragonbox PROPERTIES
                      INTERFACE_INCLUDE_DIRECTORIES "${DRAGONBOX_INCLUDE_DIR}")

add_library(TRDP::croncpp INTERFACE IMPORTED)
add_dependencies(TRDP::croncpp croncpp_project)
set_target_properties(TRDP::croncpp PROPERTIES
                      INTERFACE_INCLUDE_DIRECTORIES "${CRONCPP_INCLUDE_DIR}")

if (WITH_SEARCH)
  add_library(TRDP::hnswlib INTERFACE IMPORTED)
  add_dependencies(TRDP::hnswlib hnswlib_project)
  set_target_properties(TRDP::hnswlib PROPERTIES
                        INTERFACE_INCLUDE_DIRECTORIES "${HNSWLIB_INCLUDE_DIR}")
endif()

add_library(TRDP::fast_float INTERFACE IMPORTED)
add_dependencies(TRDP::fast_float fast_float_project)
set_target_properties(TRDP::fast_float PROPERTIES
                      INTERFACE_INCLUDE_DIRECTORIES "${FAST_FLOAT_INCLUDE_DIR}")
