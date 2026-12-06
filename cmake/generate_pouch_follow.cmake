cmake_minimum_required(VERSION 3.21)

find_program(python NAMES python3 REQUIRED)
find_program(clang_format NAMES clang-format REQUIRED)
get_filename_component(root "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
execute_process(
    COMMAND "${python}" "${root}/scripts/gen-pouch-follow.py"
    COMMAND "${clang_format}" "--assume-filename=${root}/src/lc_pouch_follow.c"
    OUTPUT_VARIABLE generated
    COMMAND_ERROR_IS_FATAL ANY)
file(CONFIGURE OUTPUT "${root}/src/lc_pouch_follow_methods.inc"
    CONTENT "${generated}" @ONLY)
