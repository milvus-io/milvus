# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0

# A consumer with an old declaration must still fail to link registration.
execute_process(COMMAND "${NM}" -g "${ARCHIVE}"
    OUTPUT_VARIABLE symbols COMMAND_ERROR_IS_FATAL ANY)
if(symbols MATCHES "Register(Inverted)?Backend")
    message(FATAL_ERROR "The application library exposes backend registration")
endif()
