# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Legacy FindOpenSSL variables are still consumed by gRPC and Folly.
set(OPENSSL_FOUND TRUE)
set(OPENSSL_VERSION "${OpenSSL_VERSION}")
set(OPENSSL_INCLUDE_DIR "${CMAKE_CURRENT_LIST_DIR}/include")
set(OPENSSL_SSL_LIBRARY "${CMAKE_CURRENT_LIST_DIR}/lib/libssl.so")
set(OPENSSL_CRYPTO_LIBRARY "${CMAKE_CURRENT_LIST_DIR}/lib/libcrypto.so")
set(OPENSSL_SSL_LIBRARIES "${OPENSSL_SSL_LIBRARY}" "${OPENSSL_CRYPTO_LIBRARY}")
set(OPENSSL_CRYPTO_LIBRARIES "${OPENSSL_CRYPTO_LIBRARY}")
set(OPENSSL_LIBRARIES ${OPENSSL_SSL_LIBRARIES})
