// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package clientlog reserves stdout for the milvus explain result.
package clientlog

import (
	"os"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

// IsExplain reports whether the standard executable is starting the HTTP client.
func IsExplain() bool {
	return len(os.Args) > 1 && os.Args[1] == "explain"
}

// Keep this independent of paramtable. On amd64 the distance package can
// log during initialization before the configuration packages are ready.
func init() {
	if !IsExplain() {
		return
	}
	logger, props, err := mlog.InitLoggerWithWriteSyncer(
		&mlog.Config{Level: "warn", DisableErrorVerbose: true}, os.Stderr, mlog.AddCallerSkip(1),
	)
	if err != nil {
		panic(err)
	}
	mlog.ReplaceGlobals(logger, props)
}
