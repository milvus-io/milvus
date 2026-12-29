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

// Package earlyversion is imported for side effects only by the Milvus executable.
package earlyversion

import (
	"os"

	"github.com/milvus-io/milvus/cmd/internal/version"
)

// Server dependencies initialize configuration, contact etcd and probe the
// data directory before main runs. Keep this hook out of the embedded API.
// Any binary importing this package exits before main when its only argument
// is "version" or "--version". The cmd subprocess test relies on this. Normal
// go test invocations include -test.* flags and reach the test runner.
func init() {
	handled, err := version.Print(os.Args, os.Stdout, os.Stderr, version.BuildVersion)
	if !handled {
		return
	}
	if err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}
