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

// Package version implements the version command without importing the server.
package version

import (
	"fmt"
	"io"

	"github.com/milvus-io/milvus/pkg/v3/common"
)

// BuildVersion is set once at link time for the version command and the server.
var BuildVersion = "unknown"

// Effective returns the version used by both the CLI and the startup banner.
func Effective(build string) string {
	if build == "" || build == "unknown" {
		return common.Version.String()
	}
	return build
}

// Print handles a standalone version request and reports write failures on stderr.
func Print(args []string, stdout, stderr io.Writer, build string) (bool, error) {
	if len(args) != 2 || (args[1] != "version" && args[1] != "--version") {
		return false, nil
	}
	_, err := fmt.Fprintln(stdout, Effective(build))
	if err != nil {
		fmt.Fprintln(stderr, err)
	}
	return true, err
}
