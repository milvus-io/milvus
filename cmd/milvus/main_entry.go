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

package milvus

import (
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"strings"

	"golang.org/x/exp/slices"

	"github.com/milvus-io/milvus/cmd/asan"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Main is the process entry point, exported so a distribution can build its own
// main package around it instead of duplicating the startup preamble.
// When supervising a service, it propagates a nonzero exit status from the child
// after session cleanup has finished.
//
// args is the full argument vector, program name first, as os.Args is. Main
// does not modify the caller's slice: the subprocess branch deletes an element,
// which on os.Args was invisible and on an exported API would hand the caller
// back a shortened vector with a cleared tail, so it deletes from a copy.
//
// A distribution installs its compiled-in hook and coordinator engine
// (pkg/extension) before calling Main; nothing runs earlier than the first
// line here except package initialization.
func Main(args []string) {
	if code := runMain(args); code != 0 {
		os.Exit(code)
	}
}

func runMain(args []string) int {
	defer asan.LsanDoLeakCheck()
	args, profileEnv, err := prepareNativeProfile(args, os.Environ())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	// execute command as a subprocess if the command contains "--run-with-subprocess"
	if subArgs, runSubprocess := subprocessArgs(args); runSubprocess {
		log.Println("run subprocess with cmd:", subArgs) //nolint:gosec // args are from os.Args, not user input

		/* #nosec G204 */
		cmd := exec.Command(subArgs[0], subArgs[1:]...) //nolint:gosec // args are from os.Args, not user input
		cmd.Env = profileEnv

		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		if err := cmd.Start(); err != nil {
			// Command not found on PATH, not executable, &c.
			log.Fatal(err)
		}

		// wait for the command to finish
		waitCh := make(chan error, 1)
		go func() {
			waitCh <- cmd.Wait()
			close(waitCh)
		}()

		sc := make(chan os.Signal, 1)
		signal.Notify(sc)

		// Need a for loop to handle multiple signals
		for {
			select {
			case sig := <-sc:
				if err := cmd.Process.Signal(sig); err != nil {
					log.Println("error sending signal", sig, err)
				}
			case err := <-waitCh:
				// clean session
				paramtable.Init()
				params := paramtable.Get()
				if len(subArgs) >= 3 {
					metaPath := params.EtcdCfg.MetaRootPath.GetValue()
					endpoints := params.EtcdCfg.Endpoints.GetValue()
					etcdEndpoints := strings.Split(endpoints, ",")

					sessionSuffix := sessionutil.GetSessions(cmd.Process.Pid)
					defer sessionutil.RemoveServerInfoFile(cmd.Process.Pid)

					if err := CleanSession(metaPath, etcdEndpoints, sessionSuffix); err != nil {
						log.Println("clean session failed", err.Error())
					}
				}

				if err != nil {
					log.Println("subprocess exit, ", err.Error())
					// A run child can reject startup before creating any sessions,
					// including when its FIPS checks fail. Report its status to the caller.
					if code := cmd.ProcessState.ExitCode(); code > 0 && len(subArgs) > 1 && subArgs[1] == RunCmd {
						return code
					}
				} else {
					log.Println("exit code:", cmd.ProcessState.ExitCode())
				}
				return 0
			}
		}
	}

	if err := runMilvus(args); err != nil {
		return 1
	}
	return 0
}

// subprocessArgs returns args with the --run-with-subprocess marker removed,
// and whether the marker was present. It deletes from a copy, never from args,
// which is what lets Main hand a caller its own argument vector back untouched.
func subprocessArgs(args []string) ([]string, bool) {
	idx := slices.Index(args, "--run-with-subprocess")
	if idx <= 0 {
		// idx == 0 is the program name, which is never the marker.
		return args, false
	}
	stripped := slices.Clone(args)
	return slices.Delete(stripped, idx, idx+1), true
}
