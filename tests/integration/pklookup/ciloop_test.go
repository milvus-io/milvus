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

package pklookup

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/suite"

	fixture "github.com/milvus-io/milvus/tests/integration/failpoint"
)

// CILoop runs gotestsum on packages directly. It can split a package by
// top-level Go test, but does not check individual testify subtests.
var (
	pending        map[string]bool
	excludedSuites []string
)

func TestMain(m *testing.M) {
	flag.Parse()
	if flag.Lookup("test.list").Value.String() != "" {
		os.Exit(m.Run())
	}
	if os.Getenv("MCI_RUNNER_SOURCE") != "jenkins-shared-library" {
		os.Exit(fixture.Run(m))
	}

	tier := os.Getenv("MILVUS_PK_LOOKUP_SUITE")
	if tier == "" {
		tier = "auto"
	}
	script := filepath.Join(os.Getenv("MILVUS_WORK_DIR"), "scripts", "run_pklookup_integration.py")
	pattern := flag.Lookup("test.run").Value.String()
	// #nosec G204 G702 -- the runner provides the trusted Milvus checkout.
	cmd := exec.Command("python3", script, "--plan", tier, pattern)
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	if err != nil {
		fmt.Fprintln(os.Stderr, "PK lookup selection failed:", err)
		os.Exit(1)
	}
	var plan struct {
		Tier     string
		Cases    []string
		Excluded []string
	}
	if err := json.Unmarshal(data, &plan); err != nil || len(plan.Cases) == 0 {
		fmt.Fprintln(os.Stderr, "invalid PK lookup plan:", err)
		os.Exit(1)
	}
	// The group filter matches top-level names only. Keep the runner's
	// filter intact so it can account for excluded suites as explicit skips.
	group := regexp.MustCompile(pattern)
	excludedSuites = plan.Excluded
	pending = make(map[string]bool)
	for _, name := range plan.Cases {
		parent, _, _ := strings.Cut(name, "/")
		if group.MatchString(parent) {
			pending[name] = true
		}
	}
	fmt.Fprintf(os.Stderr, "PK lookup tier %s: %d tests including parents in this group\n", plan.Tier, len(pending))
	if len(pending) == 0 {
		os.Exit(m.Run())
	}
	code := fixture.Run(m)
	if code == 0 && len(pending) > 0 {
		fmt.Fprintln(os.Stderr, "missing or skipped PK lookup tests:", pending)
		code = 1
	}
	os.Exit(code)
}

func runSuite(t *testing.T, s suite.TestingSuite) {
	if slices.Contains(excludedSuites, t.Name()) {
		t.Skip("excluded by PK lookup tier")
	}
	trackCase(t)
	suite.Run(t, s)
}

// These suites run serially. Capture the concrete T before testify restores
// the parent, and count only successful completions, including nested cases.
func trackCase(t *testing.T) {
	if pending == nil {
		return
	}
	if !pending[t.Name()] {
		t.Fatalf("unexpected or repeated PK lookup case %s", t.Name())
	}
	t.Cleanup(func() {
		if !t.Skipped() && !t.Failed() {
			delete(pending, t.Name())
		}
	})
}

func (s *dispatchSuite) BeforeTest(_, _ string) { trackCase(s.T()) }
func (s *dispatchSuite) SetupSubTest()          { trackCase(s.T()) }
