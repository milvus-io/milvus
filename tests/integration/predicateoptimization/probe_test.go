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

package predicateoptimization

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"go/format"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

//go:embed probe.go.txt
var probeSource string

//go:embed rewrite_probe.go.txt
var rewriteProbeSource string

// Build an observed server without modifying production sources or the normal binary.
func TestMain(m *testing.M) { os.Exit(runObserved(m)) }

func runObserved(m *testing.M) int {
	root := os.Getenv("MILVUS_WORK_DIR")
	if root == "" {
		fmt.Fprintln(os.Stderr, "MILVUS_WORK_DIR is required")
		return 1
	}
	output, err := os.MkdirTemp("", "predicate-observed-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(output)
	original := filepath.Join(root, "internal/parser/planparserv2/predicate_opt/orchestration/integration.go")
	// #nosec G703 -- Fixed source path under the trusted test checkout from MILVUS_WORK_DIR.
	source, err := os.ReadFile(original)
	if err != nil {
		panic(err)
	}
	if strings.Count(string(source), "Optimize(source, schema, validate)") != 1 {
		panic("optimizer observation seam changed")
	}
	rewritten := strings.Replace(string(source), "Optimize(source, schema, validate)", "probeOptimize(source, schema, validate)", 1)
	rewritten = strings.Replace(rewritten, "import (", `import (
 "crypto/sha256"
 "encoding/json"
 "fmt"
 "os"
 "path/filepath"
 "time"
 "google.golang.org/protobuf/proto"
 "github.com/milvus-io/milvus/pkg/v3/util/merr"
`, 1) + probeSource
	formatted, err := format.Source([]byte(rewritten))
	if err != nil {
		panic(err)
	}
	replacement := filepath.Join(output, "integration.go")
	// #nosec G703 -- Fixed filename in the private directory created by os.MkdirTemp above.
	if err = os.WriteFile(replacement, formatted, 0o600); err != nil {
		panic(err)
	}
	rewriteOriginal := filepath.Join(root, "internal/parser/planparserv2/predicate_opt/orchestration/rewrite.go")
	// #nosec G703 -- Fixed source path under the trusted test checkout from MILVUS_WORK_DIR.
	rewriteSource, err := os.ReadFile(rewriteOriginal)
	if err != nil {
		panic(err)
	}
	seam := "attempt(source, schema, validate, rewrite)"
	if strings.Count(string(rewriteSource), seam) != 1 {
		panic("rewrite observation seam changed")
	}
	rewriteText := strings.Replace(string(rewriteSource), seam, "attempt(source, schema, validate, probeRewriter(source))", 1)
	rewriteText = strings.Replace(rewriteText, "import (", `import (
 "crypto/sha256"
 "encoding/json"
 "fmt"
 "os"
 "path/filepath"
 "strconv"
 "strings"
 "time"
 "google.golang.org/protobuf/proto"
`, 1) + rewriteProbeSource
	formatted, err = format.Source([]byte(rewriteText))
	if err != nil {
		panic(err)
	}
	rewriteReplacement := filepath.Join(output, "roundtrip.go")
	// #nosec G703 -- Fixed filename in the private directory created by os.MkdirTemp above.
	if err = os.WriteFile(rewriteReplacement, formatted, 0o600); err != nil {
		panic(err)
	}
	overlay, err := json.Marshal(map[string]any{"Replace": map[string]string{original: replacement, rewriteOriginal: rewriteReplacement}})
	if err != nil {
		panic(err)
	}
	overlayPath := filepath.Join(output, "overlay.json")
	if err = os.WriteFile(overlayPath, overlay, 0o600); err != nil {
		panic(err)
	}
	if err = os.MkdirAll(filepath.Join(output, "bin"), 0o700); err != nil {
		panic(err)
	}
	if err = os.Symlink(filepath.Join(root, "configs"), filepath.Join(output, "configs")); err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	// #nosec G204 -- Fixed build command; INSTALL_PATH is our private temporary directory, with no shell.
	cmd := exec.CommandContext(ctx, "make", "build-go", "INSTALL_PATH="+filepath.Join(output, "bin"))
	cmd.Dir = root
	cmd.Env = append(cmd.Environ(), "GOFLAGS="+os.Getenv("GOFLAGS")+" -overlay="+overlayPath)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err = cmd.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "build observed fixture:", err)
		return 1
	}
	if err = os.Setenv("MILVUS_WORK_DIR", output); err != nil {
		panic(err)
	}
	return m.Run()
}

type attemptControl struct {
	Directory string
	Action    string
}
type attemptOutcome string

const (
	scheduleLength = 9
	fullSchedule   = "optimize:all"
)

const (
	outcomeTranslated attemptOutcome = "translated"
	outcomeFailed     attemptOutcome = "failed"
)

type attemptReceipt struct {
	SourceUnchanged   bool `json:"source_unchanged"`
	CandidateReturned bool `json:"candidate_returned"`
	PID               int
	Outcome           attemptOutcome
	Code              int32
}

// Parses without predicate optimization so the produced expression matches the
// pre-optimization source that the proxy feeds to the optimizer probe. With the
// feature enabled by default, ParseExpr otherwise returns the optimized plan.
func (s *EmptyPipelineSuite) parseNativeExpr(helper *typeutil.SchemaHelper, source string) *planpb.Expr {
	params := paramtable.Get()
	key := params.ProxyCfg.EnablePredicateOptimization.Key
	previous := params.ProxyCfg.EnablePredicateOptimization.GetValue()
	s.Require().NoError(params.Save(key, "false"))
	expr, err := planparserv2.ParseExpr(helper, source, nil)
	s.Require().NoError(params.Save(key, previous))
	s.Require().NoError(err)
	return expr
}

// Select exact normalized expressions; one-shot receipts exclude unrelated requests.
func (s *EmptyPipelineSuite) arm(schema *schemapb.CollectionSchema, action string, sources ...string) []string {
	helper, err := typeutil.CreateSchemaHelper(schema)
	s.Require().NoError(err)
	if s.optimized && action == "observe" {
		action = fullSchedule
	}
	controls := map[string]attemptControl{}
	var dirs []string
	for _, source := range sources {
		if strings.TrimSpace(source) == "" {
			continue
		}
		expr := s.parseNativeExpr(helper, source)
		encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(expr)
		s.Require().NoError(err)
		dir, err := os.MkdirTemp(s.controlDir, "attempt-")
		s.Require().NoError(err)
		controls[fmt.Sprintf("%x", sha256.Sum256(encoded))] = attemptControl{dir, action}
		dirs = append(dirs, dir)
	}
	data, err := json.Marshal(controls)
	s.Require().NoError(err)
	path := filepath.Join(s.controlDir, "control.json")
	s.Require().NoError(os.WriteFile(path+".tmp", data, 0o600))
	s.Require().NoError(os.Rename(path+".tmp", path))
	return dirs
}

func (s *EmptyPipelineSuite) receipt(dir, name string) attemptReceipt {
	var receipt attemptReceipt
	s.Require().Eventually(func() bool {
		data, err := os.ReadFile(filepath.Join(dir, name+".json"))
		return err == nil && json.Unmarshal(data, &receipt) == nil
	}, 10*time.Second, 20*time.Millisecond, "missing %s receipt for %s", name, dir)
	s.Require().Equal(s.Cluster.DefaultProxy().PID(), receipt.PID)
	return receipt
}

func (s *EmptyPipelineSuite) translated(dirs []string, enabled bool, outcomes ...attemptOutcome) {
	for i, dir := range dirs {
		if !enabled {
			_, err := os.Stat(filepath.Join(dir, "claim"))
			s.Require().True(os.IsNotExist(err))
			continue
		}
		s.receipt(dir, "entered")
		done := s.receipt(dir, "completed")
		if i >= len(outcomes) {
			s.T().Fatalf("missing expected outcome for receipt %d (have %d)", i, len(outcomes))
			return
		}
		// #nosec G602 -- The explicit length check above returns before any out-of-range access.
		s.Require().Equal(outcomes[i], done.Outcome)
	}
}
