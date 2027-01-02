package canalyzer

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	pb "github.com/milvus-io/milvus-proto/go-api/v3/tokenizerpb"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/pkg/v3/util/fips"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type mockServer struct {
	pb.UnimplementedTokenizerServer
}

func (s *mockServer) Tokenize(ctx context.Context, req *pb.TokenizationRequest) (*pb.TokenizationResponse, error) {
	ret := []*pb.Token{}
	for _, token := range strings.Split(req.Text, ",") {
		ret = append(ret, &pb.Token{
			Text: strings.TrimSpace(token),
		})
	}
	return &pb.TokenizationResponse{Tokens: ret}, nil
}

// make test-go can build a FIPS native library without the Go milvus_fips tag.
func offlineAnalyzerBuild() bool {
	return fips.Enabled || os.Getenv("MILVUS_FIPS_ENABLED") == "ON"
}

func TestAnalyzer(t *testing.T) {
	// use default analyzer.
	{
		m := "{}"
		analyzer, err := NewAnalyzer(m, "")
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream, err := analyzer.NewTokenStream("football, basketball, pingpang")
		assert.NoError(t, err)
		defer tokenStream.Destroy()

		tokens := []string{}
		for tokenStream.Advance() {
			tokens = append(tokens, tokenStream.Token())
		}
		assert.Equal(t, len(tokens), 3)
	}

	{
		m := ""
		analyzer, err := NewAnalyzer(m, "")
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream, err := analyzer.NewTokenStream("football, basketball, pingpang")
		assert.NoError(t, err)
		defer tokenStream.Destroy()

		tokens := []string{}
		for tokenStream.Advance() {
			tokens = append(tokens, tokenStream.Token())
		}
		assert.Equal(t, len(tokens), 3)
	}

	// use default tokenizer.
	{
		m := "{\"tokenizer\": \"standard\"}"
		analyzer, err := NewAnalyzer(m, "")
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream, err := analyzer.NewTokenStream("football, basketball, pingpang")
		assert.NoError(t, err)
		defer tokenStream.Destroy()

		tokens := []string{}
		for tokenStream.Advance() {
			tokens = append(tokens, tokenStream.Token())
		}
		assert.Equal(t, len(tokens), 3)
	}

	// use char_filter before tokenizer.
	{
		m := `{"char_filter": [{"type": "mapping", "mappings": ["& => and"]}], "tokenizer": "standard", "filter": ["lowercase"]}`
		analyzer, err := NewAnalyzer(m, "")
		require.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream, err := analyzer.NewTokenStream("A&B")
		require.NoError(t, err)
		defer tokenStream.Destroy()

		require.True(t, tokenStream.Advance())
		token := tokenStream.DetailedToken()
		assert.Equal(t, "aandb", token.GetToken())
		assert.Equal(t, int64(0), token.GetStartOffset())
		assert.Equal(t, int64(3), token.GetEndOffset())
		assert.False(t, tokenStream.Advance())
	}

	// preserve source spans when a mapping expands into multiple tokens.
	{
		m := `{"char_filter": [{"type": "mapping", "mappings": ["ab=>x y"]}], "tokenizer": "standard"}`
		analyzer, err := NewAnalyzer(m, "")
		require.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream, err := analyzer.NewTokenStream("ab")
		require.NoError(t, err)
		defer tokenStream.Destroy()

		require.True(t, tokenStream.Advance())
		token := tokenStream.DetailedToken()
		assert.Equal(t, "x", token.GetToken())
		assert.Equal(t, int64(0), token.GetStartOffset())
		assert.Equal(t, int64(2), token.GetEndOffset())

		require.True(t, tokenStream.Advance())
		token = tokenStream.DetailedToken()
		assert.Equal(t, "y", token.GetToken())
		assert.Equal(t, int64(0), token.GetStartOffset())
		assert.Equal(t, int64(2), token.GetEndOffset())
		assert.False(t, tokenStream.Advance())
	}

	// preserve character boundaries when boundary offset mode is requested.
	{
		m := `{"char_filter": [{"type": "mapping", "mappings": ["ab=>x y"]}], "char_filter_offset_mode": "boundary", "tokenizer": "standard"}`
		analyzer, err := NewAnalyzer(m, "")
		require.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream, err := analyzer.NewTokenStream("ab")
		require.NoError(t, err)
		defer tokenStream.Destroy()

		require.True(t, tokenStream.Advance())
		token := tokenStream.DetailedToken()
		assert.Equal(t, "x", token.GetToken())
		assert.Equal(t, int64(0), token.GetStartOffset())
		assert.Equal(t, int64(1), token.GetEndOffset())

		require.True(t, tokenStream.Advance())
		token = tokenStream.DetailedToken()
		assert.Equal(t, "y", token.GetToken())
		assert.Equal(t, int64(1), token.GetStartOffset())
		assert.Equal(t, int64(2), token.GetEndOffset())
		assert.False(t, tokenStream.Advance())
	}

	// jieba tokenizer.
	{
		m := "{\"tokenizer\": \"jieba\"}"
		analyzer, err := NewAnalyzer(m, "")
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream, err := analyzer.NewTokenStream("张华考上了北京大学；李萍进了中等技术学校；我在百货公司当售货员：我们都有光明的前途")
		assert.NoError(t, err)
		defer tokenStream.Destroy()
		for tokenStream.Advance() {
			assert.NotEmpty(t, tokenStream.Token())
		}
	}

	// grpc tokenizer.
	if offlineAnalyzerBuild() {
		for _, scheme := range []string{"http", "https"} {
			params := fmt.Sprintf(`{"tokenizer":{"type":"grpc","endpoint":"%s://127.0.0.1:1"}}`, scheme)
			_, err := NewAnalyzer(params, "")
			require.ErrorContains(t, err, "remote gRPC tokenizers are disabled")
			_, err = ValidateAnalyzer(params, "")
			require.ErrorContains(t, err, "remote gRPC tokenizers are disabled")
		}
	} else {
		lis, _ := net.Listen("tcp", "127.0.0.1:0")
		s := grpc.NewServer()
		pb.RegisterTokenizerServer(s, &mockServer{})
		go func() {
			if err := s.Serve(lis); err != nil {
				t.Errorf("Server exited with error: %v", err)
			}
		}()
		addr, stop := func() (string, func()) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("failed to listen: %v", err)
			}

			s := grpc.NewServer()
			pb.RegisterTokenizerServer(s, &mockServer{})

			go func() {
				_ = s.Serve(lis)
			}()

			return lis.Addr().String(), func() {
				s.Stop()
				_ = lis.Close()
			}
		}()
		defer stop()

		m := "{\"tokenizer\": {\"type\":\"grpc\", \"endpoint\":\"http://" + addr + "\"}}"
		analyzer, err := NewAnalyzer(m, "")
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream, err := analyzer.NewTokenStream("football, basketball, pingpang")
		assert.NoError(t, err)
		defer tokenStream.Destroy()
		for tokenStream.Advance() {
			fmt.Println(tokenStream.Token())
		}
	}

	// lindera tokenizer.
	{
		m := "{\"tokenizer\": {\"type\":\"lindera\", \"dict_kind\": \"ipadic\"}}"
		tokenizer, err := NewAnalyzer(m, "")
		if offlineAnalyzerBuild() && err != nil {
			require.ErrorContains(t, err, "online download is disabled")
			return
		}
		require.NoError(t, err)
		defer tokenizer.Destroy()

		tokenStream, err := tokenizer.NewTokenStream("東京スカイツリーの最寄り駅はとうきょうスカイツリー駅です")
		assert.NoError(t, err)
		defer tokenStream.Destroy()
		for tokenStream.Advance() {
			fmt.Println(tokenStream.Token())
		}
	}
}

func TestValidateAnalyzer(t *testing.T) {
	require.NoError(t, InitOptions())

	// valid analyzer
	{
		m := "{\"tokenizer\": \"standard\"}"
		ids, err := ValidateAnalyzer(m, "")
		assert.NoError(t, err)
		assert.Equal(t, len(ids), 0)
	}

	{
		m := ""
		_, err := ValidateAnalyzer(m, "")
		assert.NoError(t, err)
	}

	// invalid tokenizer
	{
		m := "{\"tokenizer\": \"invalid\"}"
		_, err := ValidateAnalyzer(m, "")
		assert.Error(t, err)
	}

	// valid char_filter
	{
		m := `{"char_filter": [{"type": "mapping", "mappings": ["& => and"]}], "tokenizer": "standard"}`
		ids, err := ValidateAnalyzer(m, "")
		assert.NoError(t, err)
		assert.Equal(t, len(ids), 0)
	}

	// unsupported char_filter type
	{
		m := `{"char_filter": [{"type": "unsupported"}], "tokenizer": "standard"}`
		_, err := ValidateAnalyzer(m, "")
		assert.Error(t, err)
	}

	// Persisted built-in analyzers must keep ignoring unrelated options after upgrade.
	for _, m := range []string{
		`{"type":"standard","char_filter":[{"type":"mapping","mappings":["& => and"]}]}`,
		`{"type":"standard","char_filter":[]}`,
		`{"type":"standard","char_filter_offset_mode":"boundary"}`,
		`{"type":"standard","char_filter":"invalid","char_filter_offset_mode":42}`,
	} {
		t.Run(m, func(t *testing.T) {
			ids, err := ValidateAnalyzer(m, "")
			require.NoError(t, err)
			assert.Empty(t, ids)
			analyzer, err := NewAnalyzer(m, "")
			require.NoError(t, err)
			defer analyzer.Destroy()

			stream, err := analyzer.NewTokenStream("A&B")
			require.NoError(t, err)
			defer stream.Destroy()
			for i, expected := range []string{"a", "b"} {
				require.True(t, stream.Advance())
				token := stream.DetailedToken()
				assert.Equal(t, expected, token.GetToken())
				assert.Equal(t, int64(i*2), token.GetStartOffset())
				assert.Equal(t, int64(i*2+1), token.GetEndOffset())
			}
			assert.False(t, stream.Advance())
		})
	}

	// with user resource
	{
		resourcePath := pathutil.GetPath(pathutil.FileResourcePath, paramtable.GetNodeID())
		defer os.RemoveAll(resourcePath)
		require.NoError(t, updateParams())
		resourceID := int64(100)

		// mock remote resource file
		dir := filepath.Join(resourcePath, "default", fmt.Sprintf("%d", resourceID))
		err := os.MkdirAll(dir, os.ModePerm)
		require.NoError(t, err)

		f, err := os.Create(filepath.Join(dir, "jieba.txt"))
		require.NoError(t, err)

		f.WriteString("stop")
		f.Close()

		m := "{\"tokenizer\": \"standard\", \"filter\": [{\"type\": \"stop\", \"stop_words_file\": {\"type\": \"remote\",\"resource_name\": \"jieba_dict\", \"file_name\": \"jieba.txt\"}}]}"

		ids, err := ValidateAnalyzer(m, "{\"resource_map\": {\"jieba_dict\": 100}, \"storage_name\": \"default\"}")
		require.NoError(t, err)
		assert.Equal(t, len(ids), 1)
		assert.Equal(t, ids[0], resourceID)
	}

	// with user resource and update global resource info
	{
		resourcePath := pathutil.GetPath(pathutil.FileResourcePath, paramtable.GetNodeID())
		defer os.RemoveAll(resourcePath)
		require.NoError(t, updateParams())
		resourceID := int64(100)

		// mock remote resource file
		dir := filepath.Join(resourcePath, fmt.Sprintf("%d", resourceID))
		err := os.MkdirAll(dir, os.ModePerm)
		require.NoError(t, err)

		f, err := os.Create(filepath.Join(dir, "jieba.txt"))
		require.NoError(t, err)

		f.WriteString("stop")
		f.Close()

		m := "{\"tokenizer\": \"standard\", \"filter\": [{\"type\": \"stop\", \"stop_words_file\": {\"type\": \"remote\",\"resource_name\": \"jieba_dict\", \"file_name\": \"jieba.txt\"}}]}"

		// update global resource info
		err = UpdateGlobalResourceInfo(map[string]int64{"jieba_dict": resourceID})
		require.NoError(t, err)

		ids, err := ValidateAnalyzer(m, "")
		require.NoError(t, err)

		assert.Equal(t, len(ids), 1)
		assert.Equal(t, ids[0], resourceID)
	}
}

func TestBuildRuntimeOptions(t *testing.T) {
	params := paramtable.Get()
	localResourcePath := "/tmp/milvus-analyzer-test"
	urlKey := "function.analyzer.lindera.download_urls.ipadic"
	aliasKey := "function.analyzer.lindera.download_urls..custom"
	previousPath := params.FunctionCfg.LocalResourcePath.SwapTempValue(localResourcePath)
	require.NoError(t, params.SaveGroup(map[string]string{
		urlKey:   "http://a.test/ipadic.tar.gz, http://b.test/ipadic.tar.gz",
		aliasKey: "http://a.test/custom.tar.gz",
	}))
	defer params.FunctionCfg.LocalResourcePath.SwapTempValue(previousPath)
	defer params.Reset(urlKey)
	defer params.Reset(aliasKey)
	previousPolicy := params.FunctionCfg.AnalyzerOnError.SwapTempValue("empty")
	defer params.FunctionCfg.AnalyzerOnError.SwapTempValue(previousPolicy)
	previousDownload := params.FunctionCfg.EnableDictionaryDownload.SwapTempValue("false")
	defer params.FunctionCfg.EnableDictionaryDownload.SwapTempValue(previousDownload)

	options, err := BuildRuntimeOptions()
	require.NoError(t, err)
	require.Equal(t, false, options["enable_dictionary_download"])
	require.Empty(t, options["dictionary_versions"])
	assert.Equal(t, "empty", options["on_error"])
	assert.Equal(t, params.TLSAllowedPath.GetValue(), options["tls_allowed_path"])
	assert.Equal(t, localResourcePath, options[DefaultDictPathKey])
	assert.Equal(t, pathutil.GetPath(pathutil.FileResourcePath, paramtable.GetNodeID()), options[ResourcePathKey])
	urls, ok := options[LinderaDictURLKey].(map[string][]string)
	require.True(t, ok)
	assert.Equal(t, []string{"http://a.test/ipadic.tar.gz", "http://b.test/ipadic.tar.gz"}, urls["ipadic"])
	assert.Equal(t, []string{"http://a.test/custom.tar.gz"}, urls["custom"])
}

func TestBuildRuntimeOptionsDictionaryVersions(t *testing.T) {
	cfg := paramtable.Get()
	key := cfg.FunctionCfg.DictionaryVersions.Key
	defer cfg.Reset(key)
	const versions = `[{"kind":"lindera:ko-dic","version":"2.2.0","filename":"mecab-2.2.0.tar.gz",
		"size":%d,"sha256":%q,"urls":["https://example.test/archive?token=private"]}]`
	digest := strings.Repeat("ab", 32)
	require.NoError(t, cfg.Save(key, fmt.Sprintf(versions, 1234, digest)))
	opts, err := BuildRuntimeOptions()
	require.NoError(t, err)
	data, err := json.Marshal(opts["dictionary_versions"])
	require.NoError(t, err)
	require.JSONEq(t, fmt.Sprintf(`{"mecab-2.2.0.tar.gz":{"kind":"lindera:ko-dic","size":1234,"sha256":%q}}`, digest), string(data))
	all, err := json.Marshal(opts)
	require.NoError(t, err)
	require.NotContains(t, string(all), "token=private")

	require.NoError(t, cfg.Save(key, fmt.Sprintf(versions, -1, digest)))
	opts, err = BuildRuntimeOptions()
	require.Error(t, err)
	require.Nil(t, opts)
}

func testAnalyzerDictionaryFiles(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	outside := t.TempDir()
	cfg := &paramtable.Get().FunctionCfg
	previousRoot := cfg.LocalResourcePath.SwapTempValue(root)
	previousLimit := cfg.AnalyzerMaxDictSize.SwapTempValue("128")
	require.NoError(t, updateParams())
	t.Cleanup(func() {
		cfg.LocalResourcePath.SwapTempValue(previousRoot)
		cfg.AnalyzerMaxDictSize.SwapTempValue(previousLimit)
		require.NoError(t, updateParams())
	})
	for name, data := range map[string]string{
		"valid": "the\n", "synonym": "FILE_SECRET_MARKER=>a=>b", "jieba": "FILE_SECRET_MARKER invalid_frequency",
		"synonym_missing_separator": "FILE_SECRET_MARKER private value",
		"synonym_invalid_escape":    "FILE_SECRET_MARKER\\q", "synonym_trailing_escape": "FILE_SECRET_MARKER\\",
		"large": strings.Repeat("x", 129), "invalid_utf8": "FILE_SECRET_MARKER\xff",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(data), 0o600))
	}
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret"), []byte("FILE_SECRET_MARKER"), 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "link")))
	require.NoError(t, unix.Mkfifo(filepath.Join(root, "fifo"), 0o600))
	for _, tc := range []struct {
		name, kind, path string
		allowed          bool
	}{
		{"relative", "stop", "valid", true},
		{"absolute", "stop", filepath.Join(root, "valid"), true},
		{"outside_exists", "stop", filepath.Join(outside, "secret"), false},
		{"outside_absent", "stop", filepath.Join(outside, "absent"), false},
		{"traversal", "stop", "../secret", false},
		{"symlink", "stop", "link/secret", false},
		{"fifo", "stop", "fifo", false},
		{"oversized", "stop", "large", false},
		{"invalid_utf8", "stop", "invalid_utf8", false},
		{"synonym_error", "synonym", "synonym", false},
		{"synonym_missing_separator", "synonym", "synonym_missing_separator", false},
		{"synonym_invalid_escape", "synonym", "synonym_invalid_escape", false},
		{"synonym_trailing_escape", "synonym", "synonym_trailing_escape", false},
		{"jieba_error", "jieba", "jieba", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := map[string]any{"type": "local", "path": tc.path}
			params := map[string]any{"tokenizer": "standard"}
			switch tc.kind {
			case "jieba":
				params["tokenizer"] = map[string]any{"type": "jieba", "dict": []string{}, "extra_dict_file": file}
			case "synonym":
				params["filter"] = []any{map[string]any{"type": "synonym", "synonyms_file": file}}
			default:
				params["filter"] = []any{map[string]any{"type": "stop", "stop_words_file": file}}
			}
			filters, _ := params["filter"].([]any)
			params["filter"] = append(filters, map[string]any{"type": "stop", "stop_words": []string{"REQUEST_SECRET_MARKER"}})
			data, err := json.Marshal(params)
			require.NoError(t, err)
			created, createErr := NewAnalyzer(string(data), `{"check_file_access":true}`)
			if created != nil {
				created.Destroy()
			}
			_, validateErr := ValidateAnalyzer(string(data), "")
			for _, err := range []error{createErr, validateErr} {
				if tc.allowed {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
					require.NotContains(t, err.Error(), "FILE_SECRET_MARKER")
					require.NotContains(t, err.Error(), "REQUEST_SECRET_MARKER")
				}
			}
		})
	}
}

func testAnalyzerResourceNamespaceStaysUnderCache(t *testing.T) {
	paramtable.Init()
	setting := &paramtable.Get().LocalStorageCfg.Path
	old := setting.SwapTempValue(t.TempDir())
	require.NoError(t, updateParams())
	t.Cleanup(func() {
		setting.SwapTempValue(old)
		require.NoError(t, updateParams())
	})
	dir := filepath.Join(pathutil.GetPath(pathutil.FileResourcePath, paramtable.GetNodeID()), "namespace", "7")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "stop.txt"), []byte("the"), 0o600))
	params := `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"dict","file_name":"stop.txt"}}]}`
	for _, namespace := range []string{"namespace", "/namespace"} {
		extra, err := json.Marshal(map[string]any{"storage_name": namespace, "resource_map": map[string]int64{"dict": 7}})
		require.NoError(t, err)
		_, err = ValidateAnalyzer(params, string(extra))
		require.NoError(t, err)
	}
	for _, namespace := range []string{"../namespace", "/../namespace"} {
		extra, err := json.Marshal(map[string]any{"storage_name": namespace, "resource_map": map[string]int64{"dict": 7}})
		require.NoError(t, err)
		_, err = ValidateAnalyzer(params, string(extra))
		require.ErrorContains(t, err, "invalid file resource namespace")
	}
}

func testAnalyzerRuntimeIgnoresAdmissionPolicyChanges(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().FunctionCfg
	root := t.TempDir()
	file := filepath.Join(root, "stop.txt")
	require.NoError(t, os.WriteFile(file, []byte("the\n"), 0o600))
	oldRoot := cfg.LocalResourcePath.SwapTempValue(root)
	oldLimit := cfg.AnalyzerMaxDictSize.SwapTempValue("128")
	t.Cleanup(func() {
		cfg.LocalResourcePath.SwapTempValue(oldRoot)
		cfg.AnalyzerMaxDictSize.SwapTempValue(oldLimit)
		require.NoError(t, updateParams())
	})
	data, err := json.Marshal(map[string]any{"tokenizer": "standard", "filter": []any{map[string]any{
		"type": "stop", "stop_words_file": map[string]any{"type": "local", "path": file},
	}}})
	require.NoError(t, err)
	require.NoError(t, updateParams())
	_, err = ValidateAnalyzer(string(data), "")
	require.NoError(t, err)
	cfg.LocalResourcePath.SwapTempValue(t.TempDir())
	cfg.AnalyzerMaxDictSize.SwapTempValue("1")
	require.NoError(t, updateParams())
	restored, err := NewAnalyzer(string(data), "")
	require.NoError(t, err)
	defer restored.Destroy()
	stream, err := restored.NewTokenStream("the cat")
	require.NoError(t, err)
	// TokenStream creation is implemented by the same native tokenizer used after recovery.
	require.True(t, stream.Advance())
	require.Equal(t, "cat", stream.Token())
	require.False(t, stream.Advance())
	stream.Destroy()
	_, err = NewAnalyzer(string(data), `{"check_file_access":true}`)
	require.Error(t, err)
	_, err = ValidateAnalyzer(string(data), `{"check_file_access":false}`)
	require.NoError(t, err, "a stored definition is rebuilt under its admitted path")
	_, err = ValidateAnalyzer(string(data), "")
	require.Error(t, err, "a new definition uses the current file policy")
	// A checked call must not change the policy of another construction.
	restoredAgain, err := NewAnalyzer(string(data), `{"check_file_access":false}`)
	require.NoError(t, err)
	restoredAgain.Destroy()
}

func testAnalyzerRuntimePreservesResourceBindingOrigin(t *testing.T) {
	paramtable.Init()
	setting := &paramtable.Get().LocalStorageCfg.Path
	previous := setting.SwapTempValue(t.TempDir())
	require.NoError(t, updateParams())
	t.Cleanup(func() {
		setting.SwapTempValue(previous)
		require.NoError(t, updateParams())
		require.NoError(t, UpdateGlobalResourceInfo(map[string]int64{}))
	})
	const id int64 = 9007199254740993
	dir := filepath.Join(pathutil.GetPath(pathutil.FileResourcePath, paramtable.GetNodeID()), "9007199254740993")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "stop.txt"), []byte("the\n"), 0o600))
	require.NoError(t, UpdateGlobalResourceInfo(map[string]int64{"dictionary": id}))
	params := `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"dictionary","file_name":"stop.txt"}}]}`
	for _, extra := range []string{"", `{}`, `{"check_file_access":true}`, `{"resource_map":{"dictionary":9007199254740993},"check_file_access":true}`} {
		restored, err := NewAnalyzer(params, extra)
		require.NoError(t, err)
		restored.Destroy()
	}
	// Linux permits backslashes in basenames that predate admission restrictions.
	require.NoError(t, os.WriteFile(filepath.Join(dir, `legacy\stop.txt`), []byte("the\n"), 0o600))
	legacy := strings.Replace(params, `"file_name":"stop.txt"`, `"file_name":"legacy\\stop.txt"`, 1)
	restored, err := NewAnalyzer(legacy, "")
	require.NoError(t, err)
	restored.Destroy()
	_, err = ValidateAnalyzer(legacy, "")
	require.Error(t, err)
	const stored = `{"resource_map":{"dictionary":9007199254740993,"unused":8},"check_file_access":false}`
	withIgnored := strings.Replace(legacy, `"standard"`, `{"type":"standard","extra_dict_file":{"type":"remote","resource_name":"unused","file_name":"words.txt"}}`, 1)
	ids, err := ValidateAnalyzer(withIgnored, stored)
	require.NoError(t, err)
	require.Equal(t, []int64{id}, ids)

	_, err = NewAnalyzer(params, `{"resource_map":{}}`)
	require.Error(t, err, "explicit empty bindings must not fall back to global names")
}

func testAnalyzerTLSFiles(t *testing.T) {
	if offlineAnalyzerBuild() {
		t.Skip("FIPS builds disable the remote tokenizer before loading TLS credentials")
	}
	paramtable.Init()
	root := t.TempDir()
	setting := &paramtable.Get().TLSAllowedPath
	previous := setting.SwapTempValue(root)
	require.NoError(t, updateParams())
	t.Cleanup(func() { setting.SwapTempValue(previous); require.NoError(t, updateParams()) })

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames: []string{"localhost"}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	for name, data := range map[string][]byte{
		"ca.pem": caPEM, "client.pem": certPEM, "client.key": keyPEM,
		"bad.key": []byte("TLS_FILE_SECRET_MARKER"), "large.pem": []byte(strings.Repeat("x", 1024*1024+1)),
	} {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), data, 0o600))
	}
	outside := filepath.Join(t.TempDir(), "outside.pem")
	require.NoError(t, os.WriteFile(outside, caPEM, 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "link.pem")))
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(caPEM))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool,
	})))
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	for _, tc := range []struct{ name, ca, cert, key, want string }{
		{"relative", "ca.pem", "client.pem", "client.key", ""},
		{"absolute", filepath.Join(root, "ca.pem"), filepath.Join(root, "client.pem"), filepath.Join(root, "client.key"), ""},
		{"outside", outside, "client.pem", "client.key", "outside the configured directory"},
		{"traversal", "../outside.pem", "client.pem", "client.key", "outside the configured directory"},
		{"trailing_slash", filepath.Join(root, "ca.pem") + "/", "client.pem", "client.key", "outside the configured directory"},
		{"trailing_dot", filepath.Join(root, "ca.pem") + "/.", "client.pem", "client.key", "outside the configured directory"},
		{"symlink", "link.pem", "client.pem", "client.key", "symbolic link"},
		{"oversized", "large.pem", "client.pem", "client.key", "read limit"},
		{"malformed_key", "ca.pem", "client.pem", "bad.key", "TLS configuration is invalid"},
		{"key_outside", "ca.pem", "client.pem", outside, "outside the configured directory"},
		{"empty_key", "ca.pem", "client.pem", "", "non-empty string"},
		{"cert_outside", "ca.pem", outside, "client.key", "outside the configured directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params, err := json.Marshal(map[string]any{"tokenizer": map[string]any{
				"type": "grpc", "endpoint": "https://" + listener.Addr().String(),
				"tls": map[string]any{"ca_cert": tc.ca, "client_cert": tc.cert, "client_key": tc.key},
			}})
			require.NoError(t, err)
			analyzer, err := NewAnalyzer(string(params), `{"check_file_access":true}`)
			if err != nil && strings.Contains(err.Error(), "analyzer-remote-tls feature") {
				t.Skip("TLS support disabled in this build")
			}
			if tc.want == "" {
				require.NoError(t, err)
				analyzer.Destroy()
				_, err = ValidateAnalyzer(string(params), "")
				require.NoError(t, err)
				if tc.name == "absolute" {
					setting.SwapTempValue(t.TempDir())
					require.NoError(t, updateParams())
					restored, err := NewAnalyzer(string(params), "")
					require.NoError(t, err)
					restored.Destroy()
					_, err = NewAnalyzer(string(params), `{"check_file_access":true}`)
					require.ErrorContains(t, err, "outside the configured directory")
					setting.SwapTempValue(root)
					require.NoError(t, updateParams())
				}
			} else {
				require.ErrorContains(t, err, tc.want)
				require.NotContains(t, err.Error(), "TLS_FILE_SECRET_MARKER")
				_, err = ValidateAnalyzer(string(params), "")
				require.ErrorContains(t, err, tc.want)
				require.NotContains(t, err.Error(), "TLS_FILE_SECRET_MARKER")
			}
		})
	}
	// Older definitions could omit an unusable client identity on a server-auth connection.
	serverOnlyListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	serverOnly := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair},
	})))
	t.Cleanup(serverOnly.Stop)
	go func() { _ = serverOnly.Serve(serverOnlyListener) }()
	require.NoError(t, os.WriteFile(filepath.Join(root, "empty.pem"), nil, 0o600))
	for name, identity := range map[string]map[string]any{
		"cert_only":  {"client_cert": filepath.Join(root, "missing.pem")},
		"key_only":   {"client_key": filepath.Join(root, "missing.key")},
		"non_string": {"client_cert": 42, "client_key": filepath.Join(root, "client.key")},
		"unreadable": {"client_cert": filepath.Join(root, "missing.pem"), "client_key": filepath.Join(root, "client.key")},
		"empty":      {"client_cert": filepath.Join(root, "empty.pem"), "client_key": filepath.Join(root, "client.key")},
	} {
		t.Run("restore_legacy_identity_"+name, func(t *testing.T) {
			identity["ca_cert"] = filepath.Join(root, "ca.pem")
			params, err := json.Marshal(map[string]any{"tokenizer": map[string]any{
				"type": "grpc", "endpoint": "https://" + serverOnlyListener.Addr().String(), "tls": identity,
			}})
			require.NoError(t, err)
			restored, err := NewAnalyzer(string(params), "")
			if err != nil && strings.Contains(err.Error(), "analyzer-remote-tls feature") {
				t.Skip("TLS support disabled in this build")
			}
			require.NoError(t, err)
			restored.Destroy()
			_, err = NewAnalyzer(string(params), `{"check_file_access":true}`)
			require.Error(t, err)
			_, err = ValidateAnalyzer(string(params), "")
			require.Error(t, err)
		})
	}
}

func TestAnalyzerFileAccess(t *testing.T) {
	t.Run("Dictionary", testAnalyzerDictionaryFiles)
	t.Run("ResourceNamespaceStaysUnderCache", testAnalyzerResourceNamespaceStaysUnderCache)
	t.Run("RuntimeIgnoresAdmissionPolicyChanges", testAnalyzerRuntimeIgnoresAdmissionPolicyChanges)
	t.Run("RuntimePreservesResourceBindingOrigin", testAnalyzerRuntimePreservesResourceBindingOrigin)
	t.Run("TLSFiles", testAnalyzerTLSFiles)
}
