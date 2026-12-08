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
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	pb "github.com/milvus-io/milvus-proto/go-api/v2/tokenizerpb"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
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

func TestAnalyzer(t *testing.T) {
	// use default analyzer.
	{
		m := "{}"
		analyzer, err := NewAnalyzer(m, `{"check_file_access":true}`)
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream := analyzer.NewTokenStream("football, basketball, pingpang")
		defer tokenStream.Destroy()

		tokens := []string{}
		for tokenStream.Advance() {
			tokens = append(tokens, tokenStream.Token())
		}
		assert.Equal(t, len(tokens), 3)
	}

	{
		m := ""
		analyzer, err := NewAnalyzer(m, `{"check_file_access":true}`)
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream := analyzer.NewTokenStream("football, basketball, pingpang")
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
		analyzer, err := NewAnalyzer(m, `{"check_file_access":true}`)
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream := analyzer.NewTokenStream("football, basketball, pingpang")
		defer tokenStream.Destroy()

		tokens := []string{}
		for tokenStream.Advance() {
			tokens = append(tokens, tokenStream.Token())
		}
		assert.Equal(t, len(tokens), 3)
	}

	// jieba tokenizer.
	{
		m := "{\"tokenizer\": \"jieba\"}"
		analyzer, err := NewAnalyzer(m, `{"check_file_access":true}`)
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream := analyzer.NewTokenStream("张华考上了北京大学；李萍进了中等技术学校；我在百货公司当售货员：我们都有光明的前途")
		defer tokenStream.Destroy()
		for tokenStream.Advance() {
			fmt.Println(tokenStream.Token())
		}
	}

	// grpc tokenizer.
	{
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
		analyzer, err := NewAnalyzer(m, `{"check_file_access":true}`)
		assert.NoError(t, err)
		defer analyzer.Destroy()

		tokenStream := analyzer.NewTokenStream("football, basketball, pingpang")
		defer tokenStream.Destroy()
		for tokenStream.Advance() {
			fmt.Println(tokenStream.Token())
		}
	}

	// lindera tokenizer.
	{
		m := "{\"tokenizer\": {\"type\":\"lindera\", \"dict_kind\": \"ipadic\"}}"
		tokenizer, err := NewAnalyzer(m, `{"check_file_access":true}`)
		require.NoError(t, err)
		defer tokenizer.Destroy()

		tokenStream := tokenizer.NewTokenStream("東京スカイツリーの最寄り駅はとうきょうスカイツリー駅です")
		defer tokenStream.Destroy()
		for tokenStream.Advance() {
			fmt.Println(tokenStream.Token())
		}
	}
}

func TestValidateAnalyzer(t *testing.T) {
	// valid analyzer
	{
		m := "{\"tokenizer\": \"standard\"}"
		err := ValidateAnalyzer(m)
		assert.NoError(t, err)
	}

	{
		m := ""
		err := ValidateAnalyzer(m)
		assert.NoError(t, err)
	}

	// invalid tokenizer
	{
		m := "{\"tokenizer\": \"invalid\"}"
		err := ValidateAnalyzer(m)
		assert.Error(t, err)
	}
}

func TestBuildRuntimeOptions(t *testing.T) {
	params := paramtable.Get()
	localResourcePath := "/tmp/milvus-analyzer-test"
	urlKey := "function.analyzer.lindera.download_urls.ipadic"
	require.NoError(t, params.Save(params.FunctionCfg.LocalResourcePath.Key, localResourcePath))
	require.NoError(t, params.SaveGroup(map[string]string{urlKey: "http://a.test/ipadic.tar.gz, http://b.test/ipadic.tar.gz"}))
	defer params.Reset(params.FunctionCfg.LocalResourcePath.Key)
	defer params.Reset(urlKey)

	options := BuildRuntimeOptions()
	assert.Equal(t, params.TLSAllowedPath.GetValue(), options["tls_allowed_path"])
	assert.Equal(t, localResourcePath, options[DefaultDictPathKey])
	assert.Equal(t,
		map[string][]string{"ipadic": {"http://a.test/ipadic.tar.gz", "http://b.test/ipadic.tar.gz"}},
		options[LinderaDictURLKey],
	)
	assert.Equal(t,
		map[string][]string{"ipadic": {"http://a.test/ipadic.tar.gz"}},
		buildLinderaDownloadURLs(map[string]string{".ipadic": "http://a.test/ipadic.tar.gz"}),
	)
}

func testAnalyzerTLSFiles(t *testing.T) {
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
				err = ValidateAnalyzer(string(params))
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
				err = ValidateAnalyzer(string(params))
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
			err = ValidateAnalyzer(string(params))
			require.Error(t, err)
		})
	}
}

func TestAnalyzerFileAccess(t *testing.T) {
	t.Run("TLSFiles", testAnalyzerTLSFiles)
}
