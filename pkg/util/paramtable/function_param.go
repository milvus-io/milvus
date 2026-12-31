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

package paramtable

import (
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// credentialEndpointsDoc documents the credential_endpoints item of the providers
// whose endpoint is set in the function params.
// #nosec G101 -- documentation text, not a credential.
const credentialEndpointsDoc = "Endpoints (scheme://host[:port] with an ASCII host, path ignored; a YAML list or a comma-separated string) that a function may use with a credential configured on the server, whether named by this provider's credential item or by the credential param of a function. A function that uses such a credential with any other endpoint is rejected. Only the endpoint the function calls is checked: redirects returned by a listed endpoint are still followed, and the Authorization header is kept on a redirect to the same host on another port or scheme, or to a subdomain of it."

type functionConfig struct {
	GrepMaxArgumentBytes          ParamItem  `refreshable:"true"`
	GrepMaxRegexBytes             ParamItem  `refreshable:"true"`
	GrepMaxDFACacheBytes          ParamItem  `refreshable:"true"`
	GrepBatchSize                 ParamItem  `refreshable:"true"`
	GrepMaxScanRows               ParamItem  `refreshable:"true"`
	BatchFactor                   ParamItem  `refreshable:"true"`
	ModelRequestTimeout           ParamItem  `refreshable:"true"`
	TextEmbeddingProviders        ParamGroup `refreshable:"true"`
	RerankModelProviders          ParamGroup `refreshable:"true"`
	LocalResourcePath             ParamItem  `refreshable:"false"`
	AnalyzerMaxDictSize           ParamItem  `refreshable:"false"`
	AnalyzerOnError               ParamItem  `refreshable:"true"`
	EnableDictionaryDownload      ParamItem  `refreshable:"true"`
	DictionaryVersions            ParamItem  `refreshable:"true"`
	LinderaDownloadUrls           ParamGroup `refreshable:"true"`
	SudachiDownloadURLs           ParamItem  `refreshable:"true"`
	KiwiDownloadURLs              ParamItem  `refreshable:"true"`
	ZillizProviders               ParamGroup `refreshable:"true"`
	AnalyzerConcurrencyPerCPUCore ParamItem  `refreshable:"true"`
	AnalyzerRunnerConcurrency     ParamItem  `refreshable:"true"`
	// EnableWriteBeforeMaterialization gates the write-before function
	// materialization (streamingnode materializes BM25/embedding function
	// output fields before WAL append). Default "auto": it is switched on
	// automatically once the whole cluster has confirmed version >= 2.6.23
	// (plus the SwitchDelay stability window); before that the write path keeps
	// the legacy format. Explicit "false" keeps legacy format forever (escape
	// hatch); explicit "true" force-enables and bypasses the version gate (use
	// with caution).
	//
	// Notes on the auto-switch behavior:
	//   - The flip is a one-shot decision taken by the MixCoord confirmator:
	//     once it flips the value to "true" it writes the config-center (etcd)
	//     key, which then outranks file/env sources per the usual config
	//     priority. After the flip, the only working override is the etcd
	//     config-center key itself (`<etcd.rootPath>/config/<key>`); a "false"
	//     set in milvus.yaml or env afterwards is silently ignored. Explicit
	//     "false"/"true" set before the flip (in any source) is honored and
	//     skips the etcd write.
	//   - Setting "false" at startup makes the gate resolve immediately and the
	//     confirmator exits; reverting "false" back to "auto" at runtime does
	//     not re-arm the gate (the confirmator is one-shot), so the flip only
	//     takes effect after a MixCoord restart. Operators can still intervene
	//     at any time by setting "true" or "false" explicitly.
	EnableWriteBeforeMaterialization ParamItem `refreshable:"true"`

	PyUDFEnabled            ParamItem `refreshable:"false"`
	PyUDFAddress            ParamItem `refreshable:"false"`
	PyUDFRPCTimeout         ParamItem `refreshable:"false"`
	PyUDFConnectionPoolSize ParamItem `refreshable:"false"`
	PyUDFMaxMessageBytes    ParamItem `refreshable:"false"`
	PyUDFWorkerCount        ParamItem `refreshable:"false"`
	PyUDFGRPCConcurrency    ParamItem `refreshable:"false"`
	PyUDFMaxConcurrentRPCs  ParamItem `refreshable:"false"`
	PyUDFShutdownTimeout    ParamItem `refreshable:"false"`
}

func (p *functionConfig) init(base *BaseTable, localStoragePath string) {
	p.GrepMaxArgumentBytes = ParamItem{
		Key:          "function.grep.maxArgumentBytes",
		Version:      "3.1.0",
		DefaultValue: "65536",
		Export:       true,
		Doc:          "Maximum byte length of GrepOp arguments. Invalid or non-positive values fall back to 65536. Changes apply to newly prepared operators.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed <= 0 {
				return p.GrepMaxArgumentBytes.DefaultValue
			}
			return value
		},
	}
	p.GrepMaxArgumentBytes.Init(base.mgr)

	p.GrepMaxRegexBytes = ParamItem{
		Key:          "function.grep.maxRegexBytes",
		Version:      "3.1.0",
		DefaultValue: "10485760",
		Export:       true,
		Doc:          "Regex engine compiled-program size budget in bytes. Invalid or non-positive values fall back to 10485760. Changes apply to newly prepared operators.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed <= 0 {
				return p.GrepMaxRegexBytes.DefaultValue
			}
			return value
		},
	}
	p.GrepMaxRegexBytes.Init(base.mgr)

	p.GrepMaxDFACacheBytes = ParamItem{
		Key:          "function.grep.maxDFACacheBytes",
		Version:      "3.1.0",
		DefaultValue: "8388608",
		Export:       true,
		Doc:          "Regex engine DFA cache budget in bytes; not an aggregate process memory limit. Invalid or non-positive values fall back to 8388608. Changes apply to newly prepared operators.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed <= 0 {
				return p.GrepMaxDFACacheBytes.DefaultValue
			}
			return value
		},
	}
	p.GrepMaxDFACacheBytes.Init(base.mgr)

	p.GrepBatchSize = ParamItem{
		Key:          "function.grep.batchSize",
		Version:      "3.1.0",
		DefaultValue: "128",
		Export:       true,
		Doc:          "Candidate text rows per Grep read batch, independent of the matching limit. Invalid or non-positive configuration falls back to 128. Changes apply to newly prepared operators.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed <= 0 {
				return p.GrepBatchSize.DefaultValue
			}
			return value
		},
	}
	p.GrepBatchSize.Init(base.mgr)

	p.GrepMaxScanRows = ParamItem{
		Key:          "function.grep.maxScanRows",
		Version:      "3.1.0",
		DefaultValue: "0",
		Export:       true,
		Doc:          "Soft threshold for text rows scanned by Grep per segment. 0 disables it; invalid or negative configuration falls back to 0. Checked between matching groups, which may be smaller than a read batch when the remaining match quota is small. A group may exceed the threshold. NGRAM-rejected rows and NULLs do not count; Probe scans do. Candidate offsets remain complete. Stopping with unread candidates may produce incomplete results. Changes apply to newly prepared Grep operators.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return p.GrepMaxScanRows.DefaultValue
			}
			return value
		},
	}
	p.GrepMaxScanRows.Init(base.mgr)

	p.BatchFactor = ParamItem{
		Key:          "function.batch_factor.",
		Version:      "2.6.7",
		DefaultValue: "5",
	}
	p.BatchFactor.Init(base.mgr)

	p.ModelRequestTimeout = ParamItem{
		Key:          "function.model.requestTimeout",
		Version:      "2.6.12",
		DefaultValue: "30s",
		Export:       true,
		Doc:          "Global timeout for external model requests, e.g. 30s. Function param timeout_ms overrides it.",
	}
	p.ModelRequestTimeout.Init(base.mgr)

	p.TextEmbeddingProviders = ParamGroup{
		KeyPrefix: "function.textEmbedding.providers.",
		Version:   "2.6.0",
		Export:    true,
		// Provider entries are open-ended, so the group defaults to sensitive.
		// Keep only the enable switch readable. URLs and resource names are
		// infrastructure topology and, more importantly, changing one can redirect
		// a request that carries the separately configured provider credential.
		Sensitive:            true,
		NonSensitiveSuffixes: []string{"enable"},
		DocFunc: func(key string) string {
			switch key {
			case "tei.enable":
				return "Whether to enable TEI model service"
			case "tei.credential":
				return "The name in the crendential configuration item"
			case "tei.credential_endpoints":
				return credentialEndpointsDoc
			case "azure_openai.credential":
				return "The name in the crendential configuration item"
			case "azure_openai.url":
				return "Your azure openai embedding url, Default is the official embedding url"
			case "azure_openai.resource_name":
				return "Your azure openai resource name"
			case "azure_openai.enable":
				return "Whether to enable azure openai model service"
			case "openai.credential":
				return "The name in the crendential configuration item"
			case "openai.url":
				return "Your openai embedding url, Default is the official embedding url"
			case "openai.enable":
				return "Whether to enable openai model service"
			case "dashscope.credential":
				return "The name in the crendential configuration item"
			case "dashscope.url":
				return "Your dashscope embedding url, Default is the official embedding url"
			case "dashscope.enable":
				return "Whether to enable dashscope model service"
			case "cohere.credential":
				return "The name in the crendential configuration item"
			case "cohere.url":
				return "Your cohere embedding url, Default is the official embedding url"
			case "cohere.enable":
				return "Whether to enable cohere model service"
			case "voyageai.credential":
				return "The name in the crendential configuration item"
			case "voyageai.url":
				return "Your voyageai embedding url, Default is the official embedding url"
			case "voyageai.enable":
				return "Whether to enable voyageai model service"
			case "assetfeed.credential":
				return "The name in the crendential configuration item"
			case "assetfeed.url":
				return "Your assetfeed embedding url, Default is the official embedding url"
			case "assetfeed.enable":
				return "Whether to enable assetfeed model service"
			case "siliconflow.url":
				return "Your siliconflow embedding url, Default is the official embedding url"
			case "siliconflow.credential":
				return "The name in the crendential configuration item"
			case "siliconflow.enable":
				return "Whether to enable siliconflow model service"
			case "bedrock.credential":
				return "The name in the crendential configuration item"
			case "bedrock.enable":
				return "Whether to enable bedrock model service"
			case "vertexai.url":
				return "Your VertexAI embedding url"
			case "vertexai.credential":
				return "The name in the crendential configuration item"
			case "vertexai.enable":
				return "Whether to enable vertexai model service"
			case "yc.credential":
				return "The name in the credential configuration item"
			case "yc.url":
				return "Your Yandex Cloud text embedding url, Default is the official text embedding url"
			case "yc.enable":
				return "Whether to enable Yandex Cloud model service"
			case "gemini.credential":
				return "The name in the credential configuration item"
			case "gemini.url":
				return "Your Gemini embedding url, Default is the official embedding url"
			case "gemini.enable":
				return "Whether to enable Gemini model service"
			case "huggingface.credential":
				return "The name in the credential configuration item"
			case "huggingface.url":
				return "Your Hugging Face Inference Providers router URL, default is https://router.huggingface.co"
			case "huggingface.enable":
				return "Whether to enable Hugging Face text embedding service"
			default:
				return ""
			}
		},
	}
	p.TextEmbeddingProviders.Init(base.mgr)

	p.RerankModelProviders = ParamGroup{
		KeyPrefix:            "function.rerank.model.providers.",
		Version:              "2.6.0",
		Export:               true,
		Sensitive:            true,
		NonSensitiveSuffixes: []string{"enable"},
		DocFunc: func(key string) string {
			switch key {
			case "tei.credential":
				return "The name in the crendential configuration item"
			case "tei.credential_endpoints":
				return credentialEndpointsDoc
			case "tei.enable":
				return "Whether to enable TEI rerank service"
			case "vllm.credential":
				return "The name in the crendential configuration item"
			case "vllm.credential_endpoints":
				return credentialEndpointsDoc
			case "vllm.enable":
				return "Whether to enable vllm rerank service"
			case "siliconflow.credential":
				return "The name in the crendential configuration item"
			case "siliconflow.url":
				return "Your siliconflow rerank url, Default is the official rerank url"
			case "siliconflow.enable":
				return "Whether to enable siliconflow model service"
			case "voyageai.credential":
				return "The name in the crendential configuration item"
			case "voyageai.url":
				return "Your voyageai rerank url, Default is the official rerank url"
			case "voyageai.enable":
				return "Whether to enable voyageai model service"
			case "assetfeed.credential":
				return "The name in the crendential configuration item"
			case "assetfeed.url":
				return "Your assetfeed rerank url, Default is the official rerank url"
			case "assetfeed.enable":
				return "Whether to enable assetfeed model service"
			case "cohere.credential":
				return "The name in the crendential configuration item"
			case "cohere.url":
				return "Your cohere rerank url, Default is the official rerank url"
			case "cohere.enable":
				return "Whether to enable cohere model service"
			case "huggingface.credential":
				return "The name in the credential configuration item"
			case "huggingface.url":
				return "Your Hugging Face Inference Providers router URL, default is https://router.huggingface.co"
			case "huggingface.enable":
				return "Whether to enable Hugging Face rerank service"
			default:
				return ""
			}
		},
	}
	p.RerankModelProviders.Init(base.mgr)

	p.LocalResourcePath = ParamItem{
		Key:          "function.analyzer.local_resource_path",
		Version:      "2.5.16",
		Export:       true,
		DefaultValue: "",
		Forbidden:    true,
		Doc:          "Admission directory for new or changed analyzer dictionaries. Empty uses localStorage.path/analyzer. Existing schemas retain their paths; new reads reject symbolic links. Restart required.",
		Formatter: func(value string) string {
			if value == "" {
				value = filepath.Join(localStoragePath, "analyzer")
			}
			if !filepath.IsAbs(value) || filepath.Clean(value) == "/" {
				panic(merr.WrapErrParameterInvalidMsg("function.analyzer.local_resource_path must be an absolute non-root directory"))
			}
			return filepath.Clean(value)
		},
	}
	p.LocalResourcePath.Init(base.mgr)

	p.AnalyzerMaxDictSize = ParamItem{
		Key:          "function.analyzer.max_dict_size",
		Version:      "3.0",
		DefaultValue: "67108864",
		Doc:          "Maximum dictionary bytes for new or changed analyzers and inline requests. Existing schemas are not rechecked. Must be positive; restart required.",
		Export:       true,
		Forbidden:    true,
		Formatter: func(value string) string {
			size, err := strconv.ParseUint(value, 10, 63)
			if err != nil || size == 0 {
				panic(merr.WrapErrParameterInvalidMsg("function.analyzer.max_dict_size must be a positive byte count"))
			}
			return value
		},
	}
	p.AnalyzerMaxDictSize.Init(base.mgr)

	p.AnalyzerOnError = ParamItem{
		Key:          "function.analyzer.on_error",
		Version:      "3.1.0",
		DefaultValue: "panic",
		Doc:          "Runtime error policy for Sudachi, Kiwi and Lindera. The default (panic) can terminate the process. Set to empty to log the failure and discard all tokens for the affected value. Initialization errors still fail.",
		Export:       true,
	}
	p.AnalyzerOnError.Init(base.mgr)

	p.EnableDictionaryDownload = ParamItem{
		Key:          "function.analyzer.enable_dictionary_download",
		Version:      "3.1.0",
		DefaultValue: "true",
		Doc:          "Allow HTTP(S) dictionary downloads during FileResource registration and Lindera initialization. Disable to use only pre-staged archives and local dictionaries.",
		Export:       true,
	}
	p.EnableDictionaryDownload.Init(base.mgr)

	p.DictionaryVersions = ParamItem{
		Key:          "function.analyzer.dictionary_versions",
		Version:      "3.1.0",
		DefaultValue: "[]",
		Doc:          "List of additional dictionary archives. Each entry requires kind (sudachi, kiwi or lindera:<dict_kind>), a quoted version, filename, size in bytes and sha256. Omit the optional HTTP or HTTPS urls list to require a preinstalled archive.",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.DictionaryVersions.Init(base.mgr)

	p.LinderaDownloadUrls = ParamGroup{
		KeyPrefix: "function.analyzer.lindera.download_urls.",
		Version:   "2.5.16",
		Export:    true,
		Sensitive: true,
	}
	p.LinderaDownloadUrls.Init(base.mgr)

	p.SudachiDownloadURLs = ParamItem{
		Key:          "function.analyzer.sudachi.download_urls",
		Version:      "3.1.0",
		DefaultValue: "https://files.pythonhosted.org/packages/3d/6a/9dddc36e33ff7f86e394315a77b90d0f41bfd161e011d77a8397662d53e0/sudachidict_core-20261015-py3-none-any.whl",
		Doc:          "HTTPS mirrors for SudachiDict Core, tried in order. Separate URLs with commas.",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.SudachiDownloadURLs.Init(base.mgr)

	p.KiwiDownloadURLs = ParamItem{
		Key:          "function.analyzer.kiwi.download_urls",
		Version:      "3.1.0",
		DefaultValue: "https://github.com/bab2min/Kiwi/releases/download/v0.26.0/kiwi_model_v0.26.0_base.tgz",
		Doc:          "HTTPS mirrors for the Kiwi CoNGram model, tried in order. Separate URLs with commas.",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.KiwiDownloadURLs.Init(base.mgr)

	p.ZillizProviders = ParamGroup{
		KeyPrefix: "function.models.zilliz.",
		Version:   "2.6.5",
		Sensitive: true,
		// Every member controls the remote connection or its trust policy, so
		// projections and logs redact the whole group. Sensitivity does not
		// restrict configuration writes.
	}
	p.ZillizProviders.Init(base.mgr)

	p.AnalyzerConcurrencyPerCPUCore = ParamItem{
		Key:          "function.analyzer.concurrency_per_cpu_core",
		Version:      "2.6.8",
		Export:       true,
		Doc:          "The concurrency per cpu core for analyzer, pipeline not included",
		DefaultValue: "8",
	}
	p.AnalyzerConcurrencyPerCPUCore.Init(base.mgr)

	p.AnalyzerRunnerConcurrency = ParamItem{
		Key:          "function.analyzer.runner_concurrency",
		Version:      "2.6.8",
		Export:       true,
		Doc:          "The concurrency for each function runner to tokenize text",
		DefaultValue: "8",
	}
	p.AnalyzerRunnerConcurrency.Init(base.mgr)

	p.EnableWriteBeforeMaterialization = ParamItem{
		Key:          "function.enableWriteBeforeMaterialization",
		Version:      "2.6.23",
		Export:       false,
		Doc:          "Whether to materialize function output fields (e.g. BM25 sparse vectors) before WAL append. auto: switch on automatically once the whole cluster reaches 2.6.23 and the stability window elapses; false: always keep the legacy format (escape hatch); true: force enable and bypass the version gate (use with caution).",
		DefaultValue: "auto",
		VersionGateSwitcher: &VersionGateSwitcher{
			EnableAutoSwitchValue: "auto",
			PreSwitchValue:        "false", // before the gate is activated the write path keeps the legacy format
			GateVersion:           "2.6.23",
			TargetValue:           "true",
			SwitchDelay:           1 * time.Minute,
		},
	}
	p.EnableWriteBeforeMaterialization.Init(base.mgr)

	p.PyUDFEnabled = ParamItem{
		Key:          "function.pyUDF.enabled",
		Version:      "3.0.3",
		DefaultValue: "false",
		Export:       true,
		Doc:          "Whether to enable PyUDF in processes that use it. Enabling it on Proxy also requires common.fileResource.mode.proxy: sync. Restart is required after changing this value.",
	}
	p.PyUDFEnabled.Init(base.mgr)

	p.PyUDFAddress = ParamItem{
		Key:          "function.pyUDF.address",
		Sensitivity:  Sensitive,
		Version:      "3.0.3",
		DefaultValue: "127.0.0.1:19090",
		Export:       true,
		Doc:          "Shared local IPv4 address and port of the PyUDF workers. Keep on loopback or a trusted, access-controlled network; the worker endpoint has no TLS or authentication. Restart is required after changing this value.",
	}
	p.PyUDFAddress.Init(base.mgr)

	p.PyUDFRPCTimeout = ParamItem{
		Key:          "function.pyUDF.rpcTimeout",
		Version:      "3.0.3",
		DefaultValue: "30s",
		Export:       true,
		Doc:          "Deadline for one PyUDF Execute call, including serialization. Range: 5s to 300s, in whole milliseconds; invalid values log an error and use 30s. Restart is required after changing this value.",
	}
	p.PyUDFRPCTimeout.Init(base.mgr)

	p.PyUDFConnectionPoolSize = ParamItem{
		Key:          "function.pyUDF.connectionPoolSize",
		Version:      "3.0.3",
		DefaultValue: "10",
		Export:       true,
		Doc:          "Number of reused client connections; this does not limit concurrent RPCs. Restart is required after changing this value.",
	}
	p.PyUDFConnectionPoolSize.Init(base.mgr)

	p.PyUDFMaxMessageBytes = ParamItem{
		Key:          "function.pyUDF.maxMessageBytes",
		Version:      "3.0.3",
		DefaultValue: "67108864",
		Export:       true,
		Doc:          "Maximum serialized size of one PyUDF gRPC message in bytes. Restart is required after changing this value.",
	}
	p.PyUDFMaxMessageBytes.Init(base.mgr)

	p.PyUDFWorkerCount = ParamItem{
		Key:          "function.pyUDF.server.workerCount",
		Version:      "3.0.3",
		DefaultValue: "1",
		Export:       true,
		Doc:          "Number of Python worker processes sharing the configured address. Restart is required after changing this value.",
	}
	p.PyUDFWorkerCount.Init(base.mgr)

	p.PyUDFGRPCConcurrency = ParamItem{
		Key:          "function.pyUDF.server.grpcConcurrency",
		Version:      "3.0.3",
		DefaultValue: "10",
		Export:       true,
		Doc:          "Per-worker gRPC executor threads. Restart is required after changing this value.",
	}
	p.PyUDFGRPCConcurrency.Init(base.mgr)

	p.PyUDFMaxConcurrentRPCs = ParamItem{
		Key:          "function.pyUDF.server.maxConcurrentRPCs",
		Version:      "3.0.3",
		DefaultValue: "100",
		Export:       true,
		Doc:          "Maximum in-flight RPCs per Python worker, including requests waiting in the gRPC executor. Restart is required after changing this value.",
	}
	p.PyUDFMaxConcurrentRPCs.Init(base.mgr)

	p.PyUDFShutdownTimeout = ParamItem{
		Key:          "function.pyUDF.server.shutdownTimeout",
		Version:      "3.0.3",
		DefaultValue: "30s",
		Export:       true,
		Doc:          "Python worker termination escalation deadline. Range: 5s to 60s, in whole milliseconds; invalid values log an error and use 30s. Restart is required after changing this value.",
	}
	p.PyUDFShutdownTimeout.Init(base.mgr)
}

func (p *functionConfig) GetTextEmbeddingProviderConfig(providerName string) map[string]string {
	matchedParam := make(map[string]string)

	params := p.TextEmbeddingProviders.GetValue()
	prefix := providerName + "."

	for k, v := range params {
		if strings.HasPrefix(k, prefix) {
			matchedParam[strings.TrimPrefix(k, prefix)] = v
		}
	}
	return matchedParam
}

func (p *functionConfig) GetBatchFactor() int {
	factor := p.BatchFactor.GetAsInt()
	if factor <= 0 {
		factor = 1
	}
	return factor
}

func (p *functionConfig) GetAnalyzerRunnerConcurrency() int {
	concurrency := p.AnalyzerRunnerConcurrency.GetAsInt()
	if concurrency <= 0 {
		concurrency = 1
	}
	return concurrency
}

func (p *functionConfig) GetRerankModelProviders(providerName string) map[string]string {
	matchedParam := make(map[string]string)

	params := p.RerankModelProviders.GetValue()
	prefix := providerName + "."

	for k, v := range params {
		if strings.HasPrefix(k, prefix) {
			matchedParam[strings.TrimPrefix(k, prefix)] = v
		}
	}
	return matchedParam
}
