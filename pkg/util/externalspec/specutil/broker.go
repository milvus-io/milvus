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

package specutil

import (
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// NormalizeBrokerEndpoint defines the exact endpoint identity shared with C++.
// Reject paths the HTTP transport would rewrite instead of authorizing one URL
// and sending another. Empty paths normalize to the HTTP root path.
func NormalizeBrokerEndpoint(raw string) (string, error) {
	for _, c := range raw {
		if c <= 32 || c >= 127 || c == '\\' {
			return "", merr.WrapErrParameterInvalidMsg("credential broker endpoint contains invalid characters")
		}
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.Host == "" || u.User != nil || u.Fragment != "" || strings.Contains(raw, "#") {
		return "", merr.WrapErrParameterInvalidMsg("credential broker endpoint must be a valid HTTP(S) URL without userinfo or fragment")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", merr.WrapErrParameterInvalidMsg("credential broker endpoint must be a valid HTTP(S) URL")
	}
	host := strings.ToLower(u.Hostname())
	if host == "" || strings.ContainsAny(host, "%*\\") || strings.HasSuffix(u.Host, ":") {
		return "", merr.WrapErrParameterInvalidMsg("credential broker endpoint has an invalid host")
	}
	// net/url validates bracketed IPv6 literals. Restrict DNS names further.
	if !strings.Contains(host, ":") {
		for _, c := range host {
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '.' && c != '-' && c != '_' {
				return "", merr.WrapErrParameterInvalidMsg("credential broker endpoint has an invalid hostname")
			}
		}
	}
	port := u.Port()
	if port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || len(port) > 5 || n < 1 || n > 65535 {
			return "", merr.WrapErrParameterInvalidMsg("credential broker endpoint has an invalid port")
		}
		port = strconv.Itoa(n)
		if scheme == "http" && n == 80 || scheme == "https" && n == 443 {
			port = ""
		}
	}
	if port != "" {
		host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	path := u.EscapedPath()
	if path == "" {
		path = "/"
	}
	if strings.Contains(path, "//") {
		return "", merr.WrapErrParameterInvalidMsg("credential broker path must not contain repeated separators")
	}
	for _, segment := range strings.Split(path, "/") {
		if segment == "." || segment == ".." {
			return "", merr.WrapErrParameterInvalidMsg("credential broker path must not contain dot segments")
		}
	}
	for _, c := range path {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && !strings.ContainsRune("-._~/", c) {
			return "", merr.WrapErrParameterInvalidMsg("credential broker path must use unescaped URL-unreserved characters and slashes")
		}
	}
	// Validate query syntax without changing its exact URL identity.
	if _, err := url.QueryUnescape(u.RawQuery); err != nil {
		return "", merr.WrapErrParameterInvalidMsg("credential broker query contains an invalid percent escape")
	}
	for _, c := range u.RawQuery {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && !strings.ContainsRune("-._~!$&'()*+,;=:@/?%", c) {
			return "", merr.WrapErrParameterInvalidMsg("credential broker query contains an invalid URL character")
		}
	}
	query := ""
	if u.RawQuery != "" || u.ForceQuery {
		query = "?" + u.RawQuery
	}
	return scheme + "://" + host + path + query, nil
}

// ResolveBrokerEndpoint accepts the old Azure spelling without mutating metadata.
func ResolveBrokerEndpoint(extfs map[string]string) (string, error) {
	current, legacy := extfs[ExtfsKeyCredentialEndpoint], extfs[ExtfsKeyAzureCredentialEndpoint]
	if legacy != "" && extfs[ExtfsKeyCloudProvider] != "azure" {
		return "", merr.WrapErrParameterInvalidMsg("Azure credential broker requires scheme=\"azure\" and cloud_provider=azure")
	}
	var endpoint string
	for _, value := range []string{current, legacy} {
		if value == "" {
			continue
		}
		normalized, err := NormalizeBrokerEndpoint(value)
		if err != nil {
			return "", err
		}
		if endpoint != "" && endpoint != normalized {
			return "", merr.WrapErrParameterInvalidMsg("credential_endpoint conflicts with azure_credential_endpoint")
		}
		endpoint = normalized
	}
	return endpoint, nil
}

// BrokerPolicy is the immutable server-owned policy for External Table
// credentials: the allowed Broker endpoints, and whether a spec may read with
// the server's own identity. A nil policy denies both.
type BrokerPolicy struct {
	endpoints           map[string]struct{}
	allowServerIdentity bool
}

// NewBrokerPolicy returns a policy that allows the given Broker endpoints and
// denies the server's own identity.
func NewBrokerPolicy(endpoints []string) (*BrokerPolicy, error) {
	p := &BrokerPolicy{endpoints: make(map[string]struct{}, len(endpoints))}
	for _, endpoint := range endpoints {
		normalized, err := NormalizeBrokerEndpoint(endpoint)
		if err != nil {
			return nil, merr.Wrap(err, "invalid credentialBrokerAllowedEndpoints entry")
		}
		p.endpoints[normalized] = struct{}{}
	}
	return p, nil
}

// WithServerIdentity returns a copy of p that allows or denies the server's
// own identity, as common.security.allowExternalTableServerIdentity sets it.
func (p *BrokerPolicy) WithServerIdentity(allowed bool) *BrokerPolicy {
	copied := BrokerPolicy{allowServerIdentity: allowed}
	if p != nil {
		copied.endpoints = p.endpoints
	}
	return &copied
}

// AllowsServerIdentity reports whether specs may read with the server's own
// identity. It is published to native readers with Endpoints.
func (p *BrokerPolicy) AllowsServerIdentity() bool {
	return p != nil && p.allowServerIdentity
}

// Endpoints returns a copy for publishing the same startup policy to native readers.
func (p *BrokerPolicy) Endpoints() []string {
	if p == nil {
		return []string{}
	}
	endpoints := make([]string, 0, len(p.endpoints))
	for endpoint := range p.endpoints {
		endpoints = append(endpoints, endpoint)
	}
	sort.Strings(endpoints)
	return endpoints
}

// Validate checks extfs against the policy. Without a Broker endpoint,
// use_iam=true, role_arn and gcp_target_service_account read with the identity
// of the process that opens the files: its node or workload identity, an STS
// role assumed with it, or a GCP service account impersonated with it. With a
// Broker endpoint they select the Broker's identity or target instead. Keep in
// sync with InjectExternalSpecProperties in
// internal/core/src/storage/loon_ffi/util.cpp.
func (p *BrokerPolicy) Validate(extfs map[string]string) error {
	endpoint, err := ResolveBrokerEndpoint(extfs)
	if err != nil {
		return err
	}
	if endpoint == "" {
		serverIdentity := extfs[ExtfsKeyUseIAM] == "true" ||
			extfs[ExtfsKeyRoleARN] != "" ||
			extfs[ExtfsKeyGCPTargetServiceAccount] != ""
		if serverIdentity && !p.AllowsServerIdentity() {
			return merr.WrapErrParameterInvalidMsg("extfs.use_iam=true, extfs.role_arn and extfs.gcp_target_service_account " +
				"require a credential broker unless common.security.allowExternalTableServerIdentity is true; " +
				"use access keys or a credential broker instead")
		}
		return nil
	}
	if p != nil {
		if _, ok := p.endpoints[endpoint]; ok {
			return nil
		}
	}
	return merr.WrapErrParameterInvalidMsg("credential broker endpoint is not allowed by common.security.credentialBrokerAllowedEndpoints")
}
