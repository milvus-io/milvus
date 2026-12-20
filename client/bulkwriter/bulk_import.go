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

package bulkwriter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
)

// ResponseBase is the common milvus restful response struct.
type ResponseBase struct {
	Status  int    `json:"status"`
	Message string `json:"message"`
}

// CheckStatus checks the response status and return error if not ok.
func (b ResponseBase) CheckStatus() error {
	if b.Status != 0 {
		return fmt.Errorf("bulk import return error, status: %d, message: %s", b.Status, b.Message)
	}
	return nil
}

type BulkImportOption struct {
	// milvus params
	URL            string `json:"-"`
	CollectionName string `json:"collectionName"`
	// optional in cloud api, use object url instead
	Files [][]string `json:"files,omitempty"`
	// optional params
	PartitionName string `json:"partitionName,omitempty"`
	APIKey        string `json:"-"`
	// ObjectURL is the deprecated singular object URL for cloud import.
	// Zilliz Cloud only.
	// Deprecated: use ObjectUrls instead.
	ObjectURL string `json:"objectUrl,omitempty"`
	// ObjectUrls lists the object URLs to import, grouped per import.
	// Zilliz Cloud only.
	ObjectUrls [][]string `json:"objectUrls,omitempty"`
	// ClusterID is the Zilliz Cloud cluster ID.
	// Zilliz Cloud only.
	ClusterID string `json:"clusterId,omitempty"`
	// AccessKey is the object storage access key for cloud import.
	// Zilliz Cloud only.
	AccessKey string `json:"accessKey,omitempty"`
	// SecretKey is the object storage secret key for cloud import.
	// Zilliz Cloud only.
	SecretKey string `json:"secretKey,omitempty"`
	// DbName is the name of the target database.
	DbName string `json:"dbName,omitempty"`
	// ProjectID is the Zilliz Cloud project ID for project database routing.
	// Zilliz Cloud only.
	ProjectID string `json:"projectId,omitempty"`
	// RegionID is the Zilliz Cloud region ID for project database routing.
	// Zilliz Cloud only.
	RegionID string `json:"regionId,omitempty"`
	// Token is the short-term cloud credential token.
	// Zilliz Cloud only.
	Token string `json:"token,omitempty"`
	// VolumeName is the source volume name for volume import.
	// Zilliz Cloud only.
	VolumeName string `json:"volumeName,omitempty"`
	// DataPaths lists the data paths within VolumeName, grouped per import.
	// Zilliz Cloud only.
	DataPaths [][]string `json:"dataPaths,omitempty"`

	// reserved extra options
	Options map[string]string `json:"options,omitempty"`
}

func (opt *BulkImportOption) GetRequest() ([]byte, error) {
	return json.Marshal(opt)
}

func (opt *BulkImportOption) WithPartition(partitionName string) *BulkImportOption {
	opt.PartitionName = partitionName
	return opt
}

// WithDbName sets the target database name.
func (opt *BulkImportOption) WithDbName(dbName string) *BulkImportOption {
	opt.DbName = dbName
	return opt
}

// WithObjectUrls sets the object URLs that contain the data to import (cloud).
// A sub-list contains a single object URL.
// Zilliz Cloud only.
func (opt *BulkImportOption) WithObjectUrls(objectUrls ...[]string) *BulkImportOption {
	opt.ObjectUrls = objectUrls
	return opt
}

// WithVolumeSource imports from a Zilliz Cloud volume. dataPaths is a list of
// paths that contain the data to import; a sub-list contains a single path.
// Zilliz Cloud only.
func (opt *BulkImportOption) WithVolumeSource(volumeName string, dataPaths ...[]string) *BulkImportOption {
	opt.VolumeName = volumeName
	opt.DataPaths = dataPaths
	return opt
}

// WithProjectDatabase sets the Zilliz Cloud project database routing fields.
// Zilliz Cloud only.
func (opt *BulkImportOption) WithProjectDatabase(projectID, regionID string) *BulkImportOption {
	opt.ProjectID = projectID
	opt.RegionID = regionID
	return opt
}

// WithToken sets the short-term cloud credential token.
// Zilliz Cloud only.
func (opt *BulkImportOption) WithToken(token string) *BulkImportOption {
	opt.Token = token
	return opt
}

func (opt *BulkImportOption) WithRLSPrincipal(principal string) *BulkImportOption {
	return opt.WithOption("rls_principal", principal)
}

func (opt *BulkImportOption) WithSkipRLS(skip bool) *BulkImportOption {
	return opt.WithOption("skip_rls", strconv.FormatBool(skip))
}

func (opt *BulkImportOption) WithAPIKey(key string) *BulkImportOption {
	opt.APIKey = key
	return opt
}

func (opt *BulkImportOption) WithOption(key, value string) *BulkImportOption {
	if opt.Options == nil {
		opt.Options = make(map[string]string)
	}
	opt.Options[key] = value
	return opt
}

// NewBulkImportOption returns BulkImportOption for Milvus bulk import API.
func NewBulkImportOption(uri string,
	collectionName string,
	files [][]string,
) *BulkImportOption {
	return &BulkImportOption{
		URL:            uri,
		CollectionName: collectionName,
		Files:          files,
	}
}

// NewCloudBulkImportOption returns import option for cloud import API.
// objectUrls (plural) is preferred; objectURL (singular) is kept for
// backward compatibility and deprecated.
// Zilliz Cloud only.
func NewCloudBulkImportOption(uri string,
	collectionName string,
	apiKey string,
	objectURL string,
	clusterID string,
	accessKey string,
	secretKey string,
) *BulkImportOption {
	return &BulkImportOption{
		URL:            uri,
		CollectionName: collectionName,
		APIKey:         apiKey,
		ObjectURL:      objectURL,
		ClusterID:      clusterID,
		AccessKey:      accessKey,
		SecretKey:      secretKey,
	}
}

// NewCloudBulkImportOptionV2 returns import option for the cloud import API
// with the plural object URLs form.
// Zilliz Cloud only.
func NewCloudBulkImportOptionV2(uri string,
	collectionName string,
	apiKey string,
	objectUrls [][]string,
	clusterID string,
	accessKey string,
	secretKey string,
) *BulkImportOption {
	return &BulkImportOption{
		URL:            uri,
		CollectionName: collectionName,
		APIKey:         apiKey,
		ObjectUrls:     objectUrls,
		ClusterID:      clusterID,
		AccessKey:      accessKey,
		SecretKey:      secretKey,
	}
}

type BulkImportResponse struct {
	ResponseBase
	Data struct {
		JobID string `json:"jobId"`
	} `json:"data"`
}

// BulkImport is the API wrapper for restful import API.
func BulkImport(ctx context.Context, option *BulkImportOption) (*BulkImportResponse, error) {
	url := option.URL + "/v2/vectordb/jobs/import/create"
	bs, err := option.GetRequest()
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bs))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if option.APIKey != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", option.APIKey))
	}

	result := &BulkImportResponse{}
	err = doPostRequest(req, result)
	if err != nil {
		return nil, err
	}
	return result, result.CheckStatus()
}

type ListImportJobsOption struct {
	URL            string `json:"-"`
	CollectionName string `json:"collectionName"`
	// ClusterID is the Zilliz Cloud cluster ID.
	// Zilliz Cloud only.
	ClusterID   string `json:"clusterId,omitempty"`
	APIKey      string `json:"-"`
	PageSize    int    `json:"pageSize,omitempty"`
	CurrentPage int    `json:"currentPage,omitempty"`
}

func (opt *ListImportJobsOption) WithAPIKey(key string) *ListImportJobsOption {
	opt.APIKey = key
	return opt
}

func (opt *ListImportJobsOption) WithPageSize(pageSize int) *ListImportJobsOption {
	opt.PageSize = pageSize
	return opt
}

func (opt *ListImportJobsOption) WithCurrentPage(currentPage int) *ListImportJobsOption {
	opt.CurrentPage = currentPage
	return opt
}

func (opt *ListImportJobsOption) GetRequest() ([]byte, error) {
	return json.Marshal(opt)
}

func NewListImportJobsOption(uri string, collectionName string) *ListImportJobsOption {
	return &ListImportJobsOption{
		URL:            uri,
		CollectionName: collectionName,
		CurrentPage:    1,
		PageSize:       10,
	}
}

type ListImportJobsResponse struct {
	ResponseBase
	Data *ListImportJobData `json:"data"`
}

type ListImportJobData struct {
	Records []*ImportJobRecord `json:"records"`
}

type ImportJobRecord struct {
	JobID          string `json:"jobId"`
	CollectionName string `json:"collectionName"`
	State          string `json:"state"`
	Progress       int64  `json:"progress"`
	Reason         string `json:"reason"`
}

func ListImportJobs(ctx context.Context, option *ListImportJobsOption) (*ListImportJobsResponse, error) {
	url := option.URL + "/v2/vectordb/jobs/import/list"
	bs, err := option.GetRequest()
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bs))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if option.APIKey != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", option.APIKey))
	}

	result := &ListImportJobsResponse{}
	if err := doPostRequest(req, result); err != nil {
		return nil, err
	}

	return result, result.CheckStatus()
}

type GetImportProgressOption struct {
	URL   string `json:"-"`
	JobID string `json:"jobId"`
	// optional
	// ClusterID is the Zilliz Cloud cluster ID.
	// Zilliz Cloud only.
	ClusterID string `json:"clusterId"`
	APIKey    string `json:"-"`
}

func (opt *GetImportProgressOption) GetRequest() ([]byte, error) {
	return json.Marshal(opt)
}

func (opt *GetImportProgressOption) WithAPIKey(key string) *GetImportProgressOption {
	opt.APIKey = key
	return opt
}

func NewGetImportProgressOption(uri string, jobID string) *GetImportProgressOption {
	return &GetImportProgressOption{
		URL:   uri,
		JobID: jobID,
	}
}

// NewCloudGetImportProgressOption returns an option for the Zilliz Cloud
// import progress API.
// Zilliz Cloud only.
func NewCloudGetImportProgressOption(uri string, jobID string, apiKey string, clusterID string) *GetImportProgressOption {
	return &GetImportProgressOption{
		URL:       uri,
		JobID:     jobID,
		APIKey:    apiKey,
		ClusterID: clusterID,
	}
}

type GetImportProgressResponse struct {
	ResponseBase
	Data *ImportProgressData `json:"data"`
}

type ImportProgressData struct {
	CollectionName string                  `json:"collectionName"`
	JobID          string                  `json:"jobId"`
	CompleteTime   string                  `json:"completeTime"`
	State          string                  `json:"state"`
	Progress       int64                   `json:"progress"`
	ImportedRows   int64                   `json:"importedRows"`
	TotalRows      int64                   `json:"totalRows"`
	Reason         string                  `json:"reason"`
	FileSize       int64                   `json:"fileSize"`
	Details        []*ImportProgressDetail `json:"details"`
}

type ImportProgressDetail struct {
	FileName     string `json:"fileName"`
	FileSize     int64  `json:"fileSize"`
	Progress     int64  `json:"progress"`
	CompleteTime string `json:"completeTime"`
	State        string `json:"state"`
	ImportedRows int64  `json:"importedRows"`
	TotalRows    int64  `json:"totalRows"`
}

func GetImportProgress(ctx context.Context, option *GetImportProgressOption) (*GetImportProgressResponse, error) {
	url := option.URL + "/v2/vectordb/jobs/import/describe"

	bs, err := option.GetRequest()
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBuffer(bs))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if option.APIKey != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", option.APIKey))
	}

	result := &GetImportProgressResponse{}
	if err := doPostRequest(req, result); err != nil {
		return nil, err
	}
	return result, result.CheckStatus()
}

type CommitImportOption struct {
	URL   string `json:"-"`
	JobID string `json:"jobId"`
	// ClusterID is the Zilliz Cloud cluster ID.
	// Zilliz Cloud only.
	ClusterID string `json:"clusterId,omitempty"`
	APIKey    string `json:"-"`
}

func (opt *CommitImportOption) GetRequest() ([]byte, error) {
	return json.Marshal(opt)
}

func (opt *CommitImportOption) WithAPIKey(key string) *CommitImportOption {
	opt.APIKey = key
	return opt
}

func NewCommitImportOption(uri string, jobID string) *CommitImportOption {
	return &CommitImportOption{
		URL:   uri,
		JobID: jobID,
	}
}

// NewCloudCommitImportOption returns an option for the Zilliz Cloud commit
// import API.
// Zilliz Cloud only.
func NewCloudCommitImportOption(uri string, jobID string, apiKey string, clusterID string) *CommitImportOption {
	return &CommitImportOption{
		URL:       uri,
		JobID:     jobID,
		APIKey:    apiKey,
		ClusterID: clusterID,
	}
}

type CommitImportResponse struct {
	ResponseBase
}

// CommitImport is the API wrapper for the restful import commit API.
func CommitImport(ctx context.Context, option *CommitImportOption) (*CommitImportResponse, error) {
	url := option.URL + "/v2/vectordb/jobs/import/commit"

	bs, err := option.GetRequest()
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bs))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if option.APIKey != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", option.APIKey))
	}

	result := &CommitImportResponse{}
	if err := doPostRequest(req, result); err != nil {
		return nil, err
	}
	return result, result.CheckStatus()
}

type AbortImportOption struct {
	URL   string `json:"-"`
	JobID string `json:"jobId"`
	// ClusterID is the Zilliz Cloud cluster ID.
	// Zilliz Cloud only.
	ClusterID string `json:"clusterId,omitempty"`
	APIKey    string `json:"-"`
}

func (opt *AbortImportOption) GetRequest() ([]byte, error) {
	return json.Marshal(opt)
}

func (opt *AbortImportOption) WithAPIKey(key string) *AbortImportOption {
	opt.APIKey = key
	return opt
}

func NewAbortImportOption(uri string, jobID string) *AbortImportOption {
	return &AbortImportOption{
		URL:   uri,
		JobID: jobID,
	}
}

// NewCloudAbortImportOption returns an option for the Zilliz Cloud abort
// import API.
// Zilliz Cloud only.
func NewCloudAbortImportOption(uri string, jobID string, apiKey string, clusterID string) *AbortImportOption {
	return &AbortImportOption{
		URL:       uri,
		JobID:     jobID,
		APIKey:    apiKey,
		ClusterID: clusterID,
	}
}

type AbortImportResponse struct {
	ResponseBase
}

// AbortImport is the API wrapper for the restful import abort API.
func AbortImport(ctx context.Context, option *AbortImportOption) (*AbortImportResponse, error) {
	url := option.URL + "/v2/vectordb/jobs/import/abort"

	bs, err := option.GetRequest()
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bs))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if option.APIKey != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", option.APIKey))
	}

	result := &AbortImportResponse{}
	if err := doPostRequest(req, result); err != nil {
		return nil, err
	}
	return result, result.CheckStatus()
}

func doPostRequest(req *http.Request, response any) error {
	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	respData, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	return json.Unmarshal(respData, response)
}
