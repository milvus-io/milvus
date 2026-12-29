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

package accesslog

import (
	"context"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// closeUploadTimeout bounds how long Close waits for the uploads and the
// retention, so an unreachable MinIO cannot hang the shutdown.
var closeUploadTimeout = 30 * time.Second

type config struct {
	address           string
	bucketName        string
	accessKeyID       string
	secretAccessKeyID string
	useSSL            bool
	sslCACert         string
	createBucket      bool
	useIAM            bool
	iamEndpoint       string
}

// minIO client for upload access log
// TODO file retention on minio
type (
	RetentionFunc func(object minio.ObjectInfo) bool
	task          struct {
		objectName string
		filePath   string
		// open since the file was queued, so it can be removed before the upload
		file *os.File
	}
)

type minioHandler struct {
	bucketName string
	rootPath   string

	retentionPolicy RetentionFunc
	client          *minio.Client

	// ctx covers the uploads and the retention, Close cancels it on timeout
	ctx    context.Context
	cancel context.CancelFunc

	taskCh    chan task
	closeCh   chan struct{}
	closeWg   sync.WaitGroup
	closeOnce sync.Once
}

func NewMinioHandler(ctx context.Context, cfg *paramtable.MinioConfig, rootPath string, queueLen int) (*minioHandler, error) {
	if !strings.HasSuffix(rootPath, "/") {
		rootPath = rootPath + "/"
	}

	handlerCfg := config{
		address:           cfg.Address.GetValue(),
		bucketName:        cfg.BucketName.GetValue(),
		accessKeyID:       cfg.AccessKeyID.GetValue(),
		secretAccessKeyID: cfg.SecretAccessKey.GetValue(),
		useSSL:            cfg.UseSSL.GetAsBool(),
		sslCACert:         cfg.SslCACert.GetValue(),
		createBucket:      true,
		useIAM:            cfg.UseIAM.GetAsBool(),
		iamEndpoint:       cfg.IAMEndpoint.GetValue(),
	}

	client, err := newMinioClient(ctx, handlerCfg)
	if err != nil {
		return nil, err
	}

	handler := &minioHandler{
		bucketName: handlerCfg.bucketName,
		rootPath:   rootPath,
		client:     client,
	}
	handler.start(queueLen)
	return handler, nil
}

func newMinioClient(ctx context.Context, cfg config) (*minio.Client, error) {
	// We must set the cert path by os environment variable "SSL_CERT_FILE",
	// because the minio.DefaultTransport() need this path to read the file content,
	// we shouldn't read this file by ourself.
	if cfg.useSSL && len(cfg.sslCACert) > 0 {
		if err := os.Setenv("SSL_CERT_FILE", cfg.sslCACert); err != nil {
			return nil, err
		}
	}

	return objectstorage.InitMinioClientWithBucketCheck(ctx, objectstorage.MinioBucketCheckOptions{
		BucketName:    cfg.bucketName,
		CreateBucket:  cfg.createBucket,
		UseIAM:        cfg.useIAM,
		RetryAttempts: CheckBucketRetryAttempts,
	}, func() (*minio.Client, *http.Transport, error) {
		var creds *credentials.Credentials
		if cfg.useIAM {
			creds = credentials.NewIAM(cfg.iamEndpoint)
		} else {
			creds = credentials.NewStaticV4(cfg.accessKeyID, cfg.secretAccessKeyID, "")
		}
		tr, err := minio.DefaultTransport(cfg.useSSL)
		if err != nil {
			return nil, nil, err
		}
		client, err := minio.New(cfg.address, &minio.Options{
			Creds:     creds,
			Secure:    cfg.useSSL,
			Transport: tr,
		})
		if err != nil {
			tr.CloseIdleConnections()
			return nil, nil, err
		}
		return client, tr, nil
	})
}

func (c *minioHandler) scheduler() {
	defer c.closeWg.Done()
	for {
		select {
		case task := <-c.taskCh:
			mlog.Info(context.TODO(), "Update access log file to minIO",
				mlog.String("object name", task.objectName),
				mlog.String("file path", task.filePath))
			c.upload(task)

			// the queued files go before the retention once Close is called
			select {
			case <-c.closeCh:
			default:
				c.Retention()
			}
		case <-c.closeCh:
			c.drain()
			mlog.Warn(context.TODO(), "close minio logger handler")
			return
		}
	}
}

// drain uploads the files which were queued before the handler was closed.
func (c *minioHandler) drain() {
	for {
		select {
		case t := <-c.taskCh:
			c.upload(t)
		default:
			return
		}
	}
}

func (c *minioHandler) upload(t task) {
	defer t.file.Close()
	if err := c.update(c.ctx, t.file, t.filePath); err != nil {
		mlog.Warn(c.ctx, "failed to upload access log file",
			mlog.String("object name", t.objectName),
			mlog.Err(err))
	}
}

func (c *minioHandler) start(queueLen int) error {
	c.closeWg = sync.WaitGroup{}
	c.closeCh = make(chan struct{})
	c.taskCh = make(chan task, queueLen)
	c.ctx, c.cancel = context.WithCancel(context.Background()) //nolint:gosec // Close() calls cancel.

	c.closeWg.Add(1)
	go c.scheduler()
	return nil
}

func (c *minioHandler) Update(objectName string, filePath string) {
	file, err := os.Open(objectName)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to open access log file for upload",
			mlog.String("object name", objectName),
			mlog.Err(err))
		return
	}
	c.taskCh <- task{
		objectName: objectName,
		filePath:   filePath,
		file:       file,
	}
	taskNum := len(c.taskCh)
	if taskNum >= cap(c.taskCh)/2 {
		mlog.Warn(context.TODO(), "Minio Access log file handler was busy", mlog.Int("task num", taskNum))
	}
}

// update log file to minio
func (c *minioHandler) update(ctx context.Context, file *os.File, filePath string) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	_, err = c.client.PutObject(ctx, c.bucketName, join(c.rootPath, filePath), file, info.Size(), minio.PutObjectOptions{
		ContentType: mime.TypeByExtension(filepath.Ext(filePath)),
		// A canceled multipart upload in minio-go v7.0.73 leaves goroutines
		// blocked and sends no abort, a single PUT has neither problem. S3 limits
		// it to 5 GiB.
		DisableMultipart: info.Size() <= 5<<30,
	})
	return err
}

func (c *minioHandler) Retention() error {
	if c.retentionPolicy == nil {
		return nil
	}

	// Retention is only cleanup, so Close stops it at once, which leaves the time
	// to the queued uploads.
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	go func() {
		select {
		case <-c.closeCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	objects := c.client.ListObjects(ctx, c.bucketName, minio.ListObjectsOptions{Prefix: c.rootPath, Recursive: false})
	removeObjects := make(chan minio.ObjectInfo)
	go func() {
		defer close(removeObjects)
		for object := range objects {
			if c.retentionPolicy(object) {
				removeObjects <- object
			}
		}
	}()

	// Read every result, the senders block forever otherwise.
	var err error
	for rErr := range c.client.RemoveObjects(ctx, c.bucketName, removeObjects, minio.RemoveObjectsOptions{GovernanceBypass: false}) {
		if rErr.Err != nil && err == nil {
			mlog.Warn(context.TODO(), "failed to remove retention objects", mlog.Err(rErr.Err))
			err = rErr.Err
		}
	}
	return err
}

func (c *minioHandler) removeWithPrefix(prefix string) error {
	objects := c.client.ListObjects(context.Background(), c.bucketName, minio.ListObjectsOptions{Prefix: prefix, Recursive: true})
	for rErr := range c.client.RemoveObjects(context.Background(), c.bucketName, objects, minio.RemoveObjectsOptions{GovernanceBypass: false}) {
		if rErr.Err != nil {
			mlog.Warn(context.TODO(), "failed to remove objects", mlog.String("prefix", prefix), mlog.Err(rErr.Err))
			return rErr.Err
		}
	}
	return nil
}

func (c *minioHandler) listAll() ([]string, error) {
	var objectsKeys []string

	objects := c.client.ListObjects(context.Background(), c.bucketName, minio.ListObjectsOptions{Prefix: c.rootPath, Recursive: false})

	for object := range objects {
		if object.Err != nil {
			mlog.Warn(context.TODO(), "failed to list with rootpath", mlog.String("rootpath", c.rootPath), mlog.Err(object.Err))
			return nil, object.Err
		}
		// with tailing "/", object is a "directory"
		if strings.HasSuffix(object.Key, "/") {
			continue
		}
		objectsKeys = append(objectsKeys, object.Key)
	}
	return objectsKeys, nil
}

func (c *minioHandler) Clean() error {
	err := c.removeWithPrefix(c.rootPath)
	return err
}

func (c *minioHandler) Close() error {
	c.closeOnce.Do(func() {
		close(c.closeCh)
		timer := time.AfterFunc(closeUploadTimeout, c.cancel)
		defer timer.Stop()
		c.closeWg.Wait()
		c.cancel()
	})
	return nil
}

func getTimeRetentionFunc(retentionTime int, prefix, ext string) RetentionFunc {
	if retentionTime == 0 {
		return nil
	}

	return func(object minio.ObjectInfo) bool {
		name := path.Base(object.Key)
		fileTime, err := timeFromName(name, prefix, ext)
		if err != nil {
			return false
		}

		nowWallTime, _ := time.Parse(timeNameFormat, time.Now().Format(timeNameFormat))
		intervalTime := nowWallTime.Sub(fileTime)
		return intervalTime > (time.Duration(retentionTime) * time.Hour)
	}
}
