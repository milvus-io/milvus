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
	"io"
	"os"
	"sync"
	"time"

	"go.uber.org/atomic"

	"github.com/milvus-io/milvus/internal/proxy/accesslog/info"
	configEvent "github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var (
	_globalL *AccessLogger
	once     sync.Once
)

type AccessLogger struct {
	enable     atomic.Bool
	writer     io.Writer
	formatters *FormatterManger
	mu         sync.RWMutex
	// handlers which may still have uploads, including those of replaced writers
	handlers sync.Map
	// set by Close, so a config change cannot enable the logger again
	closed bool
}

func NewAccessLogger() *AccessLogger {
	return &AccessLogger{}
}

func (l *AccessLogger) init(params *paramtable.ComponentParam) error {
	formatters, err := initFormatter(&params.ProxyCfg.AccessLog)
	if err != nil {
		return err
	}
	l.formatters = formatters

	writer, err := initWriter(&params.ProxyCfg.AccessLog, &params.MinioCfg)
	if err != nil {
		return err
	}
	l.writer = writer

	rw, _ := writer.(*RotateWriter)
	if cw, ok := writer.(*CacheWriter); ok {
		rw, _ = cw.closer.(*RotateWriter)
	}
	if rw != nil && rw.handler != nil {
		l.handlers.Store(rw.handler, nil)
	}
	return nil
}

func (l *AccessLogger) Init(params *paramtable.ComponentParam) error {
	if params.ProxyCfg.AccessLog.Enable.GetAsBool() {
		l.mu.Lock()
		defer l.mu.Unlock()

		err := l.init(params)
		if err != nil {
			return err
		}
		l.enable.Store(true)
	}
	return nil
}

func (l *AccessLogger) Update(enable bool) error {
	// The old writer may still have files to upload. Deferred before the unlock,
	// so it runs after it and Write is not blocked by the uploads.
	var old *RotateWriter
	defer func() {
		if old != nil {
			old.closeHandler()
			l.handlers.Delete(old.handler)
		}
	}()

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}

	// close logger
	if !enable {
		if l.enable.Load() != enable {
			mlog.Info(context.TODO(), "start close access log")
			if write, ok := l.writer.(*RotateWriter); ok {
				write.stop()
				old = write
				l.writer = nil
			}
			l.enable.Store(enable)
		}
		return nil
	}

	// close old writer before re-init
	if l.writer != nil {
		if rw, ok := l.writer.(*RotateWriter); ok {
			rw.stop()
			old = rw
		}
	}

	// update access log params
	mlog.Info(context.TODO(), "start update access log params")
	params := paramtable.Get()
	err := l.init(params)
	if err != nil {
		mlog.Warn(context.TODO(), "enable access log failed", mlog.Err(err))
		return err
	}

	l.enable.Store(enable)
	return nil
}

// Close flushes the writer and uploads the queued log files, giving up on the
// uploads after timeout. Nothing is written after it.
func (l *AccessLogger) Close(timeout time.Duration) {
	// Started without the lock, because a Write can hold it while it waits for
	// room in the upload queue, and canceling the uploads makes room.
	defer time.AfterFunc(timeout, func() {
		l.handlers.Range(func(h, _ any) bool {
			h.(*minioHandler).cancel()
			return true
		})
	}).Stop()

	l.mu.Lock()
	writer := l.writer
	l.writer = nil
	l.closed = true
	l.enable.Store(false)
	l.mu.Unlock()

	switch w := writer.(type) {
	case *CacheWriter:
		w.Close()
	case *RotateWriter:
		w.Close()
	}

	// a writer replaced by a config change may still be uploading
	l.handlers.Range(func(h, _ any) bool {
		h.(*minioHandler).Close()
		return true
	})
}

func (l *AccessLogger) Write(info info.AccessInfo) bool {
	if !l.enable.Load() {
		return false
	}

	l.mu.RLock()
	defer l.mu.RUnlock()
	if !l.enable.Load() {
		return false
	}

	method := info.MethodNameForFormatter()
	formatter, ok := l.formatters.GetByMethod(method)
	if !ok {
		return false
	}
	_, err := l.writer.Write([]byte(formatter.Format(info)))
	if err != nil {
		mlog.Warn(context.TODO(), "write access log failed", mlog.Err(err))
		return false
	}
	return true
}

// Write writes a completed request to the global access logger, when initialized.
func Write(accessInfo info.AccessInfo) {
	if _globalL != nil {
		_globalL.Write(accessInfo)
	}
}

// Close closes the global access logger, when initialized.
func Close(timeout time.Duration) {
	if _globalL != nil {
		_globalL.Close(timeout)
	}
}

func InitAccessLogger(params *paramtable.ComponentParam) {
	once.Do(func() {
		logger := NewAccessLogger()
		// support dynamic param
		params.WatchKeyPrefix("proxy.accessLog", configEvent.NewHandler("update accesslog", func(event *configEvent.Event) {
			enable := params.ProxyCfg.AccessLog.Enable.GetAsBool()
			if err := logger.Update(enable); err != nil {
				mlog.Warn(context.TODO(), "update access log failed", mlog.Err(err))
			}
		}))

		err := logger.Init(params)
		if err != nil {
			mlog.Warn(context.TODO(), "Init access logger failed", mlog.Err(err))
		}
		_globalL = logger
		info.ClusterPrefix.Store(params.CommonCfg.ClusterPrefix.GetValue())
		mlog.Info(context.TODO(), "Init access logger success")
	})
}

func initFormatter(logCfg *paramtable.AccessLogConfig) (*FormatterManger, error) {
	formatterManger := NewFormatterManger()
	formatMap := make(map[string]string)   // fommatter name -> formatter format
	methodMap := make(map[string][]string) // fommatter name -> formatter owner method
	for key, value := range logCfg.Formatter.GetValue() {
		formatterName, option, err := parseConfigKey(key)
		if err != nil {
			return nil, err
		}

		switch option {
		case fomaterkey:
			formatMap[formatterName] = value
		case methodKey:
			methodMap[formatterName] = paramtable.ParseAsStings(value)
		}
	}

	for name, format := range formatMap {
		formatterManger.Add(name, format)
		if methods, ok := methodMap[name]; ok {
			formatterManger.SetMethod(name, methods...)
		}
	}

	return formatterManger, nil
}

// initAccessLogger initializes a zap access logger for proxy
func initWriter(logCfg *paramtable.AccessLogConfig, minioCfg *paramtable.MinioConfig) (io.Writer, error) {
	if len(logCfg.Filename.GetValue()) > 0 {
		lg, err := NewRotateWriter(logCfg, minioCfg)
		if err != nil {
			return nil, err
		}

		if logCfg.CacheSize.GetAsInt() > 0 {
			clg := NewCacheWriterWithCloser(lg, lg, logCfg.CacheSize.GetAsInt(), logCfg.CacheFlushInterval.GetAsDuration(time.Second))
			return clg, nil
		}
		return lg, nil
	}

	// wirte to stdout when filename = ""
	if logCfg.CacheSize.GetAsInt() > 0 {
		lg := NewCacheWriter(os.Stdout, logCfg.CacheSize.GetAsInt(), logCfg.CacheFlushInterval.GetAsDuration(time.Second))
		return lg, nil
	}

	return os.Stdout, nil
}
