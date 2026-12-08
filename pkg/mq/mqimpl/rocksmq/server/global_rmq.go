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

package server

import (
	"context"
	"os"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Rmq is global rocksmq instance that will be initialized only once
var Rmq *rocksmq

// Each WAL opener observes the result of the same initialization attempt.
var (
	once    sync.Once
	initErr error
)

// InitRocksMQ init global rocksmq single instance
func InitRocksMQ(path string) error {
	once.Do(func() {
		mlog.Debug(context.TODO(), "initializing global rmq", mlog.String("path", path))
		var fi os.FileInfo
		fi, initErr = os.Stat(path)
		if os.IsNotExist(initErr) {
			initErr = os.MkdirAll(path, os.ModePerm)
			if initErr != nil {
				return
			}
		} else if initErr != nil {
			return
		} else if !fi.IsDir() {
			initErr = merr.WrapErrServiceInternal("can't create a directory because there exists a file with the same name")
			return
		}
		Rmq, initErr = NewRocksMQ(path)
	})
	return initErr
}

// CloseRocksMQ is used to close global rocksmq
func CloseRocksMQ() {
	mlog.Debug(context.TODO(), "Close Rocksmq!")
	if Rmq != nil && Rmq.store != nil {
		Rmq.Close()
	}
}
