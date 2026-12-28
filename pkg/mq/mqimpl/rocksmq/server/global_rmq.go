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

// Rmq is global rocksmq instance.
var (
	Rmq   *rocksmq
	rmqMu sync.Mutex
)

// InitRocksMQ initializes the global rocksmq single instance.
// Only a successful initialization is cached so transient failures can be retried.
func InitRocksMQ(path string) error {
	rmqMu.Lock()
	defer rmqMu.Unlock()
	if Rmq != nil {
		return nil
	}

	mlog.Debug(context.TODO(), "initializing global rmq", mlog.String("path", path))
	fi, err := os.Stat(path)
	if os.IsNotExist(err) {
		if err = os.MkdirAll(path, os.ModePerm); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if !fi.IsDir() {
		return merr.WrapErrServiceInternal("can't create a directory because there exists a file with the same name")
	}

	rmq, err := NewRocksMQ(path)
	if err != nil {
		return err
	}
	Rmq = rmq
	return nil
}

// CloseRocksMQ is used to close global rocksmq.
func CloseRocksMQ() {
	rmqMu.Lock()
	defer rmqMu.Unlock()

	mlog.Debug(context.TODO(), "Close Rocksmq!")
	if Rmq != nil {
		if Rmq.store != nil {
			Rmq.Close()
		}
		Rmq = nil
	}
}
