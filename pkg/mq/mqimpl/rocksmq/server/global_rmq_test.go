// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License.

package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
)

func Test_InitRocksMQ(t *testing.T) {
	rmqPath := t.TempDir() + "/rdb_data_global"
	err := InitRocksMQ(rmqPath)
	defer Rmq.stopRetention()
	assert.NoError(t, err)
	defer CloseRocksMQ()

	topicName := "topic_register"
	err = Rmq.CreateTopic(topicName)
	assert.NoError(t, err)
	groupName := "group_register"
	_ = Rmq.DestroyConsumerGroup(topicName, groupName)
	err = Rmq.CreateConsumerGroup(topicName, groupName)
	assert.NoError(t, err)

	consumer := &Consumer{
		Topic:     topicName,
		GroupName: groupName,
		MsgMutex:  make(chan struct{}),
	}
	Rmq.RegisterConsumer(consumer)
}

func Test_InitRocksMQError(t *testing.T) {
	CloseRocksMQ()
	dir := t.TempDir()
	dummyPath := filepath.Join(dir, "dummy")
	f, err := os.Create(dummyPath)
	assert.NoError(t, err)
	assert.NoError(t, f.Close())

	err = InitRocksMQ(dummyPath)
	assert.Error(t, err)
	assert.Nil(t, Rmq)

	// A transient initialization failure must not poison later retries.
	validPath := filepath.Join(dir, "rdb_retry")
	assert.NoError(t, InitRocksMQ(validPath))
	assert.NotNil(t, Rmq)
	assert.NoError(t, InitRocksMQ(validPath))
	CloseRocksMQ()
	assert.Nil(t, Rmq)
}
