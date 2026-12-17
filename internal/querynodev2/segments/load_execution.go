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

package segments

// A caller already holding a LoadPool slot executes directly; legacy callers
// submit to the same pool. This choice is explicit throughout the load chain.
type loadTaskExecutor func(func() (any, error)) (any, error)

func submitLoadTask(task func() (any, error)) (any, error) {
	return GetLoadPool().Submit(task).Await()
}

func executeLoadTask(task func() (any, error)) (any, error) {
	return task()
}
