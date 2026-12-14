// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package config

import (
	"slices"
	"strings"
	"sync"
)

type EventDispatcher struct {
	mut       sync.RWMutex
	registry  map[string][]EventHandler
	keyPrefix []string
}

func NewEventDispatcher() *EventDispatcher {
	return &EventDispatcher{
		registry:  make(map[string][]EventHandler),
		keyPrefix: make([]string, 0),
	}
}

func (ed *EventDispatcher) Get(key string) []EventHandler {
	ed.mut.RLock()
	defer ed.mut.RUnlock()
	return slices.Clone(ed.registry[formatKey(key)])
}

func (ed *EventDispatcher) Dispatch(event *Event) {
	realKey := formatKey(event.Key)
	ed.mut.RLock()
	hs := append([]EventHandler(nil), ed.registry[realKey]...)
	// Dispatch prefix handlers in addition to exact-key handlers.
	for _, v := range ed.keyPrefix {
		if strings.HasPrefix(realKey, v) {
			if _, exist := ed.registry[v]; exist {
				hs = append(hs, ed.registry[v]...)
			}
		}
	}
	// OnEvent may call back into Register/Unregister, which need ed.mut.Lock,
	// so it has to run after the read lock is released.
	ed.mut.RUnlock()
	for _, h := range hs {
		h.OnEvent(event)
	}
}

// register a handler to watch specific config changed
func (ed *EventDispatcher) Register(key string, handler EventHandler) {
	ed.mut.Lock()
	defer ed.mut.Unlock()
	key = formatKey(key)
	v, ok := ed.registry[key]
	if ok {
		ed.registry[key] = append(v, handler)
	} else {
		ed.registry[key] = []EventHandler{handler}
	}
}

// register a handler to watch specific config changed
func (ed *EventDispatcher) RegisterForKeyPrefix(keyPrefix string, handler EventHandler) {
	ed.mut.Lock()
	defer ed.mut.Unlock()
	keyPrefix = formatKey(keyPrefix)
	v, ok := ed.registry[keyPrefix]
	if ok {
		ed.registry[keyPrefix] = append(v, handler)
	} else {
		ed.registry[keyPrefix] = []EventHandler{handler}
	}
	ed.keyPrefix = append(ed.keyPrefix, keyPrefix)
}

// Unregister removes the handler from future dispatch snapshots. A dispatch
// that already copied the handler may still invoke it.
func (ed *EventDispatcher) Unregister(key string, handler EventHandler) {
	ed.mut.Lock()
	defer ed.mut.Unlock()
	key = formatKey(key)
	v, ok := ed.registry[key]
	if !ok {
		return
	}
	newGroup := make([]EventHandler, 0)
	for _, eh := range v {
		if eh.GetIdentifier() == handler.GetIdentifier() {
			continue
		}
		newGroup = append(newGroup, eh)
	}
	ed.registry[key] = newGroup
}

func (ed *EventDispatcher) Clean() {
	ed.mut.Lock()
	defer ed.mut.Unlock()

	ed.registry = make(map[string][]EventHandler)
}
