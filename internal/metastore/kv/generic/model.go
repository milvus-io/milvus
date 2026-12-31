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

package generic

import (
	"context"
	"path"
	"reflect"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// This file is the generic layer of the catalog: how an UpdateAction on a
// value of a registered metastore.ModelType becomes KV ops, and stored
// values become values again. The type's layout builds every key
// (metastore.ModelType.RecordKey, PrefixKey) and classifies every key read
// (MatchKey). Nothing here is per type.

// checkType rejects a type RegisterModelType did not return.
func checkType(t *metastore.ModelType) error {
	if !t.Registered() {
		return merr.WrapErrServiceInternalMsg("catalog: unregistered model type %v", t)
	}
	return nil
}

// coordinateOf returns the coordinate of v, a value of t's Go type, and
// rejects a nil pointer.
func coordinateOf(t *metastore.ModelType, v any) ([]string, error) {
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
		return nil, merr.WrapErrServiceInternalMsg("catalog: nil %s value", t.Layout)
	}
	return t.Coordinate(v), nil
}

// applyAction records action into b. Its entry is a value of a registered
// model type or a Subtree; any other entry is a caller programming error.
//
// revisioned tells that the backend reports revisions, which an
// UnchangedSince condition needs.
func applyAction(b *txn.Builder, action metastore.UpdateAction, revisioned bool) error {
	if s, ok := action.Entry.(metastore.Subtree); ok {
		return applySubtree(b, action, s)
	}
	if t, ok := metastore.ModelTypeOf(action.Entry); ok {
		return applyValue(b, action, t, action.Entry, revisioned)
	}
	return merr.WrapErrServiceInternalMsg("catalog cannot apply entry %T", action.Entry)
}

// applyValue records one action on v, a value of t, into b. The action
// decides how to write (save or delete one record); the type supplies the
// coordinate and, for a save, the encoded value.
func applyValue(b *txn.Builder, action metastore.UpdateAction, t *metastore.ModelType, v any, revisioned bool) error {
	coord, err := coordinateOf(t, v)
	if err != nil {
		return err
	}
	key, err := t.RecordKey(coord)
	if err != nil {
		return err
	}
	switch action.Type {
	case metastore.ActionAdd, metastore.ActionUpdate:
		value, err := t.Marshal(v)
		if err != nil {
			return merr.Wrapf(err, "marshal %s %q", t.Layout, key)
		}
		b.Save(key, string(value))
	case metastore.ActionDelete:
		b.Remove(key)
	default:
		return merr.WrapErrServiceInternalMsg("catalog: unsupported action type %v on %s", action.Type, t.Layout)
	}
	return applyCondition(b, action, t, key, revisioned)
}

// applyCondition records the predicates of action's condition on key, the
// action's own record. A condition the action does not accept is a
// programming error.
func applyCondition(b *txn.Builder, action metastore.UpdateAction, t *metastore.ModelType, key string, revisioned bool) error {
	c := action.Cond
	switch {
	case c.Kind == metastore.CondNone:
		return nil
	case c.Kind == metastore.CondNotExist && action.Type == metastore.ActionAdd:
		b.Require(predicates.KeyNotExist(key))
		return nil
	case c.Kind == metastore.CondUnchangedSince && action.Type != metastore.ActionAdd:
		switch {
		case !revisioned:
			return merr.Wrap(merr.ErrServiceUnimplemented, "meta kv backend reports no revision to guard a write with")
		case c.Revision <= 0:
			return merr.WrapErrServiceInternalMsg("catalog: UnchangedSince needs a positive revision, got %d", c.Revision)
		}
		// a record deleted after the read has changed: the revision
		// compare alone passes for a missing key
		b.Require(predicates.KeyExist(key), predicates.UnchangedSince(key, int64(c.Revision)))
		return nil
	case c.Kind == metastore.CondEqual && action.Type != metastore.ActionAdd:
		expected, err := expectedValue(t, key, c.Value)
		if err != nil {
			return err
		}
		// a missing key fails a value compare on etcd and TiKV
		b.Require(predicates.ValueEqual(key, expected))
		return nil
	}
	return merr.WrapErrServiceInternalMsg("catalog: condition %v is not accepted by action type %v on %s",
		c.Kind, action.Type, t.Layout)
}

// expectedValue encodes v, the value of an Equals condition on the record
// of t at key. v must be a value of t naming the same record.
func expectedValue(t *metastore.ModelType, key string, v any) (string, error) {
	if vt, ok := metastore.ModelTypeOf(v); !ok || vt != t {
		return "", merr.WrapErrServiceInternalMsg("catalog: an Equals condition on %s takes a value of it, got %T", t.Layout, v)
	}
	coord, err := coordinateOf(t, v)
	if err != nil {
		return "", err
	}
	if vkey, err := t.RecordKey(coord); err != nil || vkey != key {
		return "", merr.WrapErrServiceInternalMsg("catalog: an Equals condition on %s names another record %q", key, coord)
	}
	value, err := t.Marshal(v)
	if err != nil {
		return "", merr.Wrapf(err, "marshal %s %q", t.Layout, key)
	}
	return string(value), nil
}

// applySubtree records the delete of every record of s.Type under
// s.Coordinate, a prefix of at least one component. It takes no condition:
// a store keeps no revision for a prefix.
func applySubtree(b *txn.Builder, action metastore.UpdateAction, s metastore.Subtree) error {
	if err := checkType(s.Type); err != nil {
		return err
	}
	switch {
	case action.Type != metastore.ActionDelete:
		return merr.WrapErrServiceInternalMsg("catalog: unsupported action type %v on a %s subtree", action.Type, s.Type.Layout)
	case action.Cond.Kind != metastore.CondNone:
		return merr.WrapErrServiceInternalMsg("catalog: a %s subtree delete takes no condition", s.Type.Layout)
	case len(s.Coordinate) == 0:
		return merr.WrapErrServiceInternalMsg("catalog: a %s subtree delete needs a prefix", s.Type.Layout)
	}
	prefix, err := s.Type.PrefixKey(s.Coordinate)
	if err != nil {
		return err
	}
	b.RemovePrefix(prefix)
	return nil
}

// Get loads the record of type t at coordinate and decodes it. A missing record
// is MetaKv.Load's merr.ErrIoKeyNotFound.
func (kc *Catalog) Get(ctx context.Context, t *metastore.ModelType, coordinate []string) (any, metastore.Revision, error) {
	if err := checkType(t); err != nil {
		return nil, 0, err
	}
	key, err := t.RecordKey(coordinate)
	if err != nil {
		return nil, 0, err
	}
	var value string
	var revision int64
	if loader, ok := kc.MetaKv.(revisionLoader); ok {
		value, revision, err = loader.LoadWithRevision(ctx, key)
	} else {
		value, err = kc.MetaKv.Load(ctx, key)
	}
	if err != nil {
		return nil, 0, err
	}
	v, err := decodeRecord(kc.metaRootpath, t, key, coordinate, []byte(value))
	if err != nil {
		return nil, 0, err
	}
	return v, metastore.Revision(revision), nil
}

// List implements metastore.GenericCatalog.List. With the pageScanner
// capability, an unpaged, unpinned List restarts on the latest snapshot when
// the backend compacts its snapshot; after maxListAttempts it walks without a
// snapshot and returns revision 0, as a recovery reload did before snapshots,
// rather than fail. A paged or pinned one reports kv.ErrCompacted. Without the
// capability List walks with WalkWithPrefix, skipping to the cursor (each
// page re-reads the prefix up to it), and returns revision 0.
func (kc *Catalog) List(ctx context.Context, t *metastore.ModelType, coordinate []string, opts metastore.ListOptions) (metastore.ListResult, error) {
	if err := checkType(t); err != nil {
		return metastore.ListResult{}, err
	}
	keyPrefix, err := t.PrefixKey(coordinate)
	if err != nil {
		return metastore.ListResult{}, err
	}
	switch {
	case opts.Limit < 0:
		return metastore.ListResult{}, merr.WrapErrServiceInternalMsg("catalog: negative list limit %d", opts.Limit)
	case opts.After != "" && !strings.HasPrefix(opts.After, keyPrefix):
		return metastore.ListResult{}, merr.WrapErrServiceInternalMsg(
			"catalog: list cursor %q is outside the list prefix %q", opts.After, keyPrefix)
	}
	l := lister{kc: kc, typ: t, opts: opts, prefix: keyPrefix}
	scanner, ok := kc.MetaKv.(pageScanner)
	if !ok {
		if opts.Revision != 0 {
			return metastore.ListResult{}, merr.Wrap(merr.ErrServiceUnimplemented,
				"meta kv backend cannot read at a revision")
		}
		return l.walk(ctx)
	}
	for attempt := 1; ; attempt++ {
		res, err := l.scan(ctx, scanner)
		switch {
		case err == nil:
			return res, nil
		case !errors.Is(err, kv.ErrCompacted):
			return metastore.ListResult{}, err
		case opts.Limit != 0 || opts.Revision != 0:
			return metastore.ListResult{}, err
		case attempt >= maxListAttempts:
			return l.walk(ctx)
		}
	}
}

// lister runs one List.
type lister struct {
	kc     *Catalog
	typ    *metastore.ModelType
	opts   metastore.ListOptions
	prefix string
}

// visit decodes the record stored under key and adds it to res when it
// matches. A key of another kind under the walked prefix is skipped; a
// malformed one fails the list like a record that does not decode.
func (l *lister) visit(ctx context.Context, res *metastore.ListResult, key string, value []byte) error {
	if !strings.HasPrefix(key, l.prefix) {
		// The backend's keys do not carry the catalog's root path: a
		// misconfigured catalog would otherwise skip every record.
		return merr.WrapErrServiceInternalMsg("catalog: walk of %q under root %q returned key %q outside it",
			l.prefix, l.kc.metaRootpath, key)
	}
	coord, match := l.typ.MatchKey(key)
	if match == metastore.KeyOther {
		return nil
	}
	var v any
	var err error
	if match == metastore.KeyMalformed {
		err = malformedKey(l.kc.metaRootpath, l.typ, key)
		if l.typ.SkipMalformedKeys {
			mlog.Warn(ctx, "catalog: skip a key that is not a record", mlog.String("type", l.typ.Layout), mlog.Err(err))
			return nil
		}
	} else {
		v, err = decodeRecord(l.kc.metaRootpath, l.typ, key, coord, value)
	}
	if err != nil && l.typ.SkipUndecodable {
		mlog.Warn(ctx, "catalog: skip a record that does not decode",
			mlog.String("type", l.typ.Layout), mlog.Err(err))
		return nil
	}
	if err != nil {
		return err
	}
	if l.opts.Filter == nil || l.opts.Filter(v) {
		res.Values = append(res.Values, v)
	}
	return nil
}

// full reports whether res holds a whole page.
func (l *lister) full(res *metastore.ListResult) bool {
	return l.opts.Limit > 0 && len(res.Values) == l.opts.Limit
}

// scan reads pages from the cursor at one revision until the list or the
// page is complete. A read stops at most one record past the page, which
// tells whether a next page exists.
func (l *lister) scan(ctx context.Context, scanner pageScanner) (metastore.ListResult, error) {
	res := metastore.ListResult{Revision: l.opts.Revision}
	after := l.opts.After
	for {
		// The read size is the catalog's paginationSize
		// (MetaStoreCfg.PaginationSize, 0: no limit), as for every other
		// catalog walk; a page reads at most one record past its last match.
		// A filter can reject any number of records, so only an unfiltered
		// page shrinks the read to its limit.
		size := l.kc.paginationSize
		if want := l.opts.Limit - len(res.Values) + 1; l.opts.Limit > 0 && l.opts.Filter == nil && (size <= 0 || want < size) {
			size = want
		}
		var last, pageEnd string
		rest := false // a record follows the page's last match
		rev, more, err := scanner.WalkPrefixPage(ctx, l.prefix, after, size, int64(res.Revision), func(k, value []byte) error {
			key := string(k)
			last = key
			if l.full(&res) {
				rest = true
				return nil
			}
			pageEnd = key
			return l.visit(ctx, &res, key, value)
		})
		if err != nil {
			return metastore.ListResult{}, err
		}
		if res.Revision == 0 {
			res.Revision = metastore.Revision(rev)
		}
		switch {
		case l.full(&res):
			if rest || more {
				res.Next = pageEnd
			}
			return res, nil
		case !more || last == "":
			return res, nil
		}
		after = last
	}
}

// errPageFull stops a fallback walk after the record following a full page.
var errPageFull = errors.New("catalog: page full")

// walk lists without the pageScanner capability: one WalkWithPrefix,
// skipping the records up to the cursor and stopping after a full page. It
// reads no snapshot and returns revision 0.
func (l *lister) walk(ctx context.Context) (metastore.ListResult, error) {
	var res metastore.ListResult
	var pageEnd string
	root := rootPrefix(l.kc.metaRootpath)
	err := l.kc.MetaKv.WalkWithPrefix(ctx, l.prefix, l.kc.paginationSize, func(k, value []byte) error {
		key := strings.TrimPrefix(string(k), root)
		switch {
		case key <= l.opts.After:
			return nil
		case l.full(&res):
			res.Next = pageEnd
			return errPageFull
		}
		pageEnd = key
		return l.visit(ctx, &res, key, value)
	})
	if err != nil && !errors.Is(err, errPageFull) {
		return metastore.ListResult{}, err
	}
	return res, nil
}

// malformedKey is the error of a key under t's directory that is a record
// of no registered type, naming the absolute key under root.
func malformedKey(root string, t *metastore.ModelType, key string) error {
	return merr.WrapErrDataIntegrityMsg("catalog: key %s is not a %s record", path.Join(root, key), t.Layout)
}

// decodeRecord decodes the record of t stored under key, at coordinate,
// and, when t sets CheckCoordinate, checks that the record agrees with its
// key, so a value written under the wrong key fails closed instead of being
// served under a foreign identity. Errors name the absolute key under root,
// so an operator facing a fail-closed startup can find and remove the
// record.
func decodeRecord(root string, t *metastore.ModelType, key string, coordinate []string, value []byte) (any, error) {
	v, err := t.Unmarshal(coordinate, value)
	if err != nil {
		return nil, merr.Wrapf(err, "decode %s at key %s", t.Layout, path.Join(root, key))
	}
	if reflect.TypeOf(v) != t.GoType {
		return nil, merr.WrapErrServiceInternalMsg("catalog: %s Unmarshal returned %T, want %v", t.Layout, v, t.GoType)
	}
	if !t.CheckCoordinate {
		return v, nil
	}
	got, err := coordinateOf(t, v)
	if err != nil {
		return nil, merr.Wrapf(err, "decode %s at key %s", t.Layout, path.Join(root, key))
	}
	if !slices.Equal(got, coordinate) {
		return nil, merr.WrapErrDataIntegrityMsg("catalog: %s record at key %s decodes to coordinate %q",
			t.Layout, path.Join(root, key), got)
	}
	return v, nil
}
