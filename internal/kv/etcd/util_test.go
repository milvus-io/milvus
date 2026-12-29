package etcdkv

import (
	"context"
	stderrors "errors"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type EtcdKVUtilSuite struct {
	suite.Suite
}

func (s *EtcdKVUtilSuite) TestParsePredicates() {
	type testCase struct {
		tag           string
		input         []predicates.Predicate
		expectSucceed bool
	}

	badPredicate := predicates.NewMockPredicate(s.T())
	badPredicate.EXPECT().Key().Return("a")
	badPredicate.EXPECT().Target().Return(0)
	badRevisionPredicate := predicates.NewMockPredicate(s.T())
	badRevisionPredicate.EXPECT().Key().Return("a")
	badRevisionPredicate.EXPECT().Target().Return(predicates.PredTargetUnchangedSince)
	badRevisionPredicate.EXPECT().TargetValue().Return("7")

	cases := []testCase{
		{tag: "normal_value_equal", input: []predicates.Predicate{predicates.ValueEqual("a", "b")}, expectSucceed: true},
		{tag: "key_not_exist", input: []predicates.Predicate{predicates.KeyNotExist("a")}, expectSucceed: true},
		{tag: "key_exist", input: []predicates.Predicate{predicates.KeyExist("a")}, expectSucceed: true},
		{tag: "unchanged_since", input: []predicates.Predicate{predicates.UnchangedSince("a", 7)}, expectSucceed: true},
		{tag: "unchanged_since_bad_revision", input: []predicates.Predicate{badRevisionPredicate}, expectSucceed: false},
		{tag: "empty_input", input: nil, expectSucceed: true},
		{tag: "bad_predicates", input: []predicates.Predicate{badPredicate}, expectSucceed: false},
	}

	for _, tc := range cases {
		s.Run(tc.tag, func() {
			result, err := parsePredicates("", tc.input...)
			if tc.expectSucceed {
				s.NoError(err)
				s.Equal(len(tc.input), len(result))
			} else {
				s.Error(err)
			}
		})
	}
}

func (s *EtcdKVUtilSuite) TestParseKeyNotExistPredicate() {
	result, err := parsePredicates("root", predicates.KeyNotExist("a"))
	s.Require().NoError(err)
	s.Require().Len(result, 1)
	expected := clientv3.Compare(clientv3.CreateRevision(util.GetPath("root", "a")), "=", 0)
	s.Equal(expected, result[0])
}

func (s *EtcdKVUtilSuite) TestParseRevisionPredicates() {
	result, err := parsePredicates("root", predicates.KeyExist("a"), predicates.UnchangedSince("a", 7))
	s.Require().NoError(err)
	s.Require().Len(result, 2)
	s.Equal(clientv3.Compare(clientv3.CreateRevision(util.GetPath("root", "a")), ">", 0), result[0])
	s.Equal(clientv3.Compare(clientv3.ModRevision(util.GetPath("root", "a")), "<", 8), result[1])
}

func (s *EtcdKVUtilSuite) TestGetContextWithTimeout() {
	s.Run("remove_auth_from_metadata", func() {
		// Create a parent context with metadata including auth information
		parentMD := metadata.New(map[string]string{
			strings.ToLower(util.HeaderAuthorize): "test-auth-token",
			strings.ToLower(util.HeaderToken):     "test-token",
			"other-key":                           "other-value",
			"tenant-id":                           "test-tenant",
		})
		parentCtx := metadata.NewIncomingContext(context.Background(), parentMD)

		// Call getContextWithTimeout
		newCtx, cancel := getContextWithTimeout(parentCtx, 5*time.Second)
		defer cancel()

		// Verify that the new context's metadata does not contain auth information
		newMD, ok := metadata.FromIncomingContext(newCtx)
		s.True(ok, "new context should have metadata")

		// Auth keys should be removed
		authValues := newMD.Get(strings.ToLower(util.HeaderAuthorize))
		s.Empty(authValues, "authorization should be removed from new context")

		tokenValues := newMD.Get(strings.ToLower(util.HeaderToken))
		s.Empty(tokenValues, "token should be removed from new context")

		// Other keys should be preserved
		otherValues := newMD.Get("other-key")
		s.Equal([]string{"other-value"}, otherValues, "other metadata should be preserved")

		tenantValues := newMD.Get("tenant-id")
		s.Equal([]string{"test-tenant"}, tenantValues, "tenant-id should be preserved")

		// Verify that the parent context's metadata is not affected
		parentMDAfter, ok := metadata.FromIncomingContext(parentCtx)
		s.True(ok, "parent context should still have metadata")

		parentAuthValues := parentMDAfter.Get(strings.ToLower(util.HeaderAuthorize))
		s.Equal([]string{"test-auth-token"}, parentAuthValues, "parent context auth should not be modified")

		parentTokenValues := parentMDAfter.Get(strings.ToLower(util.HeaderToken))
		s.Equal([]string{"test-token"}, parentTokenValues, "parent context token should not be modified")
	})

	s.Run("context_without_metadata", func() {
		// Create a context without metadata
		parentCtx := context.Background()

		// Call getContextWithTimeout
		newCtx, cancel := getContextWithTimeout(parentCtx, 5*time.Second)
		defer cancel()

		// Verify that the new context is created successfully
		s.NotNil(newCtx)

		// Verify timeout is set
		deadline, ok := newCtx.Deadline()
		s.True(ok, "new context should have deadline")
		s.True(time.Until(deadline) <= 5*time.Second, "deadline should be within 5 seconds")
	})

	s.Run("context_with_only_auth_metadata", func() {
		// Create a context with only auth metadata
		parentMD := metadata.New(map[string]string{
			strings.ToLower(util.HeaderAuthorize): "test-auth-token",
			strings.ToLower(util.HeaderToken):     "test-token",
		})
		parentCtx := metadata.NewIncomingContext(context.Background(), parentMD)

		// Call getContextWithTimeout
		newCtx, cancel := getContextWithTimeout(parentCtx, 5*time.Second)
		defer cancel()

		// Verify that the new context's metadata is empty
		newMD, ok := metadata.FromIncomingContext(newCtx)
		s.True(ok, "new context should have metadata")
		s.Empty(newMD.Get(strings.ToLower(util.HeaderAuthorize)), "authorization should be removed")
		s.Empty(newMD.Get(strings.ToLower(util.HeaderToken)), "token should be removed")
	})

	s.Run("verify_timeout_works", func() {
		// Create a context with metadata
		parentMD := metadata.New(map[string]string{
			"test-key": "test-value",
		})
		parentCtx := metadata.NewIncomingContext(context.Background(), parentMD)

		// Call getContextWithTimeout with a very short timeout
		timeout := 100 * time.Millisecond
		newCtx, cancel := getContextWithTimeout(parentCtx, timeout)
		defer cancel()

		// Verify deadline is set correctly
		deadline, ok := newCtx.Deadline()
		s.True(ok, "context should have deadline")
		s.True(time.Until(deadline) <= timeout, "deadline should be within timeout duration")

		// Wait for timeout
		<-newCtx.Done()
		s.ErrorIs(newCtx.Err(), context.DeadlineExceeded, "context should be canceled due to timeout")
	})
}

func (s *EtcdKVUtilSuite) TestMarkRequestTooLarge() {
	s.Run("server-side ErrRequestTooLarge", func() {
		raw := rpctypes.ErrRequestTooLarge
		wrapped := markRequestTooLarge(raw, merr.WrapErrIoFailed("k", raw))
		s.True(errors.Is(wrapped, rpctypes.ErrRequestTooLarge))
		s.True(stderrors.Is(wrapped, rpctypes.ErrRequestTooLarge))
		s.True(errors.Is(wrapped, merr.ErrIoFailed))
	})

	s.Run("client-side gRPC MaxCallSendMsgSize rejection", func() {
		raw := status.Error(codes.ResourceExhausted, "grpc: trying to send message larger than max (2097200 vs. 2097152)")
		wrappedPut := markRequestTooLarge(raw, merr.WrapErrIoFailed("k", raw))
		s.True(errors.Is(wrappedPut, rpctypes.ErrRequestTooLarge))
		s.True(stderrors.Is(wrappedPut, rpctypes.ErrRequestTooLarge))
		s.True(errors.Is(wrappedPut, merr.ErrIoFailed))

		wrappedTxn := markRequestTooLarge(raw, merr.WrapErrIoFailedErr(raw, "execute etcd txn failed"))
		s.True(errors.Is(wrappedTxn, rpctypes.ErrRequestTooLarge))
		s.True(stderrors.Is(wrappedTxn, rpctypes.ErrRequestTooLarge))
		s.True(errors.Is(wrappedTxn, merr.ErrIoFailed))

		wrappedCause := errors.Wrap(raw, "wrapped clientv3 call")
		wrappedNested := markRequestTooLarge(wrappedCause, merr.WrapErrIoFailedErr(wrappedCause, "execute etcd txn failed"))
		s.True(errors.Is(wrappedNested, rpctypes.ErrRequestTooLarge))
		s.True(stderrors.Is(wrappedNested, rpctypes.ErrRequestTooLarge))
	})

	s.Run("other ResourceExhausted and transient errors are not marked", func() {
		cases := []error{
			rpctypes.ErrTooManyRequests,
			rpctypes.ErrNoSpace,
			status.Error(codes.ResourceExhausted, "etcdserver: mvcc: database space exceeded"),
			status.Error(codes.ResourceExhausted, "rate limit exceeded"),
			status.Error(codes.Unavailable, "connection closed"),
			context.DeadlineExceeded,
		}
		for _, raw := range cases {
			wrapped := markRequestTooLarge(raw, merr.WrapErrIoFailedErr(raw, "execute etcd txn failed"))
			s.False(errors.Is(wrapped, rpctypes.ErrRequestTooLarge), "unexpected ErrRequestTooLarge mark for %v", raw)
			s.False(stderrors.Is(wrapped, rpctypes.ErrRequestTooLarge), "unexpected stdlib ErrRequestTooLarge mark for %v", raw)
		}
	})
}

func TestEtcdKVUtil(t *testing.T) {
	suite.Run(t, new(EtcdKVUtilSuite))
}
