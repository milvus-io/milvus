package walview

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

type headerOnlyTestCipher struct {
	decryptCalls int
}

type headerOnlyTestEncryptor struct{}

func (headerOnlyTestEncryptor) Encrypt(plain []byte) ([]byte, error) {
	out := make([]byte, len(plain))
	for i, b := range plain {
		out[i] = b ^ 0x5a
	}
	return out, nil
}

func (c *headerOnlyTestCipher) Init(map[string]string) error {
	return nil
}

func (c *headerOnlyTestCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	return headerOnlyTestEncryptor{}, []byte("safe-key"), nil
}

func (c *headerOnlyTestCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
	c.decryptCalls++
	return nil, errors.New("decryptor must not be called for header-only inspection")
}

func (c *headerOnlyTestCipher) GetUnsafeKey(ezID, collectionID int64) []byte {
	return nil
}

func TestForEachInsertAssignmentSkipsEncryptedBodyDecryption(t *testing.T) {
	if os.Getenv("MILVUS_TEST_WALVIEW_HEADER_ONLY_CIPHER") == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestForEachInsertAssignmentSkipsEncryptedBodyDecryption$", "-test.v") // #nosec G204 -- Re-exec current test binary with fixed filter.
		cmd.Env = append(os.Environ(), "MILVUS_TEST_WALVIEW_HEADER_ONLY_CIPHER=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		return
	}

	cipher := &headerOnlyTestCipher{}
	message.RegisterCipher(cipher)
	encryptForTest := func(msg message.MutableMessage) message.MutableMessage {
		enc, err := message.EncryptMutableMessageForWAL(msg, 1, 100)
		require.NoError(t, err)
		require.True(t, message.HasCipherHeader(enc))
		return enc
	}

	insertV1 := message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{
			CollectionId: 100,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{PartitionId: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 101}},
			},
		}).
		WithBody(&msgpb.InsertRequest{CollectionID: 100, NumRows: 1}).
		MustBuildMutable()

	version := int32(1)
	insertV2 := message.NewInsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId:  100,
			SchemaVersion: &version,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{PartitionId: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 102}},
				{PartitionId: 2, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 103}},
			},
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			},
		}).
		MustBuildMutable()

	upsertV2 := message.NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.UpsertMessageHeader{
			CollectionId:  100,
			SchemaVersion: &version,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{PartitionId: 3, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 104}},
			},
		}).
		WithBody(&message.UpsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3}}}},
			},
		}).
		MustBuildMutable()

	// Encrypt all three messages using a cipher whose GetDecryptor fails if invoked.
	encV1 := encryptForTest(insertV1).WithTimeTick(11).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(11))
	encV2 := encryptForTest(insertV2).WithTimeTick(12).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(12))
	encUpsert := encryptForTest(upsertV2).WithTimeTick(13).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(13))

	begin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(message.TxnContext{TxnID: 1}).
		WithTimeTick(14).
		WithLastConfirmedUseMessageID().
		IntoImmutableMessage(rmq.NewRmqID(14))
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{BodyCnt: 1}).
		WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(message.TxnContext{TxnID: 1}).
		WithTimeTick(15).
		WithLastConfirmedUseMessageID().
		IntoImmutableMessage(rmq.NewRmqID(15))
	txnBody := encryptForTest(insertV2).
		WithTxnContext(message.TxnContext{TxnID: 1}).
		WithTimeTick(14).
		WithLastConfirmedUseMessageID().
		IntoImmutableMessage(rmq.NewRmqID(16))
	txn, err := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).
		Add(txnBody).
		Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)

	type gotEntry struct {
		segID    int64
		timeTick uint64
	}
	var got []gotEntry
	for _, msg := range []message.ImmutableMessage{encV1, encV2, encUpsert, txn} {
		require.NoError(t, ForEachInsertAssignment(msg, func(assignment *messagespb.PartitionSegmentAssignment, timeTick uint64) error {
			got = append(got, gotEntry{
				segID:    assignment.GetSegmentAssignment().GetSegmentId(),
				timeTick: timeTick,
			})
			return nil
		}))
	}

	require.Equal(t, []gotEntry{
		{segID: 101, timeTick: 11},
		{segID: 102, timeTick: 12},
		{segID: 103, timeTick: 12},
		{segID: 104, timeTick: 13},
		{segID: 102, timeTick: 15},
		{segID: 103, timeTick: 15},
	}, got)
	require.Zero(t, cipher.decryptCalls, "ForEachInsertAssignment must not decrypt message bodies")
}
