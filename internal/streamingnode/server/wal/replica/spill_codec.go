package replica

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var spillCRC = crc32.MakeTable(crc32.Castagnoli)

// Store the original wire bytes, including framed and encrypted payloads.
// Properties and backend IDs are opaque strings, not necessarily UTF-8.
func appendRecord(dst []byte, msg message.ImmutableMessage) []byte {
	wire := msg.IntoImmutableMessageProto()
	dst = protowire.AppendVarint(dst, uint64(wire.Id.WALName))
	dst = protowire.AppendString(dst, wire.Id.Id)
	dst = protowire.AppendVarint(dst, uint64(len(wire.Properties)))
	for key, value := range wire.Properties {
		dst = protowire.AppendString(dst, key)
		dst = protowire.AppendString(dst, value)
	}
	return protowire.AppendBytes(dst, wire.Payload)
}

// MessageClass describes the effects of one atomic record. An Upsert or
// transaction can contribute to more than one class.
type MessageClass uint8

const (
	MessageClassVChannelDDL MessageClass = 1 << iota
	MessageClassCreateSegment
	MessageClassInsert
	MessageClassDelete
	MessageClassOther
)

func classifyBatch(batch []message.ImmutableMessage) []MessageClass {
	classes := make([]MessageClass, len(batch))
	for i, m := range batch {
		classes[i] = classifyMessage(m)
	}
	return classes
}

func messageClassAt(msgs []message.ImmutableMessage, classes []MessageClass, i int) MessageClass {
	if len(classes) == len(msgs) {
		return classes[i]
	}
	return classifyMessage(msgs[i])
}

// Inspect headers only. Never materialize DML bodies for the spill index.
// Keep these classes in sync with vchannel.buildReplicaView and its scope filters.
func classifyMessage(msg message.ImmutableMessage) MessageClass {
	switch msg.MessageType() {
	case message.MessageTypeCreateCollection, message.MessageTypeRestoreSnapshot,
		message.MessageTypeAlterCollection, message.MessageTypeSchemaChange,
		message.MessageTypeDropCollection, message.MessageTypeCreatePartition, message.MessageTypeDropPartition,
		message.MessageTypePrepareShardSplit, message.MessageTypeSwitchShardSplit, message.MessageTypeRetireSplitSource:
		return MessageClassVChannelDDL
	case message.MessageTypeCreateSegment:
		return MessageClassCreateSegment
	case message.MessageTypeInsert:
		return MessageClassInsert
	case message.MessageTypeDelete:
		return MessageClassDelete
	case message.MessageTypeUpsert:
		upsert, err := message.AsImmutableUpsertMessageV2(msg)
		if err != nil || upsert.Header().GetDeleteRows() > 0 {
			return MessageClassInsert | MessageClassDelete
		}
		return MessageClassInsert
	case message.MessageTypeTxn:
		if txn := message.AsImmutableTxnMessage(msg); txn != nil {
			var classes MessageClass
			_ = txn.RangeOver(func(body message.ImmutableMessage) error {
				classes |= classifyMessage(body)
				return nil
			})
			if classes != 0 {
				return classes
			}
		}
	}
	return MessageClassOther
}

// Dictionary index zero is reserved for global messages.
func vcSetAdd(mask *uint64, extra *map[uint32]struct{}, vc uint32) {
	if vc <= 64 {
		*mask |= 1 << (vc - 1)
		return
	}
	if *extra == nil {
		*extra = make(map[uint32]struct{})
	}
	(*extra)[vc] = struct{}{}
}

// Local spill records are discarded on restart. Prefix: tick, channel,
// frame length, message classes.
const prefixSize = 17

func (s *diskSegment) encodeBlock(batch spillBatch, data []byte) ([]byte, blockIndex, error) {
	idx := blockIndex{
		after:        batch.after,
		through:      batch.through(),
		offset:       s.size,
		endConfirmed: endConfirmedID(batch.messages),
	}
	if hint := batch.size + int64(len(batch.messages))*64; int64(cap(data)) < hint {
		data = make([]byte, 0, hint)
	}
	for i, m := range batch.messages {
		name := m.VChannel()
		vc, ok := s.dict[name]
		if !ok {
			vc = uint32(len(s.dict))
			s.dict[name] = vc
			s.newVC = append(s.newVC, name)
		}
		class := messageClassAt(batch.messages, batch.classes, i)
		idx.classes |= class
		if vc == 0 {
			idx.hasGlobal = true
		} else {
			vcSetAdd(&idx.vcMask, &idx.extraVC, vc)
			if class&MessageClassVChannelDDL != 0 {
				vcSetAdd(&idx.ddlMask, &idx.extraDDL, vc)
			}
			if class&MessageClassCreateSegment != 0 {
				vcSetAdd(&idx.createSegMask, &idx.extraCreateSeg, vc)
			}
		}
		start := len(data)
		data = binary.LittleEndian.AppendUint64(data, m.TimeTick())
		data = binary.LittleEndian.AppendUint32(data, vc)
		data = binary.LittleEndian.AppendUint32(data, 0)
		data = append(data, byte(class))
		var err error
		data, err = appendFrame(data, m)
		if err != nil {
			return nil, idx, err
		}
		if len(data) > math.MaxUint32 {
			return nil, idx, merr.WrapErrServiceInternalMsg("replica spill block exceeds 4 GiB")
		}
		binary.LittleEndian.PutUint32(data[start+12:], uint32(len(data)-start-prefixSize))
	}
	idx.length = uint32(len(data))
	idx.crc32c = crc32.Checksum(data, spillCRC)
	return data, idx, nil
}

func appendFrame(frame []byte, msg message.ImmutableMessage) ([]byte, error) {
	if txn, ok := msg.(message.ImmutableTxnMessage); ok {
		frame = append(frame, 1)
		frame = appendRecord(frame, txn.Begin())
		frame = protowire.AppendVarint(frame, uint64(txn.Size()))
		if err := txn.RangeOver(func(m message.ImmutableMessage) error {
			frame = appendRecord(frame, m)
			return nil
		}); err != nil {
			return nil, err
		}
		frame = appendRecord(frame, txn.Commit())
	} else {
		frame = appendRecord(append(frame, 0), msg)
	}
	return frame, nil
}

func decodeFrame(frame []byte) (message.ImmutableMessage, error) {
	if len(frame) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("empty replica spill record")
	}
	d := spillDecoder{data: frame[1:]}
	first, err := d.record()
	if err != nil {
		return nil, err
	}
	if frame[0] == 0 && len(d.data) == 0 {
		return first, nil
	}
	if frame[0] != 1 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid replica spill record kind")
	}
	begin, err := message.AsImmutableBeginTxnMessageV2(first)
	if err != nil {
		return nil, err
	}
	builder := message.NewImmutableTxnMessageBuilder(begin)
	for n := d.number(); n > 0; n-- {
		m, err := d.record()
		if err != nil {
			return nil, err
		}
		builder.Add(m)
	}
	last, err := d.record()
	if err != nil {
		return nil, err
	}
	commit, err := message.AsImmutableCommitTxnMessageV2(last)
	if err != nil {
		return nil, err
	}
	if len(d.data) != 0 {
		return nil, merr.WrapErrDataIntegrityMsg("trailing bytes in replica transaction")
	}
	return builder.Build(commit)
}

type spillDecoder struct {
	data    []byte
	invalid bool
}

func (d *spillDecoder) number() uint64 {
	v, n := protowire.ConsumeVarint(d.data)
	if n < 0 {
		d.invalid = true
		return 0
	}
	d.data = d.data[n:]
	return v
}

func (d *spillDecoder) bytes() []byte {
	v, n := protowire.ConsumeBytes(d.data)
	if n < 0 {
		d.invalid = true
		return nil
	}
	d.data = d.data[n:]
	return v
}

func (d *spillDecoder) record() (message.ImmutableMessage, error) {
	wireID := &commonpb.MessageID{WALName: commonpb.WALName(d.number()), Id: string(d.bytes())}
	props := make(map[string]string)
	for n := d.number(); n > 0 && !d.invalid; n-- {
		k := string(d.bytes())
		props[k] = string(d.bytes())
	}
	payload := d.bytes()
	if d.invalid {
		return nil, merr.WrapErrDataIntegrityMsg("truncated replica spill record")
	}
	id, err := message.UnmarshalMessageID(wireID)
	if err != nil {
		return nil, err
	}
	return message.NewImmutableMesasge(id, bytes.Clone(payload), props), nil
}
