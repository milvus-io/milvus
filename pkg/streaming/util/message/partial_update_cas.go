package message

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// setProperty lets package helpers update ordinary and specialized mutable
// messages without expanding the public MutableMessage interface.
func (m *messageImpl) setProperty(key, value string) {
	m.properties.Set(key, value)
}

// AddPartialUpdateCAS stores CAS metadata in an Upsert builder before its body
// is encrypted and marks the resulting message for CAS admission.
func (b *mutableMesasgeBuilder[H, B]) AddPartialUpdateCAS(meta *messagespb.PartialUpdateCAS) error {
	if err := ValidatePartialUpdateCAS(meta); err != nil {
		return err
	}
	body, ok := any(b.body).(*UpsertMessageBody)
	if !ok {
		return merr.WrapErrServiceInternalMsg("partial update CAS requires an Upsert builder")
	}
	if body == nil {
		return merr.WrapErrServiceInternalMsg("partial update CAS requires a body")
	}
	body.PartialUpdateCas = meta
	b.properties.Set(messagePartialUpdateCAS, "")
	return nil
}

// MarkPartialUpdateCASCommit marks a locally-created CommitTxn so the WAL can
// serialize its CAS admission without exposing the proof metadata in headers.
func MarkPartialUpdateCASCommit(msg MutableMessage) error {
	if msg == nil || msg.MessageType() != MessageTypeCommitTxn {
		return merr.WrapErrServiceInternalMsg("partial update CAS commit marker requires a commit transaction message")
	}
	setter, ok := msg.(interface {
		setProperty(key, value string)
	})
	if !ok {
		return merr.WrapErrServiceInternalMsg("mutable message does not support properties")
	}
	setter.setProperty(messagePartialUpdateCAS, "")
	return nil
}

// HasPartialUpdateCAS returns true when the message is marked for partial update CAS.
func HasPartialUpdateCAS(msg BasicMessage) bool {
	return msg.Properties().Exist(messagePartialUpdateCAS)
}

// DecodePartialUpdateCASMetadata decodes the serialized CAS metadata stored in
// legacy Insert V1 body properties (retained for 3.0 upgrade compatibility).
func DecodePartialUpdateCASMetadata(encoded string) (*messagespb.PartialUpdateCAS, error) {
	meta := &messagespb.PartialUpdateCAS{}
	if err := DecodeProto(encoded, meta); err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "decode partial update CAS metadata")
	}
	if err := ValidatePartialUpdateCAS(meta); err != nil {
		return nil, err
	}
	return meta, nil
}

// ValidatePartialUpdateCAS validates the required fields of a partial-update CAS proof.
func ValidatePartialUpdateCAS(meta *messagespb.PartialUpdateCAS) error {
	switch {
	case meta == nil:
		return merr.WrapErrServiceInternalMsg("partial update CAS metadata is nil")
	case meta.GetReadTs() == 0:
		return merr.WrapErrServiceInternalMsg("partial update CAS read_ts is empty")
	case meta.GetObservedPchannelTerm() <= 0:
		return merr.WrapErrServiceInternalMsg("partial update CAS observed_pchannel_term is empty")
	default:
	}
	return nil
}
