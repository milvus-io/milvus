package discoverer

import (
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// WALWriter is the highest advertised writer term in one session revision.
// Session is nil when two registrations claim that term.
type WALWriter struct {
	Session *sessionutil.SessionRaw
	Ad      *streamingpb.WALAdvertisement
}

func (w *WALWriter) Observe(s *sessionutil.SessionRaw, ad *streamingpb.WALAdvertisement) {
	if ad.GetPchannel() == "" || ad.GetWalReplicaId() <= 0 || ad.GetWriterTerm() <= 0 {
		return
	}
	switch {
	case ad.GetWriterTerm() > w.Ad.GetWriterTerm():
		w.Session, w.Ad = s, ad
	case ad.GetWriterTerm() == w.Ad.GetWriterTerm():
		w.Session = nil
	}
}

func (w WALWriter) Assignment() types.PChannelInfoAssigned {
	return types.PChannelInfoAssigned{
		Channel: types.PChannelInfo{Name: w.Ad.Pchannel, WALReplicaID: w.Ad.WalReplicaId, AccessMode: types.AccessModeRW, Term: w.Ad.GetWriterTerm()},
		Node:    types.StreamingNodeInfo{ServerID: w.Session.ServerID, Address: w.Session.Address},
	}
}

type WALWriters map[string]WALWriter

func (writers WALWriters) Observe(s *sessionutil.SessionRaw) {
	for _, ad := range s.WALReplicas {
		name := ad.GetPchannel()
		w := writers[name]
		w.Observe(s, ad)
		if w.Ad != nil {
			writers[name] = w
		}
	}
}

// ReadOnlyChannels projects only explicit readers. An invalid writer term
// never turns a stale advertisement into a reader.
func ReadOnlyChannels(s *sessionutil.SessionRaw) map[string]types.PChannelInfo {
	var readers map[string]types.PChannelInfo
	for _, ad := range s.WALReplicas {
		name := ad.GetPchannel()
		if name == "" || ad.GetWalReplicaId() <= 0 || ad.WriterTerm != nil {
			continue
		}
		if readers == nil {
			readers = make(map[string]types.PChannelInfo)
		}
		readers[name] = types.PChannelInfo{Name: name, WALReplicaID: ad.WalReplicaId, AccessMode: types.AccessModeRO}
	}
	return readers
}
