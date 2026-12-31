package streaming

import "github.com/milvus-io/milvus/internal/streamingnode/client/handler"

// QueryViewClient provides WAL discovery and single-attempt QueryView RPCs.
type QueryViewClient = handler.QueryViewClient

func (w *walAccesserImpl) QueryViewClient() QueryViewClient {
	return w.handlerClient.QueryViewClient()
}
