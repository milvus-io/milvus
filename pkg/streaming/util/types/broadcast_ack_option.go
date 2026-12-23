package types

// BroadcastAckOptions controls how the coordinator records a broadcast copy.
type BroadcastAckOptions struct {
	ObserveOnly bool
}

// BroadcastAckOption configures a broadcast ACK.
type BroadcastAckOption func(*BroadcastAckOptions)

// OptBroadcastAckObserveOnly registers WAL presence before ForcePromote without acknowledging consumption.
func OptBroadcastAckObserveOnly() BroadcastAckOption {
	return func(options *BroadcastAckOptions) {
		options.ObserveOnly = true
	}
}

// ApplyBroadcastAckOptions defaults to acknowledging consumption.
func ApplyBroadcastAckOptions(opts ...BroadcastAckOption) BroadcastAckOptions {
	var options BroadcastAckOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	return options
}
