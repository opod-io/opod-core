package nodeapi

// The requests a worker's engine serves at once when its flags pin none
// (Heartbeat.Slots). They are here because a manager sizes memory by the same
// number the worker launches with: two copies of it drifted apart once.
const (
	// DefaultVLLMSlots is vLLM's --max-num-seqs (flag max_num_seqs): vLLM's own
	// default below 70 GiB. vLLM picks 1024 by itself on larger cards; the
	// worker always states 256, so a fleet that wants more says so.
	DefaultVLLMSlots = 256
	// DefaultTRTLLMSlots is TensorRT-LLM's --max_batch_size (flag max_num_seqs):
	// stated rather than left to the engine's 2048.
	DefaultTRTLLMSlots = 64
	// MaxPinnedSlots is the largest count a worker takes from its flags; a
	// larger one is ignored and the default above stands.
	MaxPinnedSlots = 4096
)
