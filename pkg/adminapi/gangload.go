package adminapi

import "time"

// GangLoadBudget is how long a gang may take from its coordinator's start to
// its first healthy answer: 15 minutes, plus the weights at 50 MB/s (PLAN
// T33.14). The leader bounds the coordinator's start with it, and a manager that
// waits for the leader's answer derives its own, longer wait from the same
// number — two figures kept apart were 15 and 8 minutes, and a model that needed
// 19 was stopped by both.
//
// The size is what grows: the coordinator reads the whole file and sends every
// other part its tensors over the network (84 GB took 11 minutes). The fixed
// part covers what does not: each Intel part compiles its GPU kernels inside the
// first decode, one part after another, with nothing in the log to show it, so
// there is no progress to wait on instead (8 minutes for ten parts).
//
// weightsBytes 0 = the size is not recorded: the fixed part alone.
func GangLoadBudget(weightsBytes int64) time.Duration {
	const perByte = time.Second / 50_000_000
	return 15*time.Minute + time.Duration(max(0, weightsBytes))*perByte
}
