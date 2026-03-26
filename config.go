package realtimeplatform

import (
	"runtime"
	"time"
)

type Config struct {
	TCPAddr           string
	RequestTimeout    time.Duration
	ActionWorkers     int
	MaxActionWorkers  int
	ActionQueueSize   int
	PoolShards        int
	MaxMessageBytes   int
	PoolScaleInterval time.Duration
}

func DefaultConfig() Config {
	cpuCount := runtime.NumCPU()
	if cpuCount < 1 {
		cpuCount = 1
	}
	return Config{
		TCPAddr:           ":9190",
		RequestTimeout:    3 * time.Second,
		ActionWorkers:     cpuCount,
		MaxActionWorkers:  cpuCount * 2,
		ActionQueueSize:   4096,
		PoolShards:        cpuCount,
		MaxMessageBytes:   1 << 20,
		PoolScaleInterval: 500 * time.Millisecond,
	}
}
