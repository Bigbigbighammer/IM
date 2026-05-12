package idgen

import (
	"fmt"
	"sync"
	"time"
)

const (
	epoch       = int64(1704067200000) // 2024-01-01 00:00:00 UTC in ms
	machineBits = 10
	seqBits     = 12

	maxMachineID = -1 ^ (-1 << machineBits) // 1023
	maxSeq       = -1 ^ (-1 << seqBits)     // 4095

	timeShift   = machineBits + seqBits
	machineShift = seqBits
)

type Snowflake struct {
	mu        sync.Mutex
	machineID int64
	lastTime  int64
	seq       int64
}

func NewSnowflake(machineID int64) (*Snowflake, error) {
	if machineID < 0 || machineID > maxMachineID {
		return nil, fmt.Errorf("machineID must be between 0 and %d", maxMachineID)
	}
	return &Snowflake{
		machineID: machineID,
		lastTime:  0,
		seq:       0,
	}, nil
}

func (s *Snowflake) NextID() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UnixMilli() - epoch

	if now == s.lastTime {
		s.seq = (s.seq + 1) & maxSeq
		if s.seq == 0 {
			for now <= s.lastTime {
				now = time.Now().UnixMilli() - epoch
			}
		}
	} else {
		s.seq = 0
	}

	s.lastTime = now
	return (now << timeShift) | (s.machineID << machineShift) | s.seq
}
