package redislock_test

import (
	"testing"

	"github.com/TDroyal/redislock"
)

func TestUuid(t *testing.T) {
	uuid := redislock.GetUuidGenerator().Get()
	t.Log(uuid) // 0a7afe20-467b-4ae3-bffc-02da4046d236
}
