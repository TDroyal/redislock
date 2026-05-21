package redislock_test

import (
	"context"
	"testing"

	"github.com/TDroyal/redislock"
	"github.com/gomodule/redigo/redis"
)

func TestClient(t *testing.T) {
	c := redislock.NewClient("tcp", "xxxxxx:xxxx", "yyyyyy", redislock.WithMaxActive(20), redislock.WithIdleTimeoutSeconds(10))
	ctx := context.Background()
	reply, err := c.Set(ctx, "name", "royal")
	t.Logf("set reply: %d, err: %v", reply, err) // set reply: 1, err: <nil>

	value, err := c.Get(ctx, "name")
	t.Logf("get value: %s, err: %v", value, err) // get value: royal, err: <nil>

	reply, err = c.SetNEX(ctx, "name", "huangyanling", 5)
	t.Logf("setnex reply: %d, err: %v", reply, err) // setnex reply: 0, err: <nil>

	reply, err = c.SetNEX(ctx, "user", "huangyanling", 5)
	t.Logf("setnex reply: %d, err: %v", reply, err) // setnex reply: 1, err: <nil>

	reply, err = c.SetNX(ctx, "wife", "huangyanling")
	t.Logf("setnx reply: %d, err: %v", reply, err) // setnx reply: 1, err: <nil>

	reply, err = c.SetEX(ctx, "wife", "huangyanling", 5)
	t.Logf("setex reply: %d, err: %v", reply, err) // setex reply: 1, err: <nil>

	reply, err = c.Incr(ctx, "count")
	t.Logf("incr reply: %d, err: %v", reply, err) // incr reply: 1, err: <nil>

	reply, err = c.Del(ctx, "name", "count")
	t.Logf("del reply: %d, err: %v", reply, err) // del reply: 2, err: <nil>

	c.SetNEX(ctx, "locker", "unique-token", 5)
	v, err := c.Eval(ctx, redislock.LuaCheckAndExpireDistributionLock, 1, "locker", "unique-token", 10)
	t.Logf("Eval v: %v, err: %v", v, err) // Eval v: 1, err: <nil>

	v, err = c.Eval(ctx, redislock.LuaCheckAndDeleteDistributionLock, 1, "locker", "unique-token2")
	t.Logf("Eval v: %v, err: %v", v, err) // Eval v: 0, err: <nil>

	v, err = c.Eval(ctx, redislock.LuaCheckAndDeleteDistributionLock, 1, "locker", "unique-token")
	t.Logf("Eval v: %v, err: %v", v, err) // Eval v: 1, err: <nil>

	t.Log(redis.Int64(nil, nil)) // 0 redigo: nil returned
}
