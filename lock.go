package redislock

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	REDIS_DISTRIBUTED_LOCK_PREFIX = "REDIS_DISTRIBUTED_LOCK_PREFIX_"
)

var (
	ErrLockAcquiredByOthers = errors.New("lock is acquired by others")
)

type RedisDistributedLock struct {
	LockOptions
	key    string // unique key
	token  string // unique token
	client LockClient

	stopWatchDog context.CancelFunc
}

func NewRedisDistributedLock(key string, client LockClient, opts ...LockOption) *RedisDistributedLock {
	l := &RedisDistributedLock{
		key:    key,
		token:  GetUuidGenerator().Get(),
		client: client,
	}

	for _, opt := range opts {
		opt(&l.LockOptions)
	}
	repairRedisDistributedLock(&l.LockOptions)

	return l
}

func (r *RedisDistributedLock) Lock(ctx context.Context) (err error) {
	// 返回取锁结果之前，先判断是否是看门狗模式，是的话启动一个看门狗做续约操作
	defer func() {
		if err != nil || !r.watchDogMode { // lock failed or non-watchDogMode
			return
		}

		ctx, r.stopWatchDog = context.WithCancel(ctx)
		go r.startWatchDog(ctx)
	}()

	// 先尝试一下加锁
	err = r.tryLock(ctx)

	// 成功取锁 直接返回
	if err == nil {
		return nil
	}

	// 否则，看是否是阻塞模式
	// 不是阻塞模式直接返回取锁失败
	if !r.block || !isAcquiredByOthersErr(err) { // non-block mode or other error
		return err
	}

	// 是阻塞模式则阻塞轮询取锁
	return r.blockingWaitLock(ctx)
}

func (r *RedisDistributedLock) tryLock(ctx context.Context) error {
	reply, err := r.client.SetNEX(ctx, r.getKey(), r.token, int64(r.expireSeconds))
	if err != nil {
		return err
	}

	if reply != 1 { // reply == 0
		return ErrLockAcquiredByOthers
	}

	return nil
}

func (r *RedisDistributedLock) startWatchDog(ctx context.Context) {
	ticker := time.NewTicker(defaultWatchDogTriggerStepSeconds * time.Second) // r.expireSeconds > defaultWatchDogTriggerStepSeconds
	defer ticker.Stop()
	for range ticker.C {
		select {
		case <-ctx.Done():
			return
		default:
		}

		_ = r.renewExpireTime(ctx) // failed?
	}
}

func (r *RedisDistributedLock) blockingWaitLock(ctx context.Context) error {
	blockingCh := time.After(time.Duration(r.blockingSeconds) * time.Second)
	ticker := time.NewTicker(time.Millisecond * 50)
	defer ticker.Stop()

	for range ticker.C {
		select {
		case <-ctx.Done():
			return fmt.Errorf("lock failed, ctx cancel, err: %w", ctx.Err())
		case <-blockingCh:
			return errors.New("blocking wait for lock timeout")
		default:
		}

		err := r.tryLock(ctx)

		if err == nil { // lock success
			return nil
		}

		if !isAcquiredByOthersErr(err) { // occur error
			return err
		}
		// retry again
	}

	return nil
}

func (r *RedisDistributedLock) renewExpireTime(ctx context.Context) error {
	reply, err := r.client.Eval(ctx, LuaCheckAndExpireDistributionLock, 1, r.getKey(), r.token, r.expireSeconds)

	if err != nil {
		return err
	}

	if ret, ok := reply.(int64); ok && ret != 1 { // ret == 0
		return errors.New("renew expire time failed: lock expired or no ownership")
	}

	return nil
}

func (r *RedisDistributedLock) UnLock(ctx context.Context) error {
	defer func() {
		if r.stopWatchDog != nil {
			r.stopWatchDog()
		}
	}()

	reply, err := r.client.Eval(ctx, LuaCheckAndDeleteDistributionLock, 1, r.getKey(), r.token)

	if err != nil {
		return err
	}

	if ret, ok := reply.(int64); ok && ret != 1 { // ret == 0
		return errors.New("unlock failed: lock expired or no ownership")
	}

	return nil
}

func (r *RedisDistributedLock) getKey() string {
	return REDIS_DISTRIBUTED_LOCK_PREFIX + r.key
}

// todo: test
func isAcquiredByOthersErr(err error) bool {
	return errors.Is(err, ErrLockAcquiredByOthers)
}
