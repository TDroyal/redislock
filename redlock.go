package redislock

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// references: https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/
// 多数派原则：同一个物理节点在半数以上redis节点上加锁成功，则视为加锁成功；
// 视为加锁失败，则释放所有redis节点上加的锁

type RedisLock interface {
	Lock(ctx context.Context) (err error)
	UnLock(ctx context.Context) error
}

type RedLock struct {
	locks []*RedisDistributedLock
	cnt   int // the number of locks
}

func NewRedLock(key string, confs []*SingleRedisNodeConf, opts ...LockOption) RedisLock {
	r := new(RedLock)
	r.cnt = len(confs)
	if r.cnt <= 0 {
		panic("can not use redLock less than 1 node")
	}

	// 先创建cnt个redis client
	r.locks = make([]*RedisDistributedLock, r.cnt)
	for i, conf := range confs {
		client := NewClient(conf.Network, conf.Address, conf.Password, conf.RedisOpts...)
		r.locks[i] = NewRedisDistributedLock(key, client, opts...)
	}

	return r
}

func (r *RedLock) Lock(ctx context.Context) error {
	c, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	var lockedCnt int32

	for _, lock := range r.locks {
		wg.Add(1)
		go func(lock *RedisDistributedLock) {
			defer wg.Done()
			if err := lock.Lock(c); err == nil {
				if atomic.AddInt32(&lockedCnt, 1) >= (int32(r.cnt)>>1)+1 {
					cancel()
				}
			}
		}(lock)
	}
	wg.Wait()

	if lockedCnt < (int32(r.cnt)>>1)+1 {
		_ = r.UnLock(ctx)
		return errors.New("lock failed")
	}

	return nil
}

func (r *RedLock) UnLock(ctx context.Context) error {
	var wg sync.WaitGroup

	errCh := make(chan error, r.cnt)

	for _, lock := range r.locks {
		wg.Add(1)
		go func(lock *RedisDistributedLock) {
			defer wg.Done()
			if err := lock.UnLock(ctx); err != nil {
				errCh <- err
			}
		}(lock)
	}
	wg.Wait()
	close(errCh)

	var err error
	for e := range errCh {
		err = errors.Join(err, e)
	}

	return err
}
