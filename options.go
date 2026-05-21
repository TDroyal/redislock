package redislock

const (
	// redis client
	defaultMaxIdle            = 10
	defaultMaxActive          = 20
	defaultIdleTimeoutSeconds = 10

	// redis distributed lock
	defaultBlockingSeconds = 10
	defaultExpireSeconds   = 20 // 经验值必须大于业务时间，防止死锁

	// watch dog
	defaultWatchDogTriggerStepSeconds = 10
)

type RedisOptions struct {
	network  string
	address  string
	password string

	// optional
	maxIdle            int  // 最大空闲conn数量
	maxActive          int  // 最大conn数量
	wait               bool // 没有空闲的conn，是否阻塞等待
	idleTimeoutSeconds int  // 空闲conn存活多少秒，超时将关闭并放回连接池
}

type RedisOption func(*RedisOptions)

func WithMaxIdle(maxIdle int) RedisOption {
	return func(ro *RedisOptions) {
		ro.maxIdle = maxIdle
	}
}

func WithMaxActive(maxActive int) RedisOption {
	return func(ro *RedisOptions) {
		ro.maxActive = maxActive
	}
}

func WithWait() RedisOption {
	return func(ro *RedisOptions) {
		ro.wait = true
	}
}

func WithIdleTimeoutSeconds(idleTimeoutSeconds int) RedisOption {
	return func(ro *RedisOptions) {
		ro.idleTimeoutSeconds = idleTimeoutSeconds
	}
}

func repairClient(r *RedisOptions) {
	if r.maxIdle <= 0 {
		r.maxIdle = defaultMaxIdle
	}
	if r.maxActive < 0 {
		r.maxActive = defaultMaxActive
	}
	if r.idleTimeoutSeconds < 0 {
		r.idleTimeoutSeconds = defaultIdleTimeoutSeconds
	}
}

type LockOptions struct {
	block           bool // 取锁而不得是否阻塞
	blockingSeconds int  // 阻塞时间 s (自旋取锁)

	expireSeconds int  // 锁过期时间 s (防止死锁，和看门狗机制互斥，设定过期时间就不需要启动看门狗机制)
	watchDogMode  bool // 是否启动看门狗机制：业务逻辑没有处理完之前，自动续约过期时间
}

type LockOption func(*LockOptions)

func WithBlock() LockOption {
	return func(lo *LockOptions) {
		lo.block = true
	}
}

func WithBlockingSeconds(blockingSeconds int) LockOption {
	return func(lo *LockOptions) {
		lo.blockingSeconds = blockingSeconds
	}
}

// suggest: best time is greater than 15 when in blockMode
func WithExpireSeconds(expireSeconds int) LockOption {
	return func(lo *LockOptions) {
		lo.expireSeconds = expireSeconds
	}
}

func WithWatchDogMode() LockOption {
	return func(lo *LockOptions) {
		lo.watchDogMode = true
	}
}

func repairRedisDistributedLock(l *LockOptions) {
	if l.block && l.blockingSeconds <= 0 { // 阻塞模式，设置好阻塞过期时长
		l.blockingSeconds = defaultBlockingSeconds
	}

	if l.expireSeconds <= 0 { // 没有使用过期时间
		l.expireSeconds = defaultExpireSeconds
		l.watchDogMode = true
	}

	if l.watchDogMode && l.expireSeconds-5 < defaultWatchDogTriggerStepSeconds { // 启动开门狗机制，锁的过期时间必须大于看门狗续约间隔时间（防止还没有来得及续约，锁就过期了）
		l.expireSeconds = defaultExpireSeconds
	}
}

// type RedLockOptions struct {
// 	LockOptions
// }

// type RedLockOption = LockOption

// type RedLockOption func(*RedLockOptions)

// func WithBlock() RedLockOption {
// 	return func(ro *RedLockOptions) {
// 		ro.block = true
// 	}
// }

// func WithBlockingSeconds(blockingSeconds int) RedLockOption {
// 	return func(ro *RedLockOptions) {
// 		ro.blockingSeconds = blockingSeconds
// 	}
// }

// // suggest: best time is greater than 15 when in blockMode
// func WithExpireSeconds(expireSeconds int) RedLockOption {
// 	return func(ro *RedLockOptions) {
// 		ro.expireSeconds = expireSeconds
// 	}
// }

// func WithWatchDogMode() RedLockOption {
// 	return func(ro *RedLockOptions) {
// 		ro.watchDogMode = true
// 	}
// }

type SingleRedisNodeConf struct {
	Network  string
	Address  string
	Password string

	RedisOpts []RedisOption
}
