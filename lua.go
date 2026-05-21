package redislock

// check and expire
const LuaCheckAndExpireDistributionLock = `
	local key = KEYS[1]
	local token = ARGV[1]
	local expireSeconds = ARGV[2]
	local gettoken = redis.call('GET', key)
	if not gettoken or gettoken ~= token then
		return 0
	else
		return redis.call('EXPIRE', key, expireSeconds)
	end
`

// check and delete
const LuaCheckAndDeleteDistributionLock = `
	local key = KEYS[1]
	local token = ARGV[1]
	local gettoken = redis.call('GET', key)
	if not gettoken or gettoken ~= token then
		return 0
	else
		return redis.call('DEL', key)
	end
`
