package redislock

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gomodule/redigo/redis"
)

type LockClient interface {
	SetNEX(ctx context.Context, key string, value string, expireSeconds int64) (int64, error)
	Eval(ctx context.Context, script string, numkeys int, keysAndArgs ...any) (any, error)
}

// redis client
type Client struct {
	RedisOptions
	pool *redis.Pool
}

func NewClient(network, address, password string, opts ...RedisOption) *Client {
	c := &Client{
		RedisOptions: RedisOptions{
			network:  network,
			address:  address,
			password: password,
		},
	}

	for _, opt := range opts {
		opt(&c.RedisOptions)
	}
	repairClient(&c.RedisOptions)

	c.pool = c.getPool()

	return c
}

func (c *Client) getPool() *redis.Pool {
	pool := &redis.Pool{
		Dial: func() (redis.Conn, error) {
			c, err := redis.Dial(c.network, c.address, redis.DialPassword(c.password))
			if err != nil {
				return nil, err
			}
			return c, nil
		},
		TestOnBorrow: func(c redis.Conn, lastUsed time.Time) error {
			if time.Since(lastUsed) > time.Minute { // 超过一分钟的空闲连接
				_, err := c.Do("ping")
				return err
			}
			return nil
		},
		MaxIdle:     c.maxIdle,
		MaxActive:   c.maxActive,
		Wait:        c.wait,
		IdleTimeout: time.Duration(c.idleTimeoutSeconds) * time.Second,
	}
	return pool
}

// get
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	if key == "" {
		return "", errors.New("redis GET key can't be empty")
	}

	conn, err := c.pool.GetContext(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Close()

	return redis.String(conn.Do("GET", key))
}

// set
func (c *Client) Set(ctx context.Context, key, value string) (int64, error) {
	if key == "" || value == "" {
		return -1, errors.New("redis SET key or value can't be empty")
	}

	conn, err := c.pool.GetContext(ctx)
	if err != nil {
		return -1, err
	}
	defer conn.Close()

	reply, err := redis.String(conn.Do("SET", key, value))
	if err != nil {
		return -1, err
	}

	if strings.EqualFold(reply, "ok") {
		return 1, nil
	}

	return -1, fmt.Errorf("unexpected redis SET reply: %s", reply)
}

// setnex
// key existed return 0, nil;
// setnx success return 1, nil;
// other error return -1, err.
func (c *Client) SetNEX(ctx context.Context, key, value string, expireSeconds int64) (int64, error) {
	if key == "" || value == "" {
		return -1, errors.New("redis SETNEX key or value can't be empty")
	}

	conn, err := c.pool.GetContext(ctx)
	if err != nil {
		return -1, err
	}
	defer conn.Close()

	reply, err := conn.Do("SET", key, value, "NX", "EX", expireSeconds)
	if err != nil {
		return -1, err
	}

	if replyStr, ok := reply.(string); ok && strings.EqualFold(replyStr, "ok") {
		return 1, nil
	}

	if reply == nil { // setnx失败，该key已经存在
		return 0, err
	}

	return -1, fmt.Errorf("unexpected redis SETNEX reply: %s", reply)
}

// setnx
// key existed return 0, nil;
// setnx success return 1, nil;
// other error return -1, err.
func (c *Client) SetNX(ctx context.Context, key, value string) (int64, error) {
	if key == "" || value == "" {
		return -1, errors.New("redis SETNX key or value can't be empty")
	}

	conn, err := c.pool.GetContext(ctx)
	if err != nil {
		return -1, err
	}
	defer conn.Close()

	reply, err := conn.Do("SET", key, value, "NX")
	if err != nil {
		return -1, err
	}

	if replyStr, ok := reply.(string); ok && strings.EqualFold(replyStr, "ok") {
		return 1, nil
	}

	if reply == nil {
		return 0, err
	}

	return -1, fmt.Errorf("unexpected redis SETNX reply: %s", reply)
}

// setex
func (c *Client) SetEX(ctx context.Context, key, value string, expireSeconds int64) (int64, error) {
	if key == "" || value == "" {
		return -1, errors.New("redis SETEX key or value can't be empty")
	}

	conn, err := c.pool.GetContext(ctx)
	if err != nil {
		return -1, err
	}
	defer conn.Close()

	reply, err := redis.String(conn.Do("SET", key, value, "EX", expireSeconds))
	if err != nil {
		return -1, err
	}

	if strings.EqualFold(reply, "ok") {
		return 1, nil
	}

	return -1, fmt.Errorf("unexpected redis SETEX reply: %s", reply)
}

// del
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return -1, errors.New("redis DEL keys can't be empty")
	}

	conn, err := c.pool.GetContext(ctx)
	if err != nil {
		return -1, err
	}
	defer conn.Close()

	args := make([]any, len(keys))
	for i, key := range keys {
		args[i] = key
	}

	return redis.Int64(conn.Do("DEL", args...))
}

// incr
func (c *Client) Incr(ctx context.Context, key string) (int64, error) {
	if key == "" {
		return -1, errors.New("redis INCR key can't be empty")
	}

	conn, err := c.pool.GetContext(ctx)
	if err != nil {
		return -1, err
	}
	defer conn.Close()

	return redis.Int64(conn.Do("INCR", key))
}

// eval run lua script
func (c *Client) Eval(ctx context.Context, script string, numkeys int, keysAndArgs ...any) (any, error) {
	if script == "" {
		return -1, errors.New("redis EVAL script can't be empty")
	}

	if numkeys > len(keysAndArgs) {
		return -1, errors.New("redis EVAL numkeys more than the length of keys")
	}

	conn, err := c.pool.GetContext(ctx)
	if err != nil {
		return -1, err
	}
	defer conn.Close()

	args := make([]any, len(keysAndArgs)+2)
	args[0] = script
	args[1] = numkeys
	copy(args[2:], keysAndArgs)

	return conn.Do("EVAL", args...)
}
