package redislock

import (
	uuid "github.com/satori/go.uuid"
)

type uuidGenerator struct{}

type UuidGenerator interface {
	Get() string
}

var (
	uid uuidGenerator
)

func init() {
	uid = newUuid()
}

func newUuid() uuidGenerator {
	return uuidGenerator{}
}

func GetUuidGenerator() UuidGenerator {
	return uid
}

func (u uuidGenerator) Get() string {
	return uuid.NewV4().String()
}
