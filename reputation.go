package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/gomodule/redigo/redis"
)

var (
	rdb_pool *redis.Pool
)

func verify_reputation(ctx context.Context, sender string, ip string) (bool, string) {
	if addr, ok := cfg["reputation_redis_address"]; !ok || addr == "" || rdb_pool == nil {
		return true, ""
	}
	xsender := fmt.Sprintf("<%s>", sender)
	score := reputation_score(ctx, xsender, ip)
	log_msg := fmt.Sprintf(" reputation score %.3f", score)
	if score > 0.2 {
		if *xdebug {
			fmt.Printf("Accepting sender: %s:%s score %f\n", sender, ip, score)
		}
		return true, log_msg
	}
	xlog.Infof("Rejecting bad sender: %s:%s score %f ", sender, ip, score)
	return false, log_msg
}

func reputation_score(ctx context.Context, sender string, ip string) float64 {
	if *xdebug {
		fmt.Printf("REPUTATION: Sender %s from ip %s\n", sender, ip)
	}
	rdb, err := rdb_pool.GetContext(ctx)
	if err != nil {
		log.Printf("reputation connection failed: %s", err)
		return 1.0
	}
	defer rdb.Close()
	rep, err := redis.Float64(rdb.Do("GET", fmt.Sprintf("TRACK:%s:%s", sender, ip)))
	if err == redis.ErrNil {
		rep, err = redis.Float64(rdb.Do("GET", fmt.Sprintf("TRACK:IP:%s", ip)))
	}
	switch {
	case err == redis.ErrNil:
		// No record yet: neutral score, not an error.
		return 1.0
	case err != nil:
		log.Printf("reputation lookup failed: %s", err)
		return 1.0
	}
	return rep
}

func InitReputation() {
	if addr, ok := cfg["reputation_redis_address"]; ok {
		if *xdebug {
			fmt.Println("Initializing pool")
		}
		rdb_pool = &redis.Pool{
			MaxIdle:     10,
			MaxActive:   20,
			IdleTimeout: 120 * time.Second,
			Dial: func() (redis.Conn, error) {
				if *xdebug {
					fmt.Println("Connecting to REDIS " + addr)
				}
				return redis.Dial("tcp", addr,
					redis.DialConnectTimeout(5*time.Second),
					redis.DialReadTimeout(5*time.Second),
					redis.DialWriteTimeout(5*time.Second))
			},
		}
	}
}
