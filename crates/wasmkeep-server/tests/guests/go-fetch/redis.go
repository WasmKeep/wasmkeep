package main

// `GET /redis/<question>?<key>`: what every SDK's Redis client must answer
// alike (../redis-actor/src/langs.rs is the Rust one;
// crates/wasmkeep-server/tests/connect_langs.rs asks).

import (
	"errors"
	"fmt"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/redis"
)

func redisFailed(err error) string {
	var e *redis.Error
	if !errors.As(err, &e) {
		panic(err)
	}
	return fmt.Sprintf("%s %s %s: %s", e.Kind, yes(e.UnknownOutcome), yes(e.SafeToRetry()), e)
}

func redisReply(reply any) string {
	switch v := reply.(type) {
	case nil:
		return "nil"
	case redis.Status:
		return "status " + string(v)
	case int64:
		return fmt.Sprint("integer ", v)
	case []byte:
		return fmt.Sprintf("bulk %x", v)
	case redis.ReplyError:
		return "error " + v.Error()
	case []any:
		var items []string
		for _, i := range v {
			items = append(items, redisReply(i))
		}
		return "[" + strings.Join(items, ", ") + "]"
	}
	return fmt.Sprintf("%#v", reply)
}

func redisSaid(reply any, err error) string {
	if err != nil {
		return redisFailed(err)
	}
	return redisReply(reply)
}

func redisSeveral(replies []any, err error) string {
	if err != nil {
		return redisFailed(err)
	}
	var all []string
	for _, r := range replies {
		all = append(all, redisReply(r))
	}
	return strings.Join(all, " ; ")
}

// redisAnswer answers question (the path after /redis/) on key.
func redisAnswer(question, key string) string {
	n := key + ".n"
	switch question {
	case "set":
		return redisSaid(redis.Command("main", "SET", key, "déjà", "NX"))
	case "get":
		return redisSaid(redis.Command("main", "GET", key))
	case "incr":
		return redisSaid(redis.Command("main", "INCR", key))
	case "count":
		return redisSaid(redis.Command("main", "GET", n))
	case "script":
		return redisSaid(redis.Command("main", "EVAL",
			"return {1, redis.error_reply('ERR inner'), {'x', {}}, false}", 0))
	case "script-fails":
		return redisSaid(redis.Command("main", "eval", "return redis.error_reply('MINE no')", 0))
	case "refused":
		return redisSaid(redis.Command("main", "BLPOP", key, 0))
	case "nowhere", "down":
		return redisSaid(redis.Command(question, "GET", key))
	case "large":
		return redisSaid(redis.Command("main", "EVAL", "local t = {} for i = 1, 1000 do t[i] = i end return t", 0))
	case "pipeline":
		return redisSeveral(redis.Pipeline("main", redis.Cmd("SET", n, 40), redis.Cmd("INCRBY", n, 2),
			redis.Cmd("INCR", key), redis.Cmd("GET", "langs.missing")))
	case "atomic":
		return redisSeveral(redis.Atomic("main", redis.Cmd("INCR", n), redis.Cmd("EXPIRE", n, 60), redis.Cmd("INCR", key)))
	case "atomic-refused":
		return redisSeveral(redis.Atomic("main", redis.Cmd("INCR", n), redis.Cmd("SET", n)))
	}
	return "no such question"
}
