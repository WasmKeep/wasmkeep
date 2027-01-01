package db

// The migrations that a client brings (ADR 0029), as db/migrate-vectors.txt has
// them for every SDK.

import (
	"errors"
	"strconv"

	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
)

// digest is a chain over the exact bytes of each statement, against accidents and
// not attacks.
func digest(migrations []string) string {
	last := ""
	for _, sql := range migrations {
		last = strconv.FormatUint(directory.Point(last+":"+sql), 16)
		last = "0000000000000000"[len(last):] + last
	}
	return last
}

// named is what a request adds after its statements; "" without migrations.
func named(migrations []string) string {
	if len(migrations) == 0 {
		return ""
	}
	return `,"migrations":{"count":` + strconv.Itoa(len(migrations)) + `,"digest":"` + digest(migrations) + `"}`
}

func encodeList(migrations []string) []byte {
	out := []byte(`{"migrations":[`)
	for i, sql := range migrations {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendString(out, sql)
	}
	return append(out, "]}"...)
}

// errorCode is the `error` of an answer that is one.
func errorCode(body []byte) string {
	j, _ := parse(body)
	o, _ := j.(object)
	code, _ := o["error"].(string)
	return code
}

// explained is what a client with migrations says of an answer that a class of
// before them gives.
func explained(body []byte, err error) error {
	var e *Error
	if !errors.As(err, &e) || e.Kind != Refused {
		return err
	}
	if code := errorCode(body); code == "bad-request" || code == "not-found" {
		e.Detail += " (a database class that is older than this client takes no migrations from it: " +
			"deploy db.wasm of 0.21 or later, or leave them out of the client)"
	}
	return e
}

func migrateFailed(why string) *Error {
	return &Error{Kind: Call, Statement: -1, Detail: "migrations: " + why + ". Nothing else of this request ran, " +
		"and each migration is applied once: it is safe to send again"}
}

// decodeMigrated is how many migrations this call applied.
func decodeMigrated(status uint16, body []byte) (int, error) {
	if status != 200 {
		_, err := decodeReply(status, body, nil)
		return 0, explained(body, err)
	}
	j, valid := parse(body)
	o, ok := only(j, "applied", "count")
	applied, whole := count(o["applied"])
	_, counted := count(o["count"])
	if !valid || !ok || !whole || !counted {
		return 0, migrateFailed(badReply().Error())
	}
	return int(applied), nil
}
