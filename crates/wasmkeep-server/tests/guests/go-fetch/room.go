package main

// `GET /room/<question>?<name>`: what every SDK's client of a big room must
// answer alike (crates/wasmkeep-server/tests/room_langs.rs asks).

import (
	"fmt"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/room"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

func roomAt(p *room.Position) string {
	if p == nil {
		return "-"
	}
	return fmt.Sprint(p.E, ".", p.N)
}

func roomPublished(at []room.Position, err error) string {
	if err != nil {
		return err.Error()
	}
	var all []string
	for _, p := range at {
		all = append(all, roomAt(&p))
	}
	return strings.Join(all, " ")
}

func roomSaid(h room.History, err error) string {
	if err != nil {
		return err.Error()
	}
	lost := "-"
	if h.Lost != nil {
		lost = fmt.Sprint(h.Lost.E, ".", h.Lost.Base)
	}
	all := []string{fmt.Sprintf("head %s lost %s reset %s more %t", roomAt(&h.Head), lost, roomAt(h.Reset), h.More)}
	for _, m := range h.Messages {
		id := m.ID
		if id == "" {
			id = "-"
		}
		all = append(all, roomAt(&m.Position)+" "+id+" "+m.Body)
	}
	return strings.Join(all, " | ")
}

// roomAnswer answers question (the path after /room/) on the room name.
func roomAnswer(question, name string) string {
	r := room.New("room/"+name, wasmkeep.Caller)
	switch question {
	case "publish":
		return roomPublished(r.Publish(room.Publish{Body: "plain", ID: "x"}, room.Publish{Body: "\ufeffbody", ID: "\ufeffx"}))
	case "again":
		return roomPublished(r.Publish(room.Publish{Body: "other", ID: "x"}, room.Publish{Body: "third"}))
	case "head":
		return roomSaid(r.History(room.HistoryOptions{}))
	case "history":
		return roomSaid(r.History(room.HistoryOptions{After: &room.Position{E: 1}}))
	case "after":
		return roomSaid(r.History(room.HistoryOptions{After: &room.Position{E: 1, N: 1}, Limit: 1}))
	case "last":
		one := 1
		return roomSaid(r.History(room.HistoryOptions{Last: &one}))
	case "elsewhere":
		return roomSaid(r.History(room.HistoryOptions{After: &room.Position{E: 9, N: 9}}))
	case "page":
		page, err := r.HistoryJSON(&room.Position{E: 1, N: 2}, 256)
		if err != nil {
			return err.Error()
		}
		return string(page)
	case "empty":
		return roomPublished(r.Publish())
	case "nowhere":
		return roomSaid(room.New("nobody/a", wasmkeep.Caller).History(room.HistoryOptions{}))
	}
	return "no such question"
}
