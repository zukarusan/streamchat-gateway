package chat

import "time"

// Store provides optional durable persistence for Hub messages and recordings.
// Implementations must keep AppendMessage and SaveRecording non-blocking so Hub.Publish never stalls.
type Store interface {
	AppendMessage(m Message)
	QueryBefore(beforeID string, limit int, f Filter) ([]Message, error)
	QueryRange(from, to time.Time, f Filter) ([]Message, error)
	SaveRecording(rec Recording)
	GetRecording(id string) (Recording, bool, error)
	Close() error
}
