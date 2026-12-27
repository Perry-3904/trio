package election

type PlayerID string

type MessageType int

const (
	PreVote MessageType = iota + 1
	PreVoteReply
	VoteRequest
	VoteReply
	LeaderAnnounce
	StaleTerm
	Resign
)

type Message struct {
	Type      MessageType
	Term      uint64
	LastIndex uint64
	LastTerm  uint64
	Granted   bool
}

type Outbound struct {
	To  PlayerID
	Msg Message
}

type EventType int

const (
	LeaderElected EventType = iota + 1
	LeaderLost
	SteppedDown
)

type Event struct {
	Type   EventType
	Leader PlayerID
	Term   uint64
}

type Output struct {
	Messages []Outbound
	Events   []Event
}
