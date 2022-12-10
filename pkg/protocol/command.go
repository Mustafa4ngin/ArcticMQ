package protocol

type CommandType uint8

const (
	CmdPublish     CommandType = 1
	CmdSubscribe   CommandType = 2
	CmdUnsubscribe CommandType = 3
	CmdAck         CommandType = 4
	CmdNack        CommandType = 5
	CmdPing        CommandType = 6
	CmdPong        CommandType = 7
	CmdCreateTopic CommandType = 8
	CmdDeleteTopic CommandType = 9
	CmdListTopics  CommandType = 10
	CmdJoinGroup   CommandType = 11
	CmdLeaveGroup  CommandType = 12
	CmdCommitOffset CommandType = 13
	CmdFetchMessages CommandType = 14
	CmdError       CommandType = 15
	CmdOK          CommandType = 16
	CmdHeartbeat   CommandType = 17
	CmdStats       CommandType = 18
)

func (c CommandType) String() string {
	switch c {
	case CmdPublish:
		return "PUBLISH"
	case CmdSubscribe:
		return "SUBSCRIBE"
	case CmdUnsubscribe:
		return "UNSUBSCRIBE"
	case CmdAck:
		return "ACK"
	case CmdNack:
		return "NACK"
	case CmdPing:
		return "PING"
	case CmdPong:
		return "PONG"
	case CmdCreateTopic:
		return "CREATE_TOPIC"
	case CmdDeleteTopic:
		return "DELETE_TOPIC"
	case CmdListTopics:
		return "LIST_TOPICS"
	case CmdJoinGroup:
		return "JOIN_GROUP"
	case CmdLeaveGroup:
		return "LEAVE_GROUP"
	case CmdCommitOffset:
		return "COMMIT_OFFSET"
	case CmdFetchMessages:
		return "FETCH"
	case CmdError:
		return "ERROR"
	case CmdOK:
		return "OK"
	case CmdHeartbeat:
		return "HEARTBEAT"
	case CmdStats:
		return "STATS"
	default:
		return "UNKNOWN"
	}
}

func (c CommandType) IsClientCommand() bool {
	switch c {
	case CmdPublish, CmdSubscribe, CmdUnsubscribe, CmdAck, CmdNack,
		CmdPing, CmdCreateTopic, CmdDeleteTopic, CmdListTopics,
		CmdJoinGroup, CmdLeaveGroup, CmdCommitOffset, CmdFetchMessages,
		CmdHeartbeat, CmdStats:
		return true
	}
	return false
}

func (c CommandType) IsServerResponse() bool {
	switch c {
	case CmdPong, CmdError, CmdOK:
		return true
	}
	return false
}

func (c CommandType) RequiresPayload() bool {
	switch c {
	case CmdPublish, CmdSubscribe, CmdUnsubscribe, CmdAck, CmdNack,
		CmdCreateTopic, CmdDeleteTopic, CmdJoinGroup, CmdLeaveGroup,
		CmdCommitOffset, CmdFetchMessages:
		return true
	}
	return false
}