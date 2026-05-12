package protocol

import "encoding/json"

const (
	TypeSendMsg        = "send_msg"
	TypeMsgAck         = "msg_ack"
	TypeNewMsgNotify   = "new_msg_notify"
	TypePullMsg        = "pull_msg"
	TypePullMsgResp    = "pull_msg_resp"
	TypeSendGroupMsg   = "send_group_msg"
	TypeHeartbeat      = "heartbeat"
	TypeHeartbeatAck   = "heartbeat_ack"
	TypePresenceChange = "presence_change"
TypeError          = "error"
)

type WSMessage struct {
	Type string          `json:"type"`
	Seq  int64           `json:"seq,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

type SendMsgData struct {
	ConvID   string `json:"conv_id"`
	ClientID string `json:"client_id"`
	MsgType  int32  `json:"msg_type"`
	Content  string `json:"content"`
}

type MsgAckData struct {
	MsgID   int64  `json:"msg_id"`
	Seq     int64  `json:"seq"`
	ConvID  string `json:"conv_id"`
}

type NewMsgNotifyData struct {
	ConvID   string `json:"conv_id"`
	Seq      int64  `json:"seq"`
	SenderID string `json:"sender_id"`
}

type PullMsgData struct {
	ConvID   string `json:"conv_id"`
	StartSeq int64  `json:"start_seq"`
	Limit    int32  `json:"limit,omitempty"`
}

type PullMsgRespData struct {
	Messages []MsgData `json:"messages"`
	HasMore  bool      `json:"has_more"`
}

type MsgData struct {
	MsgID    int64  `json:"msg_id"`
	ConvID   string `json:"conv_id"`
	Seq      int64  `json:"seq"`
	SenderID string `json:"sender_id"`
	MsgType  int32  `json:"msg_type"`
	Content  string `json:"content"`
	ClientID string `json:"client_id"`
}

type SendGroupMsgData struct {
	GroupID  string `json:"group_id"`
	ClientID string `json:"client_id"`
	MsgType  int32  `json:"msg_type"`
	Content  string `json:"content"`
}

type PresenceChangeData struct {
	UserID string `json:"user_id"`
	Online bool   `json:"online"`
}

type ErrorData struct {
	Code    int32  `json:"code"`
	Message string `json:"message"`
}
