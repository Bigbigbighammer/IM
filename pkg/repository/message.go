package repository

import (
	"context"
	"time"
)

type Message struct {
	MsgID     int64
	ConvID    string
	Seq       int64
	SenderID  string
	MsgType   int32
	Content   string
	ClientID  string
	CreatedAt time.Time
}

type MessageRepository interface {
	SaveMessage(ctx context.Context, msg *Message) error
	GetMessagesBySeq(ctx context.Context, convID string, startSeq int64, limit int32) ([]*Message, error)
	GetMessageByID(ctx context.Context, msgID int64) (*Message, error)
}
