package mysql

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/aaron/im/pkg/repository"
)

type messageRepository struct {
	db *sql.DB
}

func NewMessageRepository(db *sql.DB) repository.MessageRepository {
	return &messageRepository{db: db}
}

func (r *messageRepository) SaveMessage(ctx context.Context, msg *repository.Message) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO t_message (id, conv_id, seq, sender_id, msg_type, content, client_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		msg.MsgID, msg.ConvID, msg.Seq, msg.SenderID, msg.MsgType, msg.Content, msg.ClientID, msg.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("save message: %w", err)
	}
	return nil
}

func (r *messageRepository) GetMessagesBySeq(ctx context.Context, convID string, startSeq int64, limit int32) ([]*repository.Message, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT id, conv_id, seq, sender_id, msg_type, content, client_id, created_at FROM t_message WHERE conv_id = ? AND seq > ? ORDER BY seq LIMIT ?`,
		convID, startSeq, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("get messages by seq: %w", err)
	}
	defer rows.Close()

	var msgs []*repository.Message
	for rows.Next() {
		msg := &repository.Message{}
		if err := rows.Scan(&msg.MsgID, &msg.ConvID, &msg.Seq, &msg.SenderID, &msg.MsgType, &msg.Content, &msg.ClientID, &msg.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan message: %w", err)
		}
		msgs = append(msgs, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate messages: %w", err)
	}
	return msgs, nil
}

func (r *messageRepository) GetMessageByID(ctx context.Context, msgID int64) (*repository.Message, error) {
	msg := &repository.Message{}
	err := r.db.QueryRowContext(ctx,
		`SELECT id, conv_id, seq, sender_id, msg_type, content, client_id, created_at FROM t_message WHERE id = ?`,
		msgID,
	).Scan(&msg.MsgID, &msg.ConvID, &msg.Seq, &msg.SenderID, &msg.MsgType, &msg.Content, &msg.ClientID, &msg.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get message by id: %w", err)
	}
	return msg, nil
}
