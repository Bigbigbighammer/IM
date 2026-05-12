package repository

import "context"

type SeqRepository interface {
	NextSeq(ctx context.Context, convID string) (int64, error)
	GetSeq(ctx context.Context, convID string) (int64, error)
}
