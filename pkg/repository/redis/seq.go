package redis

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/aaron/im/pkg/repository"
)

type seqRepository struct {
	rdb *redis.Client
}

func NewSeqRepository(rdb *redis.Client) repository.SeqRepository {
	return &seqRepository{rdb: rdb}
}

func (r *seqRepository) NextSeq(ctx context.Context, convID string) (int64, error) {
	key := seqKey(convID)
	val, err := r.rdb.Incr(ctx, key).Result()
	if err != nil {
		return 0, fmt.Errorf("next seq: %w", err)
	}
	return val, nil
}

func (r *seqRepository) GetSeq(ctx context.Context, convID string) (int64, error) {
	key := seqKey(convID)
	val, err := r.rdb.Get(ctx, key).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("get seq: %w", err)
	}
	return val, nil
}

func seqKey(convID string) string {
	return fmt.Sprintf("conv:seq:%s", convID)
}
