package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/vladislavSolovieff/notification-processor/internal/storage"
)

type Handler struct {
	repo      *storage.Repo
	maxTries  int
	baseDelay time.Duration
}

func NewHandler(repo *storage.Repo) *Handler {
	return &Handler{
		repo:      repo,
		maxTries:  3,
		baseDelay: 200 * time.Millisecond,
	}
}

func (h *Handler) Handle(ctx context.Context, msg kafkago.Message) (commit bool, err error) {
	var ev Event
	if uErr := json.Unmarshal(msg.Value, &ev); uErr != nil {
		if pErr := h.repo.InsertPoisonMessage(ctx, msg.Topic, msg.Partition, msg.Offset, msg.Value, uErr); pErr != nil {
			return false, fmt.Errorf("poison store failed: %w", pErr)
		}
		log.Printf("poison pill committed: topic=%s partition=%d offset=%d err=%v", msg.Topic, msg.Partition, msg.Offset, uErr)
		return true, nil
	}

	if ev.EventID == "" || ev.UserID == 0 || ev.EventType == "" || ev.Timestamp.IsZero() {
		vErr := fmt.Errorf("invalid event: event_id/user_id/event_type/timestamp required (event_id=%q user_id=%d type=%q ts=%v)",
			ev.EventID, ev.UserID, ev.EventType, ev.Timestamp)
		if pErr := h.repo.InsertPoisonMessage(ctx, msg.Topic, msg.Partition, msg.Offset, msg.Value, vErr); pErr != nil {
			return false, fmt.Errorf("invalid event poison store failed: %w", pErr)
		}
		log.Printf("invalid event committed as poison: topic=%s partition=%d offset=%d err=%v", msg.Topic, msg.Partition, msg.Offset, vErr)
		return true, nil
	}

	chans, rErr := ChannelsFor(ev.EventType)
	if rErr != nil {
		if pErr := h.repo.InsertPoisonMessage(ctx, msg.Topic, msg.Partition, msg.Offset, msg.Value, rErr); pErr != nil {
			return false, fmt.Errorf("unknown type poison store failed: %w", pErr)
		}
		log.Printf("unknown event_type committed as poison: topic=%s partition=%d offset=%d err=%v", msg.Topic, msg.Partition, msg.Offset, rErr)
		return true, nil
	}

	channelStrings := make([]string, 0, len(chans))
	for _, ch := range chans {
		channelStrings = append(channelStrings, string(ch))
	}

	_, _, upErr := h.repo.UpsertEventAndNotifications(ctx, ev.EventID, ev.UserID, string(ev.EventType), ev.Timestamp, ev.Payload, channelStrings)
	if upErr != nil {
		// DB issue -> don't commit, retry later
		return false, fmt.Errorf("upsert event/notifications: %w", upErr)
	}

	pending, pErr := h.repo.ListPendingNotificationsByEvent(ctx, ev.EventID)
	if pErr != nil {
		return false, fmt.Errorf("list pending: %w", pErr)
	}

	for _, n := range pending {
		n := n
		if n.Attempts >= h.maxTries {
			continue
		}

		attempts, sendErr := RetryDelivery(ctx, h.maxTries-n.Attempts, h.baseDelay, func(ctx context.Context) error {
			err := Send(ctx, n.UserID, Channel(n.Channel), ev.EventID)
			if err == nil {
				log.Printf("DELIVERED user_id=%d channel=%s event_id=%s", n.UserID, n.Channel, ev.EventID)
			}
			return err
		})

		if sendErr == nil {
			for i := 0; i < attempts; i++ {
				if i < attempts-1 {
					tmp := "temporary error"
					if err := h.repo.MarkAttempt(ctx, n.ID, "failed_temp", &tmp); err != nil {
						return false, fmt.Errorf("mark intermediate temp failure: %w", err)
					}
					continue
				}

				if err := h.repo.MarkAttempt(ctx, n.ID, "sent", nil); err != nil {
					return false, fmt.Errorf("mark sent: %w", err)
				}
			}
			continue
		}

		lastStr := sendErr.Error()

		finalStatus := "failed_temp"
		if IsPermanent(sendErr) {
			finalStatus = "failed_perm"
		}

		for i := 0; i < attempts; i++ {
			if i < attempts-1 {
				tmp := "temporary error"
				if err := h.repo.MarkAttempt(ctx, n.ID, "failed_temp", &tmp); err != nil {
					return false, fmt.Errorf("mark intermediate temp failure: %w", err)
				}
				continue
			}

			if err := h.repo.MarkAttempt(ctx, n.ID, finalStatus, &lastStr); err != nil {
				return false, fmt.Errorf("mark failed: %w", err)
			}
		}
	}

	if _, stErr := h.repo.UpdateEventStatusIfComplete(ctx, ev.EventID); stErr != nil {
		return false, fmt.Errorf("update event status: %w", stErr)
	}

	return true, nil
}
