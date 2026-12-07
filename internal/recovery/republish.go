// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/sassoftware/phorcys/internal/amqpx"
	"github.com/sassoftware/phorcys/internal/runtime"
)

// dialAMQP is a variable so tests can substitute a fake broker connection.
var dialAMQP = amqpx.Dial

// minimalQueueArgs is the last-resort declare argument set used when no queue
// definition could be recovered: just enough to recreate it as a quorum
// queue. Callers must log a loud warning that the original arguments
// (delivery limits, dead-letter-exchange, etc.) were lost.
func minimalQueueArgs() amqp.Table {
	return amqp.Table{"x-queue-type": "quorum"}
}

// toAMQPTable converts JSON-decoded arguments (map[string]any, with
// json.Number for numeric fields — see broker.FetchQueueDefinition) into an
// amqp.Table whose value types amqp091-go's wire encoder understands: nested
// maps become amqp.Table, json.Number becomes int64 (or float64 if it has a
// fractional/exponent part), and everything else passes through unchanged.
func toAMQPTable(args map[string]any) amqp.Table {
	table := amqp.Table{}
	for k, v := range args {
		table[k] = toAMQPValue(v)
	}
	return table
}

func toAMQPValue(v any) any {
	switch val := v.(type) {
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i
		}
		if f, err := val.Float64(); err == nil {
			return f
		}
		return val.String()
	case map[string]any:
		return toAMQPTable(val)
	case []any:
		out := make([]any, len(val))
		for i, e := range val {
			out[i] = toAMQPValue(e)
		}
		return out
	default:
		return v
	}
}

const (
	// DefaultRepublishBatchSize is the number of messages published between
	// progress callbacks when RepublishOptions.BatchSize is not set.
	DefaultRepublishBatchSize = 500

	// republishBatchTimeout bounds the time allowed to publish and confirm
	// a single batch.
	republishBatchTimeout = 60 * time.Second
)

// RepublishOptions controls how RepublishMessagesWithOptions publishes.
type RepublishOptions struct {
	// StartOffset is the number of leading messages to skip, used to resume
	// a republish that was interrupted. It must be within [0, len(messages)].
	StartOffset int
	// BatchSize is the number of messages per batch; values <= 0 select
	// DefaultRepublishBatchSize.
	BatchSize int
	// OnBatch, if set, is called after each batch is fully confirmed by the
	// broker with the total number of messages published so far, including
	// StartOffset. A non-nil error aborts the republish.
	OnBatch func(published int) error
}

// RepublishMessages publishes all messages in a single pass with default
// batching and no progress reporting. See RepublishMessagesWithOptions.
func RepublishMessages(ctx context.Context, cfg runtime.Config, targetQueue string, def *QueueDefinition, messages []amqp.Publishing) error {
	return RepublishMessagesWithOptions(ctx, cfg, targetQueue, def, messages, RepublishOptions{})
}

// RepublishMessagesWithOptions connects to the broker, recreates targetQueue
// (and its bindings) from def, and publishes messages[opts.StartOffset:] to
// the default exchange using targetQueue as the routing key, so each message
// is delivered back to the original queue. Original properties (headers,
// content-type, delivery-mode, etc.) recovered from the queue's data files
// are preserved; DeliveryMode and ContentType fall back to sane defaults
// when they could not be recovered. A nil def means no definition could be
// recovered: the queue is declared as quorum-only and a warning is logged,
// since the original arguments and bindings are lost.
//
// Messages are published in batches, each with its own timeout, and
// opts.OnBatch is invoked after every confirmed batch so callers can
// checkpoint progress.
func RepublishMessagesWithOptions(ctx context.Context, cfg runtime.Config, targetQueue string, def *QueueDefinition, messages []amqp.Publishing, opts RepublishOptions) error {
	if opts.StartOffset < 0 || opts.StartOffset > len(messages) {
		return fmt.Errorf("invalid republish start offset %d: must be between 0 and %d", opts.StartOffset, len(messages))
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultRepublishBatchSize
	}

	conn, err := dialAMQP(cfg.AMQPURL, cfg.TLS)
	if err != nil {
		return fmt.Errorf("failed to connect to broker: %w", err)
	}
	defer func() { _ = conn.Close() }()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open channel: %w", err)
	}
	defer func() { _ = ch.Close() }()

	if err = ch.Confirm(false); err != nil {
		return fmt.Errorf("failed to enable publisher confirmations: %w", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))

	durable, autoDelete := true, false
	args := minimalQueueArgs()
	if def != nil {
		durable = def.Durable
		autoDelete = def.AutoDelete
		args = toAMQPTable(def.Arguments)
		if _, ok := args["x-queue-type"]; !ok {
			args["x-queue-type"] = "quorum"
		}
	} else {
		log.Printf("[Republish] WARNING: no queue definition recovered for %s — declaring with x-queue-type=quorum only; original arguments were lost", targetQueue)
	}

	if _, err = ch.QueueDeclare(targetQueue, durable, autoDelete, false, false, args); err != nil {
		return fmt.Errorf("failed to recreate queue: %w", err)
	}

	if def != nil {
		for _, b := range def.Bindings {
			if err := ch.QueueBind(targetQueue, b.RoutingKey, b.Source, false, toAMQPTable(b.Arguments)); err != nil {
				return fmt.Errorf("failed to recreate binding from exchange %q: %w", b.Source, err)
			}
		}
	}

	for start := opts.StartOffset; start < len(messages); start += batchSize {
		end := min(start+batchSize, len(messages))
		if err = publishBatch(ctx, ch, confirms, targetQueue, messages, start, end); err != nil {
			return err
		}
		if opts.OnBatch != nil {
			if err = opts.OnBatch(end); err != nil {
				return fmt.Errorf("republish progress callback after %d messages: %w", end, err)
			}
		}
	}

	log.Printf("[Republish] Published %d messages to queue %s (skipped %d already published)",
		len(messages)-opts.StartOffset, targetQueue, opts.StartOffset)
	return nil
}

// publishBatch publishes messages[start:end] and waits for each confirm. The
// timeout applies to the batch as a whole.
func publishBatch(ctx context.Context, ch amqpx.Channel, confirms <-chan amqp.Confirmation, targetQueue string, messages []amqp.Publishing, start, end int) error {
	pubCtx, cancel := context.WithTimeout(ctx, republishBatchTimeout)
	defer cancel()

	for i := start; i < end; i++ {
		msg := messages[i]
		if msg.DeliveryMode == 0 {
			msg.DeliveryMode = amqp.Persistent
		}
		if msg.ContentType == "" {
			msg.ContentType = "application/octet-stream"
		}
		err := ch.PublishWithContext(pubCtx,
			"",          // default exchange
			targetQueue, // routing key = queue name
			false,
			false,
			msg,
		)
		if err != nil {
			return fmt.Errorf("failed publishing message %d: %w", i, err)
		}
		if err = waitForPublishConfirmation(pubCtx, confirms, i); err != nil {
			return err
		}
	}
	return nil
}

func waitForPublishConfirmation(ctx context.Context, confirms <-chan amqp.Confirmation, index int) error {
	select {
	case confirmation, ok := <-confirms:
		if !ok {
			return fmt.Errorf("publisher confirmation channel closed while waiting for message %d", index)
		}
		if !confirmation.Ack {
			return fmt.Errorf("broker negatively acknowledged message %d", index)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("timed out waiting for publisher confirmation for message %d: %w", index, ctx.Err())
	}
}
