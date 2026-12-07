// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sassoftware/phorcys/internal/amqpx"
	"github.com/sassoftware/phorcys/internal/amqpx/amqptest"
	"github.com/sassoftware/phorcys/internal/broker"
	"github.com/sassoftware/phorcys/internal/runtime"
)

const testQueue = "orders"

var fakeConfig = runtime.Config{AMQPURL: "amqp://fake/"}

const maxLength = "x-max-length"
const queueType = "x-queue-type"

// useFakeBroker swaps dialAMQP for the duration of the test and records the dialed URL.
func useFakeBroker(t *testing.T, conn *amqptest.Connection, dialErr error) *string {
	t.Helper()
	var dialedURL string
	orig := dialAMQP
	dialAMQP = func(url string, _ *tls.Config) (amqpx.Connection, error) {
		dialedURL = url
		if dialErr != nil {
			return nil, dialErr
		}
		return conn, nil
	}
	t.Cleanup(func() { dialAMQP = orig })
	return &dialedURL
}

func TestRepublishMessages_PublishesAllPayloadsWithConfirms(t *testing.T) {
	ch := amqptest.NewChannel()
	conn := amqptest.NewConnection(ch)
	dialedURL := useFakeBroker(t, conn, nil)
	messages := []amqp.Publishing{
		{Body: []byte("one")},
		{Body: []byte("two")},
		{Body: []byte("three")},
	}

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil, messages)

	require.NoError(t, err)
	assert.Equal(t, fakeConfig.AMQPURL, *dialedURL)
	assert.True(t, ch.ConfirmMode(), "confirm mode should be enabled")
	assert.False(t, ch.ConfirmNoWait())
	declared := ch.Declared()
	require.Len(t, declared, 1)
	assert.Equal(t, testQueue, declared[0].Name)
	assert.True(t, declared[0].Durable)
	assert.False(t, declared[0].AutoDelete)
	assert.False(t, declared[0].Exclusive)
	assert.False(t, declared[0].NoWait)
	assert.Equal(t, amqp.Table{queueType: quorumType}, declared[0].Args, "no definition recovered: falls back to minimal quorum-only args")

	published := ch.Published()
	require.Len(t, published, len(messages))
	for i, p := range published {
		assert.Equal(t, "", p.Exchange, "should use default exchange")
		assert.Equal(t, testQueue, p.Key)
		assert.False(t, p.Mandatory)
		assert.False(t, p.Immediate)
		assert.Equal(t, messages[i].Body, p.Msg.Body, "payload order must be preserved")
		assert.Equal(t, amqp.Persistent, p.Msg.DeliveryMode)
		assert.Equal(t, "application/octet-stream", p.Msg.ContentType)
	}
	assert.True(t, ch.Closed())
	assert.True(t, conn.Closed())
}

func TestRepublishMessages_EmptyPayloadsPublishesNothing(t *testing.T) {
	ch := amqptest.NewChannel()
	conn := amqptest.NewConnection(ch)
	useFakeBroker(t, conn, nil)

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil, nil)

	require.NoError(t, err)
	assert.Empty(t, ch.Published())
	assert.True(t, ch.Closed())
	assert.True(t, conn.Closed())
}

func TestRepublishMessages_DialError(t *testing.T) {
	dialErr := errors.New("connection refused")
	useFakeBroker(t, nil, dialErr)

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil, []amqp.Publishing{{Body: []byte("x")}})

	require.ErrorIs(t, err, dialErr)
	assert.ErrorContains(t, err, "failed to connect to broker")
}

func TestRepublishMessages_ChannelError(t *testing.T) {
	chErr := errors.New("channel max reached")
	conn := &amqptest.Connection{ChannelErr: chErr}
	useFakeBroker(t, conn, nil)

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil, []amqp.Publishing{{Body: []byte("x")}})

	require.ErrorIs(t, err, chErr)
	assert.ErrorContains(t, err, "failed to open channel")
	assert.True(t, conn.Closed())
}

func TestRepublishMessages_ConfirmModeError(t *testing.T) {
	confirmErr := errors.New("confirm not supported")
	ch := &amqptest.Channel{ConfirmErr: confirmErr}
	conn := amqptest.NewConnection(ch)
	useFakeBroker(t, conn, nil)

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil, []amqp.Publishing{{Body: []byte("x")}})

	require.ErrorIs(t, err, confirmErr)
	assert.ErrorContains(t, err, "failed to enable publisher confirmations")
	assert.Empty(t, ch.Published())
	assert.True(t, ch.Closed())
	assert.True(t, conn.Closed())
}

func TestRepublishMessages_QueueDeclareError(t *testing.T) {
	declareErr := errors.New("precondition failed")
	ch := &amqptest.Channel{DeclareErr: declareErr}
	useFakeBroker(t, amqptest.NewConnection(ch), nil)

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil, []amqp.Publishing{{Body: []byte("x")}})

	require.ErrorIs(t, err, declareErr)
	assert.ErrorContains(t, err, "failed to recreate queue")
	assert.Empty(t, ch.Published())
}

func TestRepublishMessages_PublishErrorStopsPublishing(t *testing.T) {
	pubErr := errors.New("channel closed")
	ch := &amqptest.Channel{PublishErrAt: map[int]error{1: pubErr}}
	useFakeBroker(t, amqptest.NewConnection(ch), nil)

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil,
		[]amqp.Publishing{
			{Body: []byte("a")},
			{Body: []byte("b")},
			{Body: []byte("c")},
		},
	)

	require.ErrorIs(t, err, pubErr)
	assert.ErrorContains(t, err, "failed publishing message 1")
	assert.Len(t, ch.Published(), 1)
}

func TestRepublishMessages_NackStopsPublishing(t *testing.T) {
	ch := &amqptest.Channel{NackAt: map[int]bool{1: true}}
	useFakeBroker(t, amqptest.NewConnection(ch), nil)

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil,
		[]amqp.Publishing{
			{Body: []byte("a")},
			{Body: []byte("b")},
			{Body: []byte("c")},
		},
	)

	require.ErrorContains(t, err, "negatively acknowledged message 1")
	assert.Len(t, ch.Published(), 2, "no messages should be published after a nack")
}

func TestRepublishMessages_ConfirmChannelClosed(t *testing.T) {
	ch := &amqptest.Channel{CloseConfirmsAt: map[int]bool{0: true}}
	useFakeBroker(t, amqptest.NewConnection(ch), nil)

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, nil,
		[]amqp.Publishing{
			{Body: []byte("a")},
			{Body: []byte("b")},
		},
	)

	require.ErrorContains(t, err, "confirmation channel closed while waiting for message 0")
	assert.Len(t, ch.Published(), 1)
}

func TestRepublishMessages_ContextCancelledWhileAwaitingConfirm(t *testing.T) {
	ch := &amqptest.Channel{NoConfirmAt: map[int]bool{0: true}}
	useFakeBroker(t, amqptest.NewConnection(ch), nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := RepublishMessages(ctx, fakeConfig, testQueue, nil,
		[]amqp.Publishing{
			{Body: []byte("a")},
			{Body: []byte("b")},
		},
	)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorContains(t, err, "timed out waiting for publisher confirmation for message 0")
	assert.Len(t, ch.Published(), 1)
}

func numberedMessages(n int) []amqp.Publishing {
	msgs := make([]amqp.Publishing, n)
	for i := range msgs {
		msgs[i] = amqp.Publishing{Body: []byte{byte(i)}}
	}
	return msgs
}

func TestRepublishMessagesWithOptions_StartOffsetSkipsLeadingMessages(t *testing.T) {
	ch := amqptest.NewChannel()
	useFakeBroker(t, amqptest.NewConnection(ch), nil)
	messages := numberedMessages(5)

	err := RepublishMessagesWithOptions(context.Background(), fakeConfig, testQueue, nil, messages, RepublishOptions{StartOffset: 3})

	require.NoError(t, err)
	published := ch.Published()
	require.Len(t, published, 2)
	assert.Equal(t, messages[3].Body, published[0].Msg.Body)
	assert.Equal(t, messages[4].Body, published[1].Msg.Body)
	assert.Len(t, ch.Declared(), 1, "queue is still declared when resuming")
}

func TestRepublishMessagesWithOptions_StartOffsetAtEndPublishesNothing(t *testing.T) {
	ch := amqptest.NewChannel()
	useFakeBroker(t, amqptest.NewConnection(ch), nil)
	called := false

	err := RepublishMessagesWithOptions(context.Background(), fakeConfig, testQueue, nil, numberedMessages(3),
		RepublishOptions{StartOffset: 3, OnBatch: func(int) error { called = true; return nil }})

	require.NoError(t, err)
	assert.Empty(t, ch.Published())
	assert.False(t, called, "no batch ran, so no progress callback")
	assert.Len(t, ch.Declared(), 1)
}

func TestRepublishMessagesWithOptions_InvalidStartOffset(t *testing.T) {
	for _, offset := range []int{-1, 4} {
		dialed := false
		orig := dialAMQP
		dialAMQP = func(string, *tls.Config) (amqpx.Connection, error) {
			dialed = true
			return nil, errors.New("should not dial")
		}

		err := RepublishMessagesWithOptions(context.Background(), fakeConfig, testQueue, nil, numberedMessages(3), RepublishOptions{StartOffset: offset})
		dialAMQP = orig

		require.ErrorContains(t, err, "invalid republish start offset", "offset %d", offset)
		assert.False(t, dialed, "offset %d must be rejected before connecting", offset)
	}
}

func TestRepublishMessagesWithOptions_OnBatchReportsCumulativeCounts(t *testing.T) {
	tests := []struct {
		name      string
		total     int
		offset    int
		batchSize int
		want      []int
	}{
		{"even batches", 6, 0, 3, []int{3, 6}},
		{"partial final batch", 5, 0, 2, []int{2, 4, 5}},
		{"offset included in count", 7, 2, 2, []int{4, 6, 7}},
		{"batch larger than input", 3, 0, 10, []int{3}},
		{"default batch size", DefaultRepublishBatchSize + 1, 0, 0, []int{DefaultRepublishBatchSize, DefaultRepublishBatchSize + 1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ch := amqptest.NewChannel()
			useFakeBroker(t, amqptest.NewConnection(ch), nil)
			var got []int
			var publishedAtCallback []int

			err := RepublishMessagesWithOptions(context.Background(), fakeConfig, testQueue, nil, numberedMessages(tc.total), RepublishOptions{
				StartOffset: tc.offset,
				BatchSize:   tc.batchSize,
				OnBatch: func(n int) error {
					got = append(got, n)
					publishedAtCallback = append(publishedAtCallback, len(ch.Published())+tc.offset)
					return nil
				},
			})

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.want, publishedAtCallback, "callback must run only after the batch was published")
			assert.Len(t, ch.Published(), tc.total-tc.offset)
		})
	}
}

func TestRepublishMessagesWithOptions_OnBatchErrorAbortsRepublish(t *testing.T) {
	ch := amqptest.NewChannel()
	useFakeBroker(t, amqptest.NewConnection(ch), nil)
	cbErr := errors.New("state save failed")
	calls := 0

	err := RepublishMessagesWithOptions(context.Background(), fakeConfig, testQueue, nil, numberedMessages(6), RepublishOptions{
		BatchSize: 2,
		OnBatch: func(int) error {
			calls++
			return cbErr
		},
	})

	require.ErrorIs(t, err, cbErr)
	assert.Equal(t, 1, calls)
	assert.Len(t, ch.Published(), 2, "no further batches after the callback fails")
}

func TestRepublishMessagesWithOptions_FailureInLaterBatchKeepsAbsoluteIndexAndEarlierProgress(t *testing.T) {
	ch := &amqptest.Channel{NackAt: map[int]bool{3: true}}
	useFakeBroker(t, amqptest.NewConnection(ch), nil)
	var got []int

	err := RepublishMessagesWithOptions(context.Background(), fakeConfig, testQueue, nil, numberedMessages(6), RepublishOptions{
		BatchSize: 2,
		OnBatch:   func(n int) error { got = append(got, n); return nil },
	})

	require.ErrorContains(t, err, "negatively acknowledged message 3")
	assert.Equal(t, []int{2}, got, "only the fully confirmed batch is reported")
}

// The test below exercises the real dialer against an unreachable broker.

func TestRepublishMessages_InvalidURLReturnsError(t *testing.T) {
	err := RepublishMessages(context.Background(), runtime.Config{AMQPURL: "amqp://invalid.host.test:5672/"}, "q", nil, []amqp.Publishing{{Body: []byte("x")}})
	assert.Error(t, err, "expected error when broker is unreachable")
}

func TestRepublishMessages_EmptyPayloadsConnectsButPublishesNothing(t *testing.T) {
	// With an unreachable URL the connection itself fails, so we can't test the
	// empty-payload fast-path without a live broker. We verify that a nil/empty
	// slice does not panic when passed.
	_ = RepublishMessages(context.Background(), runtime.Config{AMQPURL: "amqp://127.0.0.1:1/"}, "q", nil, nil)
	_ = RepublishMessages(context.Background(), runtime.Config{AMQPURL: "amqp://127.0.0.1:1/"}, "q", nil, []amqp.Publishing{})
}

func TestWaitForPublishConfirmation_Acknowledged(t *testing.T) {
	confirms := make(chan amqp.Confirmation, 1)
	confirms <- amqp.Confirmation{Ack: true}

	err := waitForPublishConfirmation(context.Background(), confirms, 0)

	require.NoError(t, err)
}

func TestWaitForPublishConfirmation_NegativelyAcknowledged(t *testing.T) {
	confirms := make(chan amqp.Confirmation, 1)
	confirms <- amqp.Confirmation{Ack: false}

	err := waitForPublishConfirmation(context.Background(), confirms, 2)

	require.ErrorContains(t, err, "negatively acknowledged message 2")
}

func TestWaitForPublishConfirmation_ClosedChannel(t *testing.T) {
	confirms := make(chan amqp.Confirmation)
	close(confirms)

	err := waitForPublishConfirmation(context.Background(), confirms, 0)

	require.ErrorContains(t, err, "confirmation channel closed")
}

func TestWaitForPublishConfirmation_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()

	err := waitForPublishConfirmation(ctx, make(chan amqp.Confirmation), 1)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "message 1")
}

// ---------------------------------------------------------------------------
// RepublishMessages — definition-driven declare/bind
// ---------------------------------------------------------------------------

func TestRepublishMessages_DeclaresFromDefinitionArgsAndDurability(t *testing.T) {
	ch := amqptest.NewChannel()
	conn := amqptest.NewConnection(ch)
	useFakeBroker(t, conn, nil)

	def := &QueueDefinition{
		Durable:    false,
		AutoDelete: true,
		Arguments:  map[string]any{queueType: quorumType, maxLength: json.Number("1000")},
	}

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, def, nil)
	require.NoError(t, err)

	declared := ch.Declared()
	require.Len(t, declared, 1)
	assert.False(t, declared[0].Durable)
	assert.True(t, declared[0].AutoDelete)
	assert.Equal(t, int64(1000), declared[0].Args[maxLength])
	assert.Equal(t, quorumType, declared[0].Args[queueType])
}

func TestRepublishMessages_AddsQueueTypeWhenMissingFromDefinition(t *testing.T) {
	ch := amqptest.NewChannel()
	conn := amqptest.NewConnection(ch)
	useFakeBroker(t, conn, nil)

	def := &QueueDefinition{Durable: true, Arguments: map[string]any{}}

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, def, nil)
	require.NoError(t, err)

	declared := ch.Declared()
	require.Len(t, declared, 1)
	assert.Equal(t, quorumType, declared[0].Args[queueType])
}

func TestRepublishMessages_RecreatesBindingsFromDefinition(t *testing.T) {
	ch := amqptest.NewChannel()
	conn := amqptest.NewConnection(ch)
	useFakeBroker(t, conn, nil)

	def := &QueueDefinition{
		Durable: true,
		Bindings: []broker.QueueBinding{
			{Source: testExchange, Destination: testQueue, DestinationType: queueArg, RoutingKey: testRK},
			{Source: "audit-exchange", Destination: testQueue, DestinationType: queueArg, RoutingKey: "audit.rk",
				Arguments: map[string]any{"x-match": "all"}},
		},
	}

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, def, nil)
	require.NoError(t, err)

	bindings := ch.Bindings()
	require.Len(t, bindings, 2)
	assert.Equal(t, testExchange, bindings[0].Exchange)
	assert.Equal(t, testRK, bindings[0].Key)
	assert.Equal(t, "audit-exchange", bindings[1].Exchange)
	assert.Equal(t, "all", bindings[1].Args["x-match"])
}

func TestRepublishMessages_BindErrorReturnsError(t *testing.T) {
	bindErr := errors.New("binding precondition failed")
	ch := &amqptest.Channel{BindErr: bindErr}
	conn := amqptest.NewConnection(ch)
	useFakeBroker(t, conn, nil)

	def := &QueueDefinition{
		Durable:  true,
		Bindings: []broker.QueueBinding{{Source: "orders-exchange", Destination: testQueue, RoutingKey: testRK}},
	}

	err := RepublishMessages(context.Background(), fakeConfig, testQueue, def, nil)
	require.ErrorIs(t, err, bindErr)
	assert.ErrorContains(t, err, "failed to recreate binding from exchange")
}

// ---------------------------------------------------------------------------
// toAMQPTable
// ---------------------------------------------------------------------------

func TestToAMQPTable_ConvertsJSONNumberIntAndFloat(t *testing.T) {
	out := toAMQPTable(map[string]any{
		"int-like":   json.Number("42"),
		"float-like": json.Number("3.14"),
	})
	assert.Equal(t, int64(42), out["int-like"])
	assert.Equal(t, 3.14, out["float-like"])
}

func TestToAMQPTable_ConvertsNestedMapsAndArrays(t *testing.T) {
	out := toAMQPTable(map[string]any{
		"nested": map[string]any{"x-match": "all", "count": json.Number("2")},
		"list":   []any{json.Number("1"), "two"},
	})

	nested, ok := out["nested"].(amqp.Table)
	require.True(t, ok, "nested map must become amqp.Table, got %T", out["nested"])
	assert.Equal(t, "all", nested["x-match"])
	assert.Equal(t, int64(2), nested["count"])

	list, ok := out["list"].([]any)
	require.True(t, ok)
	assert.Equal(t, int64(1), list[0])
	assert.Equal(t, "two", list[1])
}

func TestToAMQPTable_NilArgsReturnsEmptyTable(t *testing.T) {
	assert.Equal(t, amqp.Table{}, toAMQPTable(nil))
}

func TestToAMQPTable_PassesThroughBoolAndString(t *testing.T) {
	out := toAMQPTable(map[string]any{"flag": true, "name": testQueue})
	assert.Equal(t, true, out["flag"])
	assert.Equal(t, testQueue, out["name"])
}
