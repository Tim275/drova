package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

type fakeReader struct {
	msgs      []kafka.Message
	committed []int64
}

func (f *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	if len(f.msgs) == 0 {
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	m := f.msgs[0]
	f.msgs = f.msgs[1:]
	return m, nil
}

func (f *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	for _, m := range msgs {
		f.committed = append(f.committed, m.Offset)
	}
	return nil
}

// runRetries feeds retry messages to a service in group "mine" whose publishes all fail.
func runRetries(t *testing.T, msgs ...RetryMessage) (handled []string, committed []int64) {
	t.Helper()
	k := NewKafka([]string{"127.0.0.1:1"})
	k.Close()

	stopped, stop := context.WithCancel(context.Background())
	stop()
	k.ConsumeMessages(stopped, "topic", "mine", func(_ context.Context, b []byte) error {
		handled = append(handled, string(b))
		if string(b) == `"bad"` {
			return errors.New("handler failed")
		}
		return nil
	})
	k.Wait()

	r := &fakeReader{}
	for i, m := range msgs {
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		r.msgs = append(r.msgs, kafka.Message{Offset: int64(i), Value: b})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	k.processRetries(ctx, r, TopicRetry1, 2)
	if ctx.Err() == nil {
		t.Fatal("consumer stopped before shutdown")
	}
	return handled, r.committed
}

func retryOf(group, payload string) RetryMessage {
	return RetryMessage{OriginalTopic: "topic", OriginalGroupID: group, Payload: json.RawMessage(payload)}
}

func TestProcessRetries_PublishFails_NoLaterCommit(t *testing.T) {
	_, committed := runRetries(t, retryOf("mine", `"bad"`), retryOf("mine", `"good"`))

	if len(committed) != 0 {
		t.Fatalf("nothing may be committed past the unpublished message, got offsets %v", committed)
	}
}

func TestProcessRetries_SkipsOtherConsumerGroups(t *testing.T) {
	handled, committed := runRetries(t, retryOf("theirs", `"theirs"`), retryOf("mine", `"mine"`))

	if len(handled) != 1 || handled[0] != `"mine"` {
		t.Fatalf("want only our own message handled, got %v", handled)
	}
	if len(committed) != 2 {
		t.Fatalf("want both offsets committed, got %v", committed)
	}
}

func TestProcessMessages_KafkaDown_NothingCommitted(t *testing.T) {
	k := NewKafka([]string{"127.0.0.1:1"})
	k.Close()

	r := &fakeReader{msgs: []kafka.Message{{Offset: 0, Value: []byte(`"bad"`)}, {Offset: 1, Value: []byte(`"good"`)}}}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	k.processMessages(ctx, r, "topic", "mine", func(_ context.Context, b []byte) error {
		if string(b) == `"bad"` {
			return errors.New("handler failed")
		}
		return nil
	})

	if len(r.committed) != 0 {
		t.Fatalf("message lost, committed offsets %v", r.committed)
	}
}
