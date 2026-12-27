package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/metadata"
	"github.com/segmentio/kafka-go/protocol/produce"
)

// fakeBroker accepts every write and keeps the last value per topic.
type fakeBroker map[string][]byte

func (f fakeBroker) RoundTrip(_ context.Context, _ net.Addr, req kafka.Request) (kafka.Response, error) {
	switch r := req.(type) {
	case *metadata.Request:
		res := &metadata.Response{Brokers: []metadata.ResponseBroker{{NodeID: 1}}}
		for _, name := range r.TopicNames {
			res.Topics = append(res.Topics, metadata.ResponseTopic{
				Name: name, Partitions: []metadata.ResponsePartition{{LeaderID: 1}},
			})
		}
		return res, nil
	case *produce.Request:
		t := r.Topics[0]
		rec, err := t.Partitions[0].RecordSet.Records.ReadRecord()
		if err != nil {
			return nil, err
		}
		if f[t.Topic], err = protocol.ReadAll(rec.Value); err != nil {
			return nil, err
		}
		return &produce.Response{Topics: []produce.ResponseTopic{{
			Topic: t.Topic, Partitions: []produce.ResponsePartition{{}},
		}}}, nil
	}
	return nil, io.ErrUnexpectedEOF
}

func TestPublishToRetry_BrokenJSONGoesToDLQ(t *testing.T) {
	broken := map[string][]byte{
		"cut off":  []byte(`{"trip_id":"t1"`),
		"not utf8": {0xff, 0x00, 0xfe},
		"empty":    {},
	}
	for name, value := range broken {
		t.Run(name, func(t *testing.T) {
			broker := fakeBroker{}
			k := NewKafka([]string{"127.0.0.1:1"})
			k.writer.Transport = broker
			t.Cleanup(k.Close)

			msg := kafka.Message{Topic: "topic", Key: []byte("k"), Value: value}
			if err := k.publishToRetry(context.Background(), msg, "mine", 1, errors.New("bad json")); err != nil {
				t.Fatalf("message would be dropped: %v", err)
			}
			if len(broker) != 1 {
				t.Fatalf("want only the DLQ written, got %d topics", len(broker))
			}

			var got DLQMessage
			if err := json.Unmarshal(broker[TopicDeadLetterQueue], &got); err != nil {
				t.Fatalf("DLQ message: %v", err)
			}
			var original []byte
			if err := json.Unmarshal(got.Payload, &original); err != nil {
				t.Fatalf("payload: %v", err)
			}
			if string(original) != string(value) || got.PayloadEncoding != "base64" || got.OriginalTopic != "topic" {
				t.Errorf("original not preserved: %+v", got)
			}
		})
	}
}

func TestPublishToRetry_ValidJSONIsRetried(t *testing.T) {
	broker := fakeBroker{}
	k := NewKafka([]string{"127.0.0.1:1"})
	k.writer.Transport = broker
	t.Cleanup(k.Close)

	msg := kafka.Message{Topic: "topic", Value: []byte(`{"trip_id":"t1"}`)}
	if err := k.publishToRetry(context.Background(), msg, "mine", 1, errors.New("db down")); err != nil {
		t.Fatal(err)
	}
	var got RetryMessage
	if err := json.Unmarshal(broker[TopicRetry1], &got); err != nil {
		t.Fatalf("want a message on %s: %v", TopicRetry1, err)
	}
	if string(got.Payload) != `{"trip_id":"t1"}` {
		t.Errorf("payload changed: %s", got.Payload)
	}
}
