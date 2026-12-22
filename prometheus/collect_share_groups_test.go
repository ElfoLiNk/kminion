package prometheus

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"go.uber.org/zap"

	"github.com/redpanda-data/kminion/v2/kafka"
	"github.com/redpanda-data/kminion/v2/minion"
)

const (
	shareTestTopic = "orders"
	shareTestGroup = "share-group"
)

var shareTestServices atomic.Int64

func newShareTestCluster(t *testing.T, opts ...kfake.Opt) *kfake.Cluster {
	t.Helper()
	opts = append([]kfake.Opt{kfake.NumBrokers(1), kfake.SeedTopics(2, shareTestTopic)}, opts...)
	cluster, err := kfake.NewCluster(opts...)
	require.NoError(t, err)
	t.Cleanup(cluster.Close)
	return cluster
}

// startShareGroup produces 5 records to partition 0 and 4 records to partition 1. A share group member acquires all of
// them and accepts the first 3 records of partition 0. The member stays in the group until the test ends.
func startShareGroup(t *testing.T, cluster *kfake.Cluster, group string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// By default, a share group starts at the latest offset.
	cluster.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	producer, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	defer producer.Close()
	for partition, count := range map[int32]int{0: 5, 1: 4} {
		for range count {
			record := &kgo.Record{Topic: shareTestTopic, Partition: partition, Value: []byte("v")}
			require.NoError(t, producer.ProduceSync(ctx, record).FirstErr())
		}
	}

	member, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.ConsumeTopics(shareTestTopic),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(200*time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(member.Close)

	accepted := 0
	for received := 0; received < 9; {
		// The next poll accepts all records without an explicit ack. Renew the others, so that they stay in flight.
		fetches := member.PollFetches(ctx)
		require.NoError(t, ctx.Err())
		for _, record := range fetches.Records() {
			received++
			if record.Partition == 0 && record.Offset < 3 {
				member.MarkAcks(kgo.AckAccept, record)
				accepted++
			} else {
				member.MarkAcks(kgo.AckRenew, record)
			}
		}
	}
	require.Equal(t, 3, accepted)
	require.NoError(t, member.FlushAcks(ctx))
}

// newShareTestService starts a minion service that has share groups enabled.
func newShareTestService(t *testing.T, cluster *kfake.Cluster, modify func(cfg *minion.Config)) *minion.Service {
	t.Helper()

	var kafkaCfg kafka.Config
	kafkaCfg.SetDefaults()
	kafkaCfg.Brokers = cluster.ListenAddrs()

	var cfg minion.Config
	cfg.SetDefaults()
	cfg.ShareGroups.Enabled = true
	if modify != nil {
		modify(&cfg)
	}
	require.NoError(t, cfg.Validate())

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	// The minion service registers its client metrics globally, so each service needs its own namespace.
	namespace := fmt.Sprintf("share_groups_test_%d", shareTestServices.Add(1))
	svc, err := minion.NewService(cfg, zap.NewNop(), kafka.NewService(kafkaCfg, zap.NewNop()), namespace, ctx)
	require.NoError(t, err)
	require.NoError(t, svc.Start(ctx))
	return svc
}

// scrape runs a full collection and returns the value of each series, with the labels in alphabetical order.
func scrape(t *testing.T, cluster *kfake.Cluster, modify func(cfg *minion.Config)) map[string]float64 {
	t.Helper()
	svc := newShareTestService(t, cluster, modify)

	e, err := NewExporter(Config{Namespace: "kminion"}, zap.NewNop(), svc)
	require.NoError(t, err)
	e.InitializeMetrics()

	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(e))
	families, err := registry.Gather()
	require.NoError(t, err)

	series := make(map[string]float64)
	for _, family := range families {
		for _, m := range family.GetMetric() {
			labels := make([]string, 0, len(m.GetLabel()))
			for _, l := range m.GetLabel() {
				if l.GetName() != "version" {
					labels = append(labels, l.GetName()+"="+l.GetValue())
				}
			}
			value := m.GetGauge().GetValue()
			series[family.GetName()+"{"+strings.Join(labels, ",")+"}"] = value
		}
	}
	return series
}

// shareSeries returns only the share group series.
func shareSeries(series map[string]float64) map[string]float64 {
	filtered := make(map[string]float64)
	for name, value := range series {
		if strings.HasPrefix(name, "kminion_kafka_share_group_") {
			filtered[name] = value
		}
	}
	return filtered
}

func TestCollectShareGroups(t *testing.T) {
	cluster := newShareTestCluster(t)
	startShareGroup(t, cluster, shareTestGroup)

	series := scrape(t, cluster, nil)

	share := shareSeries(series)
	require.Positive(t, share["kminion_kafka_share_group_epoch{group_id=share-group}"])
	delete(share, "kminion_kafka_share_group_epoch{group_id=share-group}")
	require.Equal(t, map[string]float64{
		"kminion_kafka_share_group_info{assignor=simple,coordinator_id=0,group_id=share-group,state=Stable}":            1,
		"kminion_kafka_share_group_members{group_id=share-group}":                                                       1,
		"kminion_kafka_share_group_topic_partition_start_offset{group_id=share-group,partition_id=0,topic_name=orders}": 3,
		"kminion_kafka_share_group_topic_partition_start_offset{group_id=share-group,partition_id=1,topic_name=orders}": 0,
		"kminion_kafka_share_group_topic_partition_lag{group_id=share-group,partition_id=0,topic_name=orders}":          2,
		"kminion_kafka_share_group_topic_partition_lag{group_id=share-group,partition_id=1,topic_name=orders}":          4,
		"kminion_kafka_share_group_topic_lag{group_id=share-group,topic_name=orders}":                                   6,
	}, share)

	// Share groups have no committed offsets, so the consumer group collectors must leave them out and not fail.
	require.Equal(t, float64(1), series["kminion_exporter_up{}"])
	for name := range series {
		require.False(t, strings.HasPrefix(name, "kminion_kafka_consumer_group_"), name)
	}
}

func TestCollectShareGroups_TopicGranularity(t *testing.T) {
	cluster := newShareTestCluster(t)
	startShareGroup(t, cluster, shareTestGroup)

	share := shareSeries(scrape(t, cluster, func(cfg *minion.Config) {
		cfg.ShareGroups.Granularity = minion.ShareGroupGranularityTopic
	}))

	require.Equal(t, float64(6), share["kminion_kafka_share_group_topic_lag{group_id=share-group,topic_name=orders}"])
	for name := range share {
		require.NotContains(t, name, "partition")
	}
}

// Brokers before Kafka 4.2 do not report the lag. It must be absent, and not -1 or 0.
func TestCollectShareGroups_BrokerWithoutLag(t *testing.T) {
	versions := kversion.Stable()
	versions.SetMaxKeyVersion(kmsg.DescribeShareGroupOffsets.Int16(), 0)
	cluster := newShareTestCluster(t, kfake.MaxVersions(versions))
	startShareGroup(t, cluster, shareTestGroup)

	series := scrape(t, cluster, nil)

	require.Equal(t, float64(1), series["kminion_exporter_up{}"])
	require.Equal(t, float64(3), series["kminion_kafka_share_group_topic_partition_start_offset{group_id=share-group,partition_id=0,topic_name=orders}"])
	for name := range shareSeries(series) {
		require.NotContains(t, name, "lag")
	}
}

func TestCollectShareGroups_BrokerWithoutShareGroups(t *testing.T) {
	cluster := newShareTestCluster(t, kfake.MaxVersions(kversion.V3_9_0()))

	require.False(t, newShareTestService(t, cluster, nil).Cfg.ShareGroups.Enabled)

	series := scrape(t, cluster, nil)

	require.Equal(t, float64(1), series["kminion_exporter_up{}"])
	require.Empty(t, shareSeries(series))
}

func TestCollectShareGroups_DisabledExportsNothing(t *testing.T) {
	cluster := newShareTestCluster(t)
	startShareGroup(t, cluster, shareTestGroup)

	series := scrape(t, cluster, func(cfg *minion.Config) { cfg.ShareGroups.Enabled = false })

	require.Equal(t, float64(1), series["kminion_exporter_up{}"])
	require.Empty(t, shareSeries(series))
}

func TestCollectShareGroups_GroupFilter(t *testing.T) {
	cluster := newShareTestCluster(t)
	startShareGroup(t, cluster, shareTestGroup)

	for name, modify := range map[string]func(cfg *minion.Config){
		"ignored":     func(cfg *minion.Config) { cfg.ShareGroups.IgnoredGroupIDs = []string{"/^share-/"} },
		"not allowed": func(cfg *minion.Config) { cfg.ShareGroups.AllowedGroupIDs = []string{"other"} },
	} {
		t.Run(name, func(t *testing.T) {
			require.Empty(t, shareSeries(scrape(t, cluster, modify)))
		})
	}

	t.Run("consumer group filter has no effect", func(t *testing.T) {
		share := shareSeries(scrape(t, cluster, func(cfg *minion.Config) {
			cfg.ConsumerGroups.IgnoredGroupIDs = []string{"/.*/"}
		}))
		require.Contains(t, share, "kminion_kafka_share_group_members{group_id=share-group}")
	})
}

// A partition without a start offset has no share state yet. It must not hide or change the other partitions.
func TestCollectShareGroups_UninitializedAndFailedPartitions(t *testing.T) {
	tt := []struct {
		name          string
		partitionErr  int16
		wantUp        float64
		wantTopicLag  bool
		firstHasState bool
	}{
		{name: "one uninitialized partition", wantUp: 1, wantTopicLag: true, firstHasState: true},
		{name: "only uninitialized partitions", wantUp: 1},
		{name: "one failed partition", partitionErr: kerr.UnknownServerError.Code, wantUp: 0, wantTopicLag: true, firstHasState: true},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newShareTestCluster(t)
			startShareGroup(t, cluster, shareTestGroup)
			cluster.ControlKey(kmsg.DescribeShareGroupOffsets.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				first := kmsg.NewDescribeShareGroupOffsetsResponseGroupTopicPartition()
				first.StartOffset, first.Lag = -1, -1
				if tc.firstHasState {
					first.StartOffset, first.Lag = 10, 7
				}
				second := kmsg.NewDescribeShareGroupOffsetsResponseGroupTopicPartition()
				second.Partition = 1
				second.StartOffset, second.Lag = -1, -1
				second.ErrorCode = tc.partitionErr

				topic := kmsg.NewDescribeShareGroupOffsetsResponseGroupTopic()
				topic.Topic = shareTestTopic
				topic.Partitions = append(topic.Partitions, first, second)
				group := kmsg.NewDescribeShareGroupOffsetsResponseGroup()
				group.GroupID = shareTestGroup
				group.Topics = append(group.Topics, topic)
				resp := req.ResponseKind().(*kmsg.DescribeShareGroupOffsetsResponse)
				resp.Groups = append(resp.Groups, group)
				return resp, nil, true
			})

			series := scrape(t, cluster, nil)

			require.Equal(t, tc.wantUp, series["kminion_exporter_up{}"])
			topicLag, exists := series["kminion_kafka_share_group_topic_lag{group_id=share-group,topic_name=orders}"]
			require.Equal(t, tc.wantTopicLag, exists)
			if exists {
				require.Equal(t, float64(7), topicLag)
			}
			for name := range shareSeries(series) {
				require.NotContains(t, name, "partition_id=1")
			}
		})
	}
}

// An error for one group must not hide the other groups.
func TestCollectShareGroups_GroupErrors(t *testing.T) {
	tt := []struct {
		name   string
		err    *kerr.Error
		wantUp float64
	}{
		{name: "group deleted after it was listed", err: kerr.GroupIDNotFound, wantUp: 1},
		{name: "topic not authorized", err: kerr.TopicAuthorizationFailed, wantUp: 0},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newShareTestCluster(t)
			startShareGroup(t, cluster, shareTestGroup)
			cluster.ControlKey(kmsg.ShareGroupDescribe.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				failed := kmsg.NewShareGroupDescribeResponseGroup()
				failed.GroupID = "failed-group"
				failed.ErrorCode = tc.err.Code
				healthy := kmsg.NewShareGroupDescribeResponseGroup()
				healthy.GroupID = shareTestGroup
				healthy.GroupState = "Empty"
				resp := req.ResponseKind().(*kmsg.ShareGroupDescribeResponse)
				resp.Groups = append(resp.Groups, failed, healthy)
				return resp, nil, true
			})
			cluster.ControlKey(kmsg.DescribeShareGroupOffsets.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				failed := kmsg.NewDescribeShareGroupOffsetsResponseGroup()
				failed.GroupID = "failed-group"
				failed.ErrorCode = tc.err.Code
				resp := req.ResponseKind().(*kmsg.DescribeShareGroupOffsetsResponse)
				resp.Groups = append(resp.Groups, failed)
				return resp, nil, true
			})

			series := scrape(t, cluster, nil)

			require.Equal(t, tc.wantUp, series["kminion_exporter_up{}"])
			require.Equal(t, float64(0), series["kminion_kafka_share_group_members{group_id=share-group}"])
			require.Contains(t, series, "kminion_kafka_share_group_info{assignor=,coordinator_id=0,group_id=share-group,state=Empty}")
			for name := range shareSeries(series) {
				require.NotContains(t, name, "failed-group")
			}
		})
	}
}
