package prometheus

import (
	"context"
	"errors"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/redpanda-data/kminion/v2/minion"
)

func (e *Exporter) collectShareGroups(ctx context.Context, ch chan<- prometheus.Metric) bool {
	if !e.minionSvc.Cfg.ShareGroups.Enabled {
		return true
	}
	groupIDs, err := e.minionSvc.ListShareGroupIDs(ctx)
	if err != nil {
		e.logger.Error("failed to collect share groups, because Kafka request failed", zap.Error(err))
		return false
	}

	// Both requests share the scrape deadline, so they run concurrently.
	var groups []minion.DescribeShareGroupsResponse
	var offsets []*kmsg.DescribeShareGroupOffsetsResponse
	var eg errgroup.Group
	eg.Go(func() error {
		groups = e.minionSvc.DescribeShareGroups(ctx, groupIDs)
		return nil
	})
	eg.Go(func() error {
		offsets = e.minionSvc.DescribeShareGroupOffsets(ctx, groupIDs)
		return nil
	})
	_ = eg.Wait() // Failed requests are part of the results

	isOk := e.collectShareGroupInfos(ch, groups)
	return e.collectShareGroupOffsets(ch, offsets) && isOk
}

func (e *Exporter) collectShareGroupInfos(ch chan<- prometheus.Metric, responses []minion.DescribeShareGroupsResponse) bool {
	isOk := true
	for _, res := range responses {
		if res.Groups == nil {
			// The group coordinator failed to respond, the error has already been logged.
			isOk = false
			continue
		}
		for _, group := range res.Groups.Groups {
			if err := kerr.ErrorForCode(group.ErrorCode); err != nil {
				isOk = e.handleShareGroupError("failed to describe share group, inner kafka error", group.GroupID, err) && isOk
				continue
			}

			state := 0
			if group.GroupState == "Stable" {
				state = 1
			}
			ch <- prometheus.MustNewConstMetric(
				e.shareGroupInfo,
				prometheus.GaugeValue,
				float64(state),
				group.GroupID,
				group.Assignor,
				group.GroupState,
				strconv.Itoa(int(res.BrokerMetadata.NodeID)),
			)
			ch <- prometheus.MustNewConstMetric(
				e.shareGroupMembers,
				prometheus.GaugeValue,
				float64(len(group.Members)),
				group.GroupID,
			)
			ch <- prometheus.MustNewConstMetric(
				e.shareGroupEpoch,
				prometheus.GaugeValue,
				float64(group.GroupEpoch),
				group.GroupID,
			)
		}
	}
	return isOk
}

func (e *Exporter) collectShareGroupOffsets(ch chan<- prometheus.Metric, responses []*kmsg.DescribeShareGroupOffsetsResponse) bool {
	isOk := true
	for _, res := range responses {
		if res == nil {
			// The group coordinator failed to respond, the error has already been logged.
			isOk = false
			continue
		}
		for _, group := range res.Groups {
			if err := kerr.ErrorForCode(group.ErrorCode); err != nil {
				isOk = e.handleShareGroupError("failed to get share group offsets, inner kafka error", group.GroupID, err) && isOk
				continue
			}
			for _, topic := range group.Topics {
				isOk = e.collectShareGroupTopicOffsets(ch, group.GroupID, topic) && isOk
			}
		}
	}
	return isOk
}

func (e *Exporter) collectShareGroupTopicOffsets(ch chan<- prometheus.Metric, groupID string, topic kmsg.DescribeShareGroupOffsetsResponseGroupTopic) bool {
	isOk := true
	exportPartitions := e.minionSvc.Cfg.ShareGroups.Granularity == minion.ShareGroupGranularityPartition
	topicLag := float64(0)
	hasLag := false

	for _, partition := range topic.Partitions {
		if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
			e.logger.Warn("failed to get share group offsets for a partition, inner kafka error",
				zap.String("share_group", groupID),
				zap.String("topic_name", topic.Topic),
				zap.Int32("partition_id", partition.Partition),
				zap.Error(err))
			isOk = false
			continue
		}
		partitionID := strconv.Itoa(int(partition.Partition))

		// The start offset is -1 if the group has not initialized the partition yet.
		if exportPartitions && partition.StartOffset >= 0 {
			ch <- prometheus.MustNewConstMetric(
				e.shareGroupTopicPartitionStartOffset,
				prometheus.GaugeValue,
				float64(partition.StartOffset),
				groupID,
				topic.Topic,
				partitionID,
			)
		}

		// The lag is -1 if it is not available, which is always the case for brokers before Kafka 4.2.
		if partition.Lag < 0 {
			continue
		}
		hasLag = true
		topicLag += float64(partition.Lag)
		if exportPartitions {
			ch <- prometheus.MustNewConstMetric(
				e.shareGroupTopicPartitionLag,
				prometheus.GaugeValue,
				float64(partition.Lag),
				groupID,
				topic.Topic,
				partitionID,
			)
		}
	}

	// Without any known partition lag, a sum of 0 would look like a group that has no lag.
	if hasLag {
		ch <- prometheus.MustNewConstMetric(
			e.shareGroupTopicLag,
			prometheus.GaugeValue,
			topicLag,
			groupID,
			topic.Topic,
		)
	}
	return isOk
}

// handleShareGroupError logs the error of a single share group and reports whether the scrape is still successful.
func (e *Exporter) handleShareGroupError(msg, groupID string, err error) bool {
	e.logger.Warn(msg, zap.String("share_group", groupID), zap.Error(err))
	// A group that was deleted after it was listed is not a failure.
	return errors.Is(err, kerr.GroupIDNotFound)
}
