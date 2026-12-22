package minion

import (
	"context"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/zap"
)

// groupTypeShare is the group type that ListGroups reports for share groups (KIP-932).
const groupTypeShare = "share"

// DescribeShareGroupsResponse is the describe response of one group coordinator. Groups is nil if the
// coordinator failed to respond, so that the caller can report the failure.
type DescribeShareGroupsResponse struct {
	BrokerMetadata kgo.BrokerMetadata
	Groups         *kmsg.ShareGroupDescribeResponse
}

// ListShareGroupIDs returns the IDs of all share groups that the share group config allows.
func (s *Service) ListShareGroupIDs(ctx context.Context) ([]string, error) {
	listRes, err := s.listConsumerGroupsCached(ctx)
	if err != nil {
		return nil, err
	}

	groupIDs := make([]string, 0)
	for _, group := range listRes.Groups {
		if isShareGroup(group) && s.IsShareGroupAllowed(group.Group) {
			groupIDs = append(groupIDs, group.Group)
		}
	}

	return groupIDs, nil
}

func isShareGroup(group kmsg.ListGroupsResponseGroup) bool {
	return strings.EqualFold(group.GroupType, groupTypeShare)
}

// DescribeShareGroups describes the given share groups. It does not use the kadm client, because kadm returns no
// group at all if a single group has an authorization error.
func (s *Service) DescribeShareGroups(ctx context.Context, groupIDs []string) []DescribeShareGroupsResponse {
	if len(groupIDs) == 0 {
		return nil
	}

	describeReq := kmsg.NewShareGroupDescribeRequest()
	describeReq.GroupIDs = groupIDs
	shardedResp := s.client.RequestSharded(ctx, &describeReq)

	describedGroups := make([]DescribeShareGroupsResponse, 0, len(shardedResp))
	for _, kresp := range shardedResp {
		described := DescribeShareGroupsResponse{BrokerMetadata: kresp.Meta}
		if kresp.Err != nil {
			s.logger.Warn("broker failed to respond to the share group describe request",
				zap.Int32("broker_id", kresp.Meta.NodeID),
				zap.Error(kresp.Err))
		} else {
			described.Groups = kresp.Resp.(*kmsg.ShareGroupDescribeResponse)
		}
		describedGroups = append(describedGroups, described)
	}

	return describedGroups
}

// DescribeShareGroupOffsets returns the start offset and the lag of all partitions of the given share groups, with one
// response for each group coordinator. A response is nil if the coordinator failed to respond, so that the caller can
// report the failure.
func (s *Service) DescribeShareGroupOffsets(ctx context.Context, groupIDs []string) []*kmsg.DescribeShareGroupOffsetsResponse {
	if len(groupIDs) == 0 {
		return nil
	}

	describeReq := kmsg.NewDescribeShareGroupOffsetsRequest()
	for _, groupID := range groupIDs {
		// Topics stays nil, which requests all topics of the group.
		group := kmsg.NewDescribeShareGroupOffsetsRequestGroup()
		group.GroupID = groupID
		describeReq.Groups = append(describeReq.Groups, group)
	}
	shardedResp := s.client.RequestSharded(ctx, &describeReq)

	responses := make([]*kmsg.DescribeShareGroupOffsetsResponse, 0, len(shardedResp))
	for _, kresp := range shardedResp {
		if kresp.Err != nil {
			s.logger.Warn("broker failed to respond to the describe share group offsets request",
				zap.Int32("broker_id", kresp.Meta.NodeID),
				zap.Error(kresp.Err))
			responses = append(responses, nil)
			continue
		}
		responses = append(responses, kresp.Resp.(*kmsg.DescribeShareGroupOffsetsResponse))
	}

	return responses
}
