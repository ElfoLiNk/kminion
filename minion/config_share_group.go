package minion

import (
	"fmt"
)

const (
	ShareGroupGranularityTopic     string = "topic"
	ShareGroupGranularityPartition string = "partition"
)

type ShareGroupConfig struct {
	// Enabled specifies whether share groups (KIP-932) shall be scraped and exported or not.
	Enabled bool `koanf:"enabled"`

	// Granularity can be per topic or per partition. With "topic" only the sum of all partition lags is exported for
	// each topic.
	Granularity string `koanf:"granularity"`

	// AllowedGroups are regex strings of share group ids that shall be exported
	AllowedGroupIDs []string `koanf:"allowedGroups"`

	// IgnoredGroups are regex strings of share group ids that shall be ignored/skipped when exporting metrics. Ignored
	// groups take precedence over allowed groups.
	IgnoredGroupIDs []string `koanf:"ignoredGroups"`
}

func (c *ShareGroupConfig) SetDefaults() {
	c.Enabled = false
	c.Granularity = ShareGroupGranularityPartition
	c.AllowedGroupIDs = []string{"/.*/"}
}

func (c *ShareGroupConfig) Validate() error {
	switch c.Granularity {
	case ShareGroupGranularityTopic, ShareGroupGranularityPartition:
	default:
		return fmt.Errorf("invalid share group granularity '%v' specified. Valid modes are '%v' or '%v'",
			c.Granularity,
			ShareGroupGranularityTopic,
			ShareGroupGranularityPartition)
	}

	// Check if all group strings are valid regex or literals
	for _, groupID := range c.AllowedGroupIDs {
		_, err := compileRegex(groupID)
		if err != nil {
			return fmt.Errorf("allowed group string '%v' is not valid regex", groupID)
		}
	}

	for _, groupID := range c.IgnoredGroupIDs {
		_, err := compileRegex(groupID)
		if err != nil {
			return fmt.Errorf("ignored group string '%v' is not valid regex", groupID)
		}
	}

	return nil
}
