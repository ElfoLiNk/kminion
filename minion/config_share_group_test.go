package minion

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestShareGroupConfig_Defaults(t *testing.T) {
	c := Config{}
	c.SetDefaults()

	assert.False(t, c.ShareGroups.Enabled)
	assert.Equal(t, ShareGroupGranularityPartition, c.ShareGroups.Granularity)
	assert.Equal(t, []string{"/.*/"}, c.ShareGroups.AllowedGroupIDs)
	assert.Empty(t, c.ShareGroups.IgnoredGroupIDs)
	assert.NoError(t, c.ShareGroups.Validate())
}

func TestShareGroupConfig_Validate(t *testing.T) {
	tt := []struct {
		name    string
		modify  func(c *ShareGroupConfig)
		wantErr bool
	}{
		{name: "topic granularity", modify: func(c *ShareGroupConfig) { c.Granularity = ShareGroupGranularityTopic }},
		{name: "unknown granularity", modify: func(c *ShareGroupConfig) { c.Granularity = "broker" }, wantErr: true},
		{name: "invalid allowed group", modify: func(c *ShareGroupConfig) { c.AllowedGroupIDs = []string{"/(/"} }, wantErr: true},
		{name: "invalid ignored group", modify: func(c *ShareGroupConfig) { c.IgnoredGroupIDs = []string{"/(/"} }, wantErr: true},
	}

	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			c := Config{}
			c.SetDefaults()
			tc.modify(&c.ShareGroups)

			// Validate the parent config, so that the test also covers that it validates the share group config.
			err := c.Validate()
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
