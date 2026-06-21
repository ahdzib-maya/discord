// Connector-level ID helpers. These are separate from the pure pkg/discordid
// codec: they operate on discordgo types and produce bridgev2 networkid values,
// following the mautrix-slack convention.
package connector

import (
	"github.com/bwmarrin/discordgo"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-discord/pkg/discordid"
)

// makePortalKey builds the PortalKey for a discordgo channel, setting the
// receiver only for DMs/group DMs. For DM portals a receiver is required to
// give each user their own portal; callers that have a login ID should set it
// via discordid.MakePortalKey directly when a non-empty receiver is needed.
func makePortalKey(ch *discordgo.Channel) networkid.PortalKey {
	isDM := ch.Type == discordgo.ChannelTypeDM || ch.Type == discordgo.ChannelTypeGroupDM
	return discordid.MakePortalKey(ch.ID, "", isDM)
}

// makeGuildPortalKey builds the PortalKey for a guild-space portal. The key
// has no Receiver (guild portals are shared), matching the convention used in
// chatinfo.go and handlediscord.go (e.g. networkid.PortalKey{ID:
// discordid.MakeGuildPortalID(guildID)}).
func makeGuildPortalKey(guildID string) networkid.PortalKey {
	return networkid.PortalKey{ID: discordid.MakeGuildPortalID(guildID)}
}

// makeEventSender builds an EventSender for a Discord user snowflake. It does
// not set IsFromMe or SenderLogin because it has no login context; use
// discordEventSender / discordReactionSender on DiscordClient when those fields
// are needed.
func makeEventSender(userID string) bridgev2.EventSender {
	return bridgev2.EventSender{
		Sender: discordid.MakeUserID(userID),
	}
}
