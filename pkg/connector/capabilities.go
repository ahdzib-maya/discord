// Room-scoped capabilities (GetCapabilities on DiscordClient) and general
// capabilities (GetCapabilities on DiscordConnector) logic.
//
// Package-level vars (roomCaps, dmCaps, voiceCaps) are built in init() so
// they are shared across all portal lookups. The method stubs in connector.go
// and client.go call the helpers defined here:
//
//	connector.go: GetCapabilities()     → connectorGeneralCaps
//	connector.go: GetBridgeInfoVersion() → bridgeInfoVersion / bridgeCapabilitiesVersion
//	client.go:    GetCapabilities()     → clientCaps(portal)
package connector

import (
	"context"

	"github.com/bwmarrin/discordgo"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

// bridgeInfoVersion is bumped when room metadata (name / topic / avatar)
// semantics change such that all rooms need a bridge-info resend.
const bridgeInfoVersion = 1

// bridgeCapabilitiesVersion is bumped when room features change (e.g. a new
// capability is advertised or withdrawn) so the framework re-sends capability
// state events to all rooms. Bumped to 2 now that the File map, MaxTextLength
// and captions are advertised (previously the stub advertised an empty set).
const bridgeCapabilitiesVersion = 2

// discordMaxMessageLength is Discord's per-message text limit for non-Nitro
// accounts (characters). Used as MaxTextLength so the framework can warn before
// sends that would be rejected with BASE_TYPE_MAX_LENGTH.
const discordMaxMessageLength = 2000

// connectorGeneralCaps is the singleton returned by DiscordConnector.GetCapabilities.
// Discord uses explicit per-channel ACKs (FR-37), so ImplicitReadReceipts is false.
// Discord has no native disappearing-messages feature, so DisappearingMessages is false.
var connectorGeneralCaps = &bridgev2.NetworkGeneralCapabilities{
	DisappearingMessages: false,
	AggressiveUpdateInfo: false,
	ImplicitReadReceipts: false,
}

// roomCaps is the capability set for regular guild text/news/forum channels.
// Supports send, edit (own messages), delete (own), reply, reactions
// (including custom emoji), read receipts, typing, and threads.
var roomCaps *event.RoomFeatures

// dmCaps is the capability set for DM and group-DM channels.
// Same as roomCaps but without thread support (Discord DMs have no threads).
var dmCaps *event.RoomFeatures

// voiceCaps is the capability set for voice and stage channels.
// Voice channels only support reactions; sending messages is not supported
// (FR-75 — HandleMatrixMessage must reject sends to voice channels).
var voiceCaps *event.RoomFeatures

// discordFileCaps returns the media-send capability map matching what the
// legacy bridge accepted Matrix→Discord (FR: image/audio/video/file/sticker).
// Discord imposes no mime-type restrictions and enforces its own size limit at
// upload time, so we advertise all mime types ("*/*") with MaxSize unset and
// let Discord reject oversized uploads (legacy parity — it did not pre-check).
// Captions are supported: a media message with a distinct filename + body is
// sent as an attachment plus text content (convertmatrix.go).
func discordFileCaps() event.FileFeatureMap {
	feat := &event.FileFeatures{
		MimeTypes: map[string]event.CapabilitySupportLevel{
			"*/*": event.CapLevelFullySupported,
		},
		Caption:          event.CapLevelFullySupported,
		MaxCaptionLength: discordMaxMessageLength,
	}
	return event.FileFeatureMap{
		event.MsgImage:      feat,
		event.MsgAudio:      feat,
		event.CapMsgVoice:   feat,
		event.MsgVideo:      feat,
		event.CapMsgGIF:     feat,
		event.MsgFile:       feat,
		event.CapMsgSticker: feat,
	}
}

func init() {
	roomCaps = &event.RoomFeatures{
		MaxTextLength: discordMaxMessageLength,
		// Media: image/audio/video/file/sticker, all mime types (legacy parity).
		File: discordFileCaps(),
		// Discord text messages support send, edit own, delete own.
		Edit:   event.CapLevelFullySupported,
		Delete: event.CapLevelFullySupported,
		// Reactions: fully supported, one per user per emoji (ReactionCount=1),
		// custom guild emoji included (FR-40, FR-71).
		Reaction:             event.CapLevelFullySupported,
		ReactionCount:        1,
		CustomEmojiReactions: true,
		// Replies are supported (FR-30).
		Reply: event.CapLevelFullySupported,
		// Threads are supported in-room (FR-38, FR-39).
		Thread: event.CapLevelFullySupported,
		// Discord tracks read state explicitly (FR-37).
		ReadReceipts:        true,
		TypingNotifications: true,
	}

	dmCaps = &event.RoomFeatures{
		MaxTextLength:        discordMaxMessageLength,
		File:                 discordFileCaps(),
		Edit:                 event.CapLevelFullySupported,
		Delete:               event.CapLevelFullySupported,
		Reaction:             event.CapLevelFullySupported,
		ReactionCount:        1,
		CustomEmojiReactions: true,
		Reply:                event.CapLevelFullySupported,
		// DMs have no threads on Discord.
		Thread:              event.CapLevelUnsupported,
		ReadReceipts:        true,
		TypingNotifications: true,
	}

	voiceCaps = &event.RoomFeatures{
		// Voice/stage channels do not accept text messages (FR-75), so no
		// MaxTextLength and no File map (media sends are rejected too).
		Edit:   event.CapLevelUnsupported,
		Delete: event.CapLevelUnsupported,
		Reply:  event.CapLevelUnsupported,
		Thread: event.CapLevelUnsupported,
		// Reactions are still supported on pinned messages in voice channels.
		Reaction:             event.CapLevelFullySupported,
		ReactionCount:        1,
		CustomEmojiReactions: true,
		ReadReceipts:         false,
		TypingNotifications:  false,
	}
}

// clientCaps returns the appropriate *event.RoomFeatures for a portal based on
// the stored ChannelType in PortalMeta. Called by DiscordClient.GetCapabilities.
func clientCaps(_ context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	meta, ok := portal.Metadata.(*PortalMeta)
	if !ok || meta == nil {
		// Fallback for portals without meta (should not happen at runtime).
		return roomCaps
	}
	switch meta.ChannelType {
	case discordgo.ChannelTypeDM, discordgo.ChannelTypeGroupDM:
		return dmCaps
	case discordgo.ChannelTypeGuildVoice, discordgo.ChannelTypeGuildStageVoice:
		return voiceCaps
	default:
		// Guild text, news, forum, threads, and unknown types all get roomCaps.
		return roomCaps
	}
}
