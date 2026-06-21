// FetchMessages and BackfillMessage construction — Task 4.4.
//
// Implements BackfillingNetworkAPI (FetchMessages) and
// BackfillingNetworkAPIWithLimits (GetBackfillMaxBatchCount) on *DiscordClient.
//
// Design refs: plan.md §4.4, ar-report.md M5 (AllowSlowFetch), D4 (bounded
// fetch), FR-39 (thread backfill via ThreadRoot), FR-41 (per-type batch limits),
// FR-42 (missed/gap backfill via Forward), FR-43 (deterministic IDs via
// discordid).
package connector

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/rs/zerolog"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-discord/pkg/discordid"
)

// messageFetchChunkSize is the maximum number of messages Discord returns in a
// single ChannelMessages call. Matches the legacy constant (50).
const messageFetchChunkSize = 50

// slowFetchThreshold is the number of messages above which we consider a fetch
// "slow" (requiring multiple API round-trips). When AllowSlowFetch is false and
// the requested Count exceeds this, we return MoreRequiresSlowFetch instead of
// making the extra calls (ar M5).
const slowFetchThreshold = messageFetchChunkSize

// GetBackfillMaxBatchCount returns the connector-configured maximum number of
// backwards-backfill batches for the given portal type, reading per-type limits
// from config (FR-41).
//
// Return values < 0 are treated as unlimited by the framework.
func (dc *DiscordClient) GetBackfillMaxBatchCount(ctx context.Context, portal *bridgev2.Portal, task *database.BackfillTask) int {
	cfg := &dc.connector.Config.Backfill
	switch portal.RoomType {
	case database.RoomTypeDM, database.RoomTypeGroupDM:
		return cfg.Initial.DM
	default:
		// Threads are identified by a ThreadRoot on the backfill task; fall
		// through to channel limit for everything else.
		return cfg.Initial.Channel
	}
}

// FetchMessages fetches a batch of Discord messages for backfill. It is called
// by the framework for both initial/backward backfill (Forward=false) and
// missed/gap backfill (Forward=true).
//
// Thread backfill (FR-39): when params.ThreadRoot is non-empty, the Discord
// thread channel ID is extracted and used as the fetch target. The framework
// calls FetchMessages(parentPortal, ThreadRoot=…) for thread backfill, and the
// connector must read the thread channel from the message metadata or decode it
// from the ThreadRoot MessageID.
//
// AllowSlowFetch (ar M5): if the requested Count exceeds a single API page and
// AllowSlowFetch is false, this method returns MoreRequiresSlowFetch=true
// immediately rather than making multiple API calls.
//
// Bounded fetch (ar D4): never accumulates messages unboundedly; always
// respects params.Count; returns HasMore when more messages exist.
func (dc *DiscordClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	log := zerolog.Ctx(ctx)

	sess := dc.session()
	if sess == nil {
		return nil, fmt.Errorf("not connected")
	}

	portal := params.Portal
	portalChannelID := discordid.ParsePortalID(portal.ID)

	// Resolve the target channel: either the thread channel (from ThreadRoot)
	// or the portal channel itself. The ThreadRoot MessageID has the format
	// "channelID-messageID" (per discordid.MakeMessageID); the channel part is
	// the thread channel ID.
	targetChannelID := portalChannelID
	threadChannelID := "" // non-empty only when fetching inside a thread
	if params.ThreadRoot != "" {
		chanID, _, ok := discordid.ParseMessageID(params.ThreadRoot)
		if ok && chanID != portalChannelID {
			targetChannelID = chanID
			threadChannelID = chanID
		}
	}

	// Resolve the anchor Discord message ID (before/after cursor).
	var anchorID string
	if params.AnchorMessage != nil {
		_, msgID, ok := discordid.ParseMessageID(params.AnchorMessage.ID)
		if ok {
			anchorID = msgID
		}
	}
	// The string cursor (returned by a previous FetchMessages call) overrides
	// the anchor for backward paging.
	if params.Cursor != "" && !params.Forward {
		anchorID = string(params.Cursor)
	}

	count := params.Count
	if count <= 0 {
		count = messageFetchChunkSize
	}

	// Slow-fetch guard (ar M5): if the caller does not allow slow fetches and
	// we would need more than one API call, bail out early.
	if !params.AllowSlowFetch && count > slowFetchThreshold {
		log.Debug().
			Int("count", count).
			Int("threshold", slowFetchThreshold).
			Msg("AllowSlowFetch=false and count > threshold; returning MoreRequiresSlowFetch")
		return &bridgev2.FetchMessagesResponse{
			MoreRequiresSlowFetch: true,
		}, nil
	}

	// Build referer option for user tokens (bot tokens don't need it).
	refererOpts := dc.refererOptsForChannel(sess, portal, portalChannelID, threadChannelID)

	var rawMsgs []*discordgo.Message
	var err error

	if params.Forward {
		// Missed/gap backfill: fetch messages AFTER the anchor (newest-first
		// slice reversed to chronological order below).
		rawMsgs, err = dc.fetchForward(ctx, sess, targetChannelID, anchorID, count, refererOpts)
	} else {
		// Initial/backward backfill: fetch messages BEFORE the anchor.
		rawMsgs, err = dc.fetchBackward(ctx, sess, targetChannelID, anchorID, count, refererOpts)
	}
	if err != nil {
		return nil, fmt.Errorf("fetching messages from Discord channel %s: %w", targetChannelID, err)
	}

	// Discord returns messages newest-first; sort into chronological order.
	sort.Slice(rawMsgs, func(i, j int) bool {
		return discordid.SnowflakeToTime(rawMsgs[i].ID).Before(discordid.SnowflakeToTime(rawMsgs[j].ID))
	})

	// A single fetch call returns at most one Discord page (messageFetchChunkSize
	// = 50). HasMore must be judged against the page size actually requested in
	// that one call, not the (possibly larger) requested Count — otherwise when
	// Count > 50 a full 50-message page reports HasMore=false and backfill stops
	// prematurely. A full page means older/newer messages likely still exist.
	pageSize := count
	if pageSize > messageFetchChunkSize {
		pageSize = messageFetchChunkSize
	}
	hasMore := len(rawMsgs) >= pageSize

	// Trim to exactly count if we fetched more (shouldn't happen but guard it).
	if len(rawMsgs) > count {
		rawMsgs = rawMsgs[:count]
		hasMore = true
	}

	// Build the next backward-paging cursor: the Discord ID of the oldest
	// message in this batch (so the next call fetches earlier messages). Always
	// emit a cursor when a full page was returned so the framework can continue.
	var cursor networkid.PaginationCursor
	if hasMore && len(rawMsgs) > 0 {
		cursor = networkid.PaginationCursor(rawMsgs[0].ID)
	}

	msgs := make([]*bridgev2.BackfillMessage, 0, len(rawMsgs))
	for _, raw := range rawMsgs {
		bm, convErr := dc.convertToBackfillMessage(ctx, portal, raw, targetChannelID, threadChannelID)
		if convErr != nil {
			log.Warn().Err(convErr).Str("message_id", raw.ID).Msg("Skipping unconvertible message during backfill")
			continue
		}
		msgs = append(msgs, bm)
	}

	return &bridgev2.FetchMessagesResponse{
		Messages: msgs,
		HasMore:  hasMore,
		Cursor:   cursor,
		Forward:  params.Forward,
	}, nil
}

// fetchBackward fetches up to `limit` messages from Discord ending BEFORE
// `beforeID` (oldest-first ordering from Discord is newest-first; the caller
// sorts). Uses at most one API call (bounded by D4).
func (dc *DiscordClient) fetchBackward(
	ctx context.Context,
	sess *discordgo.Session,
	channelID, beforeID string,
	limit int,
	opts []discordgo.RequestOption,
) ([]*discordgo.Message, error) {
	if limit > messageFetchChunkSize {
		limit = messageFetchChunkSize
	}
	msgs, err := sess.ChannelMessages(channelID, limit, beforeID, "", "", opts...)
	if err != nil {
		return nil, err
	}
	return msgs, nil
}

// fetchForward fetches up to `limit` messages from Discord starting AFTER
// `afterID`. A single API call is used (bounded fetch, ar D4).
func (dc *DiscordClient) fetchForward(
	ctx context.Context,
	sess *discordgo.Session,
	channelID, afterID string,
	limit int,
	opts []discordgo.RequestOption,
) ([]*discordgo.Message, error) {
	if limit > messageFetchChunkSize {
		limit = messageFetchChunkSize
	}
	msgs, err := sess.ChannelMessages(channelID, limit, "", afterID, "", opts...)
	if err != nil {
		return nil, err
	}
	return msgs, nil
}

// refererOptsForChannel returns the appropriate Referer request option for
// user-account sessions. Bot tokens don't require or send a Referer header.
func (dc *DiscordClient) refererOptsForChannel(sess *discordgo.Session, portal *bridgev2.Portal, portalChannelID, threadChannelID string) []discordgo.RequestOption {
	if sess == nil || !sess.IsUser {
		return nil
	}
	// Resolve the guild ID from the portal metadata.
	var guildID string
	if portal != nil {
		if meta, ok := portal.Metadata.(*PortalMeta); ok && meta != nil {
			guildID = meta.GuildID
		}
	}
	if threadChannelID != "" {
		return []discordgo.RequestOption{discordgo.WithThreadReferer(guildID, portalChannelID, threadChannelID)}
	}
	return []discordgo.RequestOption{discordgo.WithChannelReferer(guildID, portalChannelID)}
}

// convertToBackfillMessage converts a raw discordgo.Message into a
// bridgev2.BackfillMessage. It assigns stable deterministic IDs via the
// discordid codec (FR-43), runs the full convertdiscord pipeline for the
// content, and builds BackfillReactions from the message's reaction summary.
func (dc *DiscordClient) convertToBackfillMessage(
	ctx context.Context,
	portal *bridgev2.Portal,
	raw *discordgo.Message,
	targetChannelID, threadChannelID string,
) (*bridgev2.BackfillMessage, error) {
	ts, err := discordgo.SnowflakeTimestamp(raw.ID)
	if err != nil {
		// Fall back to approximation from the snowflake.
		ts = discordid.SnowflakeToTime(raw.ID)
	}

	msgID := discordid.MakeMessageID(targetChannelID, raw.ID)

	// Determine the sender first; its ghost intent is used for media re-upload
	// during conversion.
	var senderID string
	if raw.Author != nil {
		senderID = raw.Author.ID
	}
	sender := bridgev2.EventSender{
		Sender: discordid.MakeUserID(senderID),
	}
	if senderID != "" && dc.userLogin != nil {
		sender.IsFromMe = string(dc.userLogin.ID) == senderID
		if sender.IsFromMe {
			sender.SenderLogin = dc.userLogin.ID
		}
	}

	// Run the full converter (markdown→HTML, mentions, emoji, embeds,
	// attachments, stickers, system messages, reply/thread linkage). ThreadRoot
	// and ReplyTo are derived inside ConvertMessage from the thread-channel
	// mismatch and MessageReference respectively (a reply is NOT a thread root).
	intent := dc.backfillIntent(ctx, senderID)
	converted, err := dc.ConvertMessage(ctx, portal, intent, raw)
	if err != nil {
		return nil, fmt.Errorf("converting message %s: %w", raw.ID, err)
	}

	reactions := dc.convertBackfillReactions(ctx, portal, raw, ts)

	bm := &bridgev2.BackfillMessage{
		ConvertedMessage: converted,
		Sender:           sender,
		ID:               msgID,
		Timestamp:        ts,
		StreamOrder:      ts.UnixMilli(),
		Reactions:        reactions,
	}

	// ShouldBackfillThread: set on thread-root messages so the framework
	// triggers doThreadBackfill for the child thread (FR-39, H7 correction).
	if raw.Thread != nil {
		bm.ShouldBackfillThread = true
	}

	return bm, nil
}

// backfillIntent returns the Matrix intent used for media re-upload during
// backfill conversion: the sender ghost's intent when the author is known, or
// the bridge bot otherwise (system messages with no author).
func (dc *DiscordClient) backfillIntent(ctx context.Context, senderID string) bridgev2.MatrixAPI {
	if senderID != "" {
		if ghost, err := dc.br.GetGhostByID(ctx, discordid.MakeUserID(senderID)); err == nil && ghost != nil {
			return ghost.Intent
		}
	}
	return dc.br.Bot
}

// convertBackfillReactions converts the reaction summary embedded in a Discord
// message into BackfillReaction slice. Discord's ChannelMessages response
// includes aggregate reaction counts and emoji but not individual reactor IDs;
// the framework stores reactions using the bridge bot's identity when the
// sender is unknown.
//
// Reaction encoding is canonical with the live path (handleReactionAdd) and the
// legacymigrate SQL: custom emoji → EmojiID = bare snowflake, Matrix key = the
// uploaded mxc:// (with fi.mau.discord.reaction + com.beeper.reaction.shortcode
// extra content); Unicode emoji → EmojiID = "" (empty), Matrix key =
// variation-selector-qualified character.
func (dc *DiscordClient) convertBackfillReactions(ctx context.Context, portal *bridgev2.Portal, raw *discordgo.Message, msgTS time.Time) []*bridgev2.BackfillReaction {
	if len(raw.Reactions) == 0 {
		return nil
	}
	reactions := make([]*bridgev2.BackfillReaction, 0, len(raw.Reactions))
	for _, r := range raw.Reactions {
		if r.Emoji == nil {
			continue
		}
		emojiID, matrixKey, extraContent := dc.discordReactionEmoji(ctx, portal, r.Emoji)

		// Use a timestamp slightly after the message so reactions sort after
		// the message itself. The per-reactor timestamp is not available from
		// the summary endpoint (ar M10).
		reactionTS := msgTS.Add(time.Millisecond)

		reactions = append(reactions, &bridgev2.BackfillReaction{
			Timestamp: reactionTS,
			// Sender is left as the zero EventSender; the framework will use
			// the bridge bot identity when SenderLogin and Sender are empty.
			EmojiID:      emojiID,
			Emoji:        matrixKey,
			ExtraContent: extraContent,
		})
	}
	return reactions
}
