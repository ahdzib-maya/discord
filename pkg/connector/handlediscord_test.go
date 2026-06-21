// mautrix-discord - A Matrix-Discord puppeting bridge.
// Copyright (C) 2023 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

import (
	"context"
	"strings"
	"testing"

	"github.com/bwmarrin/discordgo"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-discord/pkg/discordid"
)

// TestConvertMessage_LiveWiringProducesRichContent guards the inbound wiring gap
// (the former placeholder ConvertMessageFunc that bridged only data.Content as a
// single plaintext MsgText part). It drives the same dc.ConvertMessage call that
// handleMessageCreate's ConvertMessageFunc now invokes for a DM message that
// contains markdown formatting and an @everyone mention, and asserts the produced
// content is RICH (formatted HTML with the mention) rather than plaintext.
//
// A DM (GuildID == "") is used so role loading short-circuits without DB access,
// keeping the test free of bridge/DB wiring.
func TestConvertMessage_LiveWiringProducesRichContent(t *testing.T) {
	dc := &DiscordClient{
		connector: &DiscordConnector{},
	}
	portal := &bridgev2.Portal{
		Portal: &database.Portal{
			PortalKey: networkid.PortalKey{ID: discordid.MakePortalID("100200300")},
		},
	}
	msg := &discordgo.Message{
		ID:              "999888777",
		ChannelID:       "100200300",
		GuildID:         "", // DM: no role DB access
		Content:         "this is **bold** and `code` @everyone",
		MentionEveryone: true,
	}

	converted, err := dc.ConvertMessage(context.Background(), portal, nil, msg)
	if err != nil {
		t.Fatalf("ConvertMessage returned error: %v", err)
	}
	if converted == nil || len(converted.Parts) == 0 {
		t.Fatalf("ConvertMessage produced no parts")
	}

	part := converted.Parts[0]
	if part.Content == nil {
		t.Fatalf("converted part has nil content")
	}
	content := part.Content

	// Guard 1: the content must be HTML-formatted, not the single-plaintext body
	// the old stub produced (which set only Body with no FormattedBody/Format).
	if content.Format != event.FormatHTML {
		t.Errorf("expected HTML format, got %q (content=%+v)", content.Format, content)
	}
	if content.FormattedBody == "" {
		t.Fatalf("expected a non-empty FormattedBody (rich content), got plaintext only: %+v", content)
	}

	// Guard 2: markdown was actually rendered to HTML tags.
	if !strings.Contains(content.FormattedBody, "<strong>bold</strong>") {
		t.Errorf("bold markdown not rendered to HTML: %q", content.FormattedBody)
	}
	if !strings.Contains(content.FormattedBody, "<code>code</code>") {
		t.Errorf("inline code markdown not rendered to HTML: %q", content.FormattedBody)
	}

	// Guard 3: the @everyone mention rendered to an @room ping and the Mentions
	// struct reflects it (only possible through the real converter).
	if !strings.Contains(content.FormattedBody, "@room") {
		t.Errorf("@everyone mention not rendered to @room: %q", content.FormattedBody)
	}
	if content.Mentions == nil || !content.Mentions.Room {
		t.Errorf("expected Mentions.Room=true for @everyone with MentionEveryone, got %+v", content.Mentions)
	}
}

// TestDiscordReactionEmojiID_Canonical verifies the canonical EmojiID encoding
// shared by the live reaction handlers and backfill: custom emoji carry the
// "name:id" encoding (matching the legacy bridge, the legacymigrate SQL
// emoji_id column, and the Discord REST removal API arg); Unicode emoji carry
// an empty EmojiID.
func TestDiscordReactionEmojiID_Canonical(t *testing.T) {
	custom := &discordgo.Emoji{ID: "123456789", Name: "partyparrot"}
	if got := discordReactionEmojiID(custom); got != networkid.EmojiID("partyparrot:123456789") {
		t.Errorf("custom emoji ID = %q, want name:id %q", got, "partyparrot:123456789")
	}

	unicode := &discordgo.Emoji{ID: "", Name: "👍"}
	if got := discordReactionEmojiID(unicode); got != "" {
		t.Errorf("unicode emoji ID = %q, want empty", got)
	}
}
