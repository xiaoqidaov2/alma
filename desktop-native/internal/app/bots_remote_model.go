package app

import (
	"strings"

	"github.com/egoist/mygo/ui"

	"github.com/yetone/alma/desktop-native/internal/api"
	"github.com/yetone/alma/desktop-native/internal/i18n"
	"github.com/yetone/alma/desktop-native/internal/theme"
)

// botRemoteModel is the model picker for a remote room member. The list
// comes from that member's own machine (fetched over the peer channel),
// never from this machine's providers: configuring the company bot must
// offer the company machine's models, in its own provider form, and the
// pick is stored on the roster so the next dispatched turn carries it.
type botRemoteModel struct {
	open     bool
	pres     presence
	threadID string
	deviceID string
	botID    string
	botName  string
	device   string
	current  string

	loading bool
	busy    bool
	err     string
	models  []api.RemoteModelEntry
}

func (a *App) botRemoteModelOpen(room *api.BotRoom, m *api.BotRoomMember) {
	rm := &a.bots.remoteModel
	*rm = botRemoteModel{
		pres: rm.pres, open: true, threadID: room.ThreadID,
		deviceID: m.DeviceID, botID: m.BotID, botName: m.Name,
		device: m.DeviceName, current: m.Model, loading: true,
	}
	client := a.client
	if client == nil {
		rm.loading, rm.err = false, "no client"
		return
	}
	tid, dev, bot := room.ThreadID, m.DeviceID, m.BotID
	go func() {
		models, err := client.RemoteMemberModels(a.ctx, tid, dev, bot)
		a.update(func() {
			if rm.threadID != tid || rm.deviceID != dev || rm.botID != bot {
				return
			}
			rm.loading = false
			if err != nil {
				rm.err = err.Error()
				return
			}
			rm.models = models
		})
	}()
}

func (a *App) botRemoteModelPick(model string) {
	rm, client := &a.bots.remoteModel, a.client
	if client == nil || rm.busy {
		return
	}
	tid, dev, bot := rm.threadID, rm.deviceID, rm.botID
	rm.busy, rm.err = true, ""
	go func() {
		room, err := client.SetRemoteMemberModel(a.ctx, tid, dev, bot, model)
		a.update(func() {
			rm.busy = false
			if err != nil {
				rm.err = err.Error()
				return
			}
			for i := range a.bots.rooms {
				if room != nil && a.bots.rooms[i].ThreadID == room.ThreadID {
					a.bots.rooms[i] = *room
				}
			}
			a.botsChanged()
			rm.current, rm.open = model, false
		})
	}()
}

func (a *App) botRemoteModelDialog(c *ui.Context, p *theme.Palette, room *api.BotRoom) {
	rm, T := &a.bots.remoteModel, i18n.T
	if rm.threadID != room.ThreadID {
		return
	}
	cancel := func() {
		if !rm.busy {
			rm.open = false
		}
	}
	msgDialog(c, p, "bot-remote-model", &rm.pres, rm.open, cancel, 420, func() {
		g4DlgHeader(c, p,
			T("bots.room.remoteModelTitle", "{{name}} model", "name", rm.botName),
			T("bots.room.remoteModelHint", "Models on {{device}}. The next turn uses the one you pick.", "device", rm.device))
		ui.Column(c).Gap(6.5).Padding(6.5, 19.5).Children(func() {
			if rm.loading {
				g4Xs(c, T("bots.room.remoteModelLoading", "Asking that device for its models…"), p.MutedForeground)
			}
			if rm.err != "" {
				g4Xs(c, rm.err, p.Destructive)
			}
			if !rm.loading && rm.err == "" && len(rm.models) == 0 {
				g4Xs(c, T("bots.room.remoteModelEmpty", "That device reported no models."), p.MutedForeground)
			}
			row := func(key, label, sub string, picked bool) {
				v := btnOutline
				if picked {
					v = btnPrimary
				}
				text := label
				if sub != "" {
					text += " · " + sub
				}
				if d6SmButton(c.Key("rm-model-"+key), p, v, text, rm.busy).Clicked() {
					a.botRemoteModelPick(key)
				}
			}
			if !rm.loading {
				row("", T("bots.room.remoteModelDeviceDefault", "Device default (no manual pick)"), "", rm.current == "")
				for _, m := range rm.models {
					label := m.Name
					if label == "" {
						label = m.Key
					}
					sub := strings.TrimSpace(m.ProviderName)
					if sub == "" {
						if pid, _, ok := strings.Cut(m.Key, ":"); ok {
							sub = pid
						}
					}
					row(m.Key, label, sub, rm.current == m.Key)
				}
			}
		})
		g4DlgFooter(c, func() {
			if g4Btn(c, p, g4B{v: g4Outline, label: T("bots.room.done", "Done"), disabled: rm.busy}).Clicked() {
				cancel()
			}
		})
	})
}

// botsRemoteCard lists remote room members in Settings → Bots, with
// their device, so a remote bot (the company helper) is findable and
// configurable here too — not only from the room's member chips. The
// roster above is only this machine's bots; without this card, editing
// a local bot looks like editing the remote one and changes nothing.
func (a *App) botsRemoteCard(c *ui.Context, p *theme.Palette, st *botsSettingsState) {
	T := i18n.T
	type entry struct {
		room   *api.BotRoom
		member api.BotRoomMember
	}
	var entries []entry
	seen := map[string]bool{}
	for i := range a.bots.rooms {
		room := &a.bots.rooms[i]
		for _, m := range room.Members {
			if m.DeviceID == "" {
				continue
			}
			key := room.ThreadID + "|" + m.DeviceID + "|" + m.BotID
			if seen[key] {
				continue
			}
			seen[key] = true
			entries = append(entries, entry{room: room, member: m})
		}
	}
	if len(entries) == 0 {
		return
	}
	a2Card("settings-bots-remote", c.Key("bots-remote"), p, func() {
		ui.Column(c).Gap(3.25).Children(func() {
			sH3(c, p, T("settings.bots.remoteHeading", "Bots on other machines"), 0)
			d6Xs(c, p, T("settings.bots.remoteIntro", "Remote room members run on their own machine with its own models and quota. Pick each one's model from that machine's list; editing a local bot above does not change them."))
		})
		d6Divided(c, p, len(entries), func(i int, first bool) {
			e := entries[i]
			m := e.member
			row := ui.Row(c.Key("remote-bot-"+e.room.ThreadID+"-"+m.DeviceID+"-"+m.BotID)).
				AlignItems(ui.Center).Justify(ui.SpaceBetween).Gap(10).Padding(8, 6).Radius(radiusMd)
			if !first {
				row.BorderWidth(1, 0, 0, 0).BorderColor(p.Border)
			}
			row.Children(func() {
				ui.Row(c).AlignItems(ui.Center).Gap(10).Grow(1).MinWidth(0).Children(func() {
					botAvatar(c.Key("av"), p, m.Avatar, m.Color, m.Slug, 30, false)
					ui.Column(c).Grow(1).MinWidth(0).Gap(1.5).Children(func() {
						label := m.Name
						if m.DeviceName != "" {
							label += " · " + m.DeviceName
						}
						if a.bots.selfDeviceID != "" && m.DeviceID == a.bots.selfDeviceID {
							label += " · " + T("settings.bots.thisMachine", "this machine")
						}
						d6Sm(c, p, label)
						meta := e.room.Title
						if strings.TrimSpace(m.Model) != "" {
							meta += " · " + m.Model
						} else {
							meta += " · " + T("settings.bots.remoteNoModel", "No manual pick (device default)")
						}
						d6Xs(c, p, meta)
					})
				})
				if d6SmButton(c.Key("remote-pick-"+m.DeviceID+"-"+m.BotID), p, btnOutline,
					T("settings.bots.remotePickModel", "Pick model"), false).Clicked() {
					a.botRemoteModelOpen(e.room, &m)
				}
			})
		})
	})
}
