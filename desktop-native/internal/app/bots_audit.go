package app

import (
	"fmt"
	"strings"

	"github.com/egoist/mygo/ui"
	"github.com/yetone/alma/desktop-native/internal/api"
	"github.com/yetone/alma/desktop-native/internal/i18n"
	"github.com/yetone/alma/desktop-native/internal/theme"
)

// Room audit view (stage 3.3 UI): the banner's 审计 toggle opens the
// room's cross-device trail — dispatch, approval, attachment transfer,
// who/where/which model — newest first, from GET /api/rooms/:id/audit.

func (a *App) botRoomAuditToggle(c *ui.Context, p *theme.Palette, room *api.BotRoom) {
	label := i18n.T("bots.room.audit", "审计")
	if a.bots.auditOpen == room.ThreadID {
		label = i18n.T("bots.room.auditHide", "收起审计")
	}
	if d6SmButton(c.Key("rm-audit-tog"), p, btnOutline, label, false).Clicked() {
		if a.bots.auditOpen == room.ThreadID {
			a.bots.auditOpen = ""
			return
		}
		a.bots.auditOpen = room.ThreadID
		tid := room.ThreadID
		go func() {
			if a.client == nil {
				return
			}
			rows, err := a.client.RoomAudit(a.ctx, tid)
			a.update(func() {
				a.botsEnsureMaps()
				if err != nil {
					a.bots.auditErr[tid] = err.Error()
					return
				}
				delete(a.bots.auditErr, tid)
				a.bots.auditRows[tid] = rows
			})
		}()
	}
}

func (a *App) botRoomAuditPanel(c *ui.Context, p *theme.Palette, room *api.BotRoom) {
	if a.bots.auditOpen != room.ThreadID {
		return
	}
	ui.Column(c.Key("rm-audit")).Padding(6, 0, 2, 0).Gap(3).
		BorderWidth(1, 0, 0, 0).BorderColor(p.Border.Alpha(.6)).Children(func() {
		if err := a.bots.auditErr[room.ThreadID]; err != "" {
			ui.Text(c, i18n.T("bots.room.auditFailed", "审计读取失败：{{err}}", "err", err)).
				FontSize(textXs).LineHeight(lhXs).TextColor(d6Amber(p))
			return
		}
		rows, loaded := a.bots.auditRows[room.ThreadID]
		if !loaded {
			ui.Text(c, i18n.T("bots.room.auditLoading", "正在读取审计…")).
				FontSize(textXs).LineHeight(lhXs).TextColor(p.MutedForeground)
			return
		}
		if len(rows) == 0 {
			ui.Text(c, i18n.T("bots.room.auditEmpty", "暂无审计记录")).
				FontSize(textXs).LineHeight(lhXs).TextColor(p.MutedForeground)
			return
		}
		for i, r := range rows {
			if i >= 30 {
				ui.Text(c, fmt.Sprintf("…共 %d 条，只显示最近 30 条", len(rows))).
					FontSize(textXs).LineHeight(lhXs).TextColor(p.MutedForeground)
				break
			}
			ui.Text(c, auditRowLine(room, r)).FontSize(textXs).LineHeight(lhXs).
				TextColor(p.Foreground).MaxLines(2).Ellipsis("…")
		}
	})
}

// auditRowLine is one audit event in plain words: time · event · who ·
// device · model · detail. Device ids are shortened; a member's device
// name wins when the roster knows it.
func auditRowLine(room *api.BotRoom, r api.RoomAuditRow) string {
	dev := r.DeviceID
	if len(dev) > 8 {
		dev = dev[:8]
	}
	for _, m := range room.Members {
		if m.DeviceID != "" && m.DeviceID == r.DeviceID && m.DeviceName != "" {
			dev = m.DeviceName
			break
		}
	}
	parts := []string{auditTime(r.CreatedAt), r.Event}
	if r.Author != "" {
		parts = append(parts, r.Author)
	}
	if r.BotID != "" {
		parts = append(parts, "@"+r.BotID)
	}
	if dev != "" {
		parts = append(parts, dev)
	}
	if r.Model != "" {
		parts = append(parts, r.Model)
	}
	line := strings.Join(parts, " · ")
	if r.Detail != "" {
		line += " — " + r.Detail
	}
	return line
}

func auditTime(at string) string {
	// RFC3339 → MM-DD HH:MM, as stored (UTC); unparseable shows raw.
	if len(at) >= 16 && at[4] == '-' && at[10] == 'T' {
		return at[5:10] + " " + at[11:16]
	}
	return at
}
