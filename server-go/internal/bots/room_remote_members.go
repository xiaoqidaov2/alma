package bots

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// listRemoteMembers reads a room's remote roster rows. Callers close the
// rows before any bot lookup, as GetRoom does for local members.
func (o *Orchestrator) listRemoteMembers(ctx context.Context, db *sql.DB, roomID string) ([]BotRoomMemberView, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT device_id, device_name, bot_id, slug, name, avatar, color, description, role, enabled, joined_at, model
		FROM bot_room_remote_members
		WHERE room_thread_id = ?
		ORDER BY joined_at ASC, rowid ASC`, roomID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []BotRoomMemberView{}
	for rows.Next() {
		var m BotRoomMemberView
		var avatar sql.NullString
		var enabled int
		if err := rows.Scan(&m.DeviceID, &m.DeviceName, &m.BotID, &m.Slug, &m.Name, &avatar, &m.Color, &m.Description, &m.Role, &enabled, &m.JoinedAt, &m.Model); err != nil {
			return nil, err
		}
		if avatar.Valid && avatar.String != "" {
			v := avatar.String
			m.Avatar = &v
		}
		m.Enabled = enabled != 0
		if !validRoles[m.Role] {
			m.Role = "member"
		}
		m.Remote = true
		m.MemberKey = RemoteMemberKey(m.DeviceID, m.BotID)
		out = append(out, m)
	}
	return out, rows.Err()
}

func remoteSlugBase(raw, fallback string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	lastDash := false
	for _, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-'
		if ok {
			b.WriteRune(r)
			lastDash = r == '-'
			continue
		}
		if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		out = strings.ToLower(strings.TrimSpace(fallback))
	}
	if out == "" {
		out = "bot"
	}
	return out
}

func deviceSuffix(deviceName, deviceID string) string {
	if s := remoteSlugBase(deviceName, ""); s != "" {
		return s
	}
	id := strings.TrimSpace(deviceID)
	if len(id) > 6 {
		id = id[:6]
	}
	if s := remoteSlugBase(id, ""); s != "" {
		return s
	}
	return "remote"
}

// roomSlugs returns every slug already used in the room, leaving out the
// remote member being updated.
func roomSlugs(ctx context.Context, tx *sql.Tx, roomID, skipDevice, skipBot string) (map[string]bool, error) {
	taken := map[string]bool{}
	rows, err := tx.QueryContext(ctx, `
		SELECT b.slug FROM bot_room_members m JOIN bots b ON b.id = m.bot_id
		WHERE m.room_thread_id = ?`, roomID)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return nil, err
		}
		taken[strings.ToLower(s)] = true
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	rrows, err := tx.QueryContext(ctx, `
		SELECT device_id, bot_id, slug FROM bot_room_remote_members
		WHERE room_thread_id = ?`, roomID)
	if err != nil {
		return nil, err
	}
	defer rrows.Close()
	for rrows.Next() {
		var dev, bot, slug string
		if err := rrows.Scan(&dev, &bot, &slug); err != nil {
			return nil, err
		}
		if skipDevice != "" && dev == skipDevice && bot == skipBot {
			continue
		}
		taken[strings.ToLower(slug)] = true
	}
	return taken, rrows.Err()
}

func uniqueRemoteSlug(base string, taken map[string]bool, deviceName, deviceID string) string {
	if !taken[base] {
		return base
	}
	suffix := deviceSuffix(deviceName, deviceID)
	cand := base + "-" + suffix
	if !taken[cand] {
		return cand
	}
	for n := 2; ; n++ {
		c := fmt.Sprintf("%s-%s-%d", base, suffix, n)
		if !taken[c] {
			return c
		}
	}
}

func upsertRemoteMemberTx(ctx context.Context, tx *sql.Tx, roomID string, in RemoteMemberInput) (BotRoomMemberView, error) {
	in.DeviceID = strings.TrimSpace(in.DeviceID)
	in.DeviceName = strings.TrimSpace(in.DeviceName)
	in.BotID = strings.TrimSpace(in.BotID)
	if in.DeviceID == "" {
		return BotRoomMemberView{}, berr(400, "deviceId is required")
	}
	if in.BotID == "" {
		return BotRoomMemberView{}, berr(400, "botId is required")
	}
	role := strings.TrimSpace(in.Role)
	if !validRoles[role] {
		role = "member"
	}
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		name = in.BotID
	}
	color := strings.TrimSpace(in.Color)
	if color == "" {
		color = "#565e8a"
	}
	taken, err := roomSlugs(ctx, tx, roomID, in.DeviceID, in.BotID)
	if err != nil {
		return BotRoomMemberView{}, err
	}
	base := remoteSlugBase(in.Slug, in.BotID)
	slug := uniqueRemoteSlug(base, taken, in.DeviceName, in.DeviceID)
	now := nowISO()
	var avatar any
	if in.Avatar != nil && *in.Avatar != "" {
		avatar = *in.Avatar
	}
	var existingRole, joined, existingModel string
	var exists int
	err = tx.QueryRowContext(ctx, `
		SELECT 1, role, joined_at, model FROM bot_room_remote_members
		WHERE room_thread_id = ? AND device_id = ? AND bot_id = ?`, roomID, in.DeviceID, in.BotID).Scan(&exists, &existingRole, &joined, &existingModel)
	model := existingModel
	if in.Model != nil {
		model = strings.TrimSpace(*in.Model)
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return BotRoomMemberView{}, err
	}
	if errors.Is(err, sql.ErrNoRows) {
		joined = now
		_, err = tx.ExecContext(ctx, `
			INSERT INTO bot_room_remote_members
				(room_thread_id, device_id, device_name, bot_id, slug, name, avatar, color, description, role, enabled, model, joined_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			roomID, in.DeviceID, in.DeviceName, in.BotID, slug, name, avatar, color, strings.TrimSpace(in.Description), role, boolInt(enabled), model, joined, now)
	} else {
		_, err = tx.ExecContext(ctx, `
			UPDATE bot_room_remote_members SET
				device_name = ?, slug = ?, name = ?, avatar = ?, color = ?, description = ?, role = ?, enabled = ?, model = ?, updated_at = ?
			WHERE room_thread_id = ? AND device_id = ? AND bot_id = ?`,
			in.DeviceName, slug, name, avatar, color, strings.TrimSpace(in.Description), role, boolInt(enabled), model, now,
			roomID, in.DeviceID, in.BotID)
	}
	if err != nil {
		return BotRoomMemberView{}, err
	}
	m := BotRoomMemberView{
		BotID: in.BotID, Slug: slug, Name: name, Avatar: in.Avatar, Color: color,
		Description: strings.TrimSpace(in.Description), Role: role, Enabled: enabled,
		JoinedAt: joined, DeviceID: in.DeviceID, DeviceName: in.DeviceName, Model: model,
		MemberKey: RemoteMemberKey(in.DeviceID, in.BotID), Remote: true,
	}
	return m, nil
}

// AddRemoteMember adds or updates one remote bot in a room, resolving slug
// collisions across local and remote members.
func (o *Orchestrator) AddRemoteMember(ctx context.Context, roomID string, in RemoteMemberInput) (*BotRoomSummary, error) {
	if !o.IsRoom(ctx, roomID) {
		return nil, berr(404, "Bot room not found")
	}
	db, err := o.Registry.db(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := upsertRemoteMemberTx(ctx, tx, roomID, in); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE bot_rooms SET updated_at = ? WHERE thread_id = ?`, nowISO(), roomID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	o.emitRoomChanged(ctx, roomID)
	return o.GetRoom(ctx, roomID)
}

// AddRemoteMembers is the join flow's batch form: all bots arrive in one
// transaction and one room_state_changed broadcast.
func (o *Orchestrator) AddRemoteMembers(ctx context.Context, roomID string, ins []RemoteMemberInput) ([]BotRoomMemberView, error) {
	if !o.IsRoom(ctx, roomID) {
		return nil, berr(404, "Bot room not found")
	}
	if len(ins) == 0 {
		return nil, berr(400, "no bots to add")
	}
	db, err := o.Registry.db(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	out := make([]BotRoomMemberView, 0, len(ins))
	for _, in := range ins {
		m, err := upsertRemoteMemberTx(ctx, tx, roomID, in)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE bot_rooms SET updated_at = ? WHERE thread_id = ?`, nowISO(), roomID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	o.emitRoomChanged(ctx, roomID)
	return out, nil
}

// RemoveRemoteMember deletes a remote bot from a room.
func (o *Orchestrator) RemoveRemoteMember(ctx context.Context, roomID, deviceID, botID string) (*BotRoomSummary, error) {
	if !o.IsRoom(ctx, roomID) {
		return nil, berr(404, "Bot room not found")
	}
	db, err := o.Registry.db(ctx)
	if err != nil {
		return nil, err
	}
	res, err := db.ExecContext(ctx, `
		DELETE FROM bot_room_remote_members
		WHERE room_thread_id = ? AND device_id = ? AND bot_id = ?`, roomID, deviceID, botID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, berr(404, "Remote room member not found")
	}
	o.dropRoomLanes(ctx, roomID, RemoteMemberKey(deviceID, botID))
	o.emitRoomChanged(ctx, roomID)
	return o.GetRoom(ctx, roomID)
}

// SetRemoteMemberModel stores the model a person manually picked for one
// remote member, in that member device's own "provider:model" form.
// Empty clears the pick (the device's own bot/default decides again).
// The next dispatched turn carries it; no restart anywhere.
func (o *Orchestrator) SetRemoteMemberModel(ctx context.Context, roomID, deviceID, botID, model string) (*BotRoomSummary, error) {
	if !o.IsRoom(ctx, roomID) {
		return nil, berr(404, "Bot room not found")
	}
	db, err := o.Registry.db(ctx)
	if err != nil {
		return nil, err
	}
	res, err := db.ExecContext(ctx, `
		UPDATE bot_room_remote_members SET model = ?, updated_at = ?
		WHERE room_thread_id = ? AND device_id = ? AND bot_id = ?`,
		strings.TrimSpace(model), nowISO(), roomID, deviceID, botID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, berr(404, "Remote room member not found")
	}
	o.emitRoomChanged(ctx, roomID)
	return o.GetRoom(ctx, roomID)
}
