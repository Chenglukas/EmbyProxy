package upstream

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"

	"embyproxy/internal/localtime"
)

// TicksPerSecond is Emby's 100-nanosecond tick unit expressed per second.
const TicksPerSecond int64 = 10_000_000

// summaryItemLimit caps how many played items one window fetch may return.
const summaryItemLimit = 200

// summaryOutputLimit caps how many media lines a report renders.
const summaryOutputLimit = 50

// UserData is the per-user state of one item: the only place an upstream
// admits that a playback happened.
type UserData struct {
	PlayCount     int    `json:"playCount"`
	Played        bool   `json:"played"`
	PositionTicks int64  `json:"positionTicks"`
	LastPlayedTS  int64  `json:"lastPlayedTs"`
	LastPlayedRaw string `json:"lastPlayedRaw,omitempty"`
}

// PlayedItem is one media entry of a summary.
type PlayedItem struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Type          string `json:"type,omitempty"`
	SeriesName    string `json:"seriesName,omitempty"`
	SeasonNumber  int    `json:"seasonNumber,omitempty"`
	EpisodeNumber int    `json:"episodeNumber,omitempty"`
	LastPlayedTS  int64  `json:"lastPlayedTs"`
	PlayCount     int    `json:"playCount"`
	RuntimeTicks  int64  `json:"runtimeTicks"`
	PositionTicks int64  `json:"positionTicks"`
	Played        bool   `json:"played"`
}

// NodeSummary is what one account has actually played inside a window.
type NodeSummary struct {
	Node          string       `json:"node"`
	Target        string       `json:"target"`
	ServerName    string       `json:"serverName,omitempty"`
	User          string       `json:"user,omitempty"`
	UserID        string       `json:"userId,omitempty"`
	DeviceID      string       `json:"deviceId,omitempty"`
	Profile       string       `json:"profile,omitempty"`
	Days          int          `json:"days"`
	FromTS        int64        `json:"fromTs"`
	ToTS          int64        `json:"toTs"`
	Items         []PlayedItem `json:"items"`
	Resume        []PlayedItem `json:"resume"`
	PlayedItems   int          `json:"playedItems"`
	TotalPlays    int          `json:"totalPlays"`
	RuntimeMillis int64        `json:"runtimeMillis"`
	LastPlayedTS  int64        `json:"lastPlayedTs"`
	FetchedAt     int64        `json:"fetchedAt"`
	Error         string       `json:"error,omitempty"`
	Truncated     bool         `json:"truncated,omitempty"`
	ResumeError   string       `json:"resumeError,omitempty"`
}

// Empty reports whether the window holds no playback at all.
func (s NodeSummary) Empty() bool { return s.PlayedItems == 0 && s.LastPlayedTS == 0 }

// jsonBody marshals a request body.
func jsonBody(v any) ([]byte, error) { return json.Marshal(v) }

// ItemUserData reads the per-user state of one item. This is the verification
// primitive: PlayCount and LastPlayedDate changing between two reads is proof
// the upstream recorded the playback.
func (c *Client) ItemUserData(ctx context.Context, token, userID, itemID string) (UserData, error) {
	query := url.Values{}
	query.Set("Ids", itemID)
	query.Set("Fields", "UserData")
	code, payload, err := c.Request(ctx, http.MethodGet, UserItemsPath(userID), query, token, nil, "")
	if err != nil {
		return UserData{}, err
	}
	if code < 200 || code > 299 {
		return UserData{}, &httpError{Code: code, Payload: payload}
	}
	items := gjson.GetBytes(payload, "Items")
	if !items.Exists() || len(items.Array()) == 0 {
		return UserData{}, &httpError{Code: code, Payload: payload, Message: "条目不存在或无权限"}
	}
	return parseUserData(items.Array()[0].Get("UserData")), nil
}

// httpError carries an upstream status plus body for callers that render it.
type httpError struct {
	Code    int
	Payload []byte
	Message string
}

func (e *httpError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "HTTP " + strconv.Itoa(e.Code)
}

// ParseHTTPError extracts the status and body of an *httpError.
func ParseHTTPError(err error) (int, []byte, bool) {
	if e, ok := err.(*httpError); ok {
		return e.Code, e.Payload, true
	}
	return 0, nil, false
}

func parseUserData(node gjson.Result) UserData {
	ud := UserData{
		PlayCount:     int(node.Get("PlayCount").Int()),
		Played:        node.Get("Played").Bool(),
		PositionTicks: node.Get("PlaybackPositionTicks").Int(),
		LastPlayedRaw: strings.TrimSpace(node.Get("LastPlayedDate").String()),
	}
	if ud.LastPlayedRaw != "" {
		if ts, ok := ParseEmbyTime(ud.LastPlayedRaw); ok {
			ud.LastPlayedTS = ts
		}
	}
	return ud
}

// ParseEmbyTime parses the timestamps Emby emits (RFC3339 with up to 7
// fractional digits, sometimes without a zone).
func ParseEmbyTime(value string) (int64, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	layouts := []string{time.RFC3339Nano, time.RFC3339}
	for _, layout := range layouts {
		if ts, err := time.Parse(layout, value); err == nil {
			return ts.UnixMilli(), true
		}
	}
	// Emby sometimes emits a timestamp without a zone. Treating that as UTC
	// would shift every entry by the server's offset (8h here) and drop items
	// near the window boundary, so interpret it in the configured zone.
	naive := []string{
		"2006-01-02T15:04:05", "2006-01-02 15:04:05",
		"2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999",
	}
	for _, layout := range naive {
		if ts, err := time.ParseInLocation(layout, value, localtime.Location()); err == nil {
			return ts.UnixMilli(), true
		}
	}
	return 0, false
}

// PlaybackSummary logs the account in and reads what it has played inside
// [now-days, now]. Every failure is reported inside the summary instead of as
// an error so a report can render a partial result per node.
func (c *Client) PlaybackSummary(ctx context.Context, user, pass string, days int, now time.Time) NodeSummary {
	if days <= 0 {
		days = 1
	}
	if days > 3650 {
		days = 3650
	}
	return c.playbackSummaryRange(ctx, user, pass, days, now.AddDate(0, 0, -days), now, now)
}

// PlaybackSummaryRange reads what the account played inside an explicit window
// [from, to]. Reports pass the same boundaries their traffic statistics use, so
// the account block and the proxy numbers always cover the same period.
func (c *Client) PlaybackSummaryRange(ctx context.Context, user, pass string, from, to time.Time) NodeSummary {
	days := int(to.Sub(from).Hours()/24 + 0.5)
	if days <= 0 {
		days = 1
	}
	return c.playbackSummaryRange(ctx, user, pass, days, from, to, time.Now())
}

func (c *Client) playbackSummaryRange(ctx context.Context, user, pass string, days int, from, to, fetchedAt time.Time) NodeSummary {
	out := NodeSummary{
		Node:      c.node.Name,
		Target:    c.target,
		User:      strings.TrimSpace(user),
		Days:      days,
		FromTS:    from.UnixMilli(),
		ToTS:      to.UnixMilli(),
		FetchedAt: fetchedAt.UnixMilli(),
	}
	if c.target == "" {
		out.Error = "节点未配置上游地址"
		return out
	}
	if strings.TrimSpace(user) == "" || pass == "" {
		out.Error = "节点未配置保号账号或密码"
		return out
	}
	sess, code, payload, err := c.Authenticate(ctx, user, pass)
	if err != nil {
		out.Error = "登录失败: " + err.Error()
		return out
	}
	if code < 200 || code > 299 {
		out.Error = "登录返回 HTTP " + strconv.Itoa(code) + ": " + Excerpt(payload)
		return out
	}
	out.UserID = sess.UserID
	out.User = sess.UserName
	out.DeviceID = sess.DeviceID
	out.Profile = c.Identity().Profile
	defer c.LogoutSession(context.WithoutCancel(ctx), sess.Token)

	played, errText, truncated := c.playedItems(ctx, sess, from, to)
	if errText != "" {
		out.Error = errText
		return out
	}
	out.Truncated = truncated
	// Statistics cover every item in the window; the capped list is only what
	// a report renders, so trimming it must never distort the counts.
	for _, item := range played {
		out.PlayedItems++
		out.TotalPlays += item.PlayCount
		out.RuntimeMillis += item.RuntimeTicks / (TicksPerSecond / 1000)
		if item.LastPlayedTS > out.LastPlayedTS {
			out.LastPlayedTS = item.LastPlayedTS
		}
	}
	if len(played) > summaryOutputLimit {
		played = played[:summaryOutputLimit]
	}
	out.Items = played
	resume, resumeErr := c.resumeItems(ctx, sess)
	out.Resume = resume
	out.ResumeError = resumeErr
	return out
}

// playedItems lists the items the account played inside [from, to]. The listing
// is paged until the window is exhausted so a busy account does not lose
// entries past the first page; items without a LastPlayedTS cannot be placed in
// the window and are dropped rather than passing as "recent".
func (c *Client) playedItems(ctx context.Context, sess Session, from, to time.Time) ([]PlayedItem, string, bool) {
	fromMs, toMs := from.UnixMilli(), to.UnixMilli()
	out := make([]PlayedItem, 0, 16)
	seen := map[string]bool{}
	const maxItems = 5000
	exhausted := false
	for start := 0; start < maxItems; start += summaryItemLimit {
		query := url.Values{}
		query.Set("Recursive", "true")
		query.Set("Filters", "IsPlayed")
		query.Set("SortBy", "DatePlayed")
		query.Set("SortOrder", "Descending")
		query.Set("StartIndex", strconv.Itoa(start))
		query.Set("Limit", strconv.Itoa(summaryItemLimit))
		query.Set("Fields", "UserData,RunTimeTicks,SeriesName,ProductionYear")
		query.Set("IncludeItemTypes", "Movie,Episode,Video,MusicVideo,Audio,AudioBook")
		code, payload, err := c.Request(ctx, http.MethodGet, UserItemsPath(sess.UserID), query, sess.Token, nil, "")
		if err != nil {
			return nil, "读取播放记录失败: " + err.Error(), false
		}
		if code < 200 || code > 299 {
			return nil, "读取播放记录返回 HTTP " + strconv.Itoa(code) + ": " + Excerpt(payload), false
		}
		page := gjson.GetBytes(payload, "Items").Array()
		hitOld := false
		// The early stop ("everything after this is older") relies on the page
		// actually being sorted newest-first. Some forks ignore SortBy, so only
		// trust the shortcut when the timestamps on this page are non-increasing.
		sortedDesc := true
		lastTS := int64(0)
		for _, raw := range page {
			item := PlayedItem{
				ID:            strings.TrimSpace(raw.Get("Id").String()),
				Name:          strings.TrimSpace(raw.Get("Name").String()),
				Type:          strings.TrimSpace(raw.Get("Type").String()),
				SeriesName:    strings.TrimSpace(raw.Get("SeriesName").String()),
				SeasonNumber:  int(raw.Get("ParentIndexNumber").Int()),
				EpisodeNumber: int(raw.Get("IndexNumber").Int()),
				RuntimeTicks:  raw.Get("RunTimeTicks").Int(),
			}
			data := parseUserData(raw.Get("UserData"))
			item.PlayCount = data.PlayCount
			item.Played = data.Played
			item.PositionTicks = data.PositionTicks
			item.LastPlayedTS = data.LastPlayedTS
			if item.ID == "" || item.Name == "" || seen[item.ID] {
				continue
			}
			if item.LastPlayedTS <= 0 {
				continue
			}
			if lastTS > 0 && item.LastPlayedTS > lastTS {
				sortedDesc = false
			}
			lastTS = item.LastPlayedTS
			if item.LastPlayedTS < fromMs {
				hitOld = true
				continue
			}
			if item.LastPlayedTS > toMs {
				continue
			}
			seen[item.ID] = true
			out = append(out, item)
		}
		if len(page) < summaryItemLimit || (hitOld && sortedDesc) {
			exhausted = true
			break
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].LastPlayedTS > out[j].LastPlayedTS })
	return out, "", !exhausted
}

// resumeItems lists what the account is in the middle of watching.
func (c *Client) resumeItems(ctx context.Context, sess Session) ([]PlayedItem, string) {
	query := url.Values{}
	query.Set("Limit", "8")
	query.Set("Fields", "UserData,RunTimeTicks,SeriesName")
	query.Set("MediaTypes", "Video")
	code, payload, err := c.Request(ctx, http.MethodGet, UserItemsPath(sess.UserID)+"/Resume", query, sess.Token, nil, "")
	if err != nil {
		return nil, "读取继续观看失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return nil, "读取继续观看返回 HTTP " + strconv.Itoa(code) + ": " + Excerpt(payload)
	}
	out := make([]PlayedItem, 0, 8)
	for _, raw := range gjson.GetBytes(payload, "Items").Array() {
		item := PlayedItem{
			ID:            strings.TrimSpace(raw.Get("Id").String()),
			Name:          strings.TrimSpace(raw.Get("Name").String()),
			Type:          strings.TrimSpace(raw.Get("Type").String()),
			SeriesName:    strings.TrimSpace(raw.Get("SeriesName").String()),
			SeasonNumber:  int(raw.Get("ParentIndexNumber").Int()),
			EpisodeNumber: int(raw.Get("IndexNumber").Int()),
			RuntimeTicks:  raw.Get("RunTimeTicks").Int(),
		}
		data := parseUserData(raw.Get("UserData"))
		item.PlayCount = data.PlayCount
		item.PositionTicks = data.PositionTicks
		item.LastPlayedTS = data.LastPlayedTS
		if item.ID == "" || item.Name == "" {
			continue
		}
		out = append(out, item)
	}
	return out, ""
}

// Excerpt trims a response body for error messages.
func Excerpt(payload []byte) string {
	text := strings.TrimSpace(string(payload))
	runes := []rune(text)
	if len(runes) > 200 {
		text = string(runes[:200]) + "…"
	}
	if text == "" {
		return "<empty>"
	}
	return text
}

// ProgressPercent is the share of the item already watched, 0 when unknown.
func ProgressPercent(item PlayedItem) int {
	if item.RuntimeTicks <= 0 {
		return 0
	}
	percent := int(item.PositionTicks * 100 / item.RuntimeTicks)
	if percent < 0 {
		percent = 0
	}
	if percent > 100 {
		percent = 100
	}
	return percent
}
