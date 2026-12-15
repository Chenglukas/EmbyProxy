package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/url"
	"regexp"
	"sort"
	"strings"

	"embyproxy/internal/localtime"
	"embyproxy/internal/memlimit"
)

type Node struct {
	Name                 string          `json:"name"`
	Target               string          `json:"target"`
	Fav                  bool            `json:"fav"`
	Rank                 *int            `json:"rank,omitempty"`
	Secret               string          `json:"secret"`
	Tag                  string          `json:"tag"`
	Note                 string          `json:"note"`
	DisplayName          string          `json:"displayName"`
	DirectExternal       bool            `json:"directExternal"`
	DirectPlay           string          `json:"directPlay"`
	RenewDays            int             `json:"renewDays"`
	RemindBeforeDays     int             `json:"remindBeforeDays"`
	KeepaliveAt          string          `json:"keepaliveAt"`
	KeepaliveMaxPerDay   int             `json:"keepaliveMaxPerDay"`
	KeepaliveChangeOnly  bool            `json:"keepaliveChangeOnly"`
	KeepaliveUser        string          `json:"keepaliveUser,omitempty"`
	KeepalivePass        string          `json:"keepalivePass,omitempty"`
	KeepaliveRules       []KeepaliveRule `json:"keepaliveRules,omitempty"`
	Impersonate          bool            `json:"impersonate"`
	ImpersonateProfile   string          `json:"impersonateProfile"`
	SharedDeviceIdentity bool            `json:"sharedDeviceIdentity"`
	LastPlayAt           int64           `json:"lastPlayAt,omitempty"`
}

// Direct play policies. "proxy" keeps the historical behaviour, "auto" answers
// the client's own direct-play request with a redirect to the upstream server,
// "redirect" redirects every streaming media request, and "smart" chooses
// a route per request.
const (
	DirectPlayProxy    = "proxy"
	DirectPlayAuto     = "auto"
	DirectPlayRedirect = "redirect"
	DirectPlaySmart    = "smart"
)

// KeepaliveRule is one recurring action that keeps the upstream account alive.
// Sites differ: some only need a login, some require a play session of a minimum
// length, and some want a plain check-in request.
type KeepaliveRule struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"` // login | play | checkin
	Enabled bool   `json:"enabled"`
	// Mode says how the interval and the time fields are read:
	//   window (default) — run once the EveryDays/EveryHours interval elapsed,
	//                      but only inside the daily [At, Until] window;
	//   interval         — pure interval, no daily window at all;
	//   daily            — once a day at At, Until is ignored.
	// Empty means "window", which is what rules stored before Mode existed had.
	Mode string `json:"mode,omitempty"`
	// EveryDays + EveryHours build the interval of window/interval rules.
	// 0 days with 1+ hours is a sub-day cadence, 0 + 0 means "once a day".
	EveryDays  int    `json:"everyDays"`
	EveryHours int    `json:"everyHours,omitempty"`
	At         string `json:"at"` // HH:MM
	// Until closes the daily execution window (HH:MM, local time). Empty means
	// "any time after At on the current day". Until < At means the window
	// crosses midnight (23:00-03:00), which is how a night-time keepalive is
	// written. Only the window mode reads it.
	Until string `json:"until,omitempty"`
	// play
	PlaySeconds int    `json:"playSeconds,omitempty"`
	ItemID      string `json:"itemId,omitempty"`
	// Verify asks the upstream, after the play session, whether the account's
	// UserData actually recorded it (PlayCount / LastPlayedDate changed). nil
	// means "yes" — a play-time based keepalive whose playback was not recorded
	// did not keep anything alive, and the panel should say so.
	Verify *bool `json:"verify,omitempty"`
	// checkin
	URL           string `json:"url,omitempty"`
	Method        string `json:"method,omitempty"` // GET | POST
	ExpectKeyword string `json:"expectKeyword,omitempty"`
	// Body is the check-in request body. {{unix}} {{ms}} {{date}} {{datetime}}
	// {{iso}} {{yyyymmdd}} and {{uuid}} are expanded at send time, so a signed
	// check-in keeps working without editing the rule every day.
	Body string `json:"body,omitempty"`
	// BodyType is auto (default) | json | form | raw. auto sniffs the body and
	// converts between JSON and form encoding in either direction.
	BodyType string `json:"bodyType,omitempty"`
	// Headers adds request headers, one "Name: value" per line. Login, check-in
	// and play all send them, because some sites only accept a request that
	// carries their own Referer / X-Requested-With / cookie.
	Headers string `json:"headers,omitempty"`
}

// VerifyPlayback reports whether a play rule should confirm upstream accounting.
func (r KeepaliveRule) VerifyPlayback() bool {
	return r.Verify == nil || *r.Verify
}

// Keepalive rule kinds.
const (
	KeepaliveKindLogin   = "login"
	KeepaliveKindPlay    = "play"
	KeepaliveKindCheckin = "checkin"
)

// Keepalive schedule modes (KeepaliveRule.Mode).
const (
	// KeepaliveModeInterval runs every EveryDays+EveryHours, ignoring the clock.
	KeepaliveModeInterval = "interval"
	// KeepaliveModeDaily runs once a day at At.
	KeepaliveModeDaily = "daily"
	// KeepaliveModeWindow runs every EveryDays+EveryHours, but only inside the
	// daily [At, Until] window. This is the legacy behaviour and the default.
	KeepaliveModeWindow = "window"
)

// KeepaliveScheduleMode normalizes an unknown/empty mode to "window", so old
// rules keep their meaning and the scheduler never has to guess twice.
func KeepaliveScheduleMode(mode string) string {
	switch mode {
	case KeepaliveModeInterval, KeepaliveModeDaily, KeepaliveModeWindow:
		return mode
	default:
		return KeepaliveModeWindow
	}
}

type TGConfig struct {
	Enabled bool   `json:"enabled"`
	Token   string `json:"token"`
	Chat    string `json:"chat"`
	// APIBase overrides https://api.telegram.org for networks where the official
	// endpoint is unreachable (self-hosted Bot API server or a relay).
	APIBase       string `json:"apiBase,omitempty"`
	ServerRemark  string `json:"serverRemark"`
	ReportEnabled bool   `json:"reportEnabled"`
	ReportTime    string `json:"reportTime"`
	// ReportDays is the report window in days: 1 = 日报, 7 = 周报, 30 = 月报,
	// anything else = a custom window. 0 means "not set" and reads as 1.
	ReportDays int `json:"reportDays,omitempty"`
	// ReportAccounts adds the upstream media summary (what each keepalive account
	// actually played) to the report. Unset means enabled; the field stays
	// comparable (no pointer) so two configs can be compared with ==, which the
	// instance sync relies on.
	ReportAccounts TriStateBool `json:"reportAccounts"`
}

// TriStateBool is a comparable bool that can also be "not configured yet". It
// marshals as a plain boolean (or null when unset) because the panel and the
// stored JSON expect one, and it un-marshals null/missing as unset.
type TriStateBool int

const (
	// TriUnset means the option was never written; callers pick the default.
	TriUnset TriStateBool = iota
	TriTrue
	TriFalse
)

// MarshalJSON writes true/false, or null when unset.
func (t TriStateBool) MarshalJSON() ([]byte, error) {
	switch t {
	case TriTrue:
		return []byte("true"), nil
	case TriFalse:
		return []byte("false"), nil
	default:
		return []byte("null"), nil
	}
}

// UnmarshalJSON accepts true/false/null (and a missing key, which never reaches
// this method).
func (t *TriStateBool) UnmarshalJSON(data []byte) error {
	switch string(bytes.TrimSpace(data)) {
	case "true":
		*t = TriTrue
	case "false":
		*t = TriFalse
	case "null", "", `""`:
		*t = TriUnset
	default:
		return fmt.Errorf("reportAccounts: 期望 true/false/null，得到 %s", strings.TrimSpace(string(data)))
	}
	return nil
}

// Or resolves the unset state to the caller's default.
func (t TriStateBool) Or(def bool) bool {
	switch t {
	case TriTrue:
		return true
	case TriFalse:
		return false
	default:
		return def
	}
}

// String renders the state for logs.
func (t TriStateBool) String() string {
	switch t {
	case TriTrue:
		return "true"
	case TriFalse:
		return "false"
	default:
		return "unset"
	}
}

// ReportDaysOrDefault clamps the report window to 1..3650, defaulting to 1.
func (c TGConfig) ReportDaysOrDefault() int {
	days := c.ReportDays
	if days <= 0 {
		return 1
	}
	if days > 3650 {
		return 3650
	}
	return days
}

// IncludeAccounts reports whether the upstream media summary belongs in a report.
func (c TGConfig) IncludeAccounts() bool {
	return c.ReportAccounts.Or(true)
}

type SystemConfig struct {
	LogLevel                    string `json:"logLevel"`
	LogAccess                   bool   `json:"logAccess"`
	CapyStripEmby               string `json:"capyStripEmby"`
	EmosCompat                  bool   `json:"emosCompat"`
	EmosMatchHosts              string `json:"emosMatchHosts"`
	EmosProxyID                 string `json:"emosProxyId"`
	EmosProxyName               string `json:"emosProxyName"`
	CORSAllowOrigin             string `json:"corsAllowOrigin"`
	ExternalAllowHosts          string `json:"externalAllowHosts"`
	ExternalAllowAny            bool   `json:"externalAllowAny"`
	TrustProxy                  bool   `json:"trustProxy"`
	ImageProxyLimitEnabled      bool   `json:"imageProxyLimitEnabled"`
	ImageProxyMaxConcurrent     int    `json:"imageProxyMaxConcurrent"`
	ImageProxyRequestIntervalMS int    `json:"imageProxyRequestIntervalMs"`
	ImageCacheEnabled           bool   `json:"imageCacheEnabled"`
	ImageCacheTTLDays           int    `json:"imageCacheTtlDays"`
	ImageCacheMaxMB             int    `json:"imageCacheMaxMb"`
	ImageCacheClientTTLDays     int    `json:"imageCacheClientTtlDays"`
	ImageCacheUnifyVariants     bool   `json:"imageCacheUnifyVariants"`
	ImageCacheRequireToken      bool   `json:"imageCacheRequireToken"`
	TrafficCaptureEnabled       bool   `json:"trafficCaptureEnabled"`
	TrafficCaptureFile          string `json:"trafficCaptureFile"`
	TrafficCaptureBodyMax       int64  `json:"trafficCaptureBodyMax"`
	TrafficCaptureTextTypes     string `json:"trafficCaptureTextTypes"`
	SocketBufferKB              int    `json:"socketBufferKB"`
	DirectPlayMode              string `json:"directPlayMode"`
	DirectPlaySignedURL         bool   `json:"directPlaySignedUrl"`
	SpliceMinBodyKB             int    `json:"spliceMinBodyKB"`
}

const DefaultTrafficCaptureTextTypes = "application/json,application/xml,text/xml," +
	"application/vnd.apple.mpegurl,application/x-mpegurl,application/mpegurl," +
	"audio/mpegurl,audio/x-mpegurl,application/dash+xml"

var targetSplitRE = regexp.MustCompile(`\r?\n|[;,，；|]+`)

func DefaultSystemConfig() SystemConfig {
	return SystemConfig{
		LogLevel:                    "info",
		LogAccess:                   true,
		CapyStripEmby:               "0",
		TrustProxy:                  false,
		ImageProxyLimitEnabled:      false,
		ImageProxyMaxConcurrent:     4,
		ImageProxyRequestIntervalMS: 250,
		ImageCacheEnabled:           false,
		ImageCacheTTLDays:           30,
		ImageCacheMaxMB:             DefaultImageCacheMaxMB,
		ImageCacheClientTTLDays:     30,
		ImageCacheUnifyVariants:     true,
		ImageCacheRequireToken:      false,
		TrafficCaptureFile:          "./data/traffic-captures.jsonl",
		TrafficCaptureBodyMax:       262144,
		TrafficCaptureTextTypes:     DefaultTrafficCaptureTextTypes,
		// Derived from the memory budget instead of a fixed 32 MiB: the kernel
		// bills about twice the requested SO_RCVBUF per socket as
		// un-reclaimable slab, so a fixed 32 MiB is what OOM-kills a 1 GiB box
		// as soon as a handful of viewers connect (STABILITY-AUDIT.md §7).
		SocketBufferKB:      memlimit.Current().SocketBufferKB(),
		DirectPlayMode:      DirectPlayAuto,
		DirectPlaySignedURL: false,
		SpliceMinBodyKB:     DefaultSpliceMinBodyKB,
	}
}

const (
	// DefaultImageCacheMaxMB caps the image cache on disk. A large library against
	// a small disk used to be able to fill the volume because only a TTL limited it.
	DefaultImageCacheMaxMB = 2048
	// DefaultImageCacheClientTTLDays is how long a browser is allowed to keep an
	// image without asking again. Emby images are content-addressed by item id and
	// tag, so a long client cache is safe and removes almost all revalidation.
	DefaultImageCacheClientTTLDays = 30
	// DefaultSpliceMinBodyKB is the smallest body worth hijacking the connection
	// for. Below it the user-space copy is already faster than the setup cost.
	//
	// The old hard-coded floor was 4 MiB, which left the very common 1–4 MiB
	// episode segment on the slow user-space path. 256 KiB keeps the setup cost
	// negligible while covering almost every real media range response; the value
	// is operator-configurable (0 disables the threshold entirely).
	DefaultSpliceMinBodyKB = 256
)

type PlayStat struct {
	Day            string `json:"day"`
	Node           string `json:"node"`
	Client         string `json:"client"`
	Route          string `json:"route"` // Last observed media route for this daily aggregate.
	Plays          int64  `json:"plays"`
	PlaybackMillis int64  `json:"playbackMillis"`
	Bytes          int64  `json:"bytes"`
	InboundBytes   int64  `json:"inboundBytes"`
	OutboundBytes  int64  `json:"outboundBytes"`
	Sessions       int64  `json:"sessions"`
	Errors         int64  `json:"errors"`
	LastActivityAt int64  `json:"lastActivityAt,omitempty"`
	LastActivity   string `json:"lastActivity,omitempty"`
}

type TodayStats struct {
	Today     []PlayStat `json:"today"`
	Yesterday []PlayStat `json:"yesterday"`
}

type KeepaliveState struct {
	Node           string
	AnchorTS       int64
	LastPlayTS     int64
	LastNotifyDay  string
	NotifyCountDay string
	NotifyCount    int
}

type HostMatch struct {
	Name   string
	Secret string
}

type packedNode struct {
	Target               string          `json:"t,omitempty"`
	Fav                  int             `json:"f,omitempty"`
	Rank                 *int            `json:"r,omitempty"`
	Secret               string          `json:"s,omitempty"`
	Tag                  string          `json:"g,omitempty"`
	Note                 string          `json:"n,omitempty"`
	DisplayName          string          `json:"d,omitempty"`
	DirectExternal       int             `json:"de,omitempty"`
	DirectPlay           string          `json:"dpm,omitempty"`
	RenewDays            int             `json:"xd,omitempty"`
	RemindBeforeDays     int             `json:"xb,omitempty"`
	KeepaliveAt          string          `json:"xh,omitempty"`
	KeepaliveMaxPerDay   int             `json:"xk,omitempty"`
	KeepaliveChangeOnly  *int            `json:"xco,omitempty"`
	Impersonate          *int            `json:"im,omitempty"`
	ImpersonateProfile   string          `json:"ip,omitempty"`
	SharedDeviceIdentity int             `json:"si,omitempty"`
	KeepaliveUser        string          `json:"ku,omitempty"`
	KeepalivePass        string          `json:"kp,omitempty"`
	KeepaliveRules       []KeepaliveRule `json:"kr,omitempty"`
}

func PackNode(node Node) (string, error) {
	p := packedNode{
		Target:             node.Target,
		Rank:               node.Rank,
		Secret:             node.Secret,
		Tag:                node.Tag,
		Note:               node.Note,
		DisplayName:        node.DisplayName,
		RenewDays:          node.RenewDays,
		RemindBeforeDays:   node.RemindBeforeDays,
		KeepaliveAt:        node.KeepaliveAt,
		ImpersonateProfile: "",
	}
	if node.Fav {
		p.Fav = 1
	}
	if node.DirectExternal {
		p.DirectExternal = 1
	}
	if node.KeepaliveMaxPerDay != 0 && node.KeepaliveMaxPerDay != 1 {
		p.KeepaliveMaxPerDay = node.KeepaliveMaxPerDay
	}
	if !node.KeepaliveChangeOnly {
		v := 0
		p.KeepaliveChangeOnly = &v
	}
	if !node.Impersonate {
		v := 0
		p.Impersonate = &v
	}
	if node.ImpersonateProfile != "" && node.ImpersonateProfile != "yamby" {
		p.ImpersonateProfile = node.ImpersonateProfile
	}
	if node.SharedDeviceIdentity {
		p.SharedDeviceIdentity = 1
	}
	if node.DirectPlay != "" && node.DirectPlay != DirectPlayProxy {
		p.DirectPlay = node.DirectPlay
	}
	p.KeepaliveUser = node.KeepaliveUser
	p.KeepalivePass = node.KeepalivePass
	p.KeepaliveRules = node.KeepaliveRules
	b, err := json.Marshal(p)
	return string(b), err
}

func UnpackNode(name, packed string) (Node, bool) {
	var p packedNode
	if err := json.Unmarshal([]byte(packed), &p); err != nil {
		return Node{}, false
	}
	return Node{
		Name:                 name,
		Target:               p.Target,
		Fav:                  p.Fav != 0,
		Rank:                 p.Rank,
		Secret:               p.Secret,
		Tag:                  p.Tag,
		Note:                 p.Note,
		DisplayName:          p.DisplayName,
		DirectExternal:       p.DirectExternal != 0,
		RenewDays:            p.RenewDays,
		RemindBeforeDays:     p.RemindBeforeDays,
		KeepaliveAt:          p.KeepaliveAt,
		KeepaliveMaxPerDay:   defaultInt(p.KeepaliveMaxPerDay, 1),
		KeepaliveChangeOnly:  p.KeepaliveChangeOnly == nil || *p.KeepaliveChangeOnly != 0,
		Impersonate:          p.Impersonate == nil || *p.Impersonate != 0,
		ImpersonateProfile:   defaultString(p.ImpersonateProfile, "yamby"),
		SharedDeviceIdentity: p.SharedDeviceIdentity != 0,
		DirectPlay:           defaultString(p.DirectPlay, DirectPlayProxy),
		KeepaliveUser:        p.KeepaliveUser,
		KeepalivePass:        p.KeepalivePass,
		KeepaliveRules:       p.KeepaliveRules,
	}, true
}

func SplitTargets(value string) []string {
	raw := strings.NewReplacer("\\r\\n", "\n", "\\n", "\n").Replace(value)
	parts := targetSplitRE.Split(raw, -1)
	out := make([]string, 0, len(parts))
	seen := map[string]bool{}
	for _, part := range parts {
		v := strings.TrimSpace(part)
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, strings.TrimRight(v, "/"))
	}
	return out
}

func SortNodes(nodes []Node) {
	sort.SliceStable(nodes, func(i, j int) bool {
		a, b := nodes[i], nodes[j]
		if a.Fav != b.Fav {
			return a.Fav
		}
		if a.Rank != nil && b.Rank != nil {
			return *a.Rank < *b.Rank
		}
		if a.Rank != nil {
			return true
		}
		if b.Rank != nil {
			return false
		}
		return strings.Compare(a.Name, b.Name) < 0
	})
}

func FNV1a(value string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(value))
	return strings.TrimLeft(strings.ToLower(strconvHex(uint64(h.Sum32()))), "0")
}

func BeijingDate(ts int64) string {
	return localtime.Date(ts)
}

func BeijingHHMM(ts int64) string {
	return localtime.HHMM(ts)
}

func QueryValue(u *url.URL, names ...string) string {
	if u == nil {
		return ""
	}
	wanted := map[string]bool{}
	for _, name := range names {
		wanted[strings.ToLower(name)] = true
	}
	for key, values := range u.Query() {
		if wanted[strings.ToLower(key)] && len(values) > 0 {
			return values[0]
		}
	}
	return ""
}

func defaultInt(value, fallback int) int {
	if value == 0 {
		return fallback
	}
	return value
}

func defaultString(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}

func strconvHex(n uint64) string {
	const digits = "0123456789abcdef"
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = digits[n&0xf]
		n >>= 4
	}
	return string(b[i:])
}
