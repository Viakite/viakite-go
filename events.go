package viakite

import "time"

// Props are an event's properties or a user's traits: up to 20 flat values
// (strings, numbers, booleans). "revenue" and "currency" record money.
type Props map[string]any

// Event is a custom event, such as a purchase or a signup. Name is
// required; every other field is optional.
type Event struct {
	Name  string
	Props Props
	// UserID is your own id for the signed-in user, never an e-mail address
	// or phone number.
	UserID string
	// IP and UserAgent are the visitor's, from the incoming request. They
	// tell visitors apart and give the device and browser; they are hashed
	// and dropped, never stored.
	IP        string
	UserAgent string
	// URL is the page the event belongs to, a full address.
	URL string
	// Timestamp is when it happened. Default: now.
	Timestamp time.Time
	// ID is your own unique id for the event, so sending it twice stores it
	// once. Default: a new ULID.
	ID string
}

// Identify ties a user id to traits such as their plan. UserID is required.
type Identify struct {
	UserID    string
	Traits    Props
	IP        string
	UserAgent string
	Timestamp time.Time
}

// wireEvent is one event as POST /v1/events takes it.
type wireEvent struct {
	Type      string `json:"type"`
	ID        string `json:"id"`
	Project   string `json:"project"`
	TS        int64  `json:"ts"`
	Sent      int64  `json:"sent,omitempty"`
	Name      string `json:"name,omitempty"`
	Props     Props  `json:"props,omitempty"`
	UserID    string `json:"user_id,omitempty"`
	Traits    Props  `json:"traits,omitempty"`
	URL       string `json:"url,omitempty"`
	IP        string `json:"ip,omitempty"`
	UserAgent string `json:"user_agent,omitempty"`
}

func millis(t time.Time) int64 {
	if t.IsZero() {
		return time.Now().UnixMilli()
	}
	return t.UnixMilli()
}
