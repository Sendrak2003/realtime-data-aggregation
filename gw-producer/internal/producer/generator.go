package producer

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"gw-producer/internal/model"
)

// GenerationMode defines the event generation rate mode.
type GenerationMode int

const (
	ModeRegular GenerationMode = iota // 1-10 events/sec
	ModePeak                          // 100-1000 events in 2 sec burst
	ModeNight                         // 1 event/10 sec
)

// Generator defines the interface for event generation.
type Generator interface {
	Generate() model.PageViewEvent
	GenerateRaw() ([]byte, error)
	SetMode(mode GenerationMode)
	SetRate(eventsPerSecond float64)
	GetMode() GenerationMode
	GetRate() float64
}

var userAgents = []string{
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
	"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
	"Mozilla/5.0 (X11; Linux x86_64; rv:125.0) Gecko/20100101 Firefox/125.0",
	"Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1",
	"Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Mobile Safari/537.36",
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
	"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
}

var regions = []string{"US", "EU", "ASIA", "RU", "BR"}

// EventGenerator implements the Generator interface.
type EventGenerator struct {
	mu         sync.Mutex
	rng        *rand.Rand
	mode       GenerationMode
	rate       float64
	lastPageID string
}

func NewEventGenerator() *EventGenerator {
	return &EventGenerator{
		rng:  rand.New(rand.NewSource(time.Now().UnixNano())),
		mode: ModeRegular,
		rate: 5.0,
	}
}

func (g *EventGenerator) SetMode(mode GenerationMode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.mode = mode
}

func (g *EventGenerator) SetRate(eventsPerSecond float64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.rate = eventsPerSecond
}

func (g *EventGenerator) GetMode() GenerationMode {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.mode
}

func (g *EventGenerator) GetRate() float64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.rate
}

// Generate produces a PageViewEvent:
// 85% normal, 10% bounce, 5% error (empty page_id or negative duration), 1% duplicate.
func (g *EventGenerator) Generate() model.PageViewEvent {
	g.mu.Lock()
	defer g.mu.Unlock()

	roll := g.rng.Float64() * 100
	switch {
	case roll < 1.0:
		return g.generateDuplicate()
	case roll < 6.0:
		return g.generateErrorEvent()
	case roll < 16.0:
		return g.generateBounce()
	default:
		return g.generateNormal()
	}
}

// GenerateRaw returns intentionally malformed JSON for error event testing.
func (g *EventGenerator) GenerateRaw() ([]byte, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	malformed := []byte(`{"page_id": "page-` + g.randomHex(6) + `", "user_id": "user-` + g.randomHex(8) + `", "view_duration_ms": `)
	return malformed, nil
}

func (g *EventGenerator) generateNormal() model.PageViewEvent {
	pageID := g.randomPageID()
	g.lastPageID = pageID
	return model.PageViewEvent{
		PageID:       pageID,
		UserID:       g.randomUserID(),
		ViewDuration: 10000 + g.rng.Intn(590001),
		Timestamp:    time.Now(),
		UserAgent:    g.randomUserAgent(),
		IPAddress:    g.randomIP(),
		Region:       g.randomRegion(),
	}
}

func (g *EventGenerator) generateBounce() model.PageViewEvent {
	pageID := g.randomPageID()
	g.lastPageID = pageID
	return model.PageViewEvent{
		PageID:       pageID,
		UserID:       g.randomUserID(),
		ViewDuration: g.rng.Intn(5000),
		Timestamp:    time.Now(),
		UserAgent:    g.randomUserAgent(),
		IPAddress:    g.randomIP(),
		Region:       g.randomRegion(),
		IsBounce:     true,
	}
}

func (g *EventGenerator) generateErrorEvent() model.PageViewEvent {
	if g.rng.Intn(2) == 0 {
		return model.PageViewEvent{
			PageID:       "",
			UserID:       g.randomUserID(),
			ViewDuration: 10000 + g.rng.Intn(590001),
			Timestamp:    time.Now(),
			UserAgent:    g.randomUserAgent(),
			IPAddress:    g.randomIP(),
			Region:       g.randomRegion(),
		}
	}
	pageID := g.randomPageID()
	g.lastPageID = pageID
	return model.PageViewEvent{
		PageID:       pageID,
		UserID:       g.randomUserID(),
		ViewDuration: -(1 + g.rng.Intn(10000)),
		Timestamp:    time.Now(),
		UserAgent:    g.randomUserAgent(),
		IPAddress:    g.randomIP(),
		Region:       g.randomRegion(),
	}
}

func (g *EventGenerator) generateDuplicate() model.PageViewEvent {
	pageID := g.lastPageID
	if pageID == "" {
		pageID = g.randomPageID()
	}
	g.lastPageID = pageID
	return model.PageViewEvent{
		PageID:       pageID,
		UserID:       g.randomUserID(),
		ViewDuration: 10000 + g.rng.Intn(590001),
		Timestamp:    time.Now(),
		UserAgent:    g.randomUserAgent(),
		IPAddress:    g.randomIP(),
		Region:       g.randomRegion(),
	}
}

func (g *EventGenerator) randomHex(n int) string {
	b := make([]byte, n)
	g.rng.Read(b)
	return hex.EncodeToString(b)
}

func (g *EventGenerator) randomPageID() string    { return "page-" + g.randomHex(3) }
func (g *EventGenerator) randomUserID() string    { return "user-" + g.randomHex(4) }
func (g *EventGenerator) randomUserAgent() string { return userAgents[g.rng.Intn(len(userAgents))] }
func (g *EventGenerator) randomRegion() string    { return regions[g.rng.Intn(len(regions))] }

func (g *EventGenerator) randomIP() string {
	return fmt.Sprintf("%d.%d.%d.%d",
		g.rng.Intn(256), g.rng.Intn(256), g.rng.Intn(256), g.rng.Intn(256))
}

func isErrorEvent(e model.PageViewEvent) bool {
	return e.PageID == "" || e.ViewDuration < 0
}

func MarshalErrorJSON(e model.PageViewEvent) ([]byte, error) {
	return json.Marshal(e)
}
