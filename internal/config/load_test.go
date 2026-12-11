package config

import (
	"strings"
	"testing"
	"time"

	"trader-bot/internal/market"
)

func TestLoad_Example(t *testing.T) {
	t.Setenv("TELEGRAM_TOKEN", "tok")
	t.Setenv("TELEGRAM_CHAT_ID", "1")
	t.Setenv("DISCORD_WEBHOOK_URL", "https://discord.example.invalid/api/webhooks/1/x")
	t.Setenv("DATABASE_URL", "postgres://u:p@localhost:5432/db")
	c, err := Load("../../configs/config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Rules) != 6 {
		t.Fatalf("rules=%d", len(c.Rules))
	}
	if c.Rules[0].Cooldown != 30*time.Minute {
		t.Errorf("cooldown=%v", c.Rules[0].Cooldown)
	}
	if c.Rules[1].Trigger != TriggerOnClose {
		t.Errorf("trigger=%v", c.Rules[1].Trigger)
	}
	if c.Rules[1].Level != LevelWarn || c.Rules[1].Symbols[0] != "all" {
		t.Errorf("defaults: %+v", c.Rules[1])
	}
	if c.Notify.MergeWindow != 10*time.Second || c.Notify.RatePerMinute != 20 || c.Notify.QuietMinLevel != LevelCritical {
		t.Errorf("notify=%+v", c.Notify)
	}
	if got := c.Channels["telegram"].Params["token"]; got != "tok" {
		t.Errorf("env expand: %q", got)
	}
	if len(c.Intervals) != 4 || c.Intervals[0] != market.I5m || c.Intervals[2] != market.I4h || c.Intervals[3] != market.I15m {
		t.Errorf("intervals=%v", c.Intervals)
	}
	if c.Binance.RESTURL != "https://fapi.binance.com" || c.Binance.WSURL != "wss://fstream.binance.com/market" {
		t.Errorf("binance=%+v", c.Binance)
	}
}

func TestDefaultWSURLHasMarketPath(t *testing.T) {
	// The root path connects but Binance sends no market data on it.
	if defaultWSURL != "wss://fstream.binance.com/market" {
		t.Fatalf("defaultWSURL = %q", defaultWSURL)
	}
}

func TestValidate_CollectsErrors(t *testing.T) {
	yml := `
symbols: [BTCUSDT]
channels:
  tg: {type: telegram}
rules:
  - {id: a, interval: 5m, when: {all: ["rsi(14) < 30"]}, channels: [tg]}
  - {id: a, interval: 5m, when: {all: ["rsi(14) < 30"]}, channels: [nope]}
  - {id: b, interval: 7m, when: {all: ["rsi(14) < 30"]}, channels: [tg]}
  - {id: c, symbols: [DOGEUSDT], interval: 5m, when: {all: ["rsi(14) < 30"]}, channels: [tg]}
`
	_, err := Parse([]byte(yml))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"duplicate rule id", "unknown channel", "unknown interval", "not in watch pool"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in:\n%v", want, err)
		}
	}
	if n := len(strings.Split(err.Error(), "\n")); n != 4 {
		t.Errorf("want 4 errors, got %d:\n%v", n, err)
	}
}

func TestValidate_NoChannels(t *testing.T) {
	_, err := Parse([]byte(`
symbols: [BTCUSDT]
rules:
  - {id: a, interval: 5m, when: {all: ["rsi(14) < 30"]}}
`))
	if err == nil || !strings.Contains(err.Error(), "no channels") {
		t.Fatalf("err=%v", err)
	}
}

func TestRulesFor_All(t *testing.T) {
	c := &Config{
		Symbols: []string{"BTCUSDT", "ETHUSDT"},
		Rules: []Rule{
			{ID: "x", Symbols: []string{"all"}},
			{ID: "y", Symbols: []string{"ETHUSDT"}},
		},
	}
	if got := c.RulesFor("BTCUSDT"); len(got) != 1 || got[0].ID != "x" {
		t.Errorf("BTC: %+v", got)
	}
	if got := c.RulesFor("ETHUSDT"); len(got) != 2 {
		t.Errorf("ETH: %+v", got)
	}
}

const okRule = `{id: a, interval: 5m, when: {all: ["rsi(14) < 30"]}, channels: [tg]}`

func TestParse_BuildAndValidateErrorsTogether(t *testing.T) {
	_, err := Parse([]byte(`
symbols: [BTCUSDT]
channels: {tg: {type: telegram}}
rules:
  - {id: a, interval: 5m, cooldown: abc, when: {all: ["rsi(14) < 30"]}, channels: [tg]}
  - {id: a, interval: 5m, when: {all: ["rsi(14) < 30"]}, channels: [tg]}
`))
	if err == nil || !strings.Contains(err.Error(), "invalid cooldown") || !strings.Contains(err.Error(), "duplicate rule id") {
		t.Fatalf("err=%v", err)
	}
}

func TestValidate_ExplicitIntervals(t *testing.T) {
	_, err := Parse([]byte("symbols: [BTCUSDT]\nintervals: [1h, 1h]\nchannels: {tg: {type: telegram}}\nrules: [" + okRule + "]"))
	if err == nil || !strings.Contains(err.Error(), "not in intervals list") {
		t.Fatalf("err=%v", err)
	}
	c, err := Parse([]byte("symbols: [BTCUSDT]\nintervals: [5m, 5m]\nchannels: {tg: {type: telegram}}\nrules: [" + okRule + "]"))
	if err != nil || len(c.Intervals) != 1 {
		t.Fatalf("c=%v err=%v", c, err)
	}
}

func TestValidate_WhenNull(t *testing.T) {
	_, err := Parse([]byte("symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\nrules:\n  - {id: a, interval: 5m, when: null, channels: [tg]}"))
	if err == nil || !strings.Contains(err.Error(), "missing when") {
		t.Fatalf("err=%v", err)
	}
}

func TestValidate_BadExpression(t *testing.T) {
	_, err := Parse([]byte("symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\nrules:\n  - {id: a, interval: 5m, when: {all: [\"foo(1) > 2\"]}, channels: [tg]}\n  - {id: b, interval: 5m, when: {all: [\"rsi(14) <\"]}, channels: [tg]}"))
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), "missing when") {
		t.Errorf("spurious missing when: %v", err)
	}
	for _, w := range []string{`rule "a"`, "foo(1) > 2", `rule "b"`, "rsi(14) <", "line 4"} {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("err lacks %q: %v", w, err)
		}
	}
}

func TestValidate_RealtimeOperands(t *testing.T) {
	head := "symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\nrules:\n"
	_, err := Parse([]byte(head + `  - {id: a, interval: 5m, trigger: realtime, when: {all: ["rsi(14) < 30"]}, channels: [tg]}`))
	if err == nil || !strings.Contains(err.Error(), `rule "a"`) || !strings.Contains(err.Error(), "rsi(14)") || !strings.Contains(err.Error(), "realtime") {
		t.Fatalf("err=%v", err)
	}
	// rsi is fine for on_close rules
	if _, err := Parse([]byte(head + `  - {id: a, interval: 5m, when: {all: ["rsi(14) < 30"]}, channels: [tg]}`)); err != nil {
		t.Fatalf("on_close: %v", err)
	}
	ok := `  - {id: a, interval: 5m, trigger: realtime, when: {any: ["close > 100", "change_pct(3) > 2", "volume > 1000", "funding_rate < -0.0005", "oi_change_pct(4) > 10", "liq_volume(5) > 1000000", "amplitude_pct > 3", "volume_ratio(20) > 1.5", "high > 1", "low < 1", "open > 1"]}, channels: [tg]}`
	if _, err := Parse([]byte(head + ok)); err != nil {
		t.Fatalf("allowed operands rejected: %v", err)
	}
	// wick shape is only known once the bar closes
	_, err = Parse([]byte(head + `  - {id: a, interval: 5m, trigger: realtime, when: {all: ["lower_wick_atr(14) > 2"]}, channels: [tg]}`))
	if err == nil || !strings.Contains(err.Error(), "lower_wick_atr(14)") {
		t.Fatalf("wick in realtime accepted: %v", err)
	}
}

// I4: a ${VAR} that is not set is a validation error naming the variable
// (never its value); a variable set to "" is allowed.
func TestBuild_UnsetEnvVarRejected(t *testing.T) {
	t.Setenv("TB_TEST_EMPTY", "")
	cfg := "symbols: [BTCUSDT]\nrules:\n  - {id: a, interval: 1m, when: {all: [\"close > 1\"]}, channels: [tg]}\n" +
		"channels: {tg: {type: telegram, params: {token: \"${TB_TEST_UNSET_TOKEN}\", chat_id: \"${TB_TEST_EMPTY}\"}}}\n" +
		"database: {dsn: \"${TB_TEST_UNSET_DSN}\"}\n"
	_, err := Parse([]byte(cfg))
	if err == nil {
		t.Fatal("unset env vars accepted")
	}
	for _, want := range []string{"TB_TEST_UNSET_TOKEN", "TB_TEST_UNSET_DSN"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
	if strings.Contains(err.Error(), "TB_TEST_EMPTY") {
		t.Errorf("set-but-empty variable rejected: %v", err)
	}
}

// R21: an omitted cooldown defaults to max(interval, 15m); an explicit 0s
// still means "no cooldown".
func TestBuild_DefaultCooldown(t *testing.T) {
	head := "symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\nrules:\n"
	c, err := Parse([]byte(head +
		"  - {id: m1, interval: 1m, when: {all: [\"close > 1\"]}, channels: [tg]}\n" +
		"  - {id: h4, interval: 4h, when: {all: [\"close > 1\"]}, channels: [tg]}\n" +
		"  - {id: zero, interval: 1m, cooldown: 0s, when: {all: [\"close > 1\"]}, channels: [tg]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]time.Duration{"m1": 15 * time.Minute, "h4": 4 * time.Hour, "zero": 0}
	for _, r := range c.Rules {
		if r.Cooldown != want[r.ID] {
			t.Errorf("rule %s cooldown=%v want %v", r.ID, r.Cooldown, want[r.ID])
		}
	}
}

func TestNotifyTZ(t *testing.T) {
	head := "symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\nrules: [{id: a, interval: 5m, when: \"close > 1\", channels: [tg]}]\n"
	c, err := Parse([]byte(head))
	if err != nil {
		t.Fatal(err)
	}
	if c.Notify.Location == nil || c.Notify.Location.String() != "Asia/Shanghai" {
		t.Fatalf("default location = %v", c.Notify.Location)
	}
	c, err = Parse([]byte(head + "notify: {tz: UTC}\n"))
	if err != nil || c.Notify.Location.String() != "UTC" {
		t.Fatalf("tz UTC: %v %v", c.Notify.Location, err)
	}
	if _, err := Parse([]byte(head + "notify: {tz: Mars/Base}\n")); err == nil || !strings.Contains(err.Error(), "notify.tz") {
		t.Fatalf("bad tz: %v", err)
	}
}

func TestCrossIntervals(t *testing.T) {
	head := "symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\n"
	rules := `rules:
  - id: pb
    interval: 1h
    when: {all: ["ema(20)@4h > ema(50)@4h", "low <= ema(20)@4h"]}
    targets: {side: long, interval: 15m, stop: 1.5, take: [2, 3]}
    channels: [tg]
`
	c, err := Parse([]byte(head + rules))
	if err != nil {
		t.Fatal(err)
	}
	want := []market.Interval{market.I1h, market.I4h, market.I15m}
	if len(c.Intervals) != 3 || c.Intervals[0] != want[0] || c.Intervals[1] != want[1] || c.Intervals[2] != want[2] {
		t.Errorf("derived intervals=%v want %v", c.Intervals, want)
	}
	tg := c.Rules[0].Targets
	if tg == nil || tg.ATR != 14 || tg.Side != SideLong || tg.Interval != market.I15m || tg.Stop != 1.5 || len(tg.Take) != 2 {
		t.Errorf("targets=%+v", tg)
	}

	_, err = Parse([]byte(head + "intervals: [1h]\n" + rules))
	if err == nil || !strings.Contains(err.Error(), `interval "4h" (referenced with @) not in intervals list`) ||
		!strings.Contains(err.Error(), `targets.interval "15m" not in intervals list`) {
		t.Fatalf("explicit intervals: %v", err)
	}

	// An @ operand reads a closed bar, so realtime rules may use any indicator.
	if _, err := Parse([]byte(head + `rules: [{id: a, interval: 5m, trigger: realtime, when: {all: ["close > ema(20)@1h"]}, channels: [tg]}]`)); err != nil {
		t.Errorf("realtime with @: %v", err)
	}
}

func TestTargetsDefaultsAndErrors(t *testing.T) {
	head := "symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\nrules:\n"
	c, err := Parse([]byte(head + `  - {id: a, interval: 1h, when: "close > 1", targets: {side: short, take: [2]}, channels: [tg]}`))
	if err != nil {
		t.Fatal(err)
	}
	if tg := c.Rules[0].Targets; tg.Interval != market.I1h || tg.ATR != 14 || tg.Stop != 0 {
		t.Errorf("defaults %+v", tg)
	}
	for in, want := range map[string]string{
		`{side: up, stop: 1}`:                 "targets.side",
		`{side: long, atr: -1, stop: 1}`:      "targets.atr",
		`{side: long, interval: 2h, stop: 1}`: "targets: unknown interval",
		`{side: long, stop: -1}`:              "targets.stop",
		`{side: long, take: [0]}`:             "targets.take",
		`{side: long}`:                        "needs stop or take",
	} {
		_, err := Parse([]byte(head + `  - {id: a, interval: 1h, when: "close > 1", targets: ` + in + `, channels: [tg]}`))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err=%v want %q", in, err, want)
		}
	}
}

func TestSetup(t *testing.T) {
	head := "symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\nrules:\n"
	c, err := Parse([]byte(head + `  - {id: a, interval: 15m, when: "close > 1", setup: {when: "low@1h <= ema(20)@4h", invalidate: "close@4h < ema(50)@4h", within: 8h}, channels: [tg]}`))
	if err != nil {
		t.Fatal(err)
	}
	su := c.Rules[0].Setup
	if su == nil || su.When == nil || su.Invalidate == nil || su.Within != 8*time.Hour {
		t.Fatalf("setup %+v", su)
	}
	if len(c.Intervals) != 3 || c.Intervals[1] != market.I1h || c.Intervals[2] != market.I4h {
		t.Errorf("setup intervals not derived: %v", c.Intervals)
	}
	for in, want := range map[string]string{
		`{when: "close > 1"}`:                                     "missing within",
		`{when: "close > 1", within: 0s}`:                         "within must be positive",
		`{when: "close > 1", within: soon}`:                       "invalid within",
		`{within: 1h}`:                                            "setup: missing when",
		`{when: "foo(1) > 1", within: 1h}`:                        "setup.when",
		`{when: "close > 1", invalidate: "rsi( > 1", within: 1h}`: "setup.invalidate",
	} {
		_, err := Parse([]byte(head + `  - {id: a, interval: 15m, when: "close > 1", setup: ` + in + `, channels: [tg]}`))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err=%v want %q", in, err, want)
		}
	}
	// The realtime operand restriction covers the setup too; "@" is exempt.
	_, err = Parse([]byte(head + `  - {id: a, interval: 15m, trigger: realtime, when: "close > 1", setup: {when: "rsi(14) < 30", within: 1h}, channels: [tg]}`))
	if err == nil || !strings.Contains(err.Error(), "rsi(14)") {
		t.Errorf("realtime setup rsi accepted: %v", err)
	}
	if _, err := Parse([]byte(head + `  - {id: a, interval: 15m, trigger: realtime, when: "close > 1", setup: {when: "rsi(14)@1h < 30", within: 1h}, channels: [tg]}`)); err != nil {
		t.Errorf("realtime setup with @: %v", err)
	}
	_, err = Parse([]byte("symbols: [BTCUSDT]\nintervals: [15m]\nchannels: {tg: {type: telegram}}\nrules:\n" + `  - {id: a, interval: 15m, when: "close > 1", setup: {when: "close@1h > 1", within: 1h}, channels: [tg]}`))
	if err == nil || !strings.Contains(err.Error(), `interval "1h" (referenced with @) not in intervals list`) {
		t.Errorf("explicit intervals with setup @: %v", err)
	}
}

func TestAutoSymbols(t *testing.T) {
	ch := "channels: {tg: {type: telegram}}\n"
	rule := "rules: [{id: a, symbols: all, interval: 1h, when: \"close > 1\", channels: [tg]}]\n"
	// Section present with defaults; manual symbols may be empty.
	c, err := Parse([]byte(ch + rule + "auto_symbols: {exclude: [usdcusdt, ' btcdomusdt ']}\n"))
	if err != nil {
		t.Fatal(err)
	}
	a := c.AutoSymbols
	if a == nil || !a.Enabled || a.Top != 20 || a.RankBy != RankVolumeGrowth || a.Days != 7 || a.BaseDays != 30 ||
		a.MinQuoteVolume != 20e6 || a.MinListingDays != 30 || a.KeepRank != 30 || a.Refresh != 6*time.Hour ||
		len(a.Exclude) != 2 || a.Exclude[1] != "BTCDOMUSDT" {
		t.Fatalf("defaults %+v", a)
	}
	// Explicit zero thresholds are kept, not defaulted.
	c, err = Parse([]byte(ch + rule + "auto_symbols: {top: 10, min_quote_volume: 0, min_listing_days: 0, rank_by: gain, refresh: 1h}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if a := c.AutoSymbols; a.MinQuoteVolume != 0 || a.MinListingDays != 0 || a.KeepRank != 15 || a.RankBy != RankGain {
		t.Fatalf("explicit %+v", a)
	}
	// Disabled: the empty pool is an error again, and "auto" rules too.
	_, err = Parse([]byte(ch + "rules: [{id: a, symbols: auto, interval: 1h, when: \"close > 1\", channels: [tg]}]\nauto_symbols: {enabled: false}\n"))
	if err == nil || !strings.Contains(err.Error(), "watch pool is empty") || !strings.Contains(err.Error(), `symbols "auto" needs auto_symbols`) {
		t.Fatalf("disabled: %v", err)
	}
	for in, want := range map[string]string{
		"{top: 0}":                "", // 0 means default
		"{top: 500}":              "auto_symbols.top",
		"{rank_by: hot}":          "auto_symbols.rank_by",
		"{days: 90}":              "auto_symbols.days",
		"{top: 20, keep_rank: 5}": "keep_rank",
		"{refresh: 1m}":           "auto_symbols.refresh must be",
		"{refresh: soon}":         "auto_symbols.refresh: invalid",
		"{min_quote_volume: -1}":  "min_quote_volume",
	} {
		_, err := Parse([]byte(ch + rule + "auto_symbols: " + in + "\n"))
		if want == "" {
			if err != nil {
				t.Errorf("%s: %v", in, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err=%v want %q", in, err, want)
		}
	}
}

func TestRulesFor_Groups(t *testing.T) {
	c, err := Parse([]byte(`symbols: [BTCUSDT]
channels: {tg: {type: telegram}}
auto_symbols: {}
rules:
  - {id: all, symbols: all, interval: 1h, when: "close > 1", channels: [tg]}
  - {id: manual, symbols: manual, interval: 1h, when: "close > 1", channels: [tg]}
  - {id: auto, symbols: auto, interval: 1h, when: "close > 1", channels: [tg]}
  - {id: mixed, symbols: [auto, BTCUSDT], interval: 1h, when: "close > 1", channels: [tg]}
`))
	if err != nil {
		t.Fatal(err)
	}
	c.Symbols, c.Auto = []string{"BTCUSDT", "WIFUSDT"}, []string{"WIFUSDT"}
	idsOf := func(sym string) string {
		var out []string
		for _, r := range c.RulesFor(sym) {
			out = append(out, r.ID)
		}
		return strings.Join(out, ",")
	}
	if got := idsOf("BTCUSDT"); got != "all,manual,mixed" {
		t.Errorf("manual symbol rules %q", got)
	}
	if got := idsOf("WIFUSDT"); got != "all,auto,mixed" {
		t.Errorf("auto symbol rules %q", got)
	}
}

func TestRuleEnabledSwitch(t *testing.T) {
	c, err := Parse([]byte(`symbols: [BTCUSDT]
channels: {tg: {type: telegram}}
rules:
  - {id: on, interval: 1h, when: "close > 1", channels: [tg]}
  - {id: off, enabled: false, interval: 1h, when: "close > 1", channels: [tg]}
  - {id: explicit, enabled: true, interval: 1h, when: "close > 1", channels: [tg]}
`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Rules[0].Disabled || !c.Rules[1].Disabled || c.Rules[2].Disabled {
		t.Fatalf("disabled flags %v %v %v", c.Rules[0].Disabled, c.Rules[1].Disabled, c.Rules[2].Disabled)
	}
	var ids []string
	for _, r := range c.RulesFor("BTCUSDT") {
		ids = append(ids, r.ID)
	}
	if strings.Join(ids, ",") != "on,explicit" {
		t.Errorf("RulesFor %v", ids)
	}
	// A disabled rule is still validated.
	_, err = Parse([]byte(`symbols: [BTCUSDT]
channels: {tg: {type: telegram}}
rules: [{id: off, enabled: false, interval: 1h, when: "foo(1) > 1", channels: [tg]}]
`))
	if err == nil {
		t.Error("invalid disabled rule accepted")
	}
}

func TestValidate_OIRatio(t *testing.T) {
	head := "symbols: [BTCUSDT]\nchannels: {tg: {type: telegram}}\n"
	c, err := Parse([]byte(head + `rules:
  - id: oi_rt
    interval: 5m
    trigger: realtime
    when:
      any:
        - oi_ratio(5m) >= 2
        - oi_ratio(15m) >= 2
        - oi_ratio(1h) >= 2
        - oi_ratio(4h) >= 2
        - oi_ratio(1d) >= 2
        - oi_change_pct(15m) >= 100
    channels: [tg]
  - id: oi_close
    interval: 5m
    trigger: on_close
    when: "oi_ratio(1h) >= 2"
    channels: [tg]
`))
	if err != nil {
		t.Fatalf("oi_ratio config rejected: %v", err)
	}
	if len(c.Intervals) != 1 || c.Intervals[0] != market.I5m {
		t.Fatalf("OI windows leaked into derived kline intervals: %v", c.Intervals)
	}
	if _, err := Parse([]byte(head + `intervals: [5m]
rules:
  - {id: oi_rt, interval: 5m, trigger: realtime, when: "oi_ratio(1h) >= 2", channels: [tg]}
`)); err != nil {
		t.Fatalf("explicit intervals rejected oi_ratio(1h): %v", err)
	}
}
