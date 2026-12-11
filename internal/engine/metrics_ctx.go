package engine

import (
	"math"
	"slices"
	"sort"
	"time"

	"trader-bot/internal/indicator"
	"trader-bot/internal/market"
	"trader-bot/internal/rule"
)

// source identifies which contract event feeds an operand.
type source uint8

const (
	srcMark source = 1 << iota
	srcOI
	srcGlobalLS
	srcTopLS
	srcLiq
)

var contractSource = map[string]source{
	"funding_rate":         srcMark,
	"mark_price":           srcMark,
	"oi":                   srcOI,
	"oi_change_pct":        srcOI,
	"oi_ratio":             srcOI,
	"long_short_ratio":     srcGlobalLS,
	"top_long_short_ratio": srcTopLS,
	"liq_volume":           srcLiq,
}

const (
	minOIKeep      = 256 // OI samples kept at least
	oiWindowExtra  = time.Hour
	oiWindowMaxTol = 3 * time.Minute
	minLiqHorizon  = time.Hour // liquidations kept at least this long
	minuteNS       = float64(time.Minute)
)

// sample holds the latest two values of a scalar contract series.
type sample struct {
	cur, prev float64
	n         int
}

func (s *sample) set(v float64) { s.prev, s.cur = s.cur, v; s.n++ }

func (s sample) get() (cur, prev float64, ok bool) {
	if s.n == 0 {
		return 0, 0, false
	}
	if s.n < 2 {
		return s.cur, math.NaN(), true
	}
	return s.cur, s.prev, true
}

type oiPoint struct {
	t  time.Time
	oi float64
}

type oiSeries struct {
	pts     []oiPoint
	keep    int
	horizon time.Duration
}

func (s *oiSeries) setLimits(keep int, horizon time.Duration) {
	s.keep = keep
	s.horizon = horizon
}

func (s *oiSeries) add(t time.Time, oi float64, fallback time.Time) {
	if t.IsZero() {
		t = fallback
	}
	if n := len(s.pts); n > 0 {
		last := s.pts[n-1]
		if t.Before(last.t) {
			return
		}
		if t.Equal(last.t) {
			s.pts[n-1].oi = oi
			return
		}
	}
	s.pts = append(s.pts, oiPoint{t: t, oi: oi})
	s.trim()
}

func (s *oiSeries) seed(warmup []market.OpenInterestEvent) {
	if len(warmup) == 0 {
		return
	}
	warm := make([]oiPoint, 0, len(warmup))
	for _, e := range warmup {
		if !e.Time.IsZero() {
			warm = append(warm, oiPoint{t: e.Time, oi: e.OI})
		}
	}
	if len(warm) == 0 {
		return
	}
	slices.SortStableFunc(warm, func(a, b oiPoint) int { return a.t.Compare(b.t) })
	merged := make([]oiPoint, 0, len(warm)+len(s.pts))
	appendUnique := func(p oiPoint) {
		if n := len(merged); n > 0 && merged[n-1].t.Equal(p.t) {
			merged[n-1].oi = p.oi
			return
		}
		merged = append(merged, p)
	}
	i, j := 0, 0
	for i < len(warm) && j < len(s.pts) {
		switch warm[i].t.Compare(s.pts[j].t) {
		case -1:
			appendUnique(warm[i])
			i++
		case 1:
			appendUnique(s.pts[j])
			j++
		default:
			appendUnique(s.pts[j])
			i++
			j++
		}
	}
	for ; i < len(warm); i++ {
		appendUnique(warm[i])
	}
	for ; j < len(s.pts); j++ {
		appendUnique(s.pts[j])
	}
	s.pts = merged
	s.trim()
}

func (s *oiSeries) trim() {
	keep := max(s.keep, minOIKeep)
	n := len(s.pts)
	if n <= keep {
		return
	}
	cut := n - keep
	if s.horizon > 0 {
		cutoff := s.pts[n-1].t.Add(-(s.horizon + oiWindowExtra))
		byTime := sort.Search(n, func(i int) bool { return !s.pts[i].t.Before(cutoff) })
		cut = min(cut, byTime)
	}
	if cut > keep {
		s.pts = append(s.pts[:0], s.pts[cut:]...)
	}
}

func (s *oiSeries) latest() (cur, prev float64, ok bool) {
	n := len(s.pts)
	if n == 0 {
		return 0, 0, false
	}
	if n < 2 {
		return s.pts[n-1].oi, math.NaN(), true
	}
	return s.pts[n-1].oi, s.pts[n-2].oi, true
}

func (s *oiSeries) atWindow(idx int, d time.Duration) (float64, bool) {
	if idx < 1 || idx >= len(s.pts) || d <= 0 {
		return 0, false
	}
	target := s.pts[idx].t.Add(-d)
	tol := min(d/2, oiWindowMaxTol)
	i := sort.Search(idx, func(j int) bool { return !s.pts[j].t.Before(target) })
	best := -1
	var bestDist time.Duration
	for _, cand := range []int{i - 1, i} {
		if cand < 0 || cand >= idx {
			continue
		}
		var dist time.Duration
		if s.pts[cand].t.Before(target) {
			dist = target.Sub(s.pts[cand].t)
		} else {
			dist = s.pts[cand].t.Sub(target)
		}
		if best < 0 || dist < bestDist {
			best, bestDist = cand, dist
		}
	}
	if best < 0 || bestDist > tol {
		return 0, false
	}
	return s.pts[best].oi, true
}

func (s *oiSeries) evalWindow(d time.Duration, fn func(cur, base float64) (float64, bool)) (cur, prev float64, ok bool) {
	n := len(s.pts)
	if n < 2 {
		return 0, 0, false
	}
	base, ok := s.atWindow(n-1, d)
	if !ok {
		return 0, 0, false
	}
	cur, ok = fn(s.pts[n-1].oi, base)
	if !ok {
		return 0, 0, false
	}
	prev = math.NaN()
	if n >= 3 {
		if pbase, pok := s.atWindow(n-2, d); pok {
			if p, pok := fn(s.pts[n-2].oi, pbase); pok {
				prev = p
			}
		}
	}
	return cur, prev, true
}

func (s *oiSeries) evalLag(k int, fn func(cur, base float64) (float64, bool)) (cur, prev float64, ok bool) {
	n := len(s.pts)
	if k < 1 || n < k+1 {
		return 0, 0, false
	}
	cur, ok = fn(s.pts[n-1].oi, s.pts[n-1-k].oi)
	if !ok {
		return 0, 0, false
	}
	prev = math.NaN()
	if n >= k+2 {
		if p, pok := fn(s.pts[n-2].oi, s.pts[n-2-k].oi); pok {
			prev = p
		}
	}
	return cur, prev, true
}

type liq struct {
	t        time.Time
	notional float64
}

// contract is the symbol-level (interval-independent) contract data.
type contract struct {
	funding, mark, globalLS, topLS sample

	oi oiSeries

	liqs       []liq // in arrival order
	liqHorizon time.Duration
}

// apply records ev and returns which source it fed (0 if none).
func (c *contract) apply(ev market.Event, now time.Time) source {
	switch e := ev.(type) {
	case market.MarkPriceEvent:
		c.funding.set(e.FundingRate)
		c.mark.set(e.MarkPrice)
		return srcMark
	case market.OpenInterestEvent:
		c.oi.add(e.Time, e.OI, now)
		return srcOI
	case market.LongShortEvent:
		switch e.Kind {
		case "global":
			c.globalLS.set(e.Ratio)
			return srcGlobalLS
		case "top":
			c.topLS.set(e.Ratio)
			return srcTopLS
		}
	case market.LiquidationEvent:
		c.liqs = append(c.liqs, liq{t: e.Time, notional: e.Price * e.Qty})
		c.pruneLiqs(now)
		return srcLiq
	}
	return 0
}

func (c *contract) pruneLiqs(now time.Time) {
	cutoff := now.Add(-max(c.liqHorizon, minLiqHorizon))
	i := 0
	for i < len(c.liqs) && !c.liqs[i].t.After(cutoff) {
		i++
	}
	if i > 0 {
		c.liqs = append(c.liqs[:0], c.liqs[i:]...)
	}
}

// size adjusts retention to the windows the current rules need.
func (c *contract) size(oiNeed int, oiHorizon, liqNeed time.Duration) {
	c.oi.setLimits(oiNeed, oiHorizon)
	c.liqHorizon = liqNeed
}

func posInt(args []float64) (int, bool) {
	if len(args) != 1 || args[0] != math.Trunc(args[0]) || args[0] < 1 || args[0] > 1e6 {
		return 0, false
	}
	return int(args[0]), true
}

func pctChange(now, base float64) (float64, bool) {
	if base == 0 {
		return 0, false
	}
	return (now/base - 1) * 100, true
}

func ratio(now, base float64) (float64, bool) {
	if base <= 0 {
		return 0, false
	}
	return now / base, true
}

// get resolves a contract operand. started reports whether the worker's live
// stream is running (liq_volume is 0, not unavailable, from then on).
func (c *contract) get(o rule.Operand, now time.Time, started bool) (cur, prev float64, ok bool) {
	switch o.Func {
	case "funding_rate":
		return c.funding.get()
	case "mark_price":
		return c.mark.get()
	case "long_short_ratio":
		return c.globalLS.get()
	case "top_long_short_ratio":
		return c.topLS.get()
	case "oi":
		return c.oi.latest()
	case "oi_ratio":
		return c.oi.evalWindow(o.Window, ratio)
	case "oi_change_pct":
		if o.Window > 0 {
			return c.oi.evalWindow(o.Window, pctChange)
		}
		k, valid := posInt(o.Args)
		if !valid {
			return 0, 0, false
		}
		return c.oi.evalLag(k, pctChange)
	case "liq_volume":
		if !started || len(o.Args) != 1 || !(o.Args[0] > 0) || math.IsInf(o.Args[0], 0) {
			return 0, 0, false
		}
		from := now.Add(-time.Duration(o.Args[0] * minuteNS))
		var lastIn float64
		for _, l := range c.liqs {
			if l.t.After(from) && !l.t.After(now) {
				cur += l.notional
				lastIn = l.notional
			}
		}
		// prev is the window value before the most recent liquidation in it.
		return cur, cur - lastIn, true
	}
	return 0, 0, false
}

// values implements rule.Values for one rule interval. With live == nil it
// reads closed-bar indicators; with live set it is the provisional view used
// by realtime rules (see provisional for the operands that read the live bar).
// Contract operands are symbol-level either way. now is fixed at
// construction so Get is pure across Eval and Describe.
type values struct {
	w    *Worker
	iv   market.Interval
	now  time.Time
	live *market.Kline
}

func (w *Worker) values(iv market.Interval, live *market.Kline) values {
	return values{w: w, iv: iv, now: w.clk.Now(), live: live}
}

// indKey identifies a shared indicator instance: the interval it is fed and
// the operand without its "@" suffix, so ema(20)@4h in a 1h rule and ema(20)
// in a 4h rule share one instance.
func indKey(iv market.Interval, o rule.Operand) string {
	return string(iv) + "|" + o.Local().String()
}

func (v values) Get(o rule.Operand) (cur, prev float64, ok bool) {
	if o.IsContract() {
		return v.w.contract.get(o, v.now, v.w.started)
	}
	// An "@" operand always reads its interval's last closed bar, even in a
	// realtime rule, so a higher interval never repaints into a signal.
	if v.live != nil && o.Interval == "" {
		if cur, prev, ok, handled := v.provisional(o); handled {
			return cur, prev, ok
		}
	}
	ind := v.w.inds[indKey(o.On(v.iv), o)]
	if ind == nil {
		return 0, 0, false
	}
	cur, ok = ind.Value()
	if !ok {
		return 0, 0, false
	}
	prev, pok := ind.Prev()
	if !pok {
		prev = math.NaN()
	}
	return cur, prev, true
}

// provisional resolves the realtime-capable operands against the live bar;
// prev is the corresponding value of the last closed bar.
func (v values) provisional(o rule.Operand) (cur, prev float64, ok, handled bool) {
	bars := v.w.bars[v.iv]
	n := len(bars)
	prev = math.NaN()
	switch o.Func {
	case "close":
		if n > 0 {
			prev = bars[n-1].Close
		}
		return v.live.Close, prev, true, true
	case "volume":
		if n > 0 {
			prev = bars[n-1].Volume
		}
		return v.live.Volume, prev, true, true
	case "change_pct":
		k, valid := posInt(o.Args)
		if !valid || n < k {
			return 0, 0, false, true
		}
		cur, ok = pctChange(v.live.Close, bars[n-k].Close)
		if !ok {
			return 0, 0, false, true
		}
		if n >= k+1 {
			if p, pok := pctChange(bars[n-1].Close, bars[n-1-k].Close); pok {
				prev = p
			}
		}
		return cur, prev, true, true
	case "open", "high", "low":
		pick := func(k market.Kline) float64 {
			switch o.Func {
			case "open":
				return k.Open
			case "high":
				return k.High
			}
			return k.Low
		}
		if n > 0 {
			prev = pick(bars[n-1])
		}
		return pick(*v.live), prev, true, true
	case "amplitude_pct":
		if n < 1 {
			return 0, 0, false, true
		}
		cur, ok = indicator.AmplitudePct(*v.live, bars[n-1].Close)
		if !ok {
			return 0, 0, false, true
		}
		if n >= 2 {
			if p, pok := indicator.AmplitudePct(bars[n-1], bars[n-2].Close); pok {
				prev = p
			}
		}
		return cur, prev, true, true
	case "highest", "lowest":
		// Both exclude the current bar, so on a live bar they are the extreme
		// of the previous k closed bars: fixed for the whole bar, never
		// repainted. prev is the value at the last closed bar.
		k, valid := posInt(o.Args)
		if !valid || n < k {
			return 0, 0, false, true
		}
		cur = extreme(bars[n-k:], o.Func == "highest")
		if n >= k+1 {
			prev = extreme(bars[n-1-k:n-1], o.Func == "highest")
		}
		return cur, prev, true, true
	case "volume_ratio":
		// The live bar's volume so far against the mean of the previous k
		// closed bars: early in a bar it understates, so it errs on quiet.
		k, valid := posInt(o.Args)
		if !valid || n < k {
			return 0, 0, false, true
		}
		cur, ok = volRatio(v.live.Volume, bars[n-k:])
		if !ok {
			return 0, 0, false, true
		}
		if n >= k+1 {
			if p, pok := volRatio(bars[n-1].Volume, bars[n-1-k:n-1]); pok {
				prev = p
			}
		}
		return cur, prev, true, true
	}
	return 0, 0, false, false
}

// extreme is the highest high (hi) or lowest low of bs; bs is non-empty.
func extreme(bs []market.Kline, hi bool) float64 {
	m := bs[0].High
	if !hi {
		m = bs[0].Low
	}
	for _, b := range bs[1:] {
		if hi {
			m = max(m, b.High)
		} else {
			m = min(m, b.Low)
		}
	}
	return m
}

func volRatio(vol float64, base []market.Kline) (float64, bool) {
	var sum float64
	for _, b := range base {
		sum += b.Volume
	}
	if sum == 0 {
		return 0, false
	}
	return vol / (sum / float64(len(base))), true
}
