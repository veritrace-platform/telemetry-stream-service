package forecast_test

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/veritrace-platform/telemetry-stream-service/internal/forecast"
)

// The quality tests replay synthetic journeys of chilled goods (2–8 °C) whose outcome is known and measure the warnings
// as cold-chain-monitoring.md §7.3 does. They guard the rule as a whole: a change that keeps every unit test green can
// still trade precision for lead time.
//
// Two models of the load temperature are replayed. The linear one is that of the demonstration kit's evaluation run.
// The thermal one moves the temperature toward ambient or toward the reefer's set point with a time constant, as
// first-order heat exchange does, so that the rule is not judged only by the straight lines it assumes.

// episode kinds of a journey.
const (
	buildUp       = "build-up"
	doorOpening   = "door opening"
	doorLeftOpen  = "door left open"
	suddenFailure = "sudden failure"
	slowDrift     = "slow drift"
	overcooling   = "overcooling"
)

// journey generates the readings of a shipment, one every 5 s, out of random episodes between steady stretches.
type journey struct {
	rng      *rand.Rand
	at       time.Time
	celsius  float64
	level    float64
	doorOpen bool
	readings []forecast.Reading
	// kinds holds the kind of the episode that each reading belongs to; empty in a steady stretch.
	kind  string
	kinds []string
}

func (j *journey) between(low, high float64) float64 { return low + j.rng.Float64()*(high-low) }

func (j *journey) emit() {
	j.readings = append(j.readings, forecast.Reading{
		At: j.at, Celsius: math.Round((j.celsius+j.rng.NormFloat64()*0.1)*100) / 100, DeviceID: "REEFER-0001",
		DoorOpen: j.doorOpen,
	})
	j.kinds = append(j.kinds, j.kind)
	j.at = j.at.Add(5 * time.Second)
}

// line moves the temperature to end in a straight line.
func (j *journey) line(minutes, end float64) {
	steps, start := math.Round(minutes*12), j.celsius
	for i := range int(steps) {
		j.celsius = start + (end-start)*float64(i)/steps
		j.emit()
	}
	j.celsius = end
}

// relax moves the temperature toward target with a time constant in minutes until it reaches end.
func (j *journey) relax(target, constant, end float64) {
	decay, warming := 1-math.Exp(-1.0/12/constant), end > j.celsius
	for (warming && j.celsius < end) || (!warming && j.celsius > end) {
		j.emit()
		j.celsius += (target - j.celsius) * decay
	}
	j.celsius = end
}

// hold keeps a temperature.
func (j *journey) hold(minutes, celsius float64) {
	j.celsius = celsius
	j.line(minutes, celsius)
}

func (j *journey) linear(kind string) {
	switch kind {
	case buildUp, doorLeftOpen:
		peak, slope := j.between(9, 12), j.between(0.25, 1.5)
		if j.doorOpen = kind == doorLeftOpen; j.doorOpen {
			slope = j.between(0.6, 1.2)
		}
		j.line((peak-j.level)/slope, peak)
		j.hold(j.between(1, 4), peak)
		j.doorOpen = false
		j.line(j.between(2, 5), j.level)
	case doorOpening:
		peak := j.between(6.3, 7.6)
		j.doorOpen = true
		j.line((peak-j.level)/j.between(0.6, 1.2), peak)
		j.doorOpen = false
		j.line((peak-j.level)/j.between(0.6, 1.2), j.level)
	case suddenFailure:
		j.hold(j.between(1, 3), j.between(10, 14))
		j.line(j.between(2, 4), j.level)
	case slowDrift:
		j.line(j.between(10, 20), min(j.level+j.between(1, 2), 7))
		j.line(j.between(5, 10), j.level)
	case overcooling:
		bottom := j.between(0.5, 1.5)
		j.line((j.level-bottom)/j.between(0.3, 0.8), bottom)
		j.hold(j.between(1, 3), bottom)
		j.line(j.between(2, 4), j.level)
	}
}

func (j *journey) thermal(kind string) {
	ambient := j.between(28, 36)
	switch kind {
	case buildUp, doorLeftOpen:
		constant := j.between(20, 90)
		if j.doorOpen = kind == doorLeftOpen; j.doorOpen {
			constant = j.between(15, 35)
		}
		j.relax(ambient, constant, j.between(9, 12))
		j.doorOpen = false
		j.relax(j.level-2, j.between(4, 10), j.level)
	case doorOpening:
		j.doorOpen = true
		j.relax(ambient, j.between(15, 35), j.between(6.3, 7.6))
		j.doorOpen = false
		j.relax(j.level-2, j.between(3, 8), j.level)
	case suddenFailure:
		j.hold(j.between(1, 3), j.between(10, 14))
		j.relax(j.level-2, j.between(3, 6), j.level)
	case slowDrift:
		top := min(j.level+j.between(1, 2), 7)
		j.relax(top+0.3, j.between(4, 8), top)
		j.relax(j.level-1, j.between(5, 10), j.level)
	case overcooling:
		bottom := j.between(0.5, 1.5)
		j.relax(bottom-3, j.between(6, 14), bottom)
		j.hold(j.between(1, 3), bottom)
		j.relax(j.level+2, j.between(4, 8), j.level)
	}
}

// newJourney generates a journey of 30 episodes. The kinds occur as often as in the evaluation run, plus doors that are
// left open until the load breaches.
func newJourney(seed uint64, thermal bool) *journey {
	j := &journey{rng: rand.New(rand.NewPCG(seed, 99)), at: t0}
	kinds := slices.Concat(slices.Repeat([]string{buildUp}, 7), slices.Repeat([]string{doorOpening}, 5),
		slices.Repeat([]string{suddenFailure, slowDrift}, 3), slices.Repeat([]string{overcooling, doorLeftOpen}, 2))
	j.level = j.between(3.8, 5.2)
	j.hold(15, j.level)
	for range 30 {
		j.kind = kinds[j.rng.IntN(len(kinds))]
		if thermal {
			j.thermal(j.kind)
		} else {
			j.linear(j.kind)
		}
		j.kind = ""
		j.hold(j.between(10, 20), j.level)
	}
	return j
}

// quality counts the outcomes of the warnings and breaches of journeys.
type quality struct {
	breached, breaches int
	cleared, missed    map[string]int
	lead, timeError    []float64
}

// replay runs a journey through the forecaster and the 30 s breach rule.
func (q *quality) replay(j *journey, doorSensor bool) {
	f := forecast.New(chilled)
	var started time.Time
	confirmed := false
	kindOf := map[time.Time]string{}
	for i, r := range j.readings {
		kindOf[r.At] = j.kinds[i]
		r.DoorOpen = r.DoorOpen && doorSensor
		if decision, w := f.Step(r); decision == forecast.Clear {
			q.cleared[kindOf[w.IssuedAt]]++
		}
		if chilled.Contains(r.Celsius) {
			started, confirmed = time.Time{}, false
			continue
		}
		if started.IsZero() {
			started = r.At
		}
		if confirmed || r.At.Sub(started) < 30*time.Second {
			continue
		}
		confirmed = true
		q.breaches++
		if w, ok := f.Open(); ok && !w.IssuedAt.After(started) {
			q.breached++
			q.lead = append(q.lead, started.Sub(w.IssuedAt).Seconds())
			q.timeError = append(q.timeError, math.Abs(w.PredictedExcursionAt.Sub(started).Seconds()))
		} else {
			q.missed[j.kinds[i]]++
		}
		f.Close()
	}
}

func (q *quality) precision() float64 {
	cleared := 0
	for _, n := range q.cleared {
		cleared += n
	}
	return float64(q.breached) / float64(q.breached+cleared)
}

func (q *quality) recall() float64 { return float64(q.breached) / float64(q.breaches) }

func mean(values []float64) float64 {
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

func TestForecastQuality(t *testing.T) {
	for _, model := range []struct {
		name    string
		thermal bool
		// minPrecision and minSensorPrecision are for devices without and with a door sensor.
		minPrecision, minSensorPrecision, minRecall, maxTimeError float64
	}{
		{"linear", false, 0.60, 0.75, 0.75, 45},
		{"thermal", true, 0.60, 0.70, 0.75, 75},
	} {
		t.Run(model.name, func(t *testing.T) {
			results := map[bool]*quality{}
			for _, sensor := range []bool{false, true} {
				results[sensor] = &quality{cleared: map[string]int{}, missed: map[string]int{}}
			}
			for seed := range uint64(10) {
				j := newJourney(seed+1, model.thermal)
				for sensor, q := range results {
					q.replay(j, sensor)
				}
			}
			for sensor, q := range results {
				slices.Sort(q.lead)
				t.Logf("door sensor %-5v: precision %.1f %%, recall %.1f %%, lead median %.0f s, time error %.0f s; cleared %v, missed %v",
					sensor, 100*q.precision(), 100*q.recall(), q.lead[len(q.lead)/2], mean(q.timeError), q.cleared, q.missed)
				if e := mean(q.timeError); e > model.maxTimeError {
					t.Errorf("mean excursion time error %.0f s with door sensor %v, want at most %.0f s", e, sensor, model.maxTimeError)
				}
				if q.recall() < model.minRecall {
					t.Errorf("recall %.2f with door sensor %v, want at least %.2f", q.recall(), sensor, model.minRecall)
				}
			}
			without, with := results[false], results[true]
			if without.precision() < model.minPrecision || with.precision() < model.minSensorPrecision {
				t.Errorf("precision %.2f without and %.2f with door sensors, want at least %.2f and %.2f", without.precision(),
					with.precision(), model.minPrecision, model.minSensorPrecision)
			}
			// A door sensor must not hide a door that is left open.
			if with.missed[doorLeftOpen] > without.missed[doorLeftOpen] {
				t.Errorf("%d breaches of doors left open came without a warning, %d without door sensors",
					with.missed[doorLeftOpen], without.missed[doorLeftOpen])
			}
		})
	}
}
