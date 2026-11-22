package config

import (
	_ "embed"
	"encoding/json"
)

//go:embed policy.json
var raw []byte

type Style struct {
	ContextDays, ExecutionHours int64
	InitialInterval             string
}
type Policy struct {
	MinimumCoverageMonths                              int
	FineLookbackDays                                   int64
	Styles                                             map[string]Style
	Symbols                                            []string
	Seed                                               string
	Revision, LiquidityDays, AtrBars, PerStylePerMonth int
	MinDailyQuote, HighAtrFraction, TrendFraction      float64
}

func Load() Policy {
	var p Policy
	if e := json.Unmarshal(raw, &p); e != nil {
		panic(e)
	}
	return p
}
