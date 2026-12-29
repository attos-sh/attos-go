package attos

import (
	"math/big"
	"regexp"
	"strings"
)

// QuantaScale is 10^9 nano-units per unit.
const QuantaScale int64 = 1_000_000_000

var (
	quantaScaleBig = big.NewInt(QuantaScale)
	quantaRe       = regexp.MustCompile(`^(-)?([0-9]+)(?:\.([0-9]{1,9}))?$`)
)

// ParseQuanta parses an exact gateway decimal string into scaled 10^9 *big.Int quanta (never floats).
func ParseQuanta(raw string) (*big.Int, bool) {
	m := quantaRe.FindStringSubmatch(raw)
	if m == nil {
		return nil, false
	}
	neg := m[1] == "-"
	whole, ok := new(big.Int).SetString(m[2], 10)
	if !ok {
		return nil, false
	}
	fracStr := m[3]
	if len(fracStr) < 9 {
		fracStr += strings.Repeat("0", 9-len(fracStr))
	}
	frac, ok := new(big.Int).SetString(fracStr, 10)
	if !ok {
		return nil, false
	}
	scaled := new(big.Int).Mul(whole, quantaScaleBig)
	scaled.Add(scaled, frac)
	if scaled.Sign() == 0 {
		return big.NewInt(0), true
	}
	if neg {
		scaled.Neg(scaled)
	}
	return scaled, true
}
