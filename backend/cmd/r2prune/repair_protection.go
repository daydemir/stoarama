package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sort"
	"strconv"
	"strings"
)

const repairManifestSHA = "7b31227be66347e926ce3213c9c4d44b35cd6d803162330f6c10bd880d3496b0"
const repairKeySetSHA = "4e52318f7f6b12a38f678f3965d1fe08ff3a7b040c032070572339324864806e" // gitleaks:allow (SHA-256 of sorted reviewed object keys, not a credential)
const repairScopeCount = 5037

type repairScopeProof struct {
	verified bool
	keys     map[string]bool
}

func verifyRepairProtection(keys map[string]bool, sentinel, manifest string, count int, keySHA string) (repairScopeProof, error) {
	if sentinel != manifest+":"+strconv.Itoa(count) || len(keys) != count {
		return repairScopeProof{}, errors.New("exact repair protection scope missing or incomplete")
	}
	sorted := make([]string, 0, len(keys))
	for key := range keys {
		if !strings.HasPrefix(key, "repaired/") || len(key) == len("repaired/") || strings.ContainsAny(key, "\t\r\n") {
			return repairScopeProof{}, errors.New("invalid exact repaired key")
		}
		sorted = append(sorted, key)
	}
	sort.Strings(sorted)
	h := sha256.New()
	for _, key := range sorted {
		h.Write([]byte(key + "\n"))
	}
	if hex.EncodeToString(h.Sum(nil)) != keySHA {
		return repairScopeProof{}, errors.New("exact repair protection key digest mismatch")
	}
	return repairScopeProof{verified: true, keys: keys}, nil
}

func (p repairScopeProof) permits(keys []string) error {
	if !p.verified {
		return errors.New("direct R2 deletion requires the complete reviewed repair protection export")
	}
	for _, key := range keys {
		if strings.HasPrefix(key, "joined/recovery-keep20-gen3-20261203/") || strings.HasPrefix(key, "joined/recovery-keep20pad-20261202/") {
			return errors.New("direct R2 deletion refused: permanent gen3 scope")
		}
		if p.keys[key] {
			return errors.New("direct R2 deletion refused: permanent repaired key hold")
		}
	}
	return nil
}
