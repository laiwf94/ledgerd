package reports

import (
	"bytes"
	"testing"

	"github.com/laiwf94/ledgerd/internal/export"
)

// FuzzVerify feeds the verifier mutations of small exports in both
// formats. It must never panic, and a file it calls verified must hold,
// byte for byte, everything a real export signed: only the manifest line's
// JSON spelling may differ.
func FuzzVerify(f *testing.F) {
	l := books(f)
	s := signer(f)
	var seeds [][]byte
	for _, kind := range kinds {
		for _, format := range []Format{CSV, JSON} {
			file, _ := exportFile(f, l, Spec{Kind: kind, Format: format, Every: Month, From: "2026-11-20", To: "2026-12-31", Branch: map[Kind]string{
				TrialBalance: "assets", BalanceSheet: "liabilities", IncomeStatement: "revenue"}[kind]}, s)
			seeds = append(seeds, file)
			f.Add(file)
		}
	}
	f.Add([]byte(csvHeaderPrefix + "{}\n"))
	f.Add([]byte(jsonHeaderPrefix + "{},\n\"periods\":[\n],\n\"manifest\":{},\"signature\":\"\"}\n"))
	key := s.PublicKey()
	f.Fuzz(func(t *testing.T, b []byte) {
		rep, err := Verify(bytes.NewReader(b), key)
		if err != nil {
			t.Fatal(err)
		}
		if rep.Status != export.StatusVerified {
			return
		}
		for _, seed := range seeds {
			if uint64(len(b)) >= rep.Bytes && uint64(len(seed)) >= rep.Bytes && bytes.Equal(b[:rep.Bytes], seed[:rep.Bytes]) {
				return
			}
		}
		t.Fatalf("verified a file no export signed:\n%s", b)
	})
}
