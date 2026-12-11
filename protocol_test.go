package pug

import (
	"maps"
	"slices"
	"testing"
)

func TestRequiredMinorsCoverTheClientsPackages(t *testing.T) {
	want := []string{pkgEvents, pkgIdentify, pkgProfiles, pkgActivity, pkgInsights}
	slices.Sort(want)
	if got := slices.Sorted(maps.Keys(requiredMinors)); !slices.Equal(got, want) {
		t.Fatalf("requiredMinors names %v; the client calls %v. Edit protocol.json's requires and run 'make protos'.", got, want)
	}
	for pkg, minor := range requiredMinors {
		if minor < 1 {
			t.Errorf("requiredMinors[%q] = %d, want 1 or more", pkg, minor)
		}
	}
}
