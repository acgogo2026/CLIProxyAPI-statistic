package managementasset

import "testing"

func TestResolveReleaseURLRedirectsLegacyPanelRepo(t *testing.T) {
	tests := []struct {
		name string
		in   string
	}{
		{"github plain", "https://github.com/router-for-me/Cli-Proxy-API-Management-Center"},
		{"github mixed case", "https://GitHub.com/Router-For-Me/Cli-Proxy-API-Management-Center"},
		{"github trailing slash", "https://github.com/router-for-me/Cli-Proxy-API-Management-Center/"},
		{"api github", "https://api.github.com/repos/router-for-me/Cli-Proxy-API-Management-Center"},
		{"api github with releases path", "https://api.github.com/repos/router-for-me/Cli-Proxy-API-Management-Center/releases/latest"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := resolveReleaseURL(tt.in); got != defaultManagementReleaseURL {
				t.Fatalf("resolveReleaseURL(%q) = %q, want %q", tt.in, got, defaultManagementReleaseURL)
			}
		})
	}
}

func TestResolveReleaseURLPreservesNonLegacyRepos(t *testing.T) {
	in := "https://github.com/seakee/CPA-Manager"
	want := "https://api.github.com/repos/seakee/CPA-Manager/releases/latest"
	if got := resolveReleaseURL(in); got != want {
		t.Fatalf("resolveReleaseURL(%q) = %q, want %q", in, got, want)
	}

	in2 := "https://github.com/example/another-panel"
	want2 := "https://api.github.com/repos/example/another-panel/releases/latest"
	if got := resolveReleaseURL(in2); got != want2 {
		t.Fatalf("resolveReleaseURL(%q) = %q, want %q", in2, got, want2)
	}
}

func TestResolveReleaseURLWithRedirectReportsLegacyMigration(t *testing.T) {
	legacy := "https://github.com/router-for-me/Cli-Proxy-API-Management-Center"
	if url, redirected := resolveReleaseURLWithRedirect(legacy); !redirected || url != defaultManagementReleaseURL {
		t.Fatalf("resolveReleaseURLWithRedirect(%q) = (%q, %v), want (%q, true)", legacy, url, redirected, defaultManagementReleaseURL)
	}

	current := "https://github.com/seakee/CPA-Manager"
	if url, redirected := resolveReleaseURLWithRedirect(current); redirected || url == "" {
		t.Fatalf("resolveReleaseURLWithRedirect(%q) = (%q, %v), want (non-empty, false)", current, url, redirected)
	}
}
