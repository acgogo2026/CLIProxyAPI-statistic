package managementasset

import _ "embed"

//go:embed management.html
var bundledManagementHTML []byte

// BundledHTML returns the built-in CPA-Manager management panel.
func BundledHTML() []byte {
	if len(bundledManagementHTML) == 0 {
		return nil
	}
	out := make([]byte, len(bundledManagementHTML))
	copy(out, bundledManagementHTML)
	return out
}
