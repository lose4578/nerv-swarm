//go:build !unix

package codex

func queryAddressSpaceLimit() (AddressSpaceLimit, error) {
	return AddressSpaceLimit{Supported: false, Unlimited: true, MaxUnlimited: true}, nil
}

func ensureAddressSpaceLimit() error {
	return nil
}
