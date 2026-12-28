//go:build !unix

package codex

func queryAddressSpaceLimit() (AddressSpaceLimit, error) {
	return AddressSpaceLimit{Supported: false, Unlimited: true}, nil
}
