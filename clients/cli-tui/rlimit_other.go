//go:build !unix

package clitui

func queryAddressSpaceLimit() (AddressSpaceLimit, error) {
	return AddressSpaceLimit{Supported: false, Unlimited: true}, nil
}
