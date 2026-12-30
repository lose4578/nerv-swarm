//go:build !unix

package launcher

func queryAddressSpaceLimit() (addressSpaceLimit, error) {
	return addressSpaceLimit{supported: false, unlimited: true, maxUnlimited: true}, nil
}

func ensureAddressSpaceLimit() error {
	return nil
}
