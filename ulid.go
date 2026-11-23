package viakite

import (
	"crypto/rand"
	"time"
)

// crockford is Crockford's base32, the ULID alphabet.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// newULID makes a ULID: 10 characters of time in milliseconds, then 16
// random ones. The server keeps each id once, so a retried event is never
// counted twice.
func newULID(now time.Time) string {
	var random [16]byte
	_, _ = rand.Read(random[:])
	ms := uint64(now.UnixMilli())
	out := make([]byte, 26)
	for i := 9; i >= 0; i-- {
		out[i] = crockford[ms%32]
		ms /= 32
	}
	for i := 0; i < 16; i++ {
		out[10+i] = crockford[random[i]%32]
	}
	return string(out)
}
