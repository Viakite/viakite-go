package viakite

// Version is the SDK's version, sent in the User-Agent header.
const Version = "1.3.0"

// Domain is the base domain of the default events address,
// https://<region>.e.<Domain>/v1/events (docs/engineering/domains.md).
// Keep it the same as DEFAULT_DOMAIN in sdks/js/scripts/domain.mjs; a build
// may set it with -ldflags "-X github.com/viakite/viakite-go.Domain=…".
// Options.Endpoint wins over it.
var Domain = "vk.viabio.me"
