package tide

import (
	"encoding/base64"
	"uuid"
)

// newID returns a UUIDv7. IDs made later in this process sort after
// earlier ones, even within one millisecond.
func newID() string { return uuid.NewV7().String() }

func encodeCursor(id string) string { return base64.RawURLEncoding.EncodeToString([]byte(id)) }

func decodeCursor(cursor string) (string, error) {
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(b) == 0 {
		return "", invalid("bad page cursor")
	}
	return string(b), nil
}
