package config

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"path/filepath"
	"strings"
	"unicode"
)

// credentials resolves token sets and rejects a token shared by two roles.
type credentials struct {
	source secretSource
	digest hash.Hash
	used   map[[sha256.Size]byte]string
}

// resolve reads one credential from <key>_env or <key>_file. The value holds
// one or more tokens separated by commas, spaces or newlines.
func (c credentials) resolve(role, key, envName, file string, required bool) (Tokens, error) {
	var value, from string
	switch {
	case envName != "" && file != "":
		return nil, fmt.Errorf("%s: set only one of %s_env and %s_file", role, key, key)
	case envName != "":
		if !envNamePattern.MatchString(envName) {
			return nil, fmt.Errorf("%s: invalid environment variable name %q", role, envName)
		}
		from = "environment variable " + envName
		value, _ = c.source.lookupEnv(envName)
	case file != "":
		path, data, err := c.readFile(file)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", role, err)
		}
		from = "token file " + path
		value = string(data)
	case required:
		return nil, fmt.Errorf("%s: set %s_env or %s_file", role, key, key)
	default:
		return nil, nil
	}
	fields := strings.FieldsFunc(value, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	if len(fields) == 0 || len(fields) > MaxTokens {
		return nil, fmt.Errorf("%s: %s must contain 1 to %d tokens", role, from, MaxTokens)
	}
	tokens := make(Tokens, 0, len(fields))
	for _, token := range fields {
		if !bearerPattern.MatchString(token) {
			return nil, fmt.Errorf("%s: %s must contain valid bearer tokens", role, from)
		}
		if len(token) < MinTokenBytes {
			return nil, fmt.Errorf("%s: %s must contain tokens of at least %d characters", role, from, MinTokenBytes)
		}
		sum := sha256.Sum256([]byte(token))
		if owner, duplicate := c.used[sum]; duplicate {
			if owner == role {
				return nil, fmt.Errorf("%s: %s repeats a token", role, from)
			}
			return nil, fmt.Errorf("%s reuses a token from %s", role, owner)
		}
		c.used[sum] = role
		tokens = append(tokens, sum)
	}
	return tokens, nil
}

// readFile reads a file named by the configuration, relative to its
// directory, and adds it to the digest.
func (c credentials) readFile(file string) (string, []byte, error) {
	if !filepath.IsAbs(file) {
		file = filepath.Join(c.source.dir, file)
	}
	data, err := c.source.readFile(file)
	if err != nil {
		return file, nil, fmt.Errorf("read %s: %w", file, err)
	}
	writeDigestPart(c.digest, []byte(file))
	writeDigestPart(c.digest, data)
	return file, data, nil
}

// writeDigestPart adds a length-prefixed part, so parts cannot run together.
func writeDigestPart(h hash.Hash, part []byte) {
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(part)))
	h.Write(size[:])
	h.Write(part)
}
