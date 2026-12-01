package main

import (
	"bufio"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/laiwf94/ledgerd/internal/api"
)

const keyHashUsage = `usage: ledgerd key-hash [-new]

Prints the SHA-256 of an API key secret read from the first line of standard
input, for "secret_sha256" in the key file or a sha256: entry in
LEDGERD_API_KEYS, so the server never stores the secret itself. With -new it
makes a random secret instead and prints it with its SHA-256; give the
secret to the client and keep only the SHA-256.

Secrets must be at least 16 characters. Use random ones: a digest of a
guessable secret can be reversed by guessing.
`

// newSecretBytes is the randomness in a secret made by key-hash -new.
const newSecretBytes = 32

func keyHash(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("key-hash", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, keyHashUsage) }
	fresh := fs.Bool("new", false, "make a random secret and print it with its SHA-256")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fs.Usage()
		return 2
	}
	if *fresh {
		b := make([]byte, newSecretBytes)
		if _, err := rand.Read(b); err != nil {
			fmt.Fprintln(stderr, "ledgerd key-hash:", err)
			return 1
		}
		secret := base64.RawURLEncoding.EncodeToString(b)
		fmt.Fprintf(stdout, "secret:        %s\nsecret_sha256: %s\n", secret, api.HashSecret(secret))
		return 0
	}
	line, err := bufio.NewReader(io.LimitReader(stdin, 64<<10)).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		fmt.Fprintln(stderr, "ledgerd key-hash:", err)
		return 1
	}
	secret := strings.TrimRight(line, "\r\n")
	if len(secret) < api.MinSecretLength {
		fmt.Fprintf(stderr, "ledgerd key-hash: the secret on standard input must be at least %d characters\n", api.MinSecretLength)
		return 1
	}
	fmt.Fprintln(stdout, api.HashSecret(secret))
	return 0
}
