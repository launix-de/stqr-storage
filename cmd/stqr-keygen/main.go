// SPDX-License-Identifier: GPL-3.0-only
// stqr-keygen runs on the administrator's machine. It never contacts a server.
package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/launix-de/stqr-storage/client"
)

func main() {
	r := bufio.NewReaderSize(os.Stdin, 4096)
	line, err := r.ReadString('\n')
	if err != nil {
		fmt.Fprintln(os.Stderr, "read one password line from stdin:", err)
		os.Exit(1)
	}
	password := strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if password == "" {
		fmt.Fprintln(os.Stderr, "empty password")
		os.Exit(1)
	}
	credential, err := client.NewPublicCredential(password)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(credential)
}
