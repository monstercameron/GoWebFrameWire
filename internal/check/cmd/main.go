package main

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/monstercameron/GoWebFrameWire/internal/check"
)

func main() {
	root, err := os.Getwd()
	if err != nil {
		fail(err)
	}
	modules, err := check.DiscoverModules(root)
	if err != nil {
		fail(err)
	}
	if len(os.Args) == 2 && os.Args[1] == "modules" {
		for _, module := range modules {
			fmt.Printf("%s\t%s\t%s\n", filepath.ToSlash(module.Dir), module.Path, module.Go)
		}
		return
	}
	if len(os.Args) > 1 {
		fail(fmt.Errorf("usage: go run ./internal/check/cmd [modules]"))
	}
	if err := check.CheckRepository(root, modules); err != nil {
		fail(err)
	}
	fmt.Printf("checked %d Go modules and repository invariants\n", len(modules))
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
