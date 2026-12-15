//go:build !linux

package main

import "errors"

func v4([]string) error        { return errors.New("v4 requires Linux") }
func workspace([]string) error { return errors.New("workspace requires Linux") }
func mount([]string) error     { return errors.New("mount requires Linux") }
