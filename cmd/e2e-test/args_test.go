package main

import (
	"strings"
	"testing"
)

func hasPair(args []string, first, second string) bool {
	for i := 0; i < len(args)-1; i++ {
		if args[i] == first && args[i+1] == second {
			return true
		}
	}

	return false
}

func hasElement(args []string, element string) bool {
	for _, arg := range args {
		if arg == element {
			return true
		}
	}

	return false
}

func anyContains(args []string, substr string) bool {
	for _, arg := range args {
		if strings.Contains(arg, substr) {
			return true
		}
	}

	return false
}

func TestCarbonRunArgsDocker(t *testing.T) {
	t.Setenv("CCH_IMAGE", "")

	c := &CarbonClickhouse{}
	args := c.runArgs("docker", 1000, 1000, "UTC", true)

	if !hasPair(args, "--user", "1000:1000") {
		t.Errorf("docker run args must contain --user 1000:1000, got %v", args)
	}

	if !hasPair(args, "--label", "graphite-ch-e2e=1") {
		t.Errorf("docker run args must contain --label graphite-ch-e2e=1, got %v", args)
	}

	if !hasElement(args, "/etc/timezone:/etc/timezone:ro") {
		t.Errorf("docker run args must mount /etc/timezone, got %v", args)
	}

	if last := args[len(args)-1]; last != "localhost/carbon-clickhouse:e2e" {
		t.Errorf("last arg must be %q, got %q", "localhost/carbon-clickhouse:e2e", last)
	}

	if hasElement(args, "--userns=keep-id") {
		t.Errorf("docker run args must not contain --userns=keep-id, got %v", args)
	}
}

func TestCarbonRunArgsPodman(t *testing.T) {
	t.Setenv("CCH_IMAGE", "")

	c := &CarbonClickhouse{}
	args := c.runArgs("/usr/bin/podman", 1000, 1000, "UTC", true)

	if !hasElement(args, "--userns=keep-id") {
		t.Errorf("podman run args must contain --userns=keep-id, got %v", args)
	}

	if !hasPair(args, "--user", "1000:1000") {
		t.Errorf("podman run args must contain --user 1000:1000, got %v", args)
	}
}

func TestCarbonRunArgsEmptyTZ(t *testing.T) {
	t.Setenv("CCH_IMAGE", "")

	c := &CarbonClickhouse{}
	args := c.runArgs("docker", 1000, 1000, "", true)

	if anyContains(args, "TZ=") {
		t.Errorf("empty TZ must not be passed (it means UTC in the container), got %v", args)
	}
}

func TestCarbonRunArgsNoTimezoneFile(t *testing.T) {
	t.Setenv("CCH_IMAGE", "")

	c := &CarbonClickhouse{}
	args := c.runArgs("docker", 1000, 1000, "UTC", false)

	if anyContains(args, "/etc/timezone") {
		t.Errorf("run args must not mention /etc/timezone when haveTimezoneFile=false, got %v", args)
	}
}

func TestCarbonImageFromEnv(t *testing.T) {
	t.Setenv("CCH_IMAGE", "ghcr.io/x/cch:abc")

	c := &CarbonClickhouse{}
	args := c.runArgs("docker", 1000, 1000, "UTC", true)

	if last := args[len(args)-1]; last != "ghcr.io/x/cch:abc" {
		t.Errorf("last arg must be %q, got %q", "ghcr.io/x/cch:abc", last)
	}
}

func TestFilterVersions(t *testing.T) {
	all := map[string]bool{
		"25.8":   true,
		"26.8":   true,
		"latest": true,
	}

	got, err := filterVersions(all, []string{"26.8"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(got) != 1 || !got["26.8"] {
		t.Errorf("filterVersions(all, [26.8]) must return {26.8}, got %v", got)
	}

	got, err = filterVersions(all, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(got) != len(all) {
		t.Errorf("filterVersions(all, nil) must return all versions, got %v", got)
	}

	for version := range all {
		if !got[version] {
			t.Errorf("filterVersions(all, nil) must return all versions, missing %q", version)
		}
	}

	if len(all) != 3 {
		t.Errorf("filterVersions must not modify the input map, got %v", all)
	}
}

func TestFilterVersionsUnknown(t *testing.T) {
	all := map[string]bool{
		"25.8":   true,
		"26.8":   true,
		"latest": true,
	}

	_, err := filterVersions(all, []string{"24.2"})
	if err == nil {
		t.Fatal("filterVersions must return an error for unknown version 24.2")
	}

	if !strings.Contains(err.Error(), "24.2") {
		t.Errorf("error must mention 24.2, got %q", err.Error())
	}
}
