package main

import (
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net"
	"strconv"
	"strings"
	"time"
)

// Checks that a numeric flag is within its allowed range.
func validateRange(name string, value int, lowest int, highest int) error {
	if value < lowest || value > highest {
		return fmt.Errorf("%s must be between %d and %d, got %d", name, lowest, highest, value)
	}
	return nil
}

// Validates an optional hexadecimal node ID.
func parseIDOverride(text string) (*big.Int, error) {
	if text == "" {
		return nil, nil
	}

	text = strings.TrimPrefix(text, "0x")

	id := new(big.Int)
	_, ok := id.SetString(text, 16)
	if !ok {
		return nil, fmt.Errorf("-i must be a hexadecimal number, got %q", text)
	}

	if id.Sign() < 0 {
		return nil, errors.New("-i must not be negative")
	}

	limit := new(big.Int).Lsh(big.NewInt(1), m)
	if id.Cmp(limit) >= 0 {
		return nil, fmt.Errorf("-i must be smaller than 2^%d", m)
	}

	return id, nil
}

// Parses and validates the command-line configuration.
func parseFlags(args []string) (Config, error) {
	fs := flag.NewFlagSet("chord", flag.ContinueOnError)

	address := fs.String("a", "", "IP address to bind and advertise")
	port := fs.Int("p", 0, "port to listen on")
	joinAddress := fs.String("ja", "", "IP address of an existing node to join")
	joinPort := fs.Int("jp", 0, "port of an existing node to join")
	ts := fs.Int("ts", 0, "stabilize interval in milliseconds")
	tff := fs.Int("tff", 0, "fix fingers interval in milliseconds")
	tcp := fs.Int("tcp", 0, "check predecessor interval in milliseconds")
	successors := fs.Int("r", 0, "number of successors to keep")
	idText := fs.String("i", "", "optional node ID override, in hex")
	storageRoot := fs.String("data", "", "persistent storage directory for this node")

	err := fs.Parse(args)
	if err != nil {
		return Config{}, err
	}

	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected extra arguments: %v", fs.Args())
	}

	if net.ParseIP(*address) == nil {
		return Config{}, fmt.Errorf("-a must be a valid IP address, got %q", *address)
	}

	err = validateRange("-p", *port, 1, 65535)
	if err != nil {
		return Config{}, err
	}

	err = validateRange("--ts", *ts, 1, 60000)
	if err != nil {
		return Config{}, err
	}

	err = validateRange("--tff", *tff, 1, 60000)
	if err != nil {
		return Config{}, err
	}

	err = validateRange("--tcp", *tcp, 1, 60000)
	if err != nil {
		return Config{}, err
	}

	err = validateRange("-r", *successors, 1, 32)
	if err != nil {
		return Config{}, err
	}

	// Both bootstrap flags must be supplied together.
	hasJoinAddress := *joinAddress != ""
	hasJoinPort := *joinPort != 0

	if hasJoinAddress != hasJoinPort {
		return Config{}, errors.New("--ja and --jp must be given together")
	}

	if hasJoinAddress {
		if net.ParseIP(*joinAddress) == nil {
			return Config{}, fmt.Errorf("--ja must be a valid IP address, got %q", *joinAddress)
		}

		err = validateRange("--jp", *joinPort, 1, 65535)
		if err != nil {
			return Config{}, err
		}
	}

	_, err = parseIDOverride(*idText)
	if err != nil {
		return Config{}, err
	}

	// Build the configuration and convert intervals from milliseconds.
	var cfg Config
	cfg.Address = net.JoinHostPort(*address, strconv.Itoa(*port))
	cfg.IDOverride = strings.TrimPrefix(*idText, "0x")
	cfg.StabilizeInterval = time.Duration(*ts) * time.Millisecond
	cfg.FixFingersInterval = time.Duration(*tff) * time.Millisecond
	cfg.CheckPredInterval = time.Duration(*tcp) * time.Millisecond
	cfg.SuccessorCount = *successors
	cfg.StorageRoot = *storageRoot

	if hasJoinAddress {
		cfg.JoinAddress = net.JoinHostPort(*joinAddress, strconv.Itoa(*joinPort))
	}

	return cfg, nil
}
