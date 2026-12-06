// pouch-parity compares the reported medians of matching production benchmarks.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Only operations that have matching meanings on both backends are gated.
var coreMetrics = []string{
	"acquire-one-ns/op",
	"attachment-read-ns/op",
	"attachment-write-ns/op",
	"flush-final-ns/op",
	"flush-intermediate-ns/op",
	"flush-noop-ns/op",
	"flush-reopen-ns/op",
	"full-text-index-keys-ns/op",
	"full-text-scan-docs-ns/op",
	"get-lease-ns/op",
	"get-public-ns/op",
	"index-query-docs-ns/op",
	"index-query-keys-ns/op",
	"index-query-keys-warm-ns/op",
	"queue-one-ns/op",
	"release-one-ns/op",
	"restart-recovery-ns/op",
	"scan-query-docs-ns/op",
	"scan-query-keys-ns/op",
	"stale-ns/op",
	"update-one-ns/op",
}

var cpuSuffix = regexp.MustCompile(`-[0-9]+$`)

type scenarios map[string]map[string][]float64
type comparison struct{ pouch, disk string }

func readSamples(in io.Reader, variants map[string]scenarios) error {
	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 4 || !strings.HasPrefix(fields[0], "BenchmarkProduction") {
			continue
		}
		name := cpuSuffix.ReplaceAllString(fields[0], "")
		variant, scenario, found := strings.Cut(strings.TrimPrefix(name, "BenchmarkProduction"), "/")
		selected := variants[variant]
		if !found || selected == nil {
			continue
		}
		if selected[scenario] == nil {
			selected[scenario] = make(map[string][]float64)
		}
		for i := 2; i+1 < len(fields); i += 2 {
			unit := fields[i+1]
			if !slices.Contains(coreMetrics, unit) {
				continue
			}
			value, err := strconv.ParseFloat(fields[i], 64)
			if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
				return fmt.Errorf("%s has an invalid %s sample %q", name, unit, fields[i])
			}
			selected[scenario][unit] = append(selected[scenario][unit], value)
		}
	}
	return scanner.Err()
}

func median(samples []float64) float64 {
	slices.Sort(samples)
	middle := len(samples) / 2
	if len(samples)%2 != 0 {
		return samples[middle]
	}
	return (samples[middle-1] + samples[middle]) / 2
}

func failuresFor(pair comparison, variants map[string]scenarios, minimum float64) []string {
	disk, pouch := variants[pair.disk], variants[pair.pouch]
	if len(disk) == 0 {
		return []string{fmt.Sprintf("missing %s production benchmark results", pair.disk)}
	}
	if len(pouch) == 0 {
		return []string{fmt.Sprintf("missing %s production benchmark results", pair.pouch)}
	}
	var failures []string
	for _, scenario := range slices.Sorted(maps.Keys(disk)) {
		if pouch[scenario] == nil {
			failures = append(failures, fmt.Sprintf("%s missing scenario %s", pair.pouch, scenario))
			continue
		}
		for _, unit := range coreMetrics {
			diskSamples, pouchSamples := disk[scenario][unit], pouch[scenario][unit]
			switch {
			case len(diskSamples) == 0:
				failures = append(failures, fmt.Sprintf("%s/%s missing core metric %s", pair.disk, scenario, unit))
			case len(pouchSamples) == 0:
				failures = append(failures, fmt.Sprintf("%s/%s missing metric %s", pair.pouch, scenario, unit))
			default:
				diskValue, pouchValue := median(diskSamples), median(pouchSamples)
				if pouchValue > diskValue/minimum {
					failures = append(failures, fmt.Sprintf(
						"%s/%s %s misses %.2fx speedup: pouch=%.0f disk=%.0f speedup=%.3fx",
						pair.pouch, scenario, unit, minimum, pouchValue, diskValue, diskValue/pouchValue))
				}
			}
		}
	}
	return failures
}

func run() int {
	minimum := flag.Float64("min-speedup", 1.25, "minimum median speedup, greater than 1")
	mode := flag.String("mode", "default", "benchmark mode (default or durable)")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "usage: pouch-parity [options] <go-benchmark-output>")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 1 || !(*minimum > 1) || math.IsInf(*minimum, 0) ||
		(*mode != "default" && *mode != "durable") {
		flag.Usage()
		return 2
	}
	pairs := []comparison{{"PouchPT", "LockdDiskNoCrypto"}, {"PouchCrypto", "LockdDiskCrypto"}}
	if *mode == "durable" {
		pairs = []comparison{{"PouchDurablePT", "LockdDiskDurableNoCrypto"}, {"PouchDurableCrypto", "LockdDiskDurableCrypto"}}
	}
	variants := make(map[string]scenarios)
	for _, pair := range pairs {
		variants[pair.pouch] = make(scenarios)
		variants[pair.disk] = make(scenarios)
	}
	input, err := os.Open(flag.Arg(0))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer input.Close()
	if err := readSamples(input, variants); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", input.Name(), err)
		return 1
	}
	var failures []string
	for _, pair := range pairs {
		failures = append(failures, failuresFor(pair, variants, *minimum)...)
	}
	if len(failures) != 0 {
		fmt.Println("pouch benchmark parity gate failed:")
		for _, failure := range failures {
			fmt.Printf("  - %s\n", failure)
		}
		return 1
	}
	fmt.Printf("pouch benchmark parity gate passed: %s mode, %.2fx minimum speedup\n", *mode, *minimum)
	return 0
}

func main() { os.Exit(run()) }
