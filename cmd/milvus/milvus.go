package milvus

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/milvus-io/milvus/cmd/internal/version"
)

const (
	DryRunCmd = "dry-run"
)

var (
	BuildTags     = "unknown"
	BuildTime     = "unknown"
	GitCommit     = "unknown"
	GoVersion     = "unknown"
	MilvusVersion = version.BuildVersion
)

type command interface {
	execute(args []string, flags *flag.FlagSet)
}

type dryRun struct{}

func (c *dryRun) execute(args []string, flags *flag.FlagSet) {}

type defaultCommand struct {
	stdout io.Writer
}

func (c *defaultCommand) execute(args []string, flags *flag.FlagSet) {
	fmt.Fprintf(os.Stderr, "unknown command : %s\n", args[1])
	fmt.Fprintln(c.stdout, usageLine)
}

type errorCommand interface {
	executeWithError(args []string, flags *flag.FlagSet) error
}

func RunMilvus(args []string) {
	_ = runMilvus(args, os.Stdout)
}

func runMilvus(args []string, stdout io.Writer) error {
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, usageLine)
		return nil
	}
	if handled, err := version.Print(args, stdout, os.Stderr, MilvusVersion); handled {
		return err
	}
	cmd := args[1]
	flags := flag.NewFlagSet(args[0], flag.ExitOnError)
	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, usageLine)
	}

	var c command
	switch cmd {
	case RunCmd:
		c = &run{}
	case StopCmd:
		c = &stop{}
	case DryRunCmd:
		c = &dryRun{}
	case MckCmd:
		c = &mck{}
	default:
		c = &defaultCommand{stdout: stdout}
	}

	if ec, ok := c.(errorCommand); ok {
		return ec.executeWithError(args, flags)
	}
	c.execute(args, flags)
	return nil
}
