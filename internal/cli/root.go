package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
)

type ExitError struct {
	Code int
	Err  error
}

func (e *ExitError) Error() string { return e.Err.Error() }
func (e *ExitError) Unwrap() error { return e.Err }
func exit(code int, err error) error {
	if err == nil {
		return nil
	}
	return &ExitError{Code: code, Err: err}
}

func NewRootCommand() *cobra.Command {
	root := &cobra.Command{Use: "3fsrctl", Short: "3FS reliability snapshot analysis and replay", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(capacityCommand(), labCommand(), doctorCommand(), snapshotCommand(), chainCommand(), blastRadiusCommand(), redirectionCommand(), recoveryCommand(), planCommand(), optimizeTableCommand(), timelineCommand(), historyCommand())
	return root
}
func Main() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := NewRootCommand().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		if typed, ok := err.(*ExitError); ok {
			return typed.Code
		}
		return 2
	}
	return 0
}
