// quota-data-compat coordinates staged statistics upgrade and managed rollback.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
)

func main() {
	target := flag.String("target", "rc45", "released writer: rc10 or rc45")
	action := flag.String("action", "check", "check, stage, activate, rollback, run-legacy")
	flag.Parse()
	if path := os.Getenv("SQLITE_PATH"); path != "" {
		common.SQLitePath = path
	}
	var err error
	if *action == "run-legacy" {
		args := flag.Args()
		if len(args) == 0 {
			fmt.Fprintln(os.Stderr, "legacy executable is required")
			os.Exit(2)
		}
		guard, lockErr := model.LockLegacyQuotaDataWriter(*target)
		if lockErr != nil {
			err = lockErr
		} else {
			defer func() {
				for _, file := range guard {
					_ = file.Close()
				}
			}()
			child := exec.Command(args[0], args[1:]...)
			child.Stdin, child.Stdout, child.Stderr = os.Stdin, os.Stdout, os.Stderr
			child.ExtraFiles = guard
			stopping := make(chan os.Signal, 2)
			signal.Notify(stopping, os.Interrupt, syscall.SIGTERM)
			defer signal.Stop(stopping)
			if err = child.Start(); err == nil {
				done := make(chan struct{})
				go func() {
					for {
						select {
						case sig := <-stopping:
							_ = child.Process.Signal(sig)
						case <-done:
							return
						}
					}
				}()
				err = child.Wait()
				close(done)
			}
		}
	} else {
		err = model.QuotaDataTransition(*target, *action)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("dashboard generation action passed:", *action, *target)
}
