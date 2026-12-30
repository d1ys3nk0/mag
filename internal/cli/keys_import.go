package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"syscall"

	"github.com/d1ys3nk0/mag/internal/clientkey"
)

func importLiteLLM(configPath string, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keys import-litellm", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	path := flags.String("file", "", "")
	grant := registerKeyGrantFlags(flags)
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *path == "" || len(grant.Groups) == 0 {
		return errors.New("keys import-litellm requires --file PATH and one or more --group GROUP")
	}
	registry, err := keyRegistry(configPath, grant)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(*path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return errors.New("LiteLLM import file must be an owner-only regular file")
	}
	var snapshot clientkey.LiteLLMExport
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		return errors.New("invalid LiteLLM import data")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("invalid LiteLLM import data")
	}
	inserted, err := registry.ImportLiteLLM(snapshot, *grant)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(out).Encode(struct {
		Inserted int `json:"inserted"`
	}{Inserted: inserted}); err != nil {
		return errors.New("LiteLLM import was saved but its summary could not be written")
	}
	return nil
}
