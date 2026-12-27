package credential

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"github.com/d1ys3nk0/mag/internal/affinity"
	"github.com/zalando/go-keyring"
)

const (
	migrationLock = ".mag-transfer.lock"
	migrationPeer = ".mag-transfer.peer"
	migrationLog  = ".mag-transfer.json"
	sourceStage   = ".mag-transfer-source"
	lockStage     = ".mag-transfer-locks"
	targetStage   = ".mag-transfer-target"
	affinityStage = ".mag-transfer-affinity"
	migrationTemp = ".mag-transfer-tmp-"
	fenceText     = "State offline for STP/MAG transfer\n"
)

var migrationName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

type stateRoot struct {
	path, service string
}

func (r stateRoot) at(name string) string { return filepath.Join(r.path, name) }

type transferLog struct {
	Rollback bool
	Phase    string
	Aliases  aliasMapping
}

type aliasMapping struct {
	STP string
	MAG string
}

func (a aliasMapping) valid() bool {
	return a == (aliasMapping{}) || (a.STP != a.MAG && migrationName.MatchString(a.STP) && migrationName.MatchString(a.MAG))
}

func (a aliasMapping) target(name string) string {
	if name == a.STP {
		return a.MAG
	}
	return name
}

type accountTransfer struct {
	source, target *Store
	backend        string
}

// Migrate transfers one stopped state root to the other. The legacy and current
// binaries agree on per-account locks and refuse a regular file at credentials.
func Migrate(stp, mag string, rollback bool) error {
	return MigrateAlias(stp, mag, rollback, "", "")
}

// MigrateAlias records a reversible STP-to-MAG alias mapping. A retry or
// rollback without explicit names uses the previously recorded names.
func MigrateAlias(stp, mag string, rollback bool, stpAlias, magAlias string) (result error) {
	requested := aliasMapping{STP: stpAlias, MAG: magAlias}
	if !requested.valid() {
		return errors.New("migration requires two distinct valid subscription aliases")
	}
	stp, mag, err := migrationRoots(stp, mag)
	if err != nil {
		return err
	}
	src, dst := stateRoot{stp, "stp"}, stateRoot{mag, "mag"}
	if rollback {
		src, dst = dst, src
	}
	logPath := filepath.Join(stp, migrationLog)
	var held lockSet
	defer func() { held.close() }()
	roots := []string{stp, mag}
	slices.Sort(roots)
	for _, root := range roots {
		if err := held.take(filepath.Join(root, migrationLock)); err != nil {
			return err
		}
	}
	// Exchange each lock directory before listing its files. Legacy processes
	// opening a new lock by name now fail, and existing descriptors still
	// address the same lock inodes in the staged directory.
	for _, root := range roots {
		defer func() { result = errors.Join(result, restoreLockNamespace(root)) }()
		if err := fenceLockNamespace(root); err != nil {
			return err
		}
		if err := lockAccounts(&held, filepath.Join(root, lockStage)); err != nil {
			return err
		}
	}
	log := transferLog{}
	raw, _, err := readRecord(logPath)
	switch {
	case err == nil:
		if json.Unmarshal(raw, &log) != nil || !log.Aliases.valid() || (log.Phase != "prepare" && log.Phase != "published" && log.Phase != "complete") {
			return errors.New("invalid migration journal")
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	case rollback:
		return errors.New("rollback requires a completed forward migration")
	}
	if log.Phase != "" && requested != (aliasMapping{}) && requested != log.Aliases {
		return errors.New("migration aliases do not match the journal")
	}
	if log.Phase == "" {
		log.Aliases = requested
	}
	mapping := log.Aliases
	if rollback {
		mapping = aliasMapping{STP: mapping.MAG, MAG: mapping.STP}
	}
	peers := [][2]string{{filepath.Join(stp, migrationPeer), mag}, {filepath.Join(mag, migrationPeer), stp}}
	for _, peer := range peers {
		existing, _, err := readRecord(peer[0])
		if log.Phase == "" && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || string(existing) != peer[1] {
			return errors.New("migration roots do not match the journal")
		}
	}
	if log.Phase != "" && log.Rollback != rollback && log.Phase != "complete" {
		return errors.New("resume the interrupted transfer before changing direction")
	}
	if log.Phase == "complete" && log.Rollback == rollback {
		if err := requireFence(src.at("credentials")); err != nil {
			return err
		}
		_, err := directory(dst.at("credentials"))
		return err
	}
	snapshot := src.at(sourceStage)
	if _, err := directory(snapshot); errors.Is(err, os.ErrNotExist) || isFence(snapshot) {
		snapshot = src.at("credentials")
	} else if err != nil {
		return err
	}
	if log.Phase == "published" {
		// The previous run may have published the journal without syncing
		// its directory. Establish durability before retiring source data.
		if err := syncDirectory(filepath.Dir(logPath)); err != nil {
			return err
		}
		return finishTransfer(src, dst, logPath, log)
	}
	if log.Phase == "" || log.Phase == "complete" {
		if err := checkDestination(dst, log.Phase == "complete"); err != nil {
			return err
		}
		// Validate the source under the locks before accepting a transaction.
		names, err := accountNames(snapshot)
		if err != nil {
			return err
		}
		if mapping.STP != "" && (!slices.Contains(names, mapping.STP) || slices.Contains(names, mapping.MAG)) {
			return errors.New("source must contain the old subscription alias and have no credential using the new alias")
		}
		for _, name := range names {
			account, err := accountAt(src, dst, snapshot, name, mapping.target(name))
			if err != nil {
				return err
			}
			if err := account.checkDestinationKey(dst.service); err != nil {
				return fmt.Errorf("subscription %q: %w", name, err)
			}
		}
		if mapping.STP != "" {
			if _, err := transferAffinityRecords(src.at("affinity"), mapping, func(string, []byte, os.FileMode) error {
				return nil
			}); err != nil {
				return err
			}
		}
		for _, peer := range peers {
			if err := putOnce(peer[0], []byte(peer[1]), 0600); err != nil {
				return err
			}
		}
		log.Rollback = rollback
		log.Phase = "prepare"
		if err := saveTransferLog(logPath, log); err != nil {
			return err
		}
	}
	if err := stageTransfer(src, dst, mapping); err != nil {
		return err
	}
	log.Phase = "published"
	if err := saveTransferLog(logPath, log); err != nil {
		return err
	}
	return finishTransfer(src, dst, logPath, log)
}

func migrationRoots(stp, mag string) (string, string, error) {
	if !filepath.IsAbs(stp) || !filepath.IsAbs(mag) {
		return "", "", errors.New("migration requires absolute STP and MAG paths")
	}
	stp, mag = filepath.Clean(stp), filepath.Clean(mag)
	if _, err := directory(stp); err != nil {
		return "", "", err
	}
	stpReal, err := filepath.EvalSymlinks(stp)
	if err != nil {
		return "", "", err
	}
	magParent, err := filepath.EvalSymlinks(filepath.Dir(mag))
	if err != nil {
		return "", "", err
	}
	magReal := filepath.Join(magParent, filepath.Base(mag))
	overlap := func(a, b string) bool { return a == b || strings.HasPrefix(a, b+string(filepath.Separator)) }
	if stpReal == "/" || magReal == "/" || overlap(stpReal, magReal) || overlap(magReal, stpReal) {
		return "", "", errors.New("STP and MAG roots must be distinct and non-nested")
	}
	if err := os.Mkdir(mag, 0700); err != nil {
		if _, err := directory(mag); err != nil {
			return "", "", err
		}
	}
	if err := syncDirectory(magParent); err != nil {
		return "", "", err
	}
	return stp, mag, nil
}

func directory(path string) (os.FileMode, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !info.IsDir() {
		return 0, fmt.Errorf("expected a directory at %s", path)
	}
	return info.Mode().Perm(), nil
}

type lockSet []*os.File

func (l *lockSet) take(path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return fmt.Errorf("cannot acquire exclusive access to %s: %w", path, err)
	}
	*l = append(*l, f)
	return nil
}

func (l lockSet) close() {
	for _, f := range l {
		_ = f.Close()
	}
}

func fenceLockNamespace(root string) error {
	active, staged := filepath.Join(root, "locks"), filepath.Join(root, lockStage)
	if !isFence(active) {
		if err := makeStage(active); err != nil {
			return err
		}
		if err := putOnce(staged, []byte(fenceText), 0600); err != nil {
			return err
		}
		if err := exchangePaths(active, staged); err != nil {
			return err
		}
	}
	return syncDirectory(root)
}

func restoreLockNamespace(root string) error {
	active, staged := filepath.Join(root, "locks"), filepath.Join(root, lockStage)
	if isFence(active) {
		if _, err := directory(staged); err != nil {
			return err
		}
		if err := exchangePaths(active, staged); err != nil {
			return err
		}
	}
	if !isFence(staged) {
		return nil
	}
	if err := os.Remove(staged); err != nil {
		return err
	}
	return syncDirectory(root)
}

func lockAccounts(held *lockSet, path string) error {
	if _, err := directory(path); err != nil {
		return err
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if name, ok := strings.CutSuffix(entry.Name(), ".lock"); ok && migrationName.MatchString(name) {
			if err := held.take(filepath.Join(path, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func accountNames(dir string) ([]string, error) {
	if _, err := directory(dir); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := []string{}
	files := map[string]bool{}
	for _, entry := range entries {
		file := entry.Name()
		if strings.HasPrefix(file, ".stp-") || strings.HasPrefix(file, ".mag-") {
			continue
		}
		name := strings.TrimSuffix(strings.TrimSuffix(file, ".backend"), ".json")
		if !migrationName.MatchString(name) || file == name || !entry.Type().IsRegular() {
			return nil, fmt.Errorf("unexpected entry in credential directory: %s", file)
		}
		if strings.HasSuffix(file, ".backend") {
			names = append(names, name)
		}
		files[file] = true
	}
	for _, name := range names {
		if !files[name+".json"] {
			return nil, fmt.Errorf("missing stored credential for %q", name)
		}
	}
	if len(files) != 2*len(names) {
		return nil, errors.New("unpaired credential file in source state")
	}
	return names, nil
}

func accountAt(src, dst stateRoot, dir, name, targetName string) (accountTransfer, error) {
	source, target := New(src.path, name), New(dst.path, targetName)
	source.dir = dir
	mode, err := source.backend()
	if err != nil {
		return accountTransfer{}, err
	}
	if _, err := source.load(src.service); err != nil {
		return accountTransfer{}, fmt.Errorf("cannot read stored credential for %q", name)
	}
	return accountTransfer{source, target, mode}, nil
}

func (a accountTransfer) checkDestinationKey(service string) error {
	if a.backend != "keyring" {
		return nil
	}
	_, err := keyring.Get(service, a.target.key)
	if errors.Is(err, keyring.ErrNotFound) {
		return nil
	}
	if err == nil {
		return errors.New("destination already has a keyring entry")
	}
	return errors.New("cannot inspect destination keyring entry")
}

func checkDestination(dst stateRoot, returning bool) error {
	entries, err := os.ReadDir(dst.path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), migrationTemp) {
			continue
		}
		switch entry.Name() {
		case "locks", lockStage, migrationLock, migrationPeer:
		case "credentials":
			if !returning || !isFence(dst.at("credentials")) {
				return errors.New("destination already has credential state")
			}
		case "affinity", sourceStage, targetStage, affinityStage:
			return fmt.Errorf("destination contains existing state: %s", entry.Name())
		default:
			if !returning {
				return fmt.Errorf("destination contains existing state: %s", entry.Name())
			}
		}
	}
	return nil
}

func saveTransferLog(path string, log transferLog) error {
	raw, err := json.Marshal(log)
	if err != nil {
		return err
	}
	return writeMode(path, raw, 0600, migrationTemp+"*", os.Rename)
}

func stageTransfer(src, dst stateRoot, mapping aliasMapping) error {
	source, snapshot := src.at("credentials"), src.at(sourceStage)
	target, pending := dst.at("credentials"), dst.at(targetStage)

	// A crash can occur after publishing but before updating the journal.
	// The exchange leaves the fence at pending. Never replay a stale snapshot.
	if _, err := directory(target); err == nil && isFence(pending) && isFence(source) {
		return syncDirectory(dst.path)
	}
	if err := putOnce(target, []byte(fenceText), 0600); err != nil {
		return err
	}
	if !isFence(source) {
		if _, err := directory(source); err != nil {
			return err
		}
		if err := putOnce(snapshot, []byte(fenceText), 0600); err != nil {
			return err
		}
		if err := exchangePaths(source, snapshot); err != nil {
			return fmt.Errorf("fence source credentials: %w", err)
		}
	}
	if err := syncDirectory(src.path); err != nil {
		return err
	}
	mode, err := directory(snapshot)
	if err != nil {
		return err
	}
	if err := makeStage(pending); err != nil {
		return err
	}
	names, err := accountNames(snapshot)
	if err != nil {
		return err
	}
	for _, name := range names {
		a, err := accountAt(src, dst, snapshot, name, mapping.target(name))
		if err != nil {
			return err
		}
		a.target.dir = pending
		if err := a.stage(src.service, dst.service); err != nil {
			return fmt.Errorf("subscription %q: %w", name, err)
		}
	}
	if err := verifyTree(pending, 2*len(names)); err != nil {
		return err
	}
	if err := sealDirectory(pending, mode); err != nil {
		return err
	}
	if err := stageAffinity(src.at("affinity"), dst.at("affinity"), dst.at(affinityStage), mapping); err != nil {
		return err
	}
	if err := syncDirectory(dst.path); err != nil {
		return err
	}
	if err := exchangePaths(target, pending); err != nil {
		return fmt.Errorf("publish destination credentials: %w", err)
	}
	return syncDirectory(dst.path)
}

func (a accountTransfer) stage(sourceService, targetService string) error {
	if a.backend == "keyring" {
		key, err := a.source.loadKey(sourceService)
		if err != nil {
			return errors.New("cannot read source keyring entry")
		}
		value := base64.StdEncoding.EncodeToString(key)
		existing, err := keyring.Get(targetService, a.target.key)
		switch {
		case errors.Is(err, keyring.ErrNotFound):
			if err := keyring.Set(targetService, a.target.key, value); err != nil {
				return errors.New("cannot create destination keyring entry")
			}
		case err != nil:
			return errors.New("cannot read destination keyring entry")
		case existing != value:
			return errors.New("destination keyring entry conflicts")
		}
	}
	if err := copyRecord(a.source.secret(), a.target.secret()); err != nil {
		return err
	}
	if err := copyRecord(a.source.marker(), a.target.marker()); err != nil {
		return err
	}
	source, sourceErr := a.source.load(sourceService)
	target, targetErr := a.target.load(targetService)
	if sourceErr != nil || targetErr != nil || !bytes.Equal(source, target) {
		return errors.New("destination credential verification failed")
	}
	return nil
}

func finishTransfer(src, dst stateRoot, logPath string, log transferLog) error {
	if err := requireFence(src.at("credentials")); err != nil {
		return err
	}
	if _, err := directory(dst.at("credentials")); err != nil {
		return err
	}
	snapshot := src.at(sourceStage)
	entries, err := os.ReadDir(snapshot)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), ".backend")
		if !ok || !migrationName.MatchString(name) {
			continue
		}
		store := New(src.path, name)
		store.dir = snapshot
		mode, err := store.backend()
		if err != nil {
			return err
		}
		if mode == "keyring" {
			if err := keyring.Delete(src.service, store.key); err != nil && !errors.Is(err, keyring.ErrNotFound) {
				return fmt.Errorf("cannot retire source keyring entry for %q", name)
			}
		}
	}
	// Source data is retired only after the destination is durably published.
	// Once key deletion has finished, partial filesystem cleanup is safe to retry.
	for _, path := range []string{snapshot, src.at("affinity")} {
		if err := os.RemoveAll(path); err != nil {
			return err
		}
	}
	if err := os.Remove(dst.at(targetStage)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, root := range []string{src.path, dst.path} {
		if err := syncDirectory(root); err != nil {
			return err
		}
	}
	log.Phase = "complete"
	return saveTransferLog(logPath, log)
}

func stageAffinity(src, target, pending string, mapping aliasMapping) error {
	mode, err := directory(src)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	_, targetErr := directory(target)
	if targetErr == nil {
		// If we crashed after moving the staged tree, verify it in place.
		pending = target
	} else if !errors.Is(targetErr, os.ErrNotExist) {
		return targetErr
	} else if err := makeStage(pending); err != nil {
		return err
	}
	count, err := transferAffinityRecords(src, mapping, func(name string, data []byte, mode os.FileMode) error {
		to := filepath.Join(pending, name)
		if targetErr == nil {
			return verifyContents(to, data, mode)
		}
		return putOnce(to, data, mode)
	})
	if err != nil {
		return err
	}
	if err := verifyTree(pending, count); err != nil {
		return err
	}
	if err := sealDirectory(pending, mode); err != nil {
		return err
	}
	if targetErr == nil {
		return nil
	}
	return os.Rename(pending, target)
}

func transferAffinityRecords(src string, mapping aliasMapping, consume func(string, []byte, os.FileMode) error) (int, error) {
	if _, err := directory(src); errors.Is(err, os.ErrNotExist) {
		return 0, nil
	} else if err != nil {
		return 0, err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, entry := range entries {
		name := entry.Name()
		switch {
		case strings.HasSuffix(name, ".lock"), strings.HasPrefix(name, ".group-"), strings.HasPrefix(name, ".binding-"):
			continue
		case !strings.HasSuffix(name, ".json"), !entry.Type().IsRegular():
			return 0, fmt.Errorf("unexpected entry in affinity directory: %s", name)
		}
		data, mode, err := readRecord(filepath.Join(src, name))
		if err != nil {
			return 0, err
		}
		if mapping.STP != "" {
			data, err = affinity.RenameSubscription(name, data, mapping.STP, mapping.MAG)
			if err != nil {
				return 0, fmt.Errorf("cannot rename affinity record %s: %w", name, err)
			}
		}
		if err := consume(name, data, mode); err != nil {
			return 0, err
		}
		count++
	}
	return count, nil
}

// A killed writer can leave temporary files before publishing their final names.
// Remove only transfer temporaries from the transaction-owned staging tree.
func verifyTree(path string, count int) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), migrationTemp) && entry.Type().IsRegular() {
			if err := os.Remove(filepath.Join(path, entry.Name())); err != nil {
				return err
			}
		} else {
			count--
		}
	}
	if count != 0 {
		return errors.New("destination contains unexpected records")
	}
	return nil
}

func makeStage(path string) error {
	if err := os.Mkdir(path, 0700); err == nil {
		return nil
	}
	_, err := directory(path)
	return err
}

func sealDirectory(path string, mode os.FileMode) error {
	if err := os.Chmod(path, mode); err != nil {
		return err
	}
	return syncDirectory(path)
}

func syncDirectory(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func requireFence(path string) error {
	if !isFence(path) {
		return fmt.Errorf("credential store is not fenced: %s", path)
	}
	return nil
}

func isFence(path string) bool {
	b, _, err := readRecord(path)
	return err == nil && string(b) == fenceText
}

func readRecord(path string) ([]byte, os.FileMode, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() {
		return nil, 0, fmt.Errorf("expected a regular file at %s", path)
	}
	data, err := os.ReadFile(path)
	return data, info.Mode().Perm(), err
}

func copyRecord(src, dst string) error {
	data, mode, err := readRecord(src)
	if err != nil {
		return err
	}
	return putOnce(dst, data, mode)
}

func verifyContents(path string, data []byte, mode os.FileMode) error {
	existing, permissions, err := readRecord(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(data, existing) || mode != permissions {
		return fmt.Errorf("conflicting destination record at %s", path)
	}
	return nil
}

func putOnce(path string, data []byte, mode os.FileMode) error {
	err := verifyContents(path, data, mode)
	if errors.Is(err, os.ErrNotExist) {
		return writeMode(path, data, mode, migrationTemp+"*", os.Link)
	}
	return err
}
